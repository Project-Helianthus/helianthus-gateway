package main

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The scripted endpoint speaks the adapter's two-byte frame sequences over a
// loopback listener. The frame layout and the command numbers are local.
const (
	scriptFrameFirst  = 0xC0
	scriptFrameSecond = 0x80
	scriptFrameMask   = 0xC0

	scriptRequestInit  = 0x0
	scriptRequestSend  = 0x1
	scriptRequestStart = 0x2
	scriptRequestInfo  = 0x3

	scriptReplyReset    = 0x0
	scriptReplyReceived = 0x1
	scriptReplyStarted  = 0x2
	scriptReplyInfo     = 0x3
	scriptReplyFault    = 0xB

	scriptIdleSymbol = 0xAA

	scriptBound = 10 * time.Second
)

func scriptEncode(command, data byte) [2]byte {
	return [2]byte{scriptFrameFirst | command<<2 | (data&0xC0)>>6, scriptFrameSecond | data&0x3F}
}

func scriptDecode(first, second byte) (command, data byte, ok bool) {
	if first&scriptFrameMask != scriptFrameFirst || second&scriptFrameMask != scriptFrameSecond {
		return 0, 0, false
	}
	return (first >> 2) & 0x0F, (first&0x03)<<6 | second&0x3F, true
}

func scriptReset(features byte) []byte {
	frame := scriptEncode(scriptReplyReset, features)
	return frame[:]
}

// scriptedEndpoint is a scripted loopback adapter. Every session answers the
// init and info requests; the version payload is the session index, so a
// recovered generation is distinguishable. A streaming endpoint sends one idle
// symbol every 10 ms after the info answer until the session is stalled, which
// keeps the connection open and silent. With rejectInit set, a session answers
// the init request with a fault; initReply, when set, scripts every init
// answer instead (an empty answer is silence); with closeOnAccept set, every
// accepted session is closed at once.
type scriptedEndpoint struct {
	t          *testing.T
	stream     bool
	address    string
	rejectInit atomic.Bool
	// initReply answers the n-th init request (from one) of the session with
	// the given index.
	initReply              atomic.Pointer[func(session, request int) []byte]
	closeOnAccept          atomic.Bool
	refuseArbitration      atomic.Bool
	beforeArbitrationReply func()
	onAccept               func()
	onClose                func(int)
	busReply               func(*scriptedSession) func(command, data byte) error

	mu       sync.Mutex
	listener net.Listener
	accepts  chan struct{}
	sessions map[*scriptedSession]struct{}
	opened   int
	requests map[int]map[byte]int
	wg       sync.WaitGroup
	// idles counts streamed idle symbols across sessions.
	idles atomic.Int64
}

type scriptedSession struct {
	conn      net.Conn
	index     int
	writeMu   sync.Mutex
	stall     chan struct{}
	stallOnce sync.Once
}

func newScriptedEndpoint(t *testing.T, stream bool) *scriptedEndpoint {
	return newScriptedEndpointWithArbitrationHook(t, stream, nil)
}

func newScriptedEndpointWithArbitrationHook(t *testing.T, stream bool, beforeReply func()) *scriptedEndpoint {
	t.Helper()
	endpoint := &scriptedEndpoint{t: t, stream: stream, beforeArbitrationReply: beforeReply, address: "127.0.0.1:0", sessions: map[*scriptedSession]struct{}{}}
	endpoint.open()
	t.Cleanup(func() {
		endpoint.refuse()
		endpoint.drop()
		endpoint.wg.Wait()
	})
	return endpoint
}

// bound returns the address the endpoint listens on or last listened on.
func (endpoint *scriptedEndpoint) bound() string {
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	return endpoint.address
}

// open (re)binds the endpoint's address and accepts sessions.
func (endpoint *scriptedEndpoint) open() {
	endpoint.t.Helper()
	listener, err := net.Listen("tcp", endpoint.bound())
	if err != nil {
		endpoint.t.Fatalf("listen scripted endpoint: %v", err)
	}
	endpoint.mu.Lock()
	endpoint.listener = listener
	endpoint.address = listener.Addr().String()
	accepts := make(chan struct{})
	endpoint.accepts = accepts
	endpoint.mu.Unlock()
	go func() {
		defer close(accepts)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			endpoint.mu.Lock()
			endpoint.opened++
			session := &scriptedSession{conn: conn, index: endpoint.opened, stall: make(chan struct{})}
			endpoint.sessions[session] = struct{}{}
			endpoint.wg.Add(1)
			if endpoint.onAccept != nil {
				endpoint.onAccept()
			}
			endpoint.mu.Unlock()
			if endpoint.closeOnAccept.Load() {
				_ = conn.Close()
			}
			go endpoint.serve(session)
		}
	}()
}

// refuse closes the listener: later dials are refused, open sessions stay.
func (endpoint *scriptedEndpoint) refuse() {
	endpoint.mu.Lock()
	listener, accepts := endpoint.listener, endpoint.accepts
	endpoint.listener = nil
	endpoint.mu.Unlock()
	if listener != nil {
		_ = listener.Close()
		<-accepts
	}
}

// stall silences every open session without closing it, once the line was
// demonstrably active.
func (endpoint *scriptedEndpoint) stall() {
	endpoint.t.Helper()
	deadline := time.Now().Add(scriptBound)
	for start := endpoint.idles.Load(); endpoint.idles.Load() < start+5; {
		if time.Now().After(deadline) {
			endpoint.t.Fatal("scripted endpoint streamed nothing before the stall")
		}
		time.Sleep(time.Millisecond)
	}
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	for session := range endpoint.sessions {
		session.stallOnce.Do(func() { close(session.stall) })
	}
}

// drop closes every open session.
func (endpoint *scriptedEndpoint) drop() {
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	for session := range endpoint.sessions {
		_ = session.conn.Close()
	}
}

func (endpoint *scriptedEndpoint) sessionCount() int {
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	return endpoint.opened
}

func (endpoint *scriptedEndpoint) requestCount(session int, command byte) int {
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	return endpoint.requests[session][command]
}

func (session *scriptedSession) write(frames ...[2]byte) error {
	session.writeMu.Lock()
	defer session.writeMu.Unlock()
	for _, frame := range frames {
		if _, err := session.conn.Write(frame[:]); err != nil {
			return err
		}
	}
	return nil
}

func (session *scriptedSession) writeRaw(data []byte) error {
	session.writeMu.Lock()
	defer session.writeMu.Unlock()
	_, err := session.conn.Write(data)
	return err
}

func (endpoint *scriptedEndpoint) serve(session *scriptedSession) {
	defer endpoint.wg.Done()
	defer func() {
		_ = session.conn.Close()
		endpoint.mu.Lock()
		delete(endpoint.sessions, session)
		if endpoint.onClose != nil {
			endpoint.onClose(session.index)
		}
		endpoint.mu.Unlock()
	}()
	endpoint.mu.Lock()
	makeBusReply := endpoint.busReply
	endpoint.mu.Unlock()
	var busReply func(command, data byte) error
	if makeBusReply != nil {
		busReply = makeBusReply(session)
	}
	ready := make(chan struct{})
	var readyOnce sync.Once
	// ended releases the streamer of a session that closed before the info
	// answer.
	ended := make(chan struct{})
	defer close(ended)
	if endpoint.stream {
		endpoint.wg.Add(1)
		go func() {
			defer endpoint.wg.Done()
			select {
			case <-ready:
			case <-session.stall:
				return
			case <-ended:
				return
			}
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-session.stall:
					return
				case <-ticker.C:
					if session.write(scriptEncode(scriptReplyReceived, scriptIdleSymbol)) != nil {
						return
					}
					endpoint.idles.Add(1)
				}
			}
		}()
	}
	pair := make([]byte, 2)
	inits := 0
	for {
		if _, err := io.ReadFull(session.conn, pair[:1]); err != nil {
			return
		}
		if pair[0]&0x80 == 0 {
			continue
		}
		if _, err := io.ReadFull(session.conn, pair[1:]); err != nil {
			return
		}
		command, data, ok := scriptDecode(pair[0], pair[1])
		if !ok {
			continue
		}
		endpoint.mu.Lock()
		if endpoint.requests == nil {
			endpoint.requests = make(map[int]map[byte]int)
		}
		if endpoint.requests[session.index] == nil {
			endpoint.requests[session.index] = make(map[byte]int)
		}
		endpoint.requests[session.index][command]++
		endpoint.mu.Unlock()
		if busReply != nil && (command == scriptRequestStart || command == scriptRequestSend) {
			if err := busReply(command, data); err != nil {
				return
			}
			continue
		}
		switch command {
		case scriptRequestInit:
			inits++
			reply := scriptReset(0x01)
			if endpoint.rejectInit.Load() {
				rejected := scriptEncode(scriptReplyFault, 0x01)
				reply = rejected[:]
			}
			if script := endpoint.initReply.Load(); script != nil {
				reply = (*script)(session.index, inits)
			}
			if len(reply) > 0 && session.writeRaw(reply) != nil {
				return
			}
		case scriptRequestStart:
			if endpoint.beforeArbitrationReply != nil {
				endpoint.beforeArbitrationReply()
			}
			if endpoint.refuseArbitration.Load() {
				if session.write(scriptEncode(scriptReplyFault, 0x01)) != nil {
					return
				}
			}
		case scriptRequestInfo:
			if session.write(scriptEncode(scriptReplyInfo, 0x01), scriptEncode(scriptReplyInfo, byte(session.index))) != nil {
				return
			}
			readyOnce.Do(func() { close(ready) })
		}
	}
}
