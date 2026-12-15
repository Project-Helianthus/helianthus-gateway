package main

// Issue #1367: the adapter-direct stall and ENH connection loss both
// withdraw the current instance and enter the host's recovery schedule.
// The process fixtures use loopback adapters and the production policy.

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
)

// issue1367Endpoint is a scripted ENH endpoint. Every session answers INIT
// and INFO (the version payload is the session index, so a recovered
// generation is distinguishable); a streaming endpoint (adapter-direct)
// sends one SYN every 10 ms after INFO. With rejectInit set, a session
// answers INIT with an eBUS error; initReply, when
// set, scripts every INIT answer instead; with closeOnAccept set, every
// accepted session is closed at once. The gateway treats all of these as a
// retryable handshake failure of the adapter, never as a rejected
// configuration.
type issue1367Endpoint struct {
	t          *testing.T
	stream     bool
	address    string
	rejectInit atomic.Bool
	// initReply answers the n-th INIT request (from one) of the session with
	// the given index; an empty answer is silence.
	initReply     atomic.Pointer[func(session, request int) []byte]
	closeOnAccept atomic.Bool

	mu       sync.Mutex
	listener net.Listener
	accepts  chan struct{}
	sessions map[*issue1367Session]struct{}
	opened   int
	wg       sync.WaitGroup
}

type issue1367Session struct {
	conn    net.Conn
	index   int
	writeMu sync.Mutex
}

func newIssue1367Endpoint(t *testing.T, stream bool) *issue1367Endpoint {
	t.Helper()
	endpoint := &issue1367Endpoint{t: t, stream: stream, address: "127.0.0.1:0", sessions: map[*issue1367Session]struct{}{}}
	endpoint.open()
	t.Cleanup(func() {
		endpoint.refuse()
		endpoint.drop()
		endpoint.wg.Wait()
	})
	return endpoint
}

// open (re)binds the endpoint's address and accepts sessions.
func (endpoint *issue1367Endpoint) open() {
	endpoint.t.Helper()
	listener, err := net.Listen("tcp", endpoint.address)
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
			session := &issue1367Session{conn: conn, index: endpoint.opened}
			endpoint.sessions[session] = struct{}{}
			endpoint.wg.Add(1)
			endpoint.mu.Unlock()
			if endpoint.closeOnAccept.Load() {
				_ = conn.Close()
			}
			go endpoint.serve(session)
		}
	}()
}

// refuse closes the listener: later dials are refused, open sessions stay.
func (endpoint *issue1367Endpoint) refuse() {
	endpoint.mu.Lock()
	listener, accepts := endpoint.listener, endpoint.accepts
	endpoint.listener = nil
	endpoint.mu.Unlock()
	if listener != nil {
		_ = listener.Close()
		<-accepts
	}
}

// drop closes every open session (a proxy that went away).
func (endpoint *issue1367Endpoint) drop() {
	endpoint.mu.Lock()
	defer endpoint.mu.Unlock()
	for session := range endpoint.sessions {
		_ = session.conn.Close()
	}
}

func (session *issue1367Session) write(frames ...[2]byte) error {
	session.writeMu.Lock()
	defer session.writeMu.Unlock()
	for _, frame := range frames {
		if _, err := session.conn.Write(frame[:]); err != nil {
			return err
		}
	}
	return nil
}

func (session *issue1367Session) writeRaw(data []byte) error {
	session.writeMu.Lock()
	defer session.writeMu.Unlock()
	_, err := session.conn.Write(data)
	return err
}

func (endpoint *issue1367Endpoint) serve(session *issue1367Session) {
	defer endpoint.wg.Done()
	defer func() {
		_ = session.conn.Close()
		endpoint.mu.Lock()
		delete(endpoint.sessions, session)
		endpoint.mu.Unlock()
	}()
	ready := make(chan struct{})
	var readyOnce sync.Once
	// ended releases the streamer of a session that closed before INFO (an
	// INIT the endpoint rejected, for example).
	ended := make(chan struct{})
	defer close(ended)
	if endpoint.stream {
		endpoint.wg.Add(1)
		go func() {
			defer endpoint.wg.Done()
			select {
			case <-ready:
			case <-ended:
				return
			}
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for range ticker.C {
				if session.write(transport.EncodeENH(transport.ENHResReceived, 0xAA)) != nil {
					return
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
			continue // unencoded data byte
		}
		if _, err := io.ReadFull(session.conn, pair[1:]); err != nil {
			return
		}
		frame, err := transport.DecodeENH(pair[0], pair[1])
		if err != nil {
			continue
		}
		switch frame.Command {
		case transport.ENHReqInit:
			inits++
			resetted := transport.EncodeENH(transport.ENHResResetted, 0x01)
			reply := resetted[:]
			if endpoint.rejectInit.Load() {
				rejected := transport.EncodeENH(transport.ENHResErrorEBUS, 0x01)
				reply = rejected[:]
			}
			if script := endpoint.initReply.Load(); script != nil {
				reply = (*script)(session.index, inits)
			}
			if len(reply) > 0 && session.writeRaw(reply) != nil {
				return
			}
		case transport.ENHReqInfo:
			if session.write(transport.EncodeENH(transport.ENHResInfo, 0x01), transport.EncodeENH(transport.ENHResInfo, byte(session.index))) != nil {
				return
			}
			readyOnce.Do(func() { close(ready) })
		}
	}
}

// issue1367Logs captures the process log for ordered line assertions.
type issue1367Logs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func captureIssue1367Logs(t *testing.T) *issue1367Logs {
	t.Helper()
	logs := &issue1367Logs{}
	previous := log.Writer()
	log.SetOutput(logs)
	t.Cleanup(func() { log.SetOutput(previous) })
	return logs
}

func (logs *issue1367Logs) Write(p []byte) (int, error) {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	return logs.buf.Write(p)
}

func (logs *issue1367Logs) text() string {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	return logs.buf.String()
}

func issue1367RecoveryLines(text string) string {
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if strings.Contains(line, "ebus.primary:") || strings.Contains(line, "triggering reconnect") || strings.Contains(line, "lifecycle owner") {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}

// requireIssue1367List asserts helianthus_runtime_list over the ordinary MCP
// endpoint shows ebus.primary in the given state.
func requireIssue1367List(t *testing.T, process *rctlProcess, state drivermanager.ObservedState, reason drivermanager.ReasonCode) {
	t.Helper()
	for _, driver := range process.mcpList().Drivers {
		if driver.DriverID != primaryEBusDriverID {
			continue
		}
		if driver.ObservedState != string(state) || driver.Reason != string(reason) {
			t.Fatalf("helianthus_runtime_list ebus.primary = %s/%s; want %s/%s", driver.ObservedState, driver.Reason, state, reason)
		}
		return
	}
	t.Fatal("helianthus_runtime_list has no ebus.primary entry")
}

func TestIssue1367AdapterDirectStallPastAM27RecoversThroughLoggedBackoff(t *testing.T) {
	p := recoverAfterLoss(t, processClasses[0], true, 1)
	requireOneRecoveryDelegation(t, p)
	requireRecoveredAdapterInfo(t, p)
}

func requireOneRecoveryDelegation(t *testing.T, p *ebusregProcess) {
	t.Helper()
	trigger := regexp.QuoteMeta("triggering reconnect\n")
	delegation := regexp.QuoteMeta("adaptermux: connection recovery delegated to lifecycle owner")
	p.logs.requireOrdered(t, 0, trigger, p.loss(processClasses[0].loss, 1))
	p.logs.waitMatch(t, 0, delegation)
	if got := p.logs.count(trigger); got != 1 {
		t.Fatalf("stall recovery triggered %d times, want 1", got)
	}
	if got := p.logs.count(delegation); got != 1 {
		t.Fatalf("transport delegated recovery %d times, want 1", got)
	}
}

func requireRecoveredAdapterInfo(t *testing.T, p *ebusregProcess) {
	t.Helper()
	waitOwnedBusRead(t, "adapter information request on the recovered session", func() bool {
		return p.endpoint.requestCount(p.endpoint.sessionCount(), scriptRequestInfo) != 0
	})
}

func TestIssue1367ProxyClassTransportLossRecoversThroughSameLifecycleOwner(t *testing.T) {
	p := recoverAfterLoss(t, processClasses[1], false, 1)
	requireRecoveredAdapterInfo(t, p)
}

func TestIssue1367RecoveryFailureCategoriesAreClosed(t *testing.T) {
	refused, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := refused.Addr().String()
	_ = refused.Close()
	_, dialErr := net.Dial("tcp", address)
	if dialErr == nil {
		t.Fatal("dial to a closed loopback port succeeded")
	}
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"dial refused":        {fmt.Errorf("adaptermux: initial connect: dial tcp/%s: %w", address, dialErr), "dial_refused"},
		"listen":              {&net.OpError{Op: "listen", Net: "tcp", Err: errors.New("in use")}, "proxy_listen_failed"},
		"dial timeout":        {&net.OpError{Op: "dial", Net: "tcp", Err: issue1367Timeout{}}, "dial_timeout"},
		"dial other":          {&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("other")}, "dial_failed"},
		"handshake timeout":   {fmt.Errorf("adaptermux: INIT handshake failed: %w", ebuserrors.ErrTimeout), "handshake_timeout"},
		"invalid payload":     {fmt.Errorf("x: %w", ebuserrors.ErrInvalidPayload), "invalid_payload"},
		"transport closed":    {fmt.Errorf("enh transport read closed: %w", ebuserrors.ErrTransportClosed), "transport_closed"},
		"config rejected":     {rejectEBusConfig(fmt.Errorf("x: %w", ebuserrors.ErrInvalidPayload)), "config_rejected"},
		"quarantined":         {transport.ErrDriverSafetyQuarantined, "close_unconfirmed"},
		"drain timeout":       {transport.ErrDriverStopTimeout, "drain_timeout"},
		"runtime unavailable": {transport.ErrDriverUnavailable, "runtime_unavailable"},
		"other":               {errors.New("boom at adapter.invalid:9999"), "start_failed"},
	} {
		if got := ebusRecoveryFailureCategory(tc.err); got != tc.want {
			t.Fatalf("%s: category = %q; want %q", name, got, tc.want)
		}
		if got := ebusRecoveryFailureCategory(tc.err); strings.ContainsAny(got, ".:/ ") {
			t.Fatalf("%s: category %q is not closed vocabulary", name, got)
		}
	}
	if got := ebusConnectionLossReason(&ebusConnectionLoss{reason: ebusLossProxyListener}); got != ebusLossProxyListener {
		t.Fatalf("listener loss reason = %q", got)
	}
	if !errors.Is(&ebusConnectionLoss{reason: ebusLossProxyListener}, ebuserrors.ErrAdapterReset) {
		t.Fatal("connection loss no longer classifies as an adapter reset")
	}
}

type issue1367Timeout struct{}

func (issue1367Timeout) Error() string   { return "i/o timeout" }
func (issue1367Timeout) Timeout() bool   { return true }
func (issue1367Timeout) Temporary() bool { return true }
