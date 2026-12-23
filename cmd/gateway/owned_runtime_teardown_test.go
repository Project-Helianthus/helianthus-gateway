//go:build owned_teardown_fixture && !release

package main

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
)

func startOwnedTeardownProcess(t *testing.T, endpoint *scriptedEndpoint, task func(context.Context), decorate func(net.Conn) net.Conn) *rctlProcess {
	t.Helper()
	return newRCtlEnv(t).start(rctlProcessOptions{
		config: func(cfg *ebusgateway.Config) {
			cfg.TransportConfig.Protocol = ebusgateway.TransportENH
			cfg.TransportConfig.Address = endpoint.bound()
			cfg.TransportConfig.Dial = nil
			cfg.StartupSource.Source = &cfg.ScanSource
			cfg.ScanOnStart = task != nil
			cfg.StartupProbeTargets = []byte{0x08}
			cfg.SemanticRequestTimeout = 2 * rctlBound
		},
		run: func(ctx context.Context, cfg ebusgateway.Config) error {
			previous := activeHeatingFactory
			activeHeatingFactory = newOwningHeatingFactory().NewOwnedTeardownFixture(t, decorate, task)
			defer func() { activeHeatingFactory = previous }()
			return runGatewayLifecycle(ctx, cfg)
		},
	})
}

// A restart closes the predecessor's connection while its canceled scan drains.
// A successor can open after the scan joins. An exhausted drain budget instead
// quarantines the predecessor and withholds replacement.
func TestRuntimeControlDrainingTasksBlockReplacement(t *testing.T) {
	for _, tc := range []struct {
		name             string
		holdUntilTimeout bool
	}{
		{name: "joins_before_replacement"},
		{name: "timeout_quarantines", holdUntilTimeout: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoint := newScriptedEndpoint(t, true)
			entered, canceled, release, returning := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			var first atomic.Bool
			beforeJoin := make(chan struct{})
			endpoint.mu.Lock()
			endpoint.busReply = ownedTeardownScanReply
			endpoint.onAccept = func() {
				if endpoint.opened == 2 && !ownedTeardownSignaled(returning) {
					close(beforeJoin)
				}
			}
			endpoint.mu.Unlock()
			process := startOwnedTeardownProcess(t, endpoint, func(ctx context.Context) {
				if !first.CompareAndSwap(false, true) {
					return
				}
				defer close(returning)
				close(entered)
				<-ctx.Done()
				close(canceled)
				<-release
			}, nil)
			process.waitObserved(drivermanager.ObservedRunning)
			waitOwnedTeardownSignal(t, entered, "generation-owned scan entered")
			process.decide(runtimecontrol.MethodRestart)
			waitOwnedTeardownSignal(t, canceled, "predecessor scan canceled")
			assertOwnedPeerClosed(t, process, endpoint)
			if tc.holdUntilTimeout {
				requireOwnedCloseUnconfirmed(t, process)
			} else if status := process.status(); status.ObservedState != drivermanager.ObservedStopping {
				t.Fatalf("restart while predecessor scan is held: %+v; want STOPPING", status)
			}
			if count := endpoint.sessionCount(); count != 1 || ownedTeardownSignaled(returning) {
				t.Fatalf("while scan is held: connections=%d, scan returning=%v; want one connection and scan still held", count, ownedTeardownSignaled(returning))
			}
			unblock()
			waitOwnedTeardownSignal(t, returning, "predecessor scan returning")
			if tc.holdUntilTimeout {
				if status := process.status(); status.ObservedState != drivermanager.ObservedFailed || !status.SafetyQuarantined {
					t.Fatalf("after unconfirmed restart and release: %+v; want FAILED with quarantine", status)
				}
				if count := endpoint.sessionCount(); count != 1 {
					t.Fatalf("after unconfirmed restart and release: %d connections; want only the predecessor", count)
				}
				return
			}
			process.env.waitFor("successor TCP connection", func() bool { return endpoint.sessionCount() == 2 })
			process.waitObserved(drivermanager.ObservedRunning)
			if ownedTeardownSignaled(beforeJoin) {
				t.Fatal("successor opened before the predecessor scan returned")
			}
		})
	}
}

// ownedTeardownScanReply answers the single directed 07 04 at address 08
// with a synthetic identity. A successful discovery starts the background task
// while the configured ENH connection and normal scan path are still in use.
func ownedTeardownScanReply(session *scriptedSession) func(byte, byte) error {
	// The adapter emits the source 31 during arbitration. At SEND it only
	// receives the target, command, zero length and request CRC.
	want := [...]byte{0x08, 0x07, 0x04, 0x00, 0xd1}
	// ACK, response length, manufacturer, device ID, SW, HW and response CRC.
	identity := [...]byte{0x00, 0x0a, 0x01, 'T', 'E', 'S', 'T', '0', 0x00, 0x01, 0x00, 0x01, 0x77}
	var request [len(want)]byte
	var received int
	return func(command, data byte) error {
		if command == scriptRequestStart {
			// The synthetic adapter emits no idle symbols during an exchange.
			session.stallOnce.Do(func() { close(session.stall) })
			received = 0
			return session.write(scriptEncode(scriptReplyStarted, data))
		}
		echo := scriptEncode(scriptReplyReceived, data)
		if received >= len(request) {
			return session.write(echo)
		}
		request[received] = data
		received++
		if received != len(request) || request != want {
			return session.write(echo)
		}
		reply := make([][2]byte, 1, 1+len(identity))
		reply[0] = echo
		for _, symbol := range identity {
			reply = append(reply, scriptEncode(scriptReplyReceived, symbol))
		}
		return session.write(reply...)
	}
}

// heldNativeWriteConn passes the real START bytes to the peer before holding
// the call open. Deadline expiry and Close still reach the actual connection.
// INIT and unrelated writes retain their usual behavior.
type heldNativeWriteConn struct {
	net.Conn
	armed        *atomic.Bool
	progressed   chan struct{}
	release      <-chan struct{}
	returning    chan struct{}
	closeStarted chan struct{}
	closeRelease <-chan struct{}
	closed       chan error
	expired      chan error
}

func (conn *heldNativeWriteConn) Write(payload []byte) (int, error) {
	n, err := conn.Conn.Write(payload)
	if err == nil && n == 2 && len(payload) == 2 {
		command, _, ok := scriptDecode(payload[0], payload[1])
		if ok && command == scriptRequestStart && conn.armed.CompareAndSwap(true, false) {
			defer close(conn.returning)
			close(conn.progressed)
			<-conn.release
		}
	}
	return n, err
}

func (conn *heldNativeWriteConn) Close() error {
	if ownedTeardownSignaled(conn.progressed) {
		select {
		case conn.closeStarted <- struct{}{}:
		default:
		}
		<-conn.closeRelease
	}
	err := conn.Conn.Close()
	select {
	case conn.closed <- err:
	default:
	}
	return err
}

func (conn *heldNativeWriteConn) SetWriteDeadline(deadline time.Time) error {
	err := conn.Conn.SetWriteDeadline(deadline)
	if deadline.Equal(time.Unix(1, 0)) {
		select {
		case conn.expired <- err:
		default:
		}
	}
	return err
}

func TestRuntimeControlHeldWriteReleasesLeaseButWithholdsCloseProof(t *testing.T) {
	endpoint := newScriptedEndpoint(t, false)
	progressed, release, returning := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	closeStarted, closeRelease := make(chan struct{}, 1), make(chan struct{})
	allowClose := sync.OnceFunc(func() { close(closeRelease) })
	defer allowClose()
	closed, expired := make(chan error, 1), make(chan error, 1)
	var armed, first atomic.Bool
	// Hold the first START of the generation. The endpoint answers none, so a
	// START that is let through times out, and the reconnect that follows
	// reports the connection lost while this test still needs it running.
	armed.Store(true)
	process := startOwnedTeardownProcess(t, endpoint, nil, func(conn net.Conn) net.Conn {
		if !first.CompareAndSwap(false, true) {
			return conn
		}
		return &heldNativeWriteConn{
			Conn: conn, armed: &armed, progressed: progressed, release: release, returning: returning,
			closeStarted: closeStarted, closeRelease: closeRelease, closed: closed, expired: expired,
		}
	})
	process.waitObserved(drivermanager.ObservedRunning)
	reader := ownedExplorerReads()
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	readDone := make(chan error, 1)
	go func() {
		_, err := reader.Identification(ctx, 0, 0x08, 0x24)
		readDone <- err
	}()
	waitOwnedTeardownSignal(t, progressed, "native START Write made wire progress")
	process.env.waitFor("peer received the START", func() bool { return endpoint.requestCount(1, scriptRequestStart) > 0 })
	select {
	case err := <-readDone:
		t.Fatalf("admitted read returned before STOP while Write was held: %v", err)
	case <-time.After(100 * time.Millisecond):
		// The read has had time to queue behind the held START.
	}

	process.decide(runtimecontrol.MethodStop)
	if err := waitOwnedTeardownResult(t, readDone, "admitted reader released"); !errors.Is(err, portal.ErrExplorerSourceUnavailable) || ctx.Err() != nil {
		t.Fatalf("admitted reader returned %v with caller context %v; want source admission withdrawn while Write stays held", err, ctx.Err())
	}
	// Keep the socket open until the deadline reaches it so an already-closed
	// descriptor cannot stand in for successful expiry.
	waitOwnedTeardownSignal(t, closeStarted, "connection Close started")
	if err := waitOwnedTeardownResult(t, expired, "expired deadline on raw socket"); err != nil {
		t.Fatalf("raw socket deadline returned %v", err)
	}
	allowClose()
	if err := waitOwnedTeardownResult(t, closed, "raw socket Close"); err != nil {
		t.Fatalf("raw socket Close returned %v", err)
	}
	assertOwnedPeerClosed(t, process, endpoint)
	requireOwnedCloseUnconfirmed(t, process)
	if count := endpoint.sessionCount(); count != 1 || ownedTeardownSignaled(returning) {
		t.Fatalf("while Write is held: connections=%d, Write returning=%v; want one connection and Write still held", count, ownedTeardownSignaled(returning))
	}
	unblock()
	waitOwnedTeardownSignal(t, returning, "held Write returning")
}

func assertOwnedPeerClosed(t *testing.T, process *rctlProcess, endpoint *scriptedEndpoint) {
	t.Helper()
	process.env.waitFor("peer closed the predecessor connection", func() bool {
		endpoint.mu.Lock()
		defer endpoint.mu.Unlock()
		return endpoint.opened == 1 && len(endpoint.sessions) == 0
	})
}

func requireOwnedCloseUnconfirmed(t *testing.T, process *rctlProcess) {
	t.Helper()
	status := process.waitObserved(drivermanager.ObservedFailed)
	if status.Reason != drivermanager.ReasonCloseUnconfirmed || !status.SafetyQuarantined {
		t.Fatalf("held work settled as %s/%s with quarantine=%v; want FAILED/CLOSE_UNCONFIRMED with quarantine", status.ObservedState, status.Reason, status.SafetyQuarantined)
	}
}

func ownedTeardownSignaled(signal <-chan struct{}) bool {
	select {
	case <-signal:
		return true
	default:
		return false
	}
}

func waitOwnedTeardownSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(rctlBound):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitOwnedTeardownResult(t *testing.T, result <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(rctlBound):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}
