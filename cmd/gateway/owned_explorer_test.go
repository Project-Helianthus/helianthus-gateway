package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

func TestOwnedExplorerReadsFollowWithdrawalAndReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	const register = 0x29
	wire := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()}}
	wire.site.b509[register] = []byte{0x12, 0x34}
	served := make(chan struct{})
	go func() {
		defer close(served)
		for {
			conn, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			wire.serveAdapter(&scriptedSession{conn: conn})
		}
	}()

	factory := newOwningHeatingFactory()
	previous := activeHeatingFactory
	activeHeatingFactory = factory
	t.Cleanup(func() { activeHeatingFactory = previous })
	cfg := gatewaycore.DefaultConfig()
	cfg.TransportConfig.Protocol = gatewaycore.TransportENH
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = listener.Addr().String()
	cfg.ScanOnStart = false
	cfg.BroadcastListen = false
	cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	step := connectedSteppedFactory{Factory: factory, ready: make(chan connectedRefresh, 2), now: time.Now}
	lines := newRecoveryLines(&driverInstanceView{id: "fixture.primary"}, heatingRef, t.Logf)
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{heatingHostInstance(cfg, true)},
		recoveryLogFactory{Factory: step, lines: lines, lent: func(string) bool { return false }, bind: factory.AwaitAdmission})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
		_ = listener.Close()
		<-served
	})
	if err := host.Start(lines.context(ctx)); err != nil {
		t.Fatal(err)
	}

	// Keep the handler across all transitions. Its operations must resolve the
	// current instance even when the caller presents the earlier source.
	source := byte(0x31)
	handler := portal.NewHandler(portal.Options{
		ExplorerReads:          ownedExplorerReads(),
		ExplorerSourceProvider: func() (byte, bool) { return source, true },
	})
	read := func(wantStatus int, wantHex string, wantStarts int64) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/explorer/read/b509?target=08&addr=0029", nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != wantStatus {
			t.Fatalf("read from %02x: status %d, want %d, body %s", source, rec.Code, wantStatus, rec.Body.String())
		}
		if wantHex != "" {
			var result struct {
				Raw string `json:"raw_hex"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || result.Raw != wantHex {
				t.Fatalf("read from %02x: payload %q, want %q (%v)", source, result.Raw, wantHex, err)
			}
		}
		if got := wire.arbitrations.Load(); got != wantStarts {
			t.Fatalf("read from %02x: %d arbitrations, want %d", source, got, wantStarts)
		}
	}
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	if err := factory.Admit(heatingInstanceKey, source, 0x36); err != nil {
		t.Fatal(err)
	}
	read(http.StatusOK, "0d00291234", 1)
	if err := factory.Withdraw(heatingInstanceKey); err != nil {
		t.Fatal(err)
	}
	read(http.StatusServiceUnavailable, "", 1)

	running, err := host.site.Snapshot(heatingRef)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, ctx, host.site, heatingRef, life.MethodStop, running.DesiredRevision)
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedStopped)
	read(http.StatusServiceUnavailable, "", 1)
	wire.site.mu.Lock()
	wire.site.b509[register] = []byte{0x56, 0x78}
	wire.site.mu.Unlock()

	stopped, err := host.site.Snapshot(heatingRef)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, ctx, host.site, heatingRef, life.MethodStart, stopped.DesiredRevision)
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	if err := factory.Admit(heatingInstanceKey, 0x71, 0x76); err != nil {
		t.Fatal(err)
	}
	read(http.StatusServiceUnavailable, "", 1)
	source = 0x71
	read(http.StatusOK, "0d00295678", 2)
}
