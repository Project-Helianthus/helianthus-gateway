package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mdns"
)

func TestRun_AddressTableInserterWiresThroughPassiveReconstructor(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close test listener: %v", err)
		}
	}()
	originalHTTP := startHTTPServerFn
	t.Cleanup(func() { startHTTPServerFn = originalHTTP })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	startHTTPServerFn = func(_ context.Context, _ ebusgateway.Config, gateway *ebusgateway.Gateway, _ *graphql.Builder, _ *graphql.BroadcastHub, _ graphql.SemanticProvider, _ mcp.ScheduleWriter, _ mcp.ConfigWriter, store *ebusgateway.BusObservabilityStore, _ *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
		if gateway != nil || store == nil || !store.HasOwnedBusSource() {
			t.Fatal("HTTP did not receive the instance-owned passive view")
		}
		if err := listener.SetDeadline(time.Now().Add(scriptBound)); err != nil {
			t.Fatal(err)
		}
		accept := func() *net.TCPConn {
			t.Helper()
			conn, err := listener.AcceptTCP()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		accept()
		passive := accept()
		waitOwnedBusRead(t, "native admission and passive connection", func() bool {
			source, admitted := gatewayComposedSurfaceState.Load().adapterStatus.admittedSource()
			return admitted && source == 0xF0 && store.Snapshot().Summary.Status.Capability.TapConnected
		})
		reg, err := heatingFactory().Registry(heatingInstanceKey)
		if err != nil {
			t.Fatal(err)
		}
		if _, exists := reg.Lookup(0xF6); exists {
			t.Fatal("passive device was registered before the observation")
		}
		request := protocol.Frame{
			Source: 0xF1, Target: 0xF6, Primary: 0xB5, Secondary: 0x24, Data: []byte{0x01},
		}
		symbols := append([]byte{protocol.SymbolSyn}, escapeOwnedFixtureBytes(gatewayWireupFrameBytes(request))...)
		symbols = append(symbols, protocol.SymbolAck)
		symbols = append(symbols, escapeOwnedFixtureBytes(gatewayWireupResponseSegmentBytes([]byte{0x11, 0x55}))...)
		symbols = append(symbols, protocol.SymbolAck, protocol.SymbolSyn)
		if _, err := passive.Write(symbols); err != nil {
			t.Fatal(err)
		}
		assertPassiveObservedDeviceEntry(t, reg, 0xF6)
		cancel()
		return nil, nil, nil
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportTCPPlain
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = listener.Addr().String()
	cfg.HTTPAddr = ""
	cfg.PortalConfigRoot = t.TempDir()
	cfg.BroadcastListen = true
	cfg.ScanOnStart = false
	cfg.ScanSource = 0xF0
	cfg.StartupSource.Source = &cfg.ScanSource
	cfg.ScanSourceAuto = false
	withRuntimeControlTestState(t, &cfg)
	if err := run(ctx, cfg); err != nil {
		t.Fatalf("run() error = %v", err)
	}
}

func gatewayWireupResponseSegmentBytes(data []byte) []byte {
	raw := make([]byte, 0, 2+len(data))
	raw = append(raw, byte(len(data)))
	raw = append(raw, data...)
	raw = append(raw, protocol.CRC(raw))
	return raw
}

func assertPassiveObservedDeviceEntry(t *testing.T, reg *registry.DeviceRegistry, address byte) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if entry, ok := reg.Lookup(address); ok && entry != nil && entry.PrimaryDisplayAddress() == address {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("AddressTableInserter did not insert passive-observed device 0x%02X into runtime registry", address)
		}
		time.Sleep(time.Millisecond)
	}
}

// gatewayWireupFrameBytes returns the wire bytes for an M2T request
// (SRC..CRC) WITHOUT a trailing SymbolSyn — matches real eBUS wire
// shape (Spec_Prot_7 §3, P7). Caller appends ACK + response segment
// + ACK + SYN for a full transaction, mirroring real wire.
func gatewayWireupFrameBytes(frame protocol.Frame) []byte {
	raw := make([]byte, 0, 6+len(frame.Data))
	raw = append(raw, frame.Source, frame.Target, frame.Primary, frame.Secondary, byte(len(frame.Data)))
	raw = append(raw, frame.Data...)
	raw = append(raw, protocol.CRC(raw))
	return raw
}
