package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/modbusadapter"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mdns"
	modbus "github.com/Project-Helianthus/helianthus-modbus"
)

type modbusRunLifecycleEndpoint struct {
	closeCalls int
	closeErr   error
}

func (*modbusRunLifecycleEndpoint) OpenConnection(net.Conn) (modbus.TCPConnectionHandle, error) {
	return modbus.TCPConnectionHandle{}, nil
}

func (*modbusRunLifecycleEndpoint) EnqueueRead(modbus.TCPReadPlan) (modbus.TCPRequestHandle, error) {
	return modbus.TCPRequestHandle{}, nil
}

func (*modbusRunLifecycleEndpoint) Dispatch() (modbus.TCPDispatch, bool) {
	return modbus.TCPDispatch{}, false
}

func (*modbusRunLifecycleEndpoint) Write(context.Context, modbus.TCPDispatch) (modbus.OwnerTransition, error) {
	return modbus.OwnerTransition{}, nil
}

func (*modbusRunLifecycleEndpoint) Read(context.Context, modbus.TCPConnectionHandle) (modbus.TCPReadBatch, error) {
	return modbus.TCPReadBatch{}, nil
}

func (*modbusRunLifecycleEndpoint) Cancel(modbus.TCPRequestHandle) error { return nil }

func (*modbusRunLifecycleEndpoint) Snapshot() modbus.TCPEndpointSnapshot {
	return modbus.TCPEndpointSnapshot{}
}

func (endpoint *modbusRunLifecycleEndpoint) Close() error {
	endpoint.closeCalls++
	return endpoint.closeErr
}

func TestRunKeepsEEBusFailureNonfatalAndClosesModbusSidecarOnce(t *testing.T) {
	originalDial := dialModbusEndpointFn
	originalFactory := newModbusEndpointFn
	originalHTTP := startHTTPServerFn
	t.Cleanup(func() {
		dialModbusEndpointFn = originalDial
		newModbusEndpointFn = originalFactory
		startHTTPServerFn = originalHTTP
	})

	client, peer := net.Pipe()
	t.Cleanup(func() { _ = peer.Close() })
	endpoint := &modbusRunLifecycleEndpoint{closeErr: errors.New("modbus shutdown failed")}
	dialModbusEndpointFn = func(context.Context, string, string) (net.Conn, error) {
		return client, nil
	}
	newModbusEndpointFn = func(modbus.TCPEndpointConfig) (modbusadapter.Endpoint, error) {
		return endpoint, nil
	}
	laterErr := errors.New("later gateway startup failed")
	startHTTPServerFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.Builder, *graphql.BroadcastHub, graphql.SemanticProvider, mcp.ScheduleWriter, mcp.ConfigWriter, *ebusgateway.BusObservabilityStore, *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
		return nil, nil, laterErr
	}

	cfg := unresolvedPeerRunConfig(t)
	cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{
		Enabled:     true,
		Endpoint:    "tcp://127.0.0.1:1502",
		DialTimeout: time.Second,
	}

	err := run(context.Background(), cfg)
	if !errors.Is(err, laterErr) || !errors.Is(err, endpoint.closeErr) {
		t.Fatalf("run error = %v; want later gateway and Modbus shutdown causes without fatal eeBUS startup", err)
	}
	if endpoint.closeCalls != 1 {
		t.Fatalf("Modbus endpoint close calls = %d; want 1", endpoint.closeCalls)
	}
}

func TestRunKeepsModbusStartupFailureProtocolLocal(t *testing.T) {
	originalDial := dialModbusEndpointFn
	originalHTTP := startHTTPServerFn
	originalLogWriter := log.Writer()
	originalLogFlags := log.Flags()
	t.Cleanup(func() {
		dialModbusEndpointFn = originalDial
		startHTTPServerFn = originalHTTP
		log.SetOutput(originalLogWriter)
		log.SetFlags(originalLogFlags)
	})

	endpoint := "tcp://127.0.0.1:1502"
	dialErr := errors.New("dial " + endpoint + ": unavailable")
	dialModbusEndpointFn = func(context.Context, string, string) (net.Conn, error) {
		return nil, dialErr
	}
	laterErr := errors.New("later gateway startup failed")
	startHTTPServerFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.Builder, *graphql.BroadcastHub, graphql.SemanticProvider, mcp.ScheduleWriter, mcp.ConfigWriter, *ebusgateway.BusObservabilityStore, *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
		return nil, nil, laterErr
	}
	var logs processLogs
	log.SetOutput(&logs)
	log.SetFlags(0)

	cfg := unresolvedPeerRunConfig(t)
	cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{
		Enabled:     true,
		Endpoint:    endpoint,
		DialTimeout: time.Second,
	}

	err := run(context.Background(), cfg)
	if !errors.Is(err, laterErr) {
		t.Fatalf("run error = %v; want later gateway error after isolated protocol failures", err)
	}
	if errors.Is(err, dialErr) {
		t.Fatalf("run error retained protocol-local startup failure: %v", err)
	}
	if got := logs.text(); !strings.Contains(got, "Modbus TCP unavailable; continuing without Modbus") {
		t.Fatalf("gateway log = %q; want protocol-local unavailability diagnostic", got)
	} else if strings.Contains(got, endpoint) || strings.Contains(got, "127.0.0.1") {
		t.Fatalf("gateway log disclosed Modbus endpoint: %q", got)
	}
}

func TestRunKeepsAdapterDirectConfigFailureDriverLocal(t *testing.T) {
	originalDial := dialModbusEndpointFn
	originalFactory := newModbusEndpointFn
	originalDiscovery := startDiscoveryScanLoopFn
	originalSemantic := startVaillantSemanticPollingFn
	originalHTTP := startHTTPServerFn
	t.Cleanup(func() {
		dialModbusEndpointFn = originalDial
		newModbusEndpointFn = originalFactory
		startDiscoveryScanLoopFn = originalDiscovery
		startVaillantSemanticPollingFn = originalSemantic
		startHTTPServerFn = originalHTTP
	})

	client, peer := net.Pipe()
	t.Cleanup(func() { _ = peer.Close() })
	endpoint := &modbusRunLifecycleEndpoint{}
	dialModbusEndpointFn = func(context.Context, string, string) (net.Conn, error) {
		return client, nil
	}
	newModbusEndpointFn = func(modbus.TCPEndpointConfig) (modbusadapter.Endpoint, error) {
		return endpoint, nil
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{
		Enabled:     true,
		Endpoint:    "tcp://127.0.0.1:1502",
		DialTimeout: time.Second,
	}
	cfg.TransportConfig.Protocol = ebusgateway.TransportAdapterDirect
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = ""
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime-state.json")

	startDiscoveryScanLoopFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.Builder, activeTxnClassifier) startupScanSignals {
		return startupScanSignals{}
	}
	startVaillantSemanticPollingFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.LiveSemanticProvider, *graphql.BroadcastHub, <-chan struct{}) *vaillantSemanticPoller {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	httpStarted := false
	startHTTPServerFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.Builder, *graphql.BroadcastHub, graphql.SemanticProvider, mcp.ScheduleWriter, mcp.ConfigWriter, *ebusgateway.BusObservabilityStore, *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
		httpStarted = true
		cancel()
		return nil, nil, nil
	}

	if err := run(ctx, cfg); err != nil {
		t.Fatalf("run promoted adapter-direct config failure to process failure: %v", err)
	}
	if !httpStarted {
		t.Fatal("HTTP shell did not start after adapter-direct config failure")
	}
}

// unresolvedPeerRunConfig is a run whose peer instance names an interface this
// machine does not have, with the heating connection on a local endpoint that
// closes at once.
func unresolvedPeerRunConfig(t *testing.T) ebusgateway.Config {
	t.Helper()
	usePeerFlags(t, peerOnLoopback(t, peerDir(t), "interfaces=absent0")...)
	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = ""
	endpoint := newScriptedEndpoint(t, false)
	endpoint.closeOnAccept.Store(true)
	cfg.Transport = nil
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.TransportConfig.Dial = nil
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime-state.json")
	withRuntimeControlTestState(t, &cfg)
	original := gatewayRuntimeControlStarted
	t.Cleanup(func() { gatewayRuntimeControlStarted = original })
	// Sidecars start asynchronously; wait for the native outcome of each before
	// the later failure of the test.
	gatewayRuntimeControlStarted = func(control *gatewayRuntimeControl) {
		original(control)
		m06Wait(t, func() bool {
			for _, s := range control.service.List().Drivers {
				if s.DriverID == managedSunSpecID && s.Enabled &&
					s.ObservedState != drivermanager.ObservedRunning && s.ObservedState != drivermanager.ObservedFailed {
					return false
				}
			}
			return true
		})
	}
	return cfg
}
