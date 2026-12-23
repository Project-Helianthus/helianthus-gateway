package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
)

func TestModbusRuntimeTransportStatusDoesNotClaimDisabledOrFailedRuntimeReady(t *testing.T) {
	for _, tc := range []struct {
		name    string
		config  ebusgateway.ModbusTCPConfig
		started bool
		state   ebusgateway.TransportRuntimeState
		reason  string
		outcome ebusgateway.TransportRuntimeOutcome
	}{
		{name: "disabled", state: ebusgateway.TransportRuntimeStateDisabled, reason: ebusgateway.TransportRuntimeReasonNotConfigured, outcome: ebusgateway.TransportRuntimeOutcomeUnavailable},
		{name: "startup failed", config: ebusgateway.ModbusTCPConfig{Enabled: true}, state: ebusgateway.TransportRuntimeStateDegraded, reason: ebusgateway.TransportRuntimeReasonStartupFailed, outcome: ebusgateway.TransportRuntimeOutcomeUnavailable},
		{name: "started", config: ebusgateway.ModbusTCPConfig{Enabled: true}, started: true, state: ebusgateway.TransportRuntimeStateReady, reason: ebusgateway.TransportRuntimeReasonNone, outcome: ebusgateway.TransportRuntimeOutcomeAvailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := modbusRuntimeTransportStatus(tc.config, tc.started)
			if got.State != tc.state || got.Reason != tc.reason || got.Outcome != tc.outcome {
				t.Fatalf("runtime status = %#v; want state=%q reason=%q outcome=%q", got, tc.state, tc.reason, tc.outcome)
			}
		})
	}
}

// retiredTransportMetrics are the labels of both managed transports after
// their retirement was published.
var retiredTransportMetrics = []string{
	`protocol="modbus_tcp",reason="shutdown",state="retired"`,
	`protocol="` + peerMetricLabel + `",reason="shutdown",state="retired"`,
}

func TestGatewayPublishesRetirementBeforeObservabilityClose(t *testing.T) {
	store := ebusgateway.NewBusObservabilityStore(ebusgateway.DefaultConfig())
	store.DeclareTransportRuntime(peerMetricLabel)
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig.Enabled = true
	usePeerFlags(t, "enabled=true")
	store.SetTransportRuntimeStatus(peerTransportStatus(runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedRunning}, 7))
	publishManagedTransportRetirement(store, cfg)
	metrics := store.RenderPrometheus()
	for _, want := range retiredTransportMetrics {
		if !strings.Contains(metrics, want) {
			t.Fatalf("retirement was not observable before close: %q\n%s", want, metrics)
		}
	}

	source, err := os.ReadFile("gateway_consumer_shutdown.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	watchJoin := strings.Index(text, "s.stopTransportWatch()")
	retire := strings.Index(text, "s.publishRetirement()")
	close := strings.Index(text, `s.close("bus observability close", s.busObservability)`)
	if watchJoin < 0 || retire < watchJoin || close < retire {
		t.Fatalf("watch join, retirement and observability close must stay ordered: join=%d retire=%d close=%d", watchJoin, retire, close)
	}
}

func TestGatewayStopsHTTPAdmissionImmediatelyAfterRetirementPublication(t *testing.T) {
	source, err := os.ReadFile("gateway_consumer_shutdown.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	retire := strings.Index(text, "s.publishRetirement()")
	shutdown := strings.Index(text, "s.drainHTTP()")
	if retire < 0 || shutdown < retire {
		t.Fatalf("retirement must precede HTTP admission stop: retire=%d shutdown=%d", retire, shutdown)
	}
	for _, laterCleanup := range []string{
		`s.close("broadcast listener close", surface.listener)`,
		`s.close("deduplicator close", s.deduplicator)`,
		`s.close("reconstructor close", surface.reconstructor)`,
		`s.close("bus observability close", s.busObservability)`,
		`s.close("mdns close", s.advertiser)`,
	} {
		cleanup := strings.Index(text, laterCleanup)
		if cleanup < shutdown {
			t.Fatalf("cleanup %q must follow HTTP drain: cleanup=%d shutdown=%d", laterCleanup, cleanup, shutdown)
		}
	}
}

func TestGatewayControlPlaneContextDefersSharedCancellation(t *testing.T) {
	type contextKey struct{}
	shared, cancelShared := context.WithCancel(context.WithValue(context.Background(), contextKey{}, "retirement"))
	defer cancelShared()
	control, cancelControl := newGatewayControlPlaneContext(shared)
	defer cancelControl()
	cancelShared()
	<-shared.Done()
	if control.Err() != nil || control.Value(contextKey{}) != "retirement" {
		t.Fatalf("control context lost lifecycle ordering or value: err=%v value=%v", control.Err(), control.Value(contextKey{}))
	}
	cancelControl()
	<-control.Done()
}

func TestMetricsListenerPublishesRetirementBeforeSharedContextShutdown(t *testing.T) {
	sharedCtx, cancelShared := context.WithCancel(context.Background())
	defer cancelShared()
	controlCtx, cancelControl := newGatewayControlPlaneContext(sharedCtx)
	defer cancelControl()
	store := ebusgateway.NewBusObservabilityStore(ebusgateway.DefaultConfig())
	store.DeclareTransportRuntime(peerMetricLabel)
	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.ModbusTCPConfig.Enabled = true
	store.SetTransportRuntimeStatus(modbusRuntimeTransportStatus(cfg.ModbusTCPConfig, true))
	store.SetTransportRuntimeStatus(peerTransportStatus(runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedRunning}, 1))
	usePeerFlags(t, "enabled=true")
	mux := http.NewServeMux()
	mux.Handle("/metrics", store.MetricsHandler())
	server, _, err := startHTTPControlPlaneListener(controlCtx, cfg, mux, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	server.RegisterOnShutdown(func() { close(closed) })
	cancelShared()
	<-sharedCtx.Done()
	publishManagedTransportRetirement(store, cfg)
	response, err := http.Get("http://" + server.Addr + "/metrics")
	if err != nil {
		t.Fatalf("final metrics scrape: %v", err)
	}
	body, readErr := io.ReadAll(response.Body)
	closeErr := response.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	for _, want := range retiredTransportMetrics {
		if !strings.Contains(string(body), want) {
			t.Fatalf("final metrics missing %q:\n%s", want, body)
		}
	}
	if err := shutdownHTTPControlPlane(server); err != nil {
		t.Fatal(err)
	}
	<-closed
	if _, err := http.Get("http://" + server.Addr + "/metrics"); err == nil {
		t.Fatal("metrics listener remained open after control-plane cancellation")
	}
}

func TestHTTPControlPlaneShutdownDrainsActiveRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/active", func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		_, _ = w.Write([]byte("retired"))
	})
	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	server, _, err := startHTTPControlPlaneListener(ctx, cfg, mux, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		r, e := http.Get("http://" + server.Addr + "/active")
		if e == nil {
			_, e = io.ReadAll(r.Body)
			c := r.Body.Close()
			if e == nil {
				e = c
			}
		}
		done <- e
	}()
	<-entered
	shutdown := make(chan error, 1)
	go func() { shutdown <- shutdownHTTPControlPlane(server) }()
	select {
	case e := <-shutdown:
		t.Fatalf("shutdown returned before request completion: %v", e)
	default:
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-shutdown; err != nil {
		t.Fatal(err)
	}
	if _, err := http.Get("http://" + server.Addr + "/active"); err == nil {
		t.Fatal("listener stayed open")
	}
}

func TestHTTPControlPlaneShutdownFallsBackToCloseAfterCanceledDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/blocked", func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		_, _ = w.Write([]byte("late"))
	})
	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	server, _, err := startHTTPControlPlaneListener(ctx, cfg, mux, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	clientDone := make(chan struct{})
	go func() {
		response, requestErr := http.Get("http://" + server.Addr + "/blocked")
		if requestErr == nil {
			_, _ = io.ReadAll(response.Body)
			_ = response.Body.Close()
		}
		close(clientDone)
	}()
	<-entered
	drainCtx, cancelDrain := context.WithCancel(context.Background())
	cancelDrain()
	err = shutdownHTTPControlPlaneWithContext(server, drainCtx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown error = %v; want canceled drain evidence", err)
	}
	close(release)
	<-clientDone
	if _, err := http.Get("http://" + server.Addr + "/blocked"); err == nil {
		t.Fatal("Close fallback left listener open")
	}
}

func TestPeerTransportStatusFollowsTheHostInstance(t *testing.T) {
	for _, tc := range []struct {
		enabled bool
		state   drivermanager.ObservedState
		want    ebusgateway.TransportRuntimeState
		reason  string
		outcome ebusgateway.TransportRuntimeOutcome
	}{
		{state: drivermanager.ObservedDisabled, want: ebusgateway.TransportRuntimeStateDisabled, reason: ebusgateway.TransportRuntimeReasonNotConfigured, outcome: ebusgateway.TransportRuntimeOutcomeUnavailable},
		{enabled: true, state: drivermanager.ObservedStarting, want: ebusgateway.TransportRuntimeStateStarting, reason: ebusgateway.TransportRuntimeReasonNone, outcome: ebusgateway.TransportRuntimeOutcomePending},
		{enabled: true, state: drivermanager.ObservedRunning, want: ebusgateway.TransportRuntimeStateReady, reason: ebusgateway.TransportRuntimeReasonNone, outcome: ebusgateway.TransportRuntimeOutcomeAvailable},
		{enabled: true, state: drivermanager.ObservedBackoff, want: ebusgateway.TransportRuntimeStateDegraded, reason: ebusgateway.TransportRuntimeReasonStartupFailed, outcome: ebusgateway.TransportRuntimeOutcomeUnavailable},
		{enabled: true, state: drivermanager.ObservedFailed, want: ebusgateway.TransportRuntimeStateDegraded, reason: ebusgateway.TransportRuntimeReasonStartupFailed, outcome: ebusgateway.TransportRuntimeOutcomeUnavailable},
		{enabled: true, state: drivermanager.ObservedStopped, want: ebusgateway.TransportRuntimeStateRetired, reason: ebusgateway.TransportRuntimeReasonShutdown, outcome: ebusgateway.TransportRuntimeOutcomeUnavailable},
	} {
		got := peerTransportStatus(runtimecontrol.DriverStatus{Enabled: tc.enabled, ObservedState: tc.state}, 3)
		if got.State != tc.want || got.Reason != tc.reason || got.Outcome != tc.outcome || got.Revision != 3 {
			t.Fatalf("status of %s = %+v; want %s/%s/%s", tc.state, got, tc.want, tc.reason, tc.outcome)
		}
	}
}
