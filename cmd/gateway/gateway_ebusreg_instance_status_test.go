package main

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
)

type instanceStatusFixture struct {
	key       string
	condition string
	lent      bool
	ready     bool
	proxyErr  error
}

func (factory *instanceStatusFixture) Condition(key string) string {
	if key != factory.key {
		return ""
	}
	return factory.condition
}

func (factory *instanceStatusFixture) Lent(key string) (bool, error) {
	return key == factory.key && factory.lent, nil
}

func (factory *instanceStatusFixture) ProxyReady(key string) (bool, error) {
	return key == factory.key && factory.ready, factory.proxyErr
}

func TestProxyReadinessForHostInstance(t *testing.T) {
	for _, test := range []struct {
		name, state, want string
		configured, ready bool
		otherInstance     bool
		viewErr           error
	}{
		{name: "disabled", state: "RUNNING", ready: true, want: "DISABLED"},
		{name: "dial failure", configured: true, state: "BACKOFF", want: "DEGRADED"},
		{name: "listener bind failure", configured: true, state: "FAILED", want: "DEGRADED"},
		{name: "bound listener", configured: true, state: "RUNNING", ready: true, want: "READY"},
		{name: "fenced listener", configured: true, state: "RUNNING", want: "DEGRADED"},
		{name: "withdrawn instance", configured: true, state: "STOPPING", ready: true, want: "DEGRADED"},
		{name: "other instance listening", configured: true, state: "RUNNING", ready: true, otherInstance: true, want: "DEGRADED"},
		{name: "failed readiness read", configured: true, state: "RUNNING", ready: true, viewErr: errors.New("instance view unavailable"), want: "DEGRADED"},
	} {
		t.Run(test.name, func(t *testing.T) {
			factory := &instanceStatusFixture{key: "synthetic", ready: test.ready, proxyErr: test.viewErr}
			status := &adapterInstanceStatus{
				key: factory.key, factory: factory, proxyConfigured: test.configured,
				hostState: func() string { return test.state },
			}
			if test.otherInstance {
				status.key = "other"
			}
			readiness := gatewayPortalReadiness(nil, nil, status.proxyReadiness)()
			if got := readiness.ProxyReadiness; got != test.want {
				t.Fatalf("proxy readiness = %q, want %q", got, test.want)
			}
		})
	}
}

func TestHostInstanceAdmissionRequiresRunningAndMatchingReads(t *testing.T) {
	for _, test := range []struct {
		name, state, transition string
		replacement             byte
		want                    byte
	}{
		{name: "running", state: "RUNNING", want: 49},
		{name: "starting", state: "STARTING"},
		{name: "backoff", state: "BACKOFF"},
		{name: "failed", state: "FAILED"},
		{name: "stopped", state: "STOPPED"},
		{name: "disabled", state: "DISABLED"},
		{name: "stopping", state: "STOPPING"},
		{name: "degraded", state: "DEGRADED"},
		{name: "no host status"},
		{name: "withdrawal between reads", state: "RUNNING", transition: "degraded", replacement: 49},
		{name: "pending replacement between reads", state: "RUNNING", transition: "pending", replacement: 49},
		{name: "different source between reads", state: "RUNNING", transition: "active", replacement: 50},
		{name: "new admission for the same source between reads", state: "RUNNING", transition: "active", replacement: 49},
		{name: "zero source between reads", state: "RUNNING", transition: "active"},
	} {
		t.Run(test.name, func(t *testing.T) {
			admission := new(instanceAdmissionState)
			admission.transition("active", 49, 51, "")
			status := &adapterInstanceStatus{
				factory: &instanceStatusFixture{}, readAdmission: admission.current.Load,
				hostState: func() string {
					if test.transition != "" {
						admission.transition(test.transition, test.replacement, 52, "")
					}
					return test.state
				},
			}
			if got, ok := status.admittedSource(); got != test.want || ok != (test.want != 0) {
				t.Fatalf("admitted source = (%d, %t), want (%d, %t)", got, ok, test.want, test.want != 0)
			}
		})
	}
}

func TestHostInstanceLentViewUsesCurrentGatewayAuthority(t *testing.T) {
	factory := &instanceStatusFixture{key: "synthetic", lent: true, condition: "registry condition"}
	var source byte = 49
	status := &adapterInstanceStatus{
		key: factory.key, factory: factory, proxyConfigured: true,
		hostState:       func() string { return "STARTING" },
		legacyState:     func() string { return "RUNNING" },
		legacyCondition: func() string { return "gateway condition" },
		legacyProxy:     func() string { return "READY" },
		legacySource:    func() (byte, bool) { return source, source != 0 },
	}
	if got, ok := status.admittedSource(); got != source || !ok {
		t.Fatalf("lent source = (%d, %t), want (%d, true)", got, ok, source)
	}
	if got := status.lifecycle(); got != adapterStatusDegraded {
		t.Fatalf("lent lifecycle = %q, want degraded", got)
	}
	if got := status.condition(); got != "gateway condition" {
		t.Fatalf("lent condition = %q, want gateway condition", got)
	}
	if got := status.proxyReadiness(); got != "READY" {
		t.Fatalf("lent proxy readiness = %q, want READY", got)
	}

	// The lending composition still owns withdrawal once the factory stops
	// reporting a live substrate.
	status.lending = true
	factory.lent = false
	if got, ok := status.admittedSource(); got != source || !ok {
		t.Fatalf("configured lender source = (%d, %t), want (%d, true)", got, ok, source)
	}
	source = 0
	if got, ok := status.admittedSource(); got != 0 || ok {
		t.Fatalf("withdrawn lent source = (%d, %t), want (0, false)", got, ok)
	}
}

func TestOwnedInstanceBoundListenerAndAdmittedSource(t *testing.T) {
	address := newIssue851AdapterServer(t)
	env := newRCtlEnv(t)
	env.seed(false, nil)
	process := env.start(rctlProcessOptions{config: func(cfg *gatewaycore.Config) {
		cfg.TransportConfig.Protocol = gatewaycore.TransportAdapterDirect
		cfg.TransportConfig.Address = address
		cfg.TransportConfig.Dial = nil
		cfg.ProxyListenAddr = "127.0.0.1:0"
		cfg.StartupSource.Source = &cfg.ScanSource
		cfg.ScanOnStart = false
	}})
	process.waitObserved("RUNNING")
	surface := gatewayComposedSurfaceState.Load()
	if surface == nil || surface.adapterStatus == nil {
		t.Fatal("the composed surfaces have no adapter status")
	}
	status := surface.adapterStatus
	env.waitFor("bound listener and admitted source", func() bool {
		source, ok := status.admittedSource()
		return status.proxyReadiness() == "READY" && ok && source == rctlSource
	})

	process.decide(runtimecontrol.MethodStop)
	process.waitObserved("STOPPED")
	env.waitFor("listener and source withdrawal", func() bool {
		source, ok := status.admittedSource()
		return status.proxyReadiness() == "DEGRADED" && !ok && source == 0
	})
}

func TestHostInstanceBindsAdmissionBeforeStartingFactory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	cfg := gatewaycore.DefaultConfig()
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime.json")
	cfg.BroadcastListen = false
	wire := newConnectedPublicationWire()
	cfg.Transport = &wire
	gateway, err := gatewaycore.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	gateway.Start(ctx)
	t.Cleanup(func() { _ = gateway.Close() })

	previous := activeHeatingFactory
	activeHeatingFactory = newLentHeatingFactory(func(context.Context) (any, any, any, any, func() int, func() string, error) {
		return gateway.Registry, gateway.Bus, gateway.Transport, gateway.Router, gateway.RefreshRouterPlanes, nil, nil
	})
	t.Cleanup(func() { activeHeatingFactory = previous })
	noticed := make(chan byte, 1)
	if err := heatingFactory().AttachAdmittedSourceNotifier(heatingInstanceKey, func(source, _ byte, _ string) {
		noticed <- source
	}); err != nil {
		t.Fatal(err)
	}

	instance := heatingHostInstance(cfg, true)
	instance.Transport = []byte(`{"protocol":"tcp-plain","scan_source":49}`)
	instance.Options = []byte(`{"scan":false,"startup_source_override":49}`)
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg, sidecars: &managedSidecars{hostInstances: []gatewayHostInstance{instance}}}
	t.Cleanup(func() {
		if err := shell.runShutdown(nil); err != nil {
			t.Error(err)
		}
	})
	if err := shell.acquireSemRegHost(); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, "RUNNING")
	if got := shell.adapterStatus.hostState(); got != "RUNNING" {
		t.Fatalf("bound host state = %q, want RUNNING", got)
	}
	if read := shell.adapterStatus.readAdmission; read == nil {
		t.Fatal("the admission transition is unbound")
	} else if admitted := read(); admitted == nil || admitted.source != 49 {
		t.Fatalf("startup admission = %+v, want source 49", admitted)
	}
	select {
	case got := <-noticed:
		if got != 49 {
			t.Fatalf("existing subscriber saw source %d, want 49", got)
		}
	default:
		t.Fatal("the existing admission subscriber missed startup")
	}
}
