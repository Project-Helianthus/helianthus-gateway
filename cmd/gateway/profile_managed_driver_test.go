//go:build !nomatter

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"path/filepath"
	"slices"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const profileTestKind driver.DriverKind = "family.profile"

var errProfileTestStart = errors.New("synthetic start failure")

// profileTestFactory binds two options of its own, as a profile driver does.
// Its plan claims the store directory; its first start fails.
type profileTestFactory struct {
	gatewayHostTestFactory
	planned []driver.Config
	events  chan string
	starts  int
}

func (f *profileTestFactory) bindFlags(fs *flag.FlagSet) func() (bool, driver.Config) {
	enabled := fs.Bool("family-enabled", false, "")
	store := fs.String("family-store", "", "")
	return func() (bool, driver.Config) {
		options, _ := json.Marshal(map[string]string{"store": *store})
		return *enabled, driver.Config{Instance: "bridge-one", Enabled: *enabled, Transport: json.RawMessage(`{"line":"one"}`), Options: options}
	}
}

func (f *profileTestFactory) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	f.planned = append(f.planned, config)
	var options struct{ Store string }
	if err := json.Unmarshal(config.Options, &options); err != nil {
		return nil, err
	}
	if !config.Enabled {
		return nil, nil
	}
	if options.Store == "" {
		return nil, errors.New("synthetic store is not set")
	}
	return []driver.InstancePlan{{Driver: f.kind, Instance: driver.InstanceKey(config.Instance), Transports: []driver.TransportClaim{{
		Provider: "synthetic.store", ConfigKey: options.Store, AccessDomain: "filesystem", Share: driver.ShareExclusive,
	}}}}, nil
}

func (f *profileTestFactory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return &profileTestInstance{factory: f}, nil
}

type profileTestInstance struct {
	gatewayHostTestInstance
	factory *profileTestFactory
}

func (i *profileTestInstance) Start(context.Context, driver.Session) error {
	i.factory.starts++
	i.factory.events <- "start"
	if i.factory.starts == 1 {
		return errProfileTestStart
	}
	return nil
}

func (i *profileTestInstance) Stop(ctx context.Context) driver.CloseReport {
	i.factory.events <- "stop"
	return i.gatewayHostTestInstance.Stop(ctx)
}

// runProfileTest parses args with the factory's own options bound beside the
// gateway flags and runs inspect as the gateway lifecycle.
func runProfileTest(t *testing.T, factory *profileTestFactory, inspect func(*managedSidecars), args ...string) {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	configured := factory.bindFlags(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	previous := flag.CommandLine
	flag.CommandLine = fs
	defer func() { flag.CommandLine = previous }()
	result := errors.New("lifecycle result")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	calls := 0
	err := runWithProfileDriver(ctx, cfg, factory, configured, func(got context.Context, _ ebusgateway.Config) error {
		calls++
		if got != ctx {
			t.Error("the profile replaced the lifecycle context")
		}
		inspect(prepareManagedSidecars(got, cfg, newTestSemanticHub(t), "", nil, nil))
		return result
	})
	if calls != 1 || !errors.Is(err, result) {
		t.Fatalf("lifecycle calls = %d, result = %v", calls, err)
	}
	if activeProfileDriver != nil || len(gatewayDriverFactories()) != 3 {
		t.Fatal("the profile driver stayed registered after the lifecycle")
	}
}

func newProfileTestFactory() *profileTestFactory {
	return &profileTestFactory{gatewayHostTestFactory: gatewayHostTestFactory{kind: profileTestKind}, events: make(chan string, 16)}
}

func TestProfileDriverLifecycleUnderTheHost(t *testing.T) {
	factory := newProfileTestFactory()
	store := filepath.Join(t.TempDir(), "store")
	ref := life.Ref{Driver: profileTestKind, Instance: "bridge-one"}
	runProfileTest(t, factory, func(sidecars *managedSidecars) {
		factories := gatewayDriverFactories()
		if len(factories) != 4 || factories[3] != driver.Factory(factory) {
			t.Fatalf("registered factories = %d, want the profile driver last of four", len(factories))
		}
		index := slices.IndexFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool { return hostInstanceRef(instance) == ref })
		if index < 0 || sidecars.hostInstances[index].statusID != declaredHostStatusID(ref) {
			t.Fatalf("host instances = %+v, want %s with its status", sidecars.hostInstances, ref)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), sidecars.hostInstances, factories...)
		if err != nil {
			t.Fatal(err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = host.Close(context.Background())
			}
		}()
		planned := factory.planned[len(factory.planned)-1]
		if planned.Instance != "bridge-one" || !planned.Enabled || !bytes.Equal(planned.Transport, []byte(`{"line":"one"}`)) ||
			!bytes.Equal(planned.Options, []byte(`{"store":"`+store+`"}`)) {
			t.Fatalf("the host planned %+v, want the parsed options", planned)
		}
		if got := enabledHostRefs(host); !slices.Equal(got, []string{ref.String()}) || len(host.Unmatched()) != 0 {
			t.Fatalf("enabled plan = %v, unmatched = %v", got, host.Unmatched())
		}
		if err := host.Start(ctx); err != nil {
			t.Fatal(err)
		}
		waitProfileTestStart(t, ctx, factory)
		status := waitForGatewayHostState(t, ctx, host, ref, life.ObservedFailed)
		for _, step := range []struct {
			method life.Method
			want   life.ObservedState
		}{
			{life.MethodRestart, life.ObservedRunning}, // recovery from the failed start
			{life.MethodRestart, life.ObservedRunning},
			{life.MethodStop, life.ObservedStopped},
			{life.MethodStart, life.ObservedRunning},
		} {
			starts := factory.starts
			requestProfileTestState(t, ctx, host, ref, step.method, status.DesiredRevision)
			if step.want == life.ObservedRunning {
				waitProfileTestStart(t, ctx, factory)
			}
			status = waitForGatewayHostState(t, ctx, host, ref, step.want)
			if step.want == life.ObservedRunning && factory.starts != starts+1 {
				t.Fatalf("%s started the driver %d times, want once", step.method, factory.starts-starts)
			}
		}
		if err := host.Close(ctx); err != nil {
			t.Fatal(err)
		}
		closed = true
		close(factory.events)
		last := ""
		for event := range factory.events {
			last = event
		}
		if last != "stop" {
			t.Fatalf("last driver event = %q, want the host to stop the driver on close", last)
		}
	}, "-family-enabled", "-family-store", store)
}

// requestProfileTestState repeats a decision only while the host reports the
// previous transition as still busy.
func requestProfileTestState(t *testing.T, ctx context.Context, host *gatewayHost, ref life.Ref, method life.Method, revision life.DesiredRevision) {
	t.Helper()
	for {
		_, err := host.site.SetDesired(ctx, ref, method, revision)
		if err == nil {
			return
		}
		var refusal *life.Refusal
		if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy {
			t.Fatalf("%s: %v", method, err)
		}
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatalf("%s stayed busy: %v", method, err)
		}
	}
}

// waitProfileTestStart consumes driver events up to the next start.
func waitProfileTestStart(t *testing.T, ctx context.Context, factory *profileTestFactory) {
	t.Helper()
	for {
		select {
		case event := <-factory.events:
			if event == "start" {
				return
			}
		case <-ctx.Done():
			t.Fatal("the driver did not start")
		}
	}
}

func TestProfileDriverRefusedOptionsKeepTheGateway(t *testing.T) {
	factory := newProfileTestFactory()
	runProfileTest(t, factory, func(sidecars *managedSidecars) {
		assertHostConfigurationRefusal(t, sidecars, string(profileTestKind), "bridge-one")
		host := openPlannedHostForTest(t, sidecars.hostInstances, gatewayDriverFactories()...)
		if got := enabledHostRefs(host); len(got) != 0 {
			t.Fatalf("enabled plan = %v, want none", got)
		}
	}, "-family-enabled")
}

func TestProfileDriverDisabledIsNotRegistered(t *testing.T) {
	factory := newProfileTestFactory()
	runProfileTest(t, factory, func(sidecars *managedSidecars) {
		if len(gatewayDriverFactories()) != 3 || len(factory.planned) != 0 {
			t.Fatal("the disabled profile driver reached the host")
		}
		if slices.ContainsFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool { return instance.Kind == string(profileTestKind) }) {
			t.Fatal("the disabled profile driver has a host instance")
		}
	}, "-family-store", "unused")
}
