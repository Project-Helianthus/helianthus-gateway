package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"unsafe"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

type restartLifecycle = func(context.Context, ebusgateway.Config) error

// restartProfile keeps the instance that the factory of the build profile
// constructed, so the test can read what it serves.
type restartProfile struct {
	driver.Factory
	startAfter <-chan struct{}
	runDone    <-chan struct{}
	built      driver.Instance
}

func (p *restartProfile) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	built, err := p.Factory.Construct(ctx, plan)
	p.built = built
	if err != nil {
		return nil, err
	}
	return &restartProfileInstance{Instance: built, startAfter: p.startAfter, runDone: p.runDone}, nil
}

type restartProfileInstance struct {
	driver.Instance
	startAfter <-chan struct{}
	runDone    <-chan struct{}
}

func (i *restartProfileInstance) Start(ctx context.Context, session driver.Session) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-i.runDone:
		return context.Canceled
	case <-i.startAfter:
		return i.Instance.Start(ctx, session)
	}
}

func (i *restartProfileInstance) TerminalFailure() <-chan struct{} {
	if source, ok := i.Instance.(driver.TerminalFailureSource); ok {
		return source.TerminalFailure()
	}
	return nil
}

func TestRestartProfileWaitsForRecordedValues(t *testing.T) {
	ready := make(chan struct{})
	profile := &restartProfile{Factory: gatewayHostTestFactory{}, startAfter: ready}
	instance, err := profile.Construct(t.Context(), driver.InstancePlan{})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := instance.Start(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("start before the recorded publications are ready = %v, want cancellation", err)
	}
	close(ready)
	if err := instance.Start(t.Context(), nil); err != nil {
		t.Fatalf("start after the recorded publications are ready: %v", err)
	}
}

// restartProfileFlags binds the driver of the build profile on fs and enables
// it with the recorded flags over one store directory.
func restartProfileFlags(t *testing.T, fs *flag.FlagSet, store string) func(restartLifecycle) restartLifecycle {
	t.Helper()
	if !restartHasProfile {
		return func(next restartLifecycle) restartLifecycle { return next }
	}
	wrap := bindProfile(fs)
	var recorded struct {
		Args      []string `json:"args"`
		StoreFlag string   `json:"store_flag"`
	}
	raw, err := os.ReadFile("testdata/offline_acceptance/restart_profile.json")
	if err == nil {
		err = json.Unmarshal(raw, &recorded)
	}
	if err == nil {
		err = fs.Parse(append(recorded.Args, recorded.StoreFlag, store))
	}
	if err != nil {
		t.Fatal(err)
	}
	return wrap
}

func TestRestartProfileUsesBuildProfile(t *testing.T) {
	profileFlags := flag.NewFlagSet("profile", flag.ContinueOnError)
	bindProfile(profileFlags)
	hasProfile := false
	profileFlags.VisitAll(func(*flag.Flag) { hasProfile = true })

	restartFlags := flag.NewFlagSet("restart", flag.ContinueOnError)
	run := restartProfileFlags(t, restartFlags, filepath.Join(t.TempDir(), "endpoint-store"))
	err := run(func(context.Context, ebusgateway.Config) error {
		profile := activeProfileDriver
		if enabled := profile != nil && profile.instance.Enabled; enabled != hasProfile {
			t.Fatalf("restart profile enabled = %v, want %v", enabled, hasProfile)
		}
		return nil
	})(t.Context(), ebusgateway.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
}

// restartServedEndpoints lists the endpoints that the running node of the
// bridge serves, each with its device type and elements, and their numbers.
// The driver exposes no accessor for its node, so the test reads the field.
func restartServedEndpoints(instance driver.Instance) map[string]bool {
	out := map[string]bool{}
	if instance == nil {
		return out
	}
	field := reflect.ValueOf(instance).Elem().FieldByName("bridge")
	node := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem()
	if node.IsNil() {
		return out
	}
	numbers := node.MethodByName("Numbers").Call(nil)[0].Interface().(map[string]uint16)
	for key, number := range numbers {
		out[fmt.Sprintf("number %s = %d", key, number)] = true
	}
	endpoints := node.MethodByName("Report").Call(nil)[0].FieldByName("Endpoints")
	for i := range endpoints.Len() {
		endpoint := endpoints.Index(i)
		out[fmt.Sprintf("endpoint %v type %v elements %v", endpoint.FieldByName("ResourceIDs"),
			endpoint.FieldByName("DeviceType"), endpoint.FieldByName("Elements"))] = true
	}
	return out
}
