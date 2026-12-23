package main

import (
	"context"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
)

func TestM06ExistingStoreDoesNotPromoteNewSidecars(t *testing.T) {
	natives := m06Factories(t, "", "")
	env := newRCtlEnv(t)
	env.seed(false, nil)
	process := env.start(rctlProcessOptions{})
	for _, id := range []runtimecontrol.DriverID{managedSunSpecID, managedGrowattID} {
		view, err := process.control.Service().Get(id)
		if err != nil || view.DesiredState != runtimecontrol.DesiredStopped || natives[id].starts.Load() != 0 {
			t.Fatalf("new configured driver %s implicitly promoted: %+v, %v", id, view, err)
		}
	}
	process.stop()
}

func TestM06WithdrawalDoesNotWaitForShellReader(t *testing.T) {
	native := &m06Runtime{}
	runtime := &managedSidecarRuntime{Runtime: native}
	manager, err := drivermanager.New(drivermanager.Config{Drivers: []drivermanager.DriverConfig{{ID: string(managedGrowattID), Enabled: true, Runtime: runtime, Capabilities: []drivermanager.Capability{drivermanager.CapabilityRead}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = manager.Shutdown(ctx)
	}()
	const source runtimecontrol.SourceID = "source:synthetic"
	entry := &managedSidecar{descriptor: runtimecontrol.Descriptor{DriverID: managedGrowattID, Sources: []runtimecontrol.SourceID{source}}, runtime: runtime, manager: manager}
	key := runtimecontrol.LifecycleCorrelation{DriverID: managedGrowattID, SourceID: source, Epoch: "synthetic-control", Generation: 1, Sequence: 1}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := entry.Start(ctx, key); err != nil {
		t.Fatal(err)
	}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- entry.with(ctx, func(drivermanager.Runtime) error { close(entered); <-release; return nil })
	}()
	<-entered
	stopCtx, stopCancel := context.WithTimeout(ctx, 25*time.Millisecond)
	outcome := entry.Stop(stopCtx, key)
	stopCancel()
	if outcome.NativeClosed || outcome.SemanticCleaned {
		t.Fatal("shutdown claimed the held shell reader was joined")
	}
	if err := entry.with(ctx, func(drivermanager.Runtime) error { return nil }); err == nil || native.stops.Load() != 0 {
		t.Fatalf("withdrawn generation: new reader err=%v native stops=%d", err, native.stops.Load())
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if outcome := entry.Stop(ctx, key); !outcome.NativeClosed || !outcome.SemanticCleaned {
		t.Fatal("joined shell generation did not stop")
	}
	if native.stops.Load() != 1 {
		t.Fatalf("native stops=%d", native.stops.Load())
	}
}
