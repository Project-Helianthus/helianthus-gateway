package main

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestOwnedAdapterDiagnosticsLookupFollowsKeyAndReplacement(t *testing.T) {
	const key, other = "primary", "other"
	totals := map[string][2]uint64{key: {7, 3}, other: {17, 13}}
	lent := map[string]bool{key: false, other: true}
	readLent := func(key string) (bool, error) {
		return lent[key], nil
	}
	readTotals := func(key string) ([2]uint64, error) {
		return totals[key], nil
	}
	read := currentOwnedAdapterView(key, readLent, readTotals)
	readOther := currentOwnedAdapterView(other, readLent, readTotals)
	if _, ok := readOther(); ok {
		t.Fatal("other key was usable while lent")
	}
	lent[other] = false
	if got, ok := readOther(); got != totals[other] || !ok {
		t.Fatalf("other key diagnostics = %v, %t, want %v", got, ok, totals[other])
	}
	for _, step := range []struct {
		name   string
		totals [2]uint64
		lent   bool
	}{
		{"first generation", [2]uint64{7, 3}, false},
		{"no instance", [2]uint64{7, 3}, false},
		{"replacement", [2]uint64{9, 8}, false},
		{"lent", [2]uint64{}, true},
		{"owned again", [2]uint64{9, 8}, false},
	} {
		t.Run(step.name, func(t *testing.T) {
			if !step.lent {
				totals[key] = step.totals
			}
			lent[key] = step.lent
			if got, ok := read(); got != step.totals || ok == step.lent {
				t.Fatalf("diagnostics = %v, %t, want %v, %t", got, ok, step.totals, !step.lent)
			}
		})
	}

	unavailable := errors.New("unavailable")
	read = currentOwnedAdapterView(other, func(string) (bool, error) {
		return false, nil
	}, func(string) ([2]uint64, error) {
		return [2]uint64{}, unavailable
	})
	if _, ok := read(); ok {
		t.Fatal("lookup error returned a usable view")
	}
	read = currentOwnedAdapterView(other, func(string) (bool, error) {
		return false, unavailable
	}, func(string) ([2]uint64, error) {
		t.Fatal("view looked up after a lending error")
		return [2]uint64{}, nil
	})
	if _, ok := read(); ok {
		t.Fatal("lending error returned a usable view")
	}
}

func TestOwnedRolloutDiagnosticsAccumulateAcrossReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	wire := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()}}
	factory := newOwningHeatingFactory()
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = wire.listen(t)
	cfg.TransportConfig.ReadTimeout = 100 * time.Millisecond
	cfg.BroadcastListen = false
	cfg.ObserveFirstEnabled = false
	cfg.ScanOnStart = false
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
	})
	if err := host.Start(lines.context(ctx)); err != nil {
		t.Fatal(err)
	}
	const source = retainedTestSource
	admit := func() {
		t.Helper()
		waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
		if err := factory.Admit(heatingInstanceKey, source, 0x36); err != nil {
			t.Fatal(err)
		}
	}
	admit()
	view, err := factory.AdapterDiagnostics(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	otherConfig := heatingHostInstance(cfg, true)
	if _, err := factory.Plan(driver.Config{Instance: "other", Enabled: true, Transport: otherConfig.Transport, Options: otherConfig.Options}); err != nil {
		t.Fatal(err)
	}
	other, err := factory.AdapterDiagnostics("other")
	if err != nil {
		t.Fatal(err)
	}
	check := func(want [4]uint64) {
		t.Helper()
		totals := view.BusRolloutTotals()
		got := [4]uint64{totals.Round9AbsorbEntered, totals.PayloadAaAutoSynAbsorbed,
			totals.PayloadAaAutoSynRecovered, totals.PayloadAaAutoSynDrainExhausted}
		if got != want {
			t.Fatalf("owned rollout totals = %v, want %v", got, want)
		}
		isolated := other.BusRolloutTotals()
		if isolated.Round9AbsorbEntered != 0 || isolated.PayloadAaAutoSynAbsorbed != 0 ||
			isolated.PayloadAaAutoSynRecovered != 0 || isolated.PayloadAaAutoSynDrainExhausted != 0 {
			t.Fatalf("another key accumulated the primary totals: %+v", isolated)
		}
	}
	exchange := func(idles int) {
		t.Helper()
		wire.payloadEcho.Store(&pf02PayloadEcho{idles: idles})
		_, err := factory.ExplorerB509Register(heatingInstanceKey, ctx, source, connectedSiteAddresses.heatSource, connectedSiteCommands.read, 0xaa00)
		if err != nil {
			t.Fatalf("scripted echo with %d idles: %v", idles, err)
		}
	}
	check([4]uint64{})
	exchange(1)
	check([4]uint64{1, 1, 1, 0})
	exchange(2)
	// Once the driver reports exhaustion, cancel this read and give the
	// adapter the idle symbols needed to finish its collision backoff.
	collisionCtx, cancelCollision := context.WithCancel(ctx)
	defer cancelCollision()
	wire.payloadEcho.Store(&pf02PayloadEcho{idles: 4, omit: true})
	collected := make(chan error, 1)
	go func() {
		_, err := factory.ExplorerB509Register(heatingInstanceKey, collisionCtx, source, connectedSiteAddresses.heatSource, connectedSiteCommands.read, 0xaa00)
		collected <- err
	}()
	awaitConnectedCondition(t, ctx, "owned echo exhaustion", func() bool {
		return view.BusRolloutTotals().PayloadAaAutoSynDrainExhausted == 1
	})
	cancelCollision()
	select {
	case err := <-collected:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("exhausted read: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	idle := scriptEncode(scriptReplyReceived, scriptIdleSymbol)
	if err := wire.session.Load().write(idle, idle); err != nil {
		t.Fatal(err)
	}
	if _, err := factory.ExplorerB509Register(heatingInstanceKey, ctx, source, connectedSiteAddresses.heatSource, connectedSiteCommands.read, 0x29); err != nil {
		t.Fatalf("bus did not drain before replacement: %v", err)
	}
	check([4]uint64{3, 6, 2, 1})
	if err := factory.Withdraw(heatingInstanceKey); err != nil {
		t.Fatal(err)
	}
	first, err := host.site.Snapshot(heatingRef)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, ctx, host.site, heatingRef, life.MethodStop, first.DesiredRevision)
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedStopped)
	check([4]uint64{3, 6, 2, 1})
	stopped, err := host.site.Snapshot(heatingRef)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, ctx, host.site, heatingRef, life.MethodStart, stopped.DesiredRevision)
	admit()
	check([4]uint64{3, 6, 2, 1})
	exchange(2)
	check([4]uint64{4, 8, 3, 1})
}
