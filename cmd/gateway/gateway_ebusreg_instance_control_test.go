package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	gateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestEbusregInstanceFollowsTheHostStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	instance := heatingHostInstance(gateway.DefaultConfig(), true)
	ref := hostInstanceRef(instance)
	factory := gatewayHostTestFactory{kind: ref.Driver}
	const sidecarID runtimecontrol.DriverID = "sidecar.sample"
	sidecar := newRuntimeCatalogSidecar(t, sidecarID, true)
	control := &gatewayRuntimeControl{service: sidecar}
	waitForCatalog(t, func() bool {
		status, _ := sidecar.Get(sidecarID)
		return status.ObservedState == "RUNNING"
	})
	stableSidecars := sidecar.List()
	if stableSidecars.Revision == 0 || len(stableSidecars.Drivers) != 1 {
		t.Fatalf("want a committed nonempty sidecar catalog, got %+v", stableSidecars)
	}
	id := portalConfigDriverIDs[0]

	freshPath := filepath.Join(t.TempDir(), "runtime_state.json")
	fresh, _ := startPrimaryTestHost(t, ctx, freshPath, []gatewayHostInstance{instance}, factory)
	waitForGatewayHostState(t, ctx, fresh, ref, life.ObservedRunning)

	path := filepath.Join(t.TempDir(), "runtime_state.json")
	const oldRecord = "unreadable legacy record"
	if err := os.WriteFile(path, []byte(oldRecord), 0o600); err != nil {
		t.Fatal(err)
	}
	// Vary the kind with the same key and the key with the same kind.
	// A partial reference would start one of these peers instead.
	otherKey := declaredControlTestInstance(instance.Kind, "other")
	otherKind := declaredControlTestInstance("family.sample", instance.Instance)
	peers := []gatewayHostInstance{otherKey, otherKind}
	peerFactory := gatewayHostTestFactory{kind: driver.DriverKind(otherKind.Kind)}
	old, closeOld := startPrimaryTestHost(t, ctx, path, peers, factory, peerFactory)
	for _, peer := range peers {
		waitForGatewayHostState(t, ctx, old, hostInstanceRef(peer), life.ObservedRunning)
	}
	closeOld()

	host, _ := startPrimaryTestHost(t, ctx, path, append(peers, instance), factory, peerFactory)
	// Settle the peer startup publications before constructing the catalog
	// view used to compare separate List and Get calls.
	var peerRevisions []life.DesiredRevision
	for _, peer := range peers {
		peerRevisions = append(peerRevisions, waitForGatewayHostState(t, ctx, host, hostInstanceRef(peer), life.ObservedRunning).DesiredRevision)
	}

	host.bindPrimaryInstanceView(id, instance.statusID, control.Service(), func(string) bool { return false })
	call := primaryTestTools(t, host, control)
	beforeList := listDeclaredInstanceTest(t, call)
	before := requireCatalogReadback(t, call, beforeList, string(id))
	if !before.Enabled || before.DesiredState != "STOPPED" || before.ObservedState != "STOPPED" {
		t.Fatalf("new instance on an existing site = %+v, want enabled and STOPPED", before)
	}

	start := call(mcp.RuntimeControlStartTool, rctlMutationArgs(id, before.DesiredRevision))
	if start.isError {
		t.Fatalf("start new instance = %+v", start)
	}
	running := waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)
	waitForCatalog(t, func() bool { return getDeclaredInstanceTest(t, call, string(id)).ObservedState == "RUNNING" })
	afterList := listDeclaredInstanceTest(t, call)
	after := requireCatalogReadback(t, call, afterList, string(id))
	alias := requireCatalogReadback(t, call, afterList, string(instance.statusID))
	alias.DriverID = after.DriverID
	if alias != after || rctlRevision(t, after.Revision) <= rctlRevision(t, before.Revision) {
		t.Fatalf("host START did not publish one advanced view: before %+v, after %+v, alias %+v", before, after, alias)
	}
	if got := sidecar.List(); !sameRuntimeCatalog(stableSidecars, got) {
		t.Fatalf("host START changed the sidecar catalog: %+v -> %+v", stableSidecars, got)
	}
	rctlWantDesired(t, "start", start, runtimecontrol.DesiredRunning, uint64(running.DesiredRevision))
	if running.DesiredRevision <= life.DesiredRevision(rctlRevision(t, before.DesiredRevision)) {
		t.Fatalf("start did not advance the revision: %+v", running)
	}
	for i, peer := range peers {
		status, err := host.site.Snapshot(hostInstanceRef(peer))
		if err != nil || status.DesiredRevision != peerRevisions[i] {
			t.Fatalf("peer %s changed: %+v, %v", peer.statusID, status, err)
		}
	}

	// After host ownership, both the mutation reply and conflict view use the
	// host revision even when the gateway has no usable record for this ID.
	stale := call(mcp.RuntimeControlStopTool, rctlMutationArgs(id, before.DesiredRevision))
	rctlWantDesired(t, "conflict view", rctlToolResult{data: stale.data}, runtimecontrol.DesiredRunning, uint64(running.DesiredRevision))
	if !stale.isError || stale.code != "REVISION_CONFLICT" || !stale.retriable {
		t.Fatalf("stale stop = %+v", stale)
	}
	if repeated := listDeclaredInstanceTest(t, call); repeated.CatalogRevision != afterList.CatalogRevision || !slices.Equal(repeated.Drivers, afterList.Drivers) {
		t.Fatalf("reads or the stale command changed the view: %+v -> %+v", afterList, repeated)
	}
	beforeSidecar := requireCatalogReadback(t, call, afterList, string(sidecarID))
	legacyStop := call(mcp.RuntimeControlStopTool, rctlMutationArgs(sidecarID, beforeSidecar.DesiredRevision))
	if legacyStop.isError {
		t.Fatalf("sidecar STOP: %+v", legacyStop)
	}
	waitForCatalog(t, func() bool { return getDeclaredInstanceTest(t, call, string(sidecarID)).ObservedState == "STOPPED" })
	finalList := listDeclaredInstanceTest(t, call)
	finalSidecar := requireCatalogReadback(t, call, finalList, string(sidecarID))
	rctlWantDesired(t, "sidecar stop", legacyStop, runtimecontrol.DesiredStopped, rctlRevision(t, finalSidecar.DesiredRevision))
	if finalSidecar.DesiredRevision == beforeSidecar.DesiredRevision || rctlRevision(t, finalSidecar.Revision) <= rctlRevision(t, after.Revision) ||
		!sameRuntimeEntry(requireCatalogReadback(t, call, finalList, string(id)), after) {
		t.Fatalf("sidecar STOP did not advance a view with stable host entries: %+v -> %+v", afterList, finalList)
	}

	if data, err := os.ReadFile(path); err != nil || string(data) != oldRecord {
		t.Fatalf("legacy record was changed: %q, %v", data, err)
	}
}

func TestPrimaryInstanceControlsRunningInstance(t *testing.T) {
	for _, test := range []struct {
		tool     string
		desired  runtimecontrol.DesiredState
		observed life.ObservedState
		reason   life.ReasonCode
	}{
		{mcp.RuntimeControlStopTool, runtimecontrol.DesiredStopped, life.ObservedStopped, life.ReasonOperatorStopped},
		{mcp.RuntimeControlRestartTool, runtimecontrol.DesiredRunning, life.ObservedRunning, life.ReasonNone},
	} {
		t.Run(test.tool, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
			defer cancel()
			instance := heatingHostInstance(gateway.DefaultConfig(), true)
			ref := hostInstanceRef(instance)
			host, _ := startPrimaryTestHost(t, ctx, filepath.Join(t.TempDir(), "runtime_state.json"),
				[]gatewayHostInstance{instance}, gatewayHostTestFactory{kind: ref.Driver})
			if err := host.site.WaitInitial(ctx); err != nil {
				t.Fatal(err)
			}
			before := waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)
			control := &gatewayRuntimeControl{service: &runtimecontrol.Service{}}
			id := portalConfigDriverIDs[0]
			host.bindPrimaryInstanceView(id, instance.statusID, control.Service(), func(string) bool { return false })
			call := primaryTestTools(t, host, control)
			result := call(test.tool, rctlMutationArgs(id, strconv.FormatUint(uint64(before.DesiredRevision), 10)))
			if result.isError {
				t.Fatalf("decision for running instance = %+v", result)
			}
			for {
				status, changed, err := host.site.Watch(ref)
				if err != nil {
					t.Fatal(err)
				}
				if status.ObservedState == test.observed && (test.observed != life.ObservedRunning || status.Epoch != before.Epoch) {
					rctlWantDesired(t, test.tool, result, test.desired, uint64(status.DesiredRevision))
					if status.DesiredRevision <= before.DesiredRevision || status.Reason != test.reason {
						t.Fatalf("decision did not advance the revision or report the expected reason: %+v", status)
					}
					return
				}
				select {
				case <-changed:
				case <-ctx.Done():
					t.Fatalf("instance did not reach %s after %s: %+v", test.observed, test.tool, status)
				}
			}
		})
	}
}

func TestPrimaryInstanceControlUsesGatewayWhileLent(t *testing.T) {
	f := newInstanceViewFixture(t)
	f.lentKey = string(f.ref.Instance)
	decisions := 0
	f.host.declarations.setDesired = func(_ context.Context, ref life.Ref, method life.Method, revision life.DesiredRevision) (life.DesiredView, error) {
		decisions++
		if ref != f.ref || method != life.MethodStart || revision != 17 {
			t.Fatalf("host decision = %s %s at %d", ref, method, revision)
		}
		return life.DesiredView{DesiredState: life.DesiredRunning, DesiredRevision: 18}, nil
	}
	f.bind()
	f.register(t)
	legacy, err := f.control.Service().Get(f.id)
	if err != nil {
		t.Fatal(err)
	}
	args := rctlMutationArgs(f.id, strconv.FormatUint(uint64(legacy.DesiredRevision), 10))
	want, err := f.control.Service().Control(context.Background(), runtimecontrol.MethodStart, []byte(args))
	rctlSameOutcome(t, "start while lent", f.call(mcp.RuntimeControlStartTool, args), want, err)
	if decisions != 0 {
		t.Fatalf("start while lent made %d host decisions", decisions)
	}
	f.lentKey = "other"
	f.register(t)
	rctlWantDesired(t, "start after lending", f.call(mcp.RuntimeControlStartTool, rctlMutationArgs(f.id, "17")), runtimecontrol.DesiredRunning, 18)
	if decisions != 1 {
		t.Fatalf("start after lending made %d host decisions", decisions)
	}
}

func TestRestartDuringBackoffThroughTheTool(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	instance := heatingHostInstance(gateway.DefaultConfig(), true)
	ref := hostInstanceRef(instance)
	var opens atomic.Int32
	factory := declaredRecoveryFactory{Factory: gatewayHostTestFactory{kind: ref.Driver}, start: func() error {
		if opens.Add(1) == 1 {
			return declaredRecoveryOpenError{}
		}
		return nil
	}}
	host, _ := startPrimaryTestHost(t, ctx, filepath.Join(t.TempDir(), "runtime_state.json"), []gatewayHostInstance{instance}, factory)
	control := &gatewayRuntimeControl{service: &runtimecontrol.Service{}}
	id := portalConfigDriverIDs[0]
	host.bindPrimaryInstanceView(id, instance.statusID, control.Service(), func(string) bool { return false })
	call := primaryTestTools(t, host, control)
	backoff := waitForGatewayHostState(t, ctx, host, ref, life.ObservedBackoff)
	before := getDeclaredInstanceTest(t, call, string(id))
	if before.ObservedState != "BACKOFF" || before.Reason != "RETRY_SCHEDULED" {
		t.Fatalf("readback = %+v, want scheduled retry", before)
	}
	result := call(mcp.RuntimeControlRestartTool, rctlMutationArgs(id, before.DesiredRevision))
	if result.isError {
		t.Fatalf("restart during backoff = %+v", result)
	}
	running := waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)
	rctlWantDesired(t, "restart from backoff", result, runtimecontrol.DesiredRunning, uint64(running.DesiredRevision))
	if running.DesiredRevision <= backoff.DesiredRevision || opens.Load() != 2 || running.NextAttempt != 0 {
		t.Fatalf("restart did not replace the scheduled retry: %+v, opens %d", running, opens.Load())
	}
}

func TestPortalRecordNotLoadedShowsConfigInvalid(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	cfg := gateway.DefaultConfig()
	cfg.PortalConfigRoot = t.TempDir()
	if err := os.WriteFile(filepath.Join(cfg.PortalConfigRoot, portalConfigRecordFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	portalRuntime := openGatewayPortalConfigRuntime(cfg)
	t.Cleanup(func() { _ = portalRuntime.Close() })
	if !portalRuntime.failClosed {
		t.Fatal("invalid record did not fail closed")
	}
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	endpoint := newScriptedEndpoint(t, false)
	cfg.TransportConfig = rccOwnedConfig().TransportConfig
	cfg.TransportConfig.Address = endpoint.bound()
	t.Cleanup(func() {
		if opened := endpoint.sessionCount(); opened != 0 {
			t.Errorf("the withheld declaration opened its transport %d times", opened)
		}
	})
	env := newRCtlEnv(t)
	sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), env.guid, nil, portalRuntime)
	i := slices.IndexFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool { return instance.statusID == heatingStatusID })
	if i < 0 || sidecars.hostInstances[i].Enabled {
		t.Fatalf("want a disabled host declaration, got %+v", sidecars.hostInstances)
	}
	instance := sidecars.hostInstances[i]
	ref := hostInstanceRef(instance)
	var opens atomic.Int32
	factory := declaredRecoveryFactory{Factory: gatewayHostTestFactory{kind: ref.Driver}, start: func() error {
		opens.Add(1)
		return nil
	}}
	host, _ := startPrimaryTestHost(t, ctx, env.statePath, []gatewayHostInstance{instance}, factory)
	control := &gatewayRuntimeControl{service: &runtimecontrol.Service{}}
	id := portalConfigDriverIDs[0]
	portalRuntime.primaryInstance = host.bindPrimaryInstanceView(id, instance.statusID, control.Service(), func(string) bool { return false })
	call := primaryTestTools(t, host, control)
	status := getDeclaredInstanceTest(t, call, string(id))
	if status.Enabled || status.ObservedState != "FAILED" || status.Reason != "CONFIG_INVALID" {
		t.Fatalf("withheld instance = %+v", status)
	}
	list := listDeclaredInstanceTest(t, call)
	if !slices.Contains(list.Drivers, status) {
		t.Fatalf("list disagrees with get: %+v / %+v", list, status)
	}
	result := call(mcp.RuntimeControlStartTool, rctlMutationArgs(id, status.DesiredRevision))
	if !result.isError || result.code != "FAILED_PRECONDITION" || opens.Load() != 0 {
		t.Fatalf("start for withheld instance = %+v, opens %d", result, opens.Load())
	}
}

func TestOtherDeclaredInstancesAnswerAsBefore(t *testing.T) {
	f := newInstanceViewFixture(t)
	ctx := context.Background()
	store := runtimestate.New(runtimestate.Options{Path: ctlStatePath(t)})
	if _, err := store.Load(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Stop(ctx) })
	sidecarIDs := []runtimecontrol.DriverID{portalConfigDriverIDs[1], portalConfigDriverIDs[3]}
	var records []runtimestate.ControlDriverConfig
	var drivers []runtimecontrol.DriverConfig
	for _, id := range sidecarIDs {
		records = append(records, runtimestate.ControlDriverConfig{DriverID: string(id)})
		drivers = append(drivers, runtimecontrol.DriverConfig{DriverID: id, Executor: &rctlCountingExecutor{}})
	}
	if _, err := store.BootstrapControl(ctx, records); err != nil {
		t.Fatal(err)
	}
	service, err := runtimecontrol.New(runtimecontrol.Options{
		Store: &runtimeControlStore{m: store}, Recovery: rctlNoRecovery{}, Incarnation: "sidecar-control", Drivers: drivers,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(service.Close)
	f.control.service = service
	otherKind := life.Ref{Driver: "fieldbus", Instance: f.ref.Instance}
	otherKey := life.Ref{Driver: f.ref.Driver, Instance: "other"}
	otherKindID, otherKeyID := fieldbusStatusIDs[0], declaredHostStatusID(otherKey)
	f.host.declarations.refs[otherKindID] = otherKind
	f.host.declarations.refs[otherKeyID] = otherKey
	f.statuses[f.ref] = life.Status{DesiredRevision: 10, ObservedState: life.ObservedRunning}
	f.statuses[otherKind] = life.Status{DesiredRevision: 11, ObservedState: life.ObservedStopped}
	f.statuses[otherKey] = life.Status{DesiredRevision: 12, ObservedState: life.ObservedStopped}
	f.host.declarations.setDesired = func(_ context.Context, ref life.Ref, _ life.Method, revision life.DesiredRevision) (life.DesiredView, error) {
		if ref == f.ref || revision != f.statuses[ref].DesiredRevision {
			t.Fatalf("unexpected host decision for %s at %d", ref, revision)
		}
		return life.DesiredView{DesiredState: life.DesiredRunning, DesiredRevision: revision + 1}, nil
	}
	for _, id := range append(sidecarIDs, otherKindID, otherKeyID) {
		f.host.declarations.primary = nil
		f.register(t)
		before := f.requireReadback(t, id, nil)
		args := rctlMutationArgs(id, before.DesiredRevision)
		baseline := f.call(mcp.RuntimeControlStartTool, args)
		f.bind()
		f.register(t)
		if after := f.requireReadback(t, id, nil); !sameRuntimeEntry(after, before) {
			t.Fatalf("status for %s changed: %+v to %+v", id, before, after)
		}
		after := f.call(mcp.RuntimeControlStartTool, args)
		if after.code != baseline.code || after.isError != baseline.isError || after.retriable != baseline.retriable ||
			after.message != baseline.message || string(after.data) != string(baseline.data) {
			t.Fatalf("start for %s changed: %+v to %+v", id, baseline, after)
		}
	}
}

func startPrimaryTestHost(t *testing.T, ctx context.Context, path string, instances []gatewayHostInstance, factories ...driver.Factory) (*gatewayHost, func()) {
	t.Helper()
	host, err := openGatewayHost(ctx, path, instances, factories...)
	if err != nil {
		t.Fatal(err)
	}
	closeHost := sync.OnceFunc(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(closeHost)
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return host, closeHost
}

func primaryTestTools(t *testing.T, host *gatewayHost, control *gatewayRuntimeControl) func(string, string) rctlToolResult {
	t.Helper()
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	return serveDeclaredInstanceTools(t, control)
}
