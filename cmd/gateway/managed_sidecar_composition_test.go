package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"go/ast"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticoperations"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/operation"
)

type m06Runtime struct {
	starts     atomic.Int32
	stops      atomic.Int32
	generation atomic.Uint64
	running    atomic.Bool
	fail       bool
}

func (r *m06Runtime) Start(context.Context) (uint64, error) {
	r.starts.Add(1)
	if r.fail {
		return 0, errors.New("synthetic sidecar failure")
	}
	r.running.Store(true)
	return r.generation.Add(1), nil
}
func (r *m06Runtime) Stop(context.Context) error {
	if r.running.Swap(false) {
		r.stops.Add(1)
	}
	return nil
}
func (r *m06Runtime) Replace(ctx context.Context) (uint64, error) {
	if err := r.Stop(ctx); err != nil {
		return 0, err
	}
	return r.Start(ctx)
}
func (r *m06Runtime) Generation() uint64    { return r.generation.Load() }
func (r *m06Runtime) Revision() uint64      { return r.generation.Load() }
func (*m06Runtime) SafetyQuarantined() bool { return false }

func m06Factories(t *testing.T, failed runtimecontrol.DriverID, disabled runtimecontrol.DriverID) map[runtimecontrol.DriverID]*m06Runtime {
	t.Helper()
	original := gatewayManagedSidecarDescriptorsFor
	t.Cleanup(func() { gatewayManagedSidecarDescriptorsFor = original })
	runtimes := map[runtimecontrol.DriverID]*m06Runtime{}
	for _, id := range []runtimecontrol.DriverID{managedSunSpecID, managedGrowattID} {
		runtimes[id] = &m06Runtime{fail: id == failed}
	}
	gatewayManagedSidecarDescriptorsFor = func(descriptors []runtimecontrol.Descriptor) []runtimecontrol.Descriptor {
		for i := range descriptors {
			id := descriptors[i].DriverID
			descriptors[i].Disposition = runtimecontrol.DispositionEnabled
			if id == disabled {
				descriptors[i].Disposition = runtimecontrol.DispositionDisabled
			}
			descriptors[i].Adapter = runtimecontrol.NewAdapter(func(_ context.Context, c runtimecontrol.Construction) (*m06Runtime, error) {
				if c.DriverID == disabled {
					t.Error("disabled adapter constructed")
				}
				if c.DriverID != id || c.NativeContract != descriptors[i].NativeContract || c.Direction != descriptors[i].Direction || len(c.Sources) != 1 || c.Sources[0] != descriptors[i].Sources[0] {
					t.Error("construction did not use frozen descriptor")
				}
				return runtimes[id], nil
			})
		}
		return descriptors
	}
	return runtimes
}

func m06Wait(t *testing.T, condition func() bool) {
	t.Helper()
	timer := time.NewTimer(60 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-timer.C:
			t.Fatal("timed out waiting for M06 condition")
		case <-ticker.C:
		}
	}
}

func TestM06ServiceStopClosesAdmittedSidecar(t *testing.T) {
	m06ServiceTransition(t, runtimecontrol.MethodStop)
}

func TestM06ServiceRestartStartsSuccessorSidecar(t *testing.T) {
	m06ServiceTransition(t, runtimecontrol.MethodRestart)
}

func m06ServiceTransition(t *testing.T, method runtimecontrol.Method) {
	t.Helper()
	natives := m06Factories(t, "", "")
	process := newRCtlEnv(t).start(rctlProcessOptions{})
	service := process.control.Service()
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	wait := func(want drivermanager.ObservedState, starts int32) runtimecontrol.DriverStatus {
		t.Helper()
		for {
			changed := service.EventNotify()
			status, err := service.Get(managedSunSpecID)
			if err != nil {
				t.Fatal(err)
			}
			if status.ObservedState == drivermanager.ObservedFailed {
				t.Fatalf("sidecar failed: %+v; starts=%d stops=%d running=%v", status, natives[managedSunSpecID].starts.Load(), natives[managedSunSpecID].stops.Load(), natives[managedSunSpecID].running.Load())
			}
			if status.ObservedState == want && natives[managedSunSpecID].starts.Load() == starts {
				return status
			}
			select {
			case <-changed:
			case <-ctx.Done():
				t.Fatalf("waiting for %s: %v", want, ctx.Err())
			}
		}
	}
	before := wait(drivermanager.ObservedRunning, 1)
	if _, err := service.Decide(ctx, method, runtimecontrol.Request{DriverID: managedSunSpecID, ExpectedRevision: before.DesiredRevision}); err != nil {
		t.Fatal(err)
	}
	wantState, wantStarts := drivermanager.ObservedStopped, int32(1)
	if method == runtimecontrol.MethodRestart {
		wantState, wantStarts = drivermanager.ObservedRunning, 2
	}
	wait(wantState, wantStarts)
	native := natives[managedSunSpecID]
	if native.stops.Load() != 1 || native.starts.Load() != wantStarts || native.running.Load() != (method == runtimecontrol.MethodRestart) {
		t.Fatalf("transition %s: starts=%d stops=%d running=%v", method, native.starts.Load(), native.stops.Load(), native.running.Load())
	}
}

func TestM06ProductionRegistrationFailureIsolationAndShutdown(t *testing.T) {
	natives := m06Factories(t, managedGrowattID, "")
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{})
	process.waitObserved(drivermanager.ObservedRunning)
	if _, err := heatingFactory().Registry(heatingInstanceKey); err != nil {
		t.Fatalf("primary owns no registry: %v", err)
	}
	m06Wait(t, func() bool {
		for _, r := range natives {
			if r.starts.Load() != 1 {
				return false
			}
		}
		return true
	})
	nativeIDs := []runtimecontrol.DriverID{primaryHeatingDriverID, heatingStatusID, managedSunSpecID, managedGrowattID, peerStatusID}
	counts := map[runtimecontrol.DriverID]int{}
	for _, entry := range process.lifecycle.List().Drivers {
		counts[entry.DriverID]++
	}
	if len(counts) != len(nativeIDs) {
		t.Fatalf("driver list = %v", counts)
	}
	for _, id := range nativeIDs {
		if counts[id] != 1 {
			t.Fatalf("%s listed %d times", id, counts[id])
		}
	}
	m06Wait(t, func() bool {
		failed, _ := process.control.Service().Get(managedGrowattID)
		healthy, _ := process.control.Service().Get(managedSunSpecID)
		return failed.ObservedState == drivermanager.ObservedFailed && healthy.ObservedState == drivermanager.ObservedRunning
	})
	if process.adapterStatus() == "" {
		t.Fatal("HTTP/GraphQL shell did not expose status")
	}
	if process.control.Service() == nil {
		t.Fatal("MCP lifecycle service unavailable after sidecar failure")
	}
	server, err := mcp.NewServer(registry.NewDeviceRegistry(nil), &rctlCountingInvoker{})
	if err != nil {
		t.Fatal(err)
	}
	if err := registerRuntimeControlMCPTools(server, process.control); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(rctlRPCBody("tools/call", rctlCallParams(mcp.RuntimeControlListTool, `{}`))))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	result, rpcErr := rctlDecodeRPC(t, response.Body.Bytes())
	if rpcErr != nil {
		t.Fatalf("ordinary MCP failed after sidecar failure: %+v", rpcErr)
	}
	tool := rctlDecodeTool(t, result)
	var list rctlWireList
	if tool.isError || json.Unmarshal(tool.data, &list) != nil {
		t.Fatalf("ordinary MCP list unavailable: %+v", tool)
	}
	wantIDs := make(map[string]bool, len(nativeIDs))
	for _, id := range nativeIDs {
		wantIDs[string(id)] = true
	}
	if len(list.Drivers) != len(wantIDs) {
		t.Fatalf("ordinary MCP listed %d drivers, want %d", len(list.Drivers), len(wantIDs))
	}
	for _, driver := range list.Drivers {
		if !wantIDs[driver.DriverID] {
			t.Fatalf("ordinary MCP listed unexpected or duplicate driver %q", driver.DriverID)
		}
		delete(wantIDs, driver.DriverID)
	}
	process.stop()
	for id, r := range natives {
		want := int32(1)
		if id == managedGrowattID {
			want = 0
		}
		if r.stops.Load() != want || r.running.Load() {
			t.Errorf("%s shutdown: closes=%d running=%t", id, r.stops.Load(), r.running.Load())
		}
	}
}

func TestM06DesiredStateSelection(t *testing.T) {
	natives := m06Factories(t, "", managedSunSpecID)
	env := newRCtlEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := runtimestate.New(runtimestate.Options{Path: env.statePath})
	if _, err := store.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.EagerPersistInstanceGUID(ctx, env.guid, runtimestate.IdentitySourceRuntimeState); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BootstrapControl(ctx, []runtimestate.ControlDriverConfig{{DriverID: primaryHeatingDriverID, Enabled: true}, {DriverID: string(managedSunSpecID), Enabled: true}, {DriverID: string(managedGrowattID), Enabled: true}, {DriverID: string(peerStatusID), Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	record, err := store.ControlDriver(string(managedGrowattID))
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.DecideControl(ctx, runtimestate.ControlStop, runtimestate.ControlRequest{DriverID: string(managedGrowattID), ExpectedRevision: record.DesiredRevision}, func(runtimestate.ControlPlanInput) (runtimestate.ControlPlan, *runtimestate.ControlRefusal) {
		return runtimestate.ControlPlan{Current: &runtimestate.ControlTransition{Kind: runtimestate.TransitionStop, Phase: runtimestate.PhasePending}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CommitControlWork(ctx, string(managedGrowattID), nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	process := env.start(rctlProcessOptions{})
	m06Wait(t, func() bool {
		view, _ := process.control.Service().Get(managedGrowattID)
		return view.ObservedState == drivermanager.ObservedStopped
	})
	stopped, _ := process.control.Service().Get(managedGrowattID)
	disabled, _ := process.control.Service().Get(managedSunSpecID)
	if stopped.DesiredState != runtimecontrol.DesiredStopped || stopped.ObservedState != drivermanager.ObservedStopped || disabled.Enabled || disabled.DesiredState != runtimecontrol.DesiredRunning {
		t.Fatalf("desired state changed: stopped=%+v disabled=%+v", stopped, disabled)
	}
	if natives[managedGrowattID].starts.Load() != 0 || natives[managedSunSpecID].starts.Load() != 0 {
		t.Fatal("stopped or disabled sidecar started")
	}
	process.stop()
}

func TestM06ReplacementDrainsAndNeverServesRetiredGeneration(t *testing.T) {
	native := &m06Runtime{}
	runtime := &managedSidecarRuntime{Runtime: native}
	manager, err := drivermanager.New(drivermanager.Config{Drivers: []drivermanager.DriverConfig{{ID: string(managedSunSpecID), Enabled: true, Runtime: runtime, Capabilities: []drivermanager.Capability{drivermanager.CapabilityRead}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = manager.Shutdown(ctx)
	}()
	entry := &managedSidecar{descriptor: runtimecontrol.Descriptor{DriverID: managedSunSpecID, Sources: []runtimecontrol.SourceID{"synthetic-source"}}, runtime: runtime, manager: manager}
	first := runtimecontrol.LifecycleCorrelation{DriverID: managedSunSpecID, SourceID: "synthetic-source", Epoch: "synthetic-first", Generation: 1, Sequence: 1}
	second := first
	second.Epoch = "synthetic-next"
	second.Sequence++
	if err := entry.Start(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	entered, release, readDone := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		readDone <- entry.with(context.Background(), func(drivermanager.Runtime) error {
			close(entered)
			<-release
			if !native.running.Load() {
				return errors.New("retired provider served")
			}
			return nil
		})
	}()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	outcome := entry.Stop(ctx, first)
	cancel()
	if outcome.NativeClosed || outcome.SemanticCleaned || native.stops.Load() != 0 {
		t.Fatal("shutdown claimed a join while a request held its lease")
	}
	if err := entry.with(context.Background(), func(drivermanager.Runtime) error { t.Error("withdrawn callback executed"); return nil }); err == nil {
		t.Fatal("withdrawn provider remained available")
	}
	if err := entry.Start(context.Background(), second); err == nil || native.starts.Load() != 1 {
		t.Fatal("successor overlapped draining predecessor")
	}
	close(release)
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	outcome = entry.Stop(ctx, first)
	if !outcome.NativeClosed || !outcome.SemanticCleaned {
		t.Fatal("joined predecessor did not close")
	}
	if err := entry.Start(ctx, second); err != nil {
		t.Fatal(err)
	}
	if err := entry.with(ctx, func(r drivermanager.Runtime) error {
		if r.Generation() != 2 {
			t.Errorf("served generation %d", r.Generation())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if outcome := entry.Stop(ctx, first); !outcome.NativeClosed || !outcome.SemanticCleaned || !native.running.Load() {
		t.Fatal("retired STOP affected current generation")
	}
	if err := entry.Start(ctx, first); err == nil {
		t.Fatal("retired START reopened")
	}
}

func TestM06NoDuplicateEagerStarts(t *testing.T) {
	files, _ := lifecycleCompositionSources(t, token.NewFileSet())
	forbidden := map[string]bool{"startModbusRuntime": true, "startGrowattBMSRS485Runtime": true, "newGatewaySunSpecLiveSmokeWorker": true}
	for _, file := range files {
		ast.Inspect(file.syntax, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				if id, ok := call.Fun.(*ast.Ident); ok && forbidden[id.Name] {
					t.Errorf("duplicate eager call in %s: %s", file.name, id.Name)
				}
			}
			return true
		})
	}
	data, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	for name := range forbidden {
		if strings.Contains(string(data), name+"(") {
			t.Errorf("main.go fallback: %s", name)
		}
	}
	cfg := ebusgateway.DefaultConfig()
	hub := newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(context.Background(), cfg, hub, rctlGUID, nil, nil)
	for _, s := range sidecars.entries {
		if s.runtime != nil {
			t.Fatalf("disabled %s constructed", s.descriptor.DriverID)
		}
	}
	if len(sidecars.registry.List().Drivers) != 3 {
		t.Fatal("disabled descriptor batch was not registered")
	}
}

func TestM06LifecycleCorrelationRejectsEveryFieldDrift(t *testing.T) {
	mutations := map[string]func(*runtimecontrol.LifecycleCorrelation){
		"DriverID":   func(c *runtimecontrol.LifecycleCorrelation) { c.DriverID = managedGrowattID },
		"SourceID":   func(c *runtimecontrol.LifecycleCorrelation) { c.SourceID = "other-source" },
		"Epoch":      func(c *runtimecontrol.LifecycleCorrelation) { c.Epoch = "other-epoch" },
		"Generation": func(c *runtimecontrol.LifecycleCorrelation) { c.Generation++ },
		"Sequence":   func(c *runtimecontrol.LifecycleCorrelation) { c.Sequence++ },
	}
	for field, mutate := range mutations {
		t.Run(field, func(t *testing.T) {
			native := &m06Runtime{}
			runtime := &managedSidecarRuntime{Runtime: native}
			manager, err := drivermanager.New(drivermanager.Config{Drivers: []drivermanager.DriverConfig{{ID: string(managedSunSpecID), Enabled: true, Runtime: runtime}}})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			defer func() { _ = manager.Shutdown(ctx) }()
			entry := &managedSidecar{descriptor: runtimecontrol.Descriptor{DriverID: managedSunSpecID, Sources: []runtimecontrol.SourceID{"synthetic-source"}}, manager: manager, runtime: runtime}
			key := runtimecontrol.LifecycleCorrelation{DriverID: managedSunSpecID, SourceID: "synthetic-source", Epoch: "synthetic-epoch", Generation: 1, Sequence: 1}
			if err := entry.Start(ctx, key); err != nil {
				t.Fatal(err)
			}
			changed := key
			mutate(&changed)
			if err := entry.Start(ctx, changed); err == nil {
				t.Fatalf("START accepted changed %s", field)
			}
			if field != "Sequence" {
				outcome := entry.Stop(ctx, changed)
				if outcome.NativeClosed || outcome.SemanticCleaned || native.stops.Load() != 0 || !native.running.Load() {
					t.Fatalf("STOP accepted changed %s", field)
				}
			}
			if err := entry.Start(ctx, key); err != nil || native.starts.Load() != 1 {
				t.Fatal("identical START was not idempotent")
			}
			if field == "Sequence" {
				outcome := entry.Stop(ctx, changed)
				if !outcome.NativeClosed || !outcome.SemanticCleaned || native.stops.Load() != 1 || native.running.Load() {
					t.Fatal("STOP refused the admitted generation with a new sequence")
				}
			}
			if outcome := entry.Stop(ctx, key); !outcome.NativeClosed || !outcome.SemanticCleaned {
				t.Fatal("original correlation failed to stop")
			}
		})
	}
}

func TestM06ConstructionFailureKeepsSiblingRegistered(t *testing.T) {
	natives := m06Factories(t, "", "")
	factory := gatewayManagedSidecarDescriptorsFor
	gatewayManagedSidecarDescriptorsFor = func(d []runtimecontrol.Descriptor) []runtimecontrol.Descriptor {
		d = factory(d)
		for i := range d {
			if d[i].DriverID == managedGrowattID {
				d[i].Adapter = runtimecontrol.NewAdapter(func(context.Context, runtimecontrol.Construction) (*m06Runtime, error) {
					return nil, errors.New("synthetic construction failure")
				})
			}
		}
		return d
	}
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{})
	m06Wait(t, func() bool {
		failed, _ := process.control.Service().Get(managedGrowattID)
		sibling, _ := process.control.Service().Get(managedSunSpecID)
		return failed.ObservedState == drivermanager.ObservedFailed && sibling.ObservedState == drivermanager.ObservedRunning
	})
	if natives[managedGrowattID].starts.Load() != 0 {
		t.Fatal("failed construction opened a native generation")
	}
	if len(process.lifecycle.List().Drivers) != 5 {
		t.Fatal("construction failure lost the configured descriptor")
	}
	process.stop()
}

func TestM06RegistrationRefusalKeepsSiblingsRunning(t *testing.T) {
	const healthy = managedSunSpecID
	for _, disabled := range []runtimecontrol.DriverID{"", managedGrowattID} {
		for _, source := range []runtimecontrol.SourceID{runtimecontrol.SourceID(healthy), "invalid source"} {
			t.Run(string(disabled)+"/"+string(source), func(t *testing.T) {
				natives := m06Factories(t, "", disabled)
				factory := gatewayManagedSidecarDescriptorsFor
				gatewayManagedSidecarDescriptorsFor = func(d []runtimecontrol.Descriptor) []runtimecontrol.Descriptor {
					d = factory(d)
					for i := range d {
						if d[i].DriverID == managedGrowattID {
							d[i].Sources = []runtimecontrol.SourceID{source}
						}
					}
					return d
				}
				sidecars := prepareManagedSidecars(context.Background(), ebusgateway.DefaultConfig(), nil, "", nil, nil)
				bindings := &managedSidecarBindings{sidecars: sidecars}
				if bindings.entry(managedGrowattID).withheld == nil {
					t.Fatal("bad source was admitted")
				}
				manager, err := drivermanager.New(drivermanager.Config{Drivers: sidecars.driverConfigs()})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = manager.Shutdown(context.Background()) }()
				sidecars.bind(manager)
				for _, id := range []runtimecontrol.DriverID{healthy} {
					if _, err := sidecars.registry.Binding(id); err != nil {
						t.Fatalf("healthy %s registration refused: %v", id, err)
					}
					entry := bindings.entry(id)
					key := runtimecontrol.LifecycleCorrelation{DriverID: id, Epoch: "synthetic-epoch", Generation: 1}
					if err := entry.Start(context.Background(), key); err != nil || natives[id].starts.Load() != 1 {
						t.Fatalf("healthy %s did not start: %v", id, err)
					}
				}
				if natives[managedGrowattID].starts.Load() != 0 {
					t.Fatal("refused Growatt opened a runtime")
				}
			})
		}
	}
}

type m06LeaseFailureRuntime struct {
	m06Runtime
	setupErr error
}

func (r *m06LeaseFailureRuntime) prepareManagedLease(context.Context, uint64, *managedSidecarLease) error {
	return r.setupErr
}

func TestM06LeaseSetupFailureIsReturnedAndNativeStopped(t *testing.T) {
	setupErr := errors.New("synthetic generation refused")
	native := &m06LeaseFailureRuntime{setupErr: setupErr}
	runtime := &managedSidecarRuntime{Runtime: native}
	generation, err := runtime.Start(context.Background())
	if !errors.Is(err, setupErr) || generation != 0 || native.stops.Load() != 1 || native.running.Load() || runtime.active.Load() != nil || runtime.current != nil {
		t.Fatalf("lease refusal: generation=%d err=%v stops=%d active=%v", generation, err, native.stops.Load(), runtime.active.Load())
	}
}

// A host endpoint that never answers fails its own start only: the sidecar
// keeps running, and the host and the manager both shut down.
func TestM06FailedHostStartThenShutdownKeepsSiblingsRunning(t *testing.T) {
	siblings := h08FakeSiblings(t)
	offline := h08OfflineAddress(t)
	process := newRCtlEnv(t).start(rctlProcessOptions{config: func(cfg *ebusgateway.Config) {
		cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: "tcp://" + offline, DialTimeout: time.Second}
	}})
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{
		managedSunSpecID: drivermanager.ObservedBackoff, managedGrowattID: drivermanager.ObservedRunning,
	})
	for id, sibling := range siblings {
		if !sibling.running.Load() || sibling.stops.Load() != 0 {
			t.Fatalf("failed host start affected sibling %s", id)
		}
	}
	process.stop()
	for id, sibling := range siblings {
		if sibling.running.Load() || sibling.stops.Load() != 1 {
			t.Fatalf("sibling %s did not close exactly once", id)
		}
	}
}

// TestManagedSidecarRegistersFieldbusContractNames checks the boundary
// between the configured host instances and the retained sidecar registry.
func TestManagedSidecarRegistersFieldbusContractNames(t *testing.T) {
	cfg := useGatewayFlags(t, combinedFieldbusFlags(t, nil)...)
	sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), "", nil, nil)
	for _, d := range sidecars.registry.List().Drivers {
		if strings.HasPrefix(d.NativeContract.Contract, "CX") {
			t.Errorf("%s registers a work-item contract name %q", d.DriverID, d.NativeContract.Contract)
		}
		for _, id := range fieldbusStatusIDs() {
			if d.DriverID == id {
				t.Errorf("old sidecar registered: %s", d.DriverID)
			}
		}
	}
	instances, refused := configuredFieldbusInstances(declaredFieldbusInstances(flag.CommandLine))
	if len(refused) != 0 || len(instances) != 3 {
		t.Fatalf("host instances = %v, refusals = %v", instances, refused)
	}
}

// A Wall Connector setting that arrives while the line is in use by a read waits
// for it, is then written once and is confirmed by its readback. One whose time
// runs out while it waits is never written.
func TestComposedWallConnectorSettingWaitsForARunningRead(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	for _, test := range []struct {
		name    string
		timeout time.Duration
		writes  int
	}{{"written_once_after_the_read", 5 * time.Second, 1}, {"expired_while_waiting", 300 * time.Millisecond, 0}} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				opened, _, surface, wire := startWallConnector(t, endpoint, fixture.flags(t, nil), map[string][][]byte{fixture.Primary.Path: frames}, "")
				time.Sleep(time.Second)
				synctest.Wait()
				stream := wire.opened(t, fixture.Primary.Path, 1)
				// The write of 16 A for 900 seconds, which the device echoes, and
				// the limit reply that reports it from then on.
				const set = "10640e320cca01090a0708101084071800d20a"
				echo := decodeWallConnectorFrame(t, set)
				readback := decodeWallConnectorFrame(t, "10640e320ce201090a050810108407102035ab")
				// Hold the reply of the next periodic vitals read.
				read, reply := hex.EncodeToString(frames[3]), frames[4]
				stream.mu.Lock()
				stream.replies[set] = echo
				stream.replies[hex.EncodeToString(frames[len(frames)-2])] = readback
				stream.delayReplyTo = read
				stream.mu.Unlock()
				held := func() bool {
					stream.mu.Lock()
					defer stream.mu.Unlock()
					return stream.heldReply != nil
				}
				for range 600 {
					if held() {
						break
					}
					time.Sleep(100 * time.Millisecond)
					synctest.Wait()
				}
				if !held() {
					t.Fatal("no periodic read is on the line")
				}
				requests := func() []string {
					stream.mu.Lock()
					defer stream.mu.Unlock()
					return slices.Clone(stream.requests)
				}
				// The setting request is the only one that carries message field 25.
				writes := func() (n int) {
					for _, request := range requests() {
						if strings.Contains(request, "ca01") {
							n++
						}
					}
					return n
				}

				snapshot := wallConnectorSnapshot(t, surface, fixture.Primary.Asset).Snapshot
				index := slices.IndexFunc(snapshot.Capabilities, func(c semreg.CapabilityInstance) bool {
					return c.Definition.ID == "evse.capability.set_allocated_current"
				})
				if index < 0 {
					t.Fatal("no allocated current setter is published")
				}
				capability := snapshot.Capabilities[index]
				request := semanticoperations.Request{
					AssetID: fixture.Primary.Asset, BindingID: capability.BindingID, CapabilityInstanceID: capability.InstanceID,
					Operation: semreg.DefinitionRef{Pack: capability.Definition.Pack, ID: "evse.operation.set_allocated_current", Version: "1.0.0"},
					Arguments: []semreg.TypedField{{ID: "evse.limit.allocated_current", Value: semreg.Value{Kind: semreg.ValueQuantity,
						Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: "16"}, Unit: "unit.ampere"}}}},
					ExpectedSemanticRevision:           snapshot.Revisions.Semantic,
					ExpectedCapabilityRevision:         snapshot.Revisions.Capabilities,
					ExpectedCapabilityInstanceRevision: capability.Revision,
					ExpectedSourceEpochID:              capability.SourceEpochID,
					ExpectedDriverGeneration:           capability.DriverGeneration,
					Preconditions:                      []operation.Precondition{},
					Timeout:                            test.timeout,
				}
				before := len(requests())
				var result semanticoperations.Result
				var routeErr error
				done := make(chan struct{})
				go func() {
					defer close(done)
					result, routeErr = (&hostSemanticOperationRouter{tree: opened.site.Tree}).Route(t.Context(), request)
				}()
				synctest.Wait()
				returned := func() bool {
					select {
					case <-done:
						return true
					default:
						return false
					}
				}
				if returned() || len(requests()) != before {
					t.Fatalf("the setting did not wait for the read: returned %v, %+v, %v", returned(), result, routeErr)
				}
				// Both waits end inside the one second response timeout of the read.
				time.Sleep(500 * time.Millisecond)
				synctest.Wait()
				if expired := test.writes == 0; returned() != expired || len(requests()) != before {
					t.Fatalf("while the read holds the line: returned %v, %d requests after %d", returned(), len(requests()), before)
				}
				if got := writes(); got != 0 {
					t.Fatalf("the device was written while the read held the line: %d", got)
				}
				stream.releaseHeldReply(t, reply)
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if !returned() || routeErr != nil {
					t.Fatalf("the setting did not return: %v", routeErr)
				}
				if got := writes(); got != test.writes {
					t.Fatalf("the device was written %d times, want %d: %+v, requests %v", got, test.writes, result, requests()[before:])
				}
				sent := requests()[before:]
				exact := 0
				for _, request := range sent {
					if request == set {
						exact++
					}
				}
				if exact != test.writes {
					t.Fatalf("the 16 A write was sent %d times, want %d: %v", exact, test.writes, sent)
				}
				want := operation.DeliveryNotSent
				if test.writes == 1 {
					want = operation.DeliverySent
					if result.ReadbackRelation == nil || *result.ReadbackRelation != operation.ReadbackConfirms ||
						result.KernelOutcome == nil || *result.KernelOutcome != operation.OutcomeApplied {
						d, _ := json.Marshal(result)
						t.Fatalf("the write was not confirmed by its readback: %s", d)
					}
				}
				if result.Delivery == nil || *result.Delivery != want {
					d, _ := json.Marshal(result)
					t.Fatalf("delivery evidence does not match the wire, want %s: %s", want, d)
				}
			})
		})
	}
}

// A Wall Connector charging permission states its end on clock.utc. One that
// states it on another clock is refused with that reason before anything is
// sent; the same permission on clock.utc is written once.
func TestComposedWallConnectorPermissionEndNeedsTheUTCClock(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	synctest.Test(t, func(t *testing.T) {
		opened, _, surface, wire := startWallConnector(t, endpoint, fixture.flags(t, nil), map[string][][]byte{fixture.Primary.Path: frames}, "")
		time.Sleep(time.Second)
		synctest.Wait()
		stream := wire.opened(t, fixture.Primary.Path, 1)
		// The write of 16 A for 900 seconds, which the device echoes, and the
		// limit reply that reports it from then on.
		const set = "10640e320cca01090a0708101084071800d20a"
		echo := decodeWallConnectorFrame(t, set)
		readback := decodeWallConnectorFrame(t, "10640e320ce201090a050810108407102035ab")
		stream.mu.Lock()
		stream.replies[set] = echo
		stream.replies[hex.EncodeToString(frames[len(frames)-2])] = readback
		stream.mu.Unlock()
		// The setting request is the only one that carries message field 25.
		writes := func() (sent []string) {
			stream.mu.Lock()
			defer stream.mu.Unlock()
			for _, request := range stream.requests {
				if strings.Contains(request, "ca01") {
					sent = append(sent, request)
				}
			}
			return sent
		}
		for _, test := range []struct {
			clock semreg.DefinitionID
			want  []string
		}{{"wall.utc", nil}, {"clock.utc", []string{set}}} {
			snapshot := wallConnectorSnapshot(t, surface, fixture.Primary.Asset).Snapshot
			index := slices.IndexFunc(snapshot.Capabilities, func(c semreg.CapabilityInstance) bool {
				return c.Definition.ID == "evse.capability.set_supply"
			})
			if index < 0 {
				t.Fatal("no supply setter is published")
			}
			capability := snapshot.Capabilities[index]
			until := semreg.TimePoint{ClockID: test.clock, UncertaintyNS: "0",
				UnixNanoseconds: semreg.Int64(strconv.FormatInt(time.Now().Add(time.Hour).UnixNano(), 10))}
			result, err := (&hostSemanticOperationRouter{tree: opened.site.Tree}).Route(t.Context(), semanticoperations.Request{
				AssetID: fixture.Primary.Asset, BindingID: capability.BindingID, CapabilityInstanceID: capability.InstanceID,
				Operation: semreg.DefinitionRef{Pack: capability.Definition.Pack, ID: "evse.operation.set_supply", Version: "1.0.0"},
				Arguments: []semreg.TypedField{
					{ID: "evse.limit.allocated_current", Value: semreg.Value{Kind: semreg.ValueQuantity,
						Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: "16"}, Unit: "unit.ampere"}}},
					{ID: "evse.limit.charging_enabled_until", Value: semreg.Value{Kind: semreg.ValueTime, Time: &until}},
					{ID: "evse.status.supply", Value: semreg.Value{Kind: semreg.ValueSymbol,
						Symbol: &semreg.Symbol{Namespace: "evse.status.supply", Token: "charging_enabled", Known: true}}},
				},
				ExpectedSemanticRevision:           snapshot.Revisions.Semantic,
				ExpectedCapabilityRevision:         snapshot.Revisions.Capabilities,
				ExpectedCapabilityInstanceRevision: capability.Revision,
				ExpectedSourceEpochID:              capability.SourceEpochID,
				ExpectedDriverGeneration:           capability.DriverGeneration,
				Preconditions:                      []operation.Precondition{},
				Timeout:                            5 * time.Second,
			})
			if err != nil {
				t.Fatalf("%s: %v", test.clock, err)
			}
			time.Sleep(10 * time.Second)
			synctest.Wait()
			answer, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			if got := writes(); !slices.Equal(got, test.want) {
				t.Fatalf("%s: written %v, want %v: %s", test.clock, got, test.want, answer)
			}
			want := operation.DeliverySent
			if test.want == nil {
				want = operation.DeliveryNotSent
				const reason = "evse.limit.charging_enabled_until is not a UTC time"
				if result.Reason == nil || *result.Reason != "semantic.operation.reason.no_contact" ||
					result.CompoundExecution == nil || len(result.CompoundExecution.Steps) != 1 ||
					result.CompoundExecution.Steps[0].Attempted || result.CompoundExecution.Steps[0].Reason != reason {
					t.Fatalf("%s: refused without its reason: %s", test.clock, answer)
				}
			}
			if result.Delivery == nil || *result.Delivery != want {
				t.Fatalf("%s: delivery evidence does not match the wire, want %s: %s", test.clock, want, answer)
			}
		}
	})
}
