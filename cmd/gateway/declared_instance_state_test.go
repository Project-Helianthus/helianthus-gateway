package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestRuntimeListShowsAcceptedDeclaredInstance(t *testing.T) {
	first := referenceFieldbusInstance(t)
	var second gatewayHostInstance
	if err := json.Unmarshal(fieldbusInstanceDocuments(t)[1].Instance, &second); err != nil {
		t.Fatal(err)
	}
	var configured []gatewayHostInstance
	if err := json.Unmarshal(readHostDeclarations(t, "read.json"), &configured); err != nil || len(configured) != 1 {
		t.Fatalf("host declaration fixture = %v, %v", configured, err)
	}

	const runningKey, failedKey, unmatchedKind = "declared-first", "declared-second", "unmatched"
	hostRunning := life.Ref{Driver: driver.DriverKind(first.Kind), Instance: runningKey}
	hostFailed := life.Ref{Driver: hostRunning.Driver, Instance: failedKey}
	hostOtherKind := life.Ref{Driver: driver.DriverKind(configured[0].Kind), Instance: runningKey}
	unmatched := life.Ref{Driver: unmatchedKind, Instance: runningKey}
	fieldbusFailed := life.Ref{Driver: hostRunning.Driver, Instance: driver.InstanceKey(second.Instance)}

	hostInput := fmt.Sprintf(`[
		{"kind":%q,"instance":%q,"transport":{"interface":"host-a"},"options":%s},
		{"kind":%q,"instance":%q,"transport":{"interface":"host-b"},"options":%s},
		{"kind":%q,"instance":%q,"transport":%s,"options":%s},
		{"kind":%q,"instance":%q,"transport":{},"options":{}},
		{"kind":%q,"instance":%q,"transport":{"interface":"host-c"},"options":%s}
	]`, hostRunning.Driver, hostRunning.Instance, first.Options,
		hostFailed.Driver, hostFailed.Instance, first.Options,
		hostOtherKind.Driver, hostOtherKind.Instance, configured[0].Transport, configured[0].Options,
		unmatched.Driver, unmatched.Instance, first.Kind, first.Instance, first.Options)
	valid := fmt.Sprintf(`{"interface":"declared-a","options":%s}`, first.Options)
	invalid := fmt.Sprintf(`{"interface":"declared-b","options":{"profile":%q,"cache_age":0}}`, first.Instance)
	for _, tc := range []struct {
		name, entries, refusedID string
	}{
		{"accepted first", valid + "," + invalid, "fieldbus.entry.2"},
		{"refused first", invalid + "," + valid, "fieldbus.entry.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fieldbusInput := fmt.Sprintf(`[%s,{"interface":"declared-c","options":%s},
				{"interface":"declared-d","options":{"profile":"unsupported-profile"}},
				{"interface":"declared-e","options":{"profile":"unsupported-profile"}}]`, tc.entries, second.Options)
			call, host := serveDeclaredInstanceTest(t, []life.Ref{fieldbusFailed, hostFailed, hostOtherKind},
				"-fieldbus-instances="+fieldbusInput, "-host-instances="+hostInput)

			runningID := "fieldbus.profile." + first.Instance
			want := []struct{ id, state, reason string }{
				{runningID, "RUNNING", "NONE"},
				{"fieldbus.profile." + second.Instance, "FAILED", "PROVIDER_UNAVAILABLE"},
				{declaredInstanceTestID(hostRunning), "RUNNING", "NONE"},
				{declaredInstanceTestID(hostFailed), "FAILED", "PROVIDER_UNAVAILABLE"},
				{declaredInstanceTestID(hostOtherKind), "FAILED", "PROVIDER_UNAVAILABLE"},
				{declaredInstanceTestID(unmatched), "FAILED", "CONFIG_INVALID"},
				{declaredInstanceTestID(life.Ref{Driver: driver.DriverKind(first.Kind), Instance: driver.InstanceKey(first.Instance)}), "FAILED", "CONFIG_INVALID"},
				{tc.refusedID, "FAILED", "CONFIG_INVALID"},
				{"fieldbus.profile.unsupported-profile", "FAILED", "CONFIG_INVALID"},
			}
			list := listDeclaredInstanceTest(t, call)
			var declarationCount int
			for i, entry := range list.Drivers {
				if i > 0 && list.Drivers[i-1].DriverID >= entry.DriverID {
					t.Fatalf("runtime list contains a duplicate or unsorted entry for %s", entry.DriverID)
				}
				if strings.HasPrefix(entry.DriverID, "fieldbus.") || strings.HasPrefix(entry.DriverID, "host.") {
					declarationCount++
				}
			}
			if declarationCount != len(want) {
				t.Errorf("runtime list has %d declared entries, want %d", declarationCount, len(want))
			}
			for _, expected := range want {
				i := slices.IndexFunc(list.Drivers, func(entry rctlWireDriver) bool { return entry.DriverID == expected.id })
				if i == -1 {
					t.Errorf("runtime list is missing %s (%s / %s)", expected.id, expected.state, expected.reason)
					continue
				}
				if got := list.Drivers[i]; got.ObservedState != expected.state || got.Reason != expected.reason {
					t.Errorf("runtime list %s = %s / %s, want %s / %s", expected.id, got.ObservedState, got.Reason, expected.state, expected.reason)
				}
				if got := getDeclaredInstanceTest(t, call, expected.id); got.ObservedState != expected.state || got.Reason != expected.reason {
					t.Errorf("runtime get %s = %s / %s, want %s / %s", expected.id, got.ObservedState, got.Reason, expected.state, expected.reason)
				}
			}
			if t.Failed() {
				return
			}
			for id, ref := range map[string]life.Ref{
				runningID:                           {Driver: hostRunning.Driver, Instance: driver.InstanceKey(first.Instance)},
				declaredInstanceTestID(hostRunning): hostRunning,
			} {
				entry := getDeclaredInstanceTest(t, call, id)
				before, err := host.site.Snapshot(ref)
				if err != nil {
					t.Fatal(err)
				}
				for _, tool := range []string{mcp.RuntimeControlStopTool, mcp.RuntimeControlStartTool, mcp.RuntimeControlRestartTool} {
					result := call(tool, rctlMutationArgs(runtimecontrol.DriverID(id), entry.DesiredRevision))
					if !result.isError || result.code != "FAILED_PRECONDITION" || result.message != "instance follows the host" || result.retriable {
						t.Errorf("%s %s = %+v, want the host lifecycle refusal", tool, id, result)
					}
				}
				after, err := host.site.Snapshot(ref)
				if err != nil || after.ObservedState != life.ObservedRunning || after.Generation != before.Generation || after.DesiredRevision != before.DesiredRevision {
					t.Errorf("host state changed after refusal: before %+v, after %+v, error %v", before, after, err)
				}
			}
		})
	}
	t.Run("fixed families", func(t *testing.T) {
		call, _ := serveDeclaredInstanceTest(t, nil, combinedFieldbusFlags(t, nil)...)
		list := listDeclaredInstanceTest(t, call)
		for _, id := range fieldbusStatusIDs {
			i := slices.IndexFunc(list.Drivers, func(entry rctlWireDriver) bool { return entry.DriverID == string(id) })
			if i == -1 || list.Drivers[i].ObservedState != "RUNNING" || list.Drivers[i].Reason != "NONE" {
				t.Errorf("runtime list missing the running fixed declaration %s", id)
			}
		}
	})
}

func declaredInstanceTestID(ref life.Ref) string {
	key, _ := json.Marshal([2]string{string(ref.Driver), string(ref.Instance)})
	return fmt.Sprintf("host.instance.%x", sha256.Sum256(key))
}

func listDeclaredInstanceTest(t *testing.T, call func(string, string) rctlToolResult) rctlWireList {
	t.Helper()
	result := call(mcp.RuntimeControlListTool, `{}`)
	var list rctlWireList
	if result.isError || json.Unmarshal(result.data, &list) != nil {
		t.Fatalf("runtime list = %+v", result)
	}
	return list
}

func getDeclaredInstanceTest(t *testing.T, call func(string, string) rctlToolResult, id string) rctlWireDriver {
	t.Helper()
	result := call(mcp.RuntimeControlGetTool, fmt.Sprintf(`{"DriverID":%q}`, id))
	var view struct {
		Driver rctlWireDriver `json:"driver"`
	}
	if result.isError || json.Unmarshal(result.data, &view) != nil || view.Driver.DriverID != id {
		t.Fatalf("runtime get %s = %+v", id, result)
	}
	return view.Driver
}

func serveDeclaredInstanceTest(t *testing.T, unavailable []life.Ref, args ...string) (func(string, string) rctlToolResult, *gatewayHost) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	t.Cleanup(cancel)
	cfg, fs := parseGatewayFlagSet(t, args...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	env, hub := newRCtlEnv(t), newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(ctx, cfg, hub, env.guid, nil, nil)
	factories := gatewayDriverFactories()
	for i, factory := range factories {
		factories[i] = declaredInstanceTestFactory{Factory: factory, unavailable: unavailable}
	}
	host, err := openGatewayHost(ctx, env.statePath, sidecars.hostInstances, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for _, ref := range unavailable {
		waitForGatewayHostState(t, ctx, host, ref, life.ObservedFailed)
	}
	for _, plan := range host.site.Runtime().Plan().Instances {
		if plan.Enabled && !slices.Contains(unavailable, plan.Ref) {
			waitForGatewayHostState(t, ctx, host, plan.Ref, life.ObservedRunning)
		}
	}
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	store := runtimestate.New(runtimestate.Options{Path: env.statePath})
	if _, err := store.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.EagerPersistInstanceGUID(ctx, env.guid, runtimestate.IdentitySourceCLIOverride); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	control := startGatewayRuntimeControl(ctx, gatewayRuntimeControlOptions{Sidecars: sidecars, Store: store, Hub: hub, InstanceGUID: env.guid})
	t.Cleanup(func() {
		if err := control.CloseAdmission(context.Background()); err != nil {
			t.Error(err)
		}
	})
	service := control.Service()
	if service == nil {
		t.Fatal("runtime control service did not start")
	}
	env.waitFor("declaration refusals", func() bool {
		for _, entry := range service.List().Drivers {
			if strings.HasPrefix(string(entry.DriverID), "fieldbus.") || strings.HasPrefix(string(entry.DriverID), "host.") {
				if entry.ObservedState != drivermanager.ObservedFailed {
					return false
				}
			}
		}
		return true
	})
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := registerRuntimeControlMCPTools(server, control); err != nil {
		t.Fatal(err)
	}
	return func(name, args string) rctlToolResult {
		t.Helper()
		request := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(rctlRPCBody("tools/call", rctlCallParams(name, args))))
		response := httptest.NewRecorder()
		server.Handler().ServeHTTP(response, request)
		result, rpcErr := rctlDecodeRPC(t, response.Body.Bytes())
		if rpcErr != nil {
			t.Fatalf("%s: %+v", name, rpcErr)
		}
		return rctlDecodeTool(t, result)
	}, host
}

type declaredInstanceTestFactory struct {
	driver.Factory
	unavailable []life.Ref
}

func (f declaredInstanceTestFactory) Construct(_ context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	ref := life.Ref{Driver: plan.Driver, Instance: plan.Instance}
	return declaredInstanceTestRuntime{open: func() error {
		if slices.Contains(f.unavailable, ref) {
			return life.ErrUnavailable
		}
		return nil
	}}, nil
}

type declaredInstanceTestRuntime struct {
	gatewayHostTestInstance
	open func() error
}

func (r declaredInstanceTestRuntime) Start(context.Context, driver.Session) error {
	return r.open()
}
