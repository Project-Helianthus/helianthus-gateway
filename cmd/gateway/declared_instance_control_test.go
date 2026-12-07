package main

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

func TestDeclaredInstanceStartStopRestart(t *testing.T) {
	for _, test := range []struct {
		tool     string
		method   life.Method
		before   life.ObservedState
		observed life.ObservedState
		desired  runtimecontrol.DesiredState
	}{
		{mcp.RuntimeControlStartTool, life.MethodStart, life.ObservedStopped, life.ObservedRunning, runtimecontrol.DesiredRunning},
		{mcp.RuntimeControlStopTool, life.MethodStop, life.ObservedRunning, life.ObservedStopped, runtimecontrol.DesiredStopped},
		{mcp.RuntimeControlRestartTool, life.MethodRestart, life.ObservedRunning, life.ObservedRunning, runtimecontrol.DesiredRunning},
	} {
		t.Run(test.tool, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
			defer cancel()
			path := filepath.Join(t.TempDir(), "runtime_state.json")
			instance := declaredControlTestInstance("family.sample", "primary")
			if test.before == life.ObservedStopped {
				disabled := instance
				disabled.Enabled = false
				_, closeHost := startDeclaredControlTestHost(t, ctx, path, disabled)
				closeHost()
			}
			host, _ := startDeclaredControlTestHost(t, ctx, path, instance)
			ref := hostInstanceRef(instance)
			before := waitForGatewayHostState(t, ctx, host, ref, test.before)
			var attempts int
			var accepted life.DesiredView
			setDesired := host.declarations.setDesired
			host.declarations.setDesired = func(ctx context.Context, gotRef life.Ref, method life.Method, revision life.DesiredRevision) (life.DesiredView, error) {
				attempts++
				if gotRef != ref || method != test.method || revision != before.DesiredRevision {
					t.Errorf("host request = %s %s at %d, want %s %s at %d", method, gotRef, revision, test.method, ref, before.DesiredRevision)
				}
				view, err := setDesired(ctx, gotRef, method, revision)
				accepted = view
				return view, err
			}
			call := serveDeclaredControlTestHost(t, host)
			revision := getDeclaredInstanceTest(t, call, string(instance.statusID)).DesiredRevision
			result := call(test.tool, rctlMutationArgs(instance.statusID, revision))
			if attempts != 1 {
				t.Fatalf("%s made %d host decisions, want one", test.tool, attempts)
			}
			rctlWantDesired(t, test.tool, result, test.desired, uint64(accepted.DesiredRevision))
			after, err := host.site.Snapshot(ref)
			if err != nil {
				t.Fatal(err)
			}
			if accepted.DesiredState != life.DesiredState(test.desired) || after.DesiredState != accepted.DesiredState ||
				after.DesiredRevision != accepted.DesiredRevision || after.DesiredRevision <= before.DesiredRevision {
				t.Fatalf("host decision did not advance to %s: before %+v, after %+v", test.desired, before, after)
			}
			for {
				status, changed, err := host.site.Watch(ref)
				if err != nil {
					t.Fatal(err)
				}
				if status.ObservedState == test.observed && (test.observed != life.ObservedRunning || status.Epoch != before.Epoch) {
					break
				}
				select {
				case <-changed:
				case <-ctx.Done():
					t.Fatalf("host did not reach %s after %s: %+v", test.observed, test.tool, status)
				}
			}
		})
	}
}

func TestDeclaredInstanceNewOnExistingSiteStartsOnRequest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	path := filepath.Join(t.TempDir(), "runtime_state.json")
	first := declaredControlTestInstance("family.sample", "first")
	second := declaredControlTestInstance(first.Kind, "second")
	host, closeHost := startDeclaredControlTestHost(t, ctx, path, first)
	firstRef := hostInstanceRef(first)
	waitForGatewayHostState(t, ctx, host, firstRef, life.ObservedRunning)
	closeHost()

	host, _ = startDeclaredControlTestHost(t, ctx, path, first, second)
	firstBefore := waitForGatewayHostState(t, ctx, host, firstRef, life.ObservedRunning)
	call := serveDeclaredControlTestHost(t, host)
	list := listDeclaredInstanceTest(t, call)
	i := slices.IndexFunc(list.Drivers, func(entry rctlWireDriver) bool { return entry.DriverID == string(second.statusID) })
	if i < 0 {
		t.Fatalf("second declaration missing from list: %+v", list)
	}
	listed := list.Drivers[i]
	if !listed.Enabled || listed.DesiredState != "STOPPED" || listed.ObservedState != "STOPPED" {
		t.Fatalf("new declaration on existing site = %+v, want enabled and STOPPED", listed)
	}
	result := call(mcp.RuntimeControlStartTool, rctlMutationArgs(second.statusID, listed.DesiredRevision))
	if result.isError {
		t.Fatalf("start new declaration = %s %q", result.code, result.message)
	}
	after := waitForGatewayHostState(t, ctx, host, hostInstanceRef(second), life.ObservedRunning)
	if after.DesiredRevision <= life.DesiredRevision(rctlRevision(t, listed.DesiredRevision)) {
		t.Fatalf("new declaration did not advance its revision: %+v", after)
	}
	rctlWantDesired(t, "start new declaration", result, runtimecontrol.DesiredRunning, uint64(after.DesiredRevision))
	if current, err := host.site.Snapshot(firstRef); err != nil || current.Epoch != firstBefore.Epoch || current.DesiredRevision != firstBefore.DesiredRevision {
		t.Fatalf("starting second instance changed first: before %+v, after %+v, error %v", firstBefore, current, err)
	}
}

func TestDeclaredInstanceStaleRevisionIsRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	path := filepath.Join(t.TempDir(), "runtime_state.json")
	instance := declaredControlTestInstance("family.sample", "primary")
	unmatched := declaredControlTestInstance("family.unmatched", instance.Instance)
	host, _ := startDeclaredControlTestHost(t, ctx, path, instance, unmatched)
	ref := hostInstanceRef(instance)
	waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)
	call := serveDeclaredControlTestHost(t, host)
	stale := getDeclaredInstanceTest(t, call, string(instance.statusID)).DesiredRevision
	stop := call(mcp.RuntimeControlStopTool, rctlMutationArgs(instance.statusID, stale))
	if stop.isError {
		t.Fatalf("stop declaration = %s %q", stop.code, stop.message)
	}
	current := waitForGatewayHostState(t, ctx, host, ref, life.ObservedStopped)
	want, err := json.Marshal(life.DesiredView{DesiredState: current.DesiredState, DesiredRevision: current.DesiredRevision})
	if err != nil {
		t.Fatal(err)
	}
	result := call(mcp.RuntimeControlStartTool, rctlMutationArgs(instance.statusID, stale))
	if !result.isError || result.code != "REVISION_CONFLICT" || !result.retriable || string(result.data) != string(want) {
		t.Fatalf("stale START = %s (retriable %t), data %s; want REVISION_CONFLICT and %s", result.code, result.retriable, result.data, want)
	}
	if after := getDeclaredInstanceTest(t, call, string(instance.statusID)); after.DesiredState != "STOPPED" || rctlRevision(t, after.DesiredRevision) != uint64(current.DesiredRevision) {
		t.Fatalf("stale request changed the declaration: %+v", after)
	}

	_, err = host.site.SetDesired(ctx, hostInstanceRef(unmatched), life.MethodStart, current.DesiredRevision)
	var refusal *life.Refusal
	if !errors.As(err, &refusal) || refusal.Code != life.RefusalNotFound {
		t.Fatalf("host decision for unmatched declaration = %v, want NOT_FOUND", err)
	}
	result = call(mcp.RuntimeControlStartTool, rctlMutationArgs(unmatched.statusID, strconv.FormatUint(uint64(current.DesiredRevision), 10)))
	if !result.isError || result.code != string(refusal.Code) || result.retriable != refusal.Retryable() || string(result.data) != "null" {
		t.Fatalf("START for unmatched declaration = %+v, want %v and no data", result, refusal)
	}
}

func declaredControlTestInstance(kind, instance string) gatewayHostInstance {
	config := gatewayHostInstance{Kind: kind, Instance: instance, Enabled: true}
	config.statusID = runtimecontrol.DriverID(declaredInstanceTestID(hostInstanceRef(config)))
	return config
}

func startDeclaredControlTestHost(t *testing.T, ctx context.Context, path string, instances ...gatewayHostInstance) (*gatewayHost, func()) {
	t.Helper()
	host, err := openGatewayHost(ctx, path, instances, gatewayHostTestFactory{kind: "family.sample"})
	if err != nil {
		t.Fatal(err)
	}
	closeHost := sync.OnceFunc(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Errorf("close host: %v", err)
		}
	})
	t.Cleanup(closeHost)
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return host, closeHost
}

func serveDeclaredControlTestHost(t *testing.T, host *gatewayHost) func(string, string) rctlToolResult {
	t.Helper()
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	return serveDeclaredInstanceTools(t, &gatewayRuntimeControl{service: &runtimecontrol.Service{}})
}
