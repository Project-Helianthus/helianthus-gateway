package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestDeclaredInstanceRuntimeRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	fixture := referenceFieldbusInstance(t)
	input := fmt.Sprintf(`[{"interface":"fixture-missing","options":%s},
		{"interface":"fixture-refused","options":{"profile":"unsupported-profile"}}]`, fixture.Options)
	cfg, flags := parseGatewayFlagSet(t, "-fieldbus-instances="+input)
	previous := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = previous })
	env, hub := newRCtlEnv(t), newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(ctx, cfg, hub, env.guid, nil, nil)
	var startCount atomic.Int32
	factories := gatewayDriverFactories()
	factories[0] = declaredRecoveryFactory{Factory: factories[0], start: func() error {
		switch startCount.Add(1) {
		case 1:
			return declaredRecoveryOpenError{}
		case 2:
			return nil
		default:
			return life.ErrUnavailable
		}
	}}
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
	control := startGatewayRuntimeControl(ctx, gatewayRuntimeControlOptions{Sidecars: sidecars, Store: store, Hub: hub, InstanceGUID: env.guid, Disabled: true})
	t.Cleanup(func() {
		if err := control.CloseAdmission(context.Background()); err != nil {
			t.Error(err)
		}
	})
	service := control.Service()
	if service == nil {
		t.Fatal("runtime control service did not start")
	}
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := registerRuntimeControlMCPTools(server, control); err != nil {
		t.Fatal(err)
	}
	call := func(name, args string, response any) {
		t.Helper()
		request := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(rctlRPCBody("tools/call", rctlCallParams(name, args))))
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, request)
		result, rpcErr := rctlDecodeRPC(t, recorder.Body.Bytes())
		if rpcErr != nil {
			t.Fatalf("%s: %+v", name, rpcErr)
		}
		tool := rctlDecodeTool(t, result)
		if tool.isError {
			t.Fatalf("%s: %s %s", name, tool.code, tool.message)
		}
		if err := json.Unmarshal(tool.data, response); err != nil {
			t.Fatalf("%s data: %v", name, err)
		}
	}
	assertView := func(id string, state life.ObservedState, reason life.ReasonCode, want *portal.ConfigDriverRecovery) {
		t.Helper()
		type row struct {
			rctlWireDriver
			Recovery json.RawMessage `json:"recovery"`
		}
		var list struct{ Drivers []row }
		var entry struct{ Driver row }
		call(mcp.RuntimeControlListTool, `{}`, &list)
		i := slices.IndexFunc(list.Drivers, func(got row) bool { return got.DriverID == id })
		if i < 0 {
			t.Fatalf("runtime list is missing %s", id)
		}
		call(mcp.RuntimeControlGetTool, fmt.Sprintf(`{"DriverID":%q}`, id), &entry)
		for _, result := range []struct {
			surface string
			row
		}{{"list", list.Drivers[i]}, {"get", entry.Driver}} {
			if result.DriverID != id || result.ObservedState != string(state) || result.Reason != string(reason) {
				t.Errorf("runtime %s = %s / %s / %s, want %s / %s / %s", result.surface, result.DriverID, result.ObservedState, result.Reason, id, state, reason)
			}
			if want == nil {
				if result.Recovery != nil {
					t.Errorf("runtime %s %s recovery = %s, want absent", result.surface, state, result.Recovery)
				}
				continue
			}
			var got portal.ConfigDriverRecovery
			if err := json.Unmarshal(result.Recovery, &got); err != nil || got != *want {
				t.Errorf("runtime %s %s recovery = %s, want %+v", result.surface, state, result.Recovery, *want)
			}
		}
	}

	id, ref := "fieldbus.profile."+fixture.Instance, hostInstanceRef(fixture)
	backoff := waitForGatewayHostState(t, ctx, host, ref, life.ObservedBackoff)
	if backoff.NextAttempt != 1 || backoff.NextAttemptUTC.IsZero() || backoff.LastFailureClass != life.FailureDialFailed || backoff.LastFailureCause != "interface is absent" {
		t.Fatalf("host did not publish the retry schedule and its failure: %+v", backoff)
	}
	assertView(id, life.ObservedBackoff, life.ReasonRetryScheduled, &portal.ConfigDriverRecovery{
		Attempt: backoff.NextAttempt, NextAttemptAt: backoff.NextAttemptUTC.UTC().Format(time.RFC3339Nano),
		LastFailureClass: string(backoff.LastFailureClass), LastFailureCause: backoff.LastFailureCause,
	})
	const refusedID = "fieldbus.profile.unsupported-profile"
	env.waitFor("refused declaration", func() bool {
		status, err := service.Get(refusedID)
		return err == nil && status.Reason == "CONFIG_INVALID"
	})
	assertView(refusedID, life.ObservedFailed, life.ReasonConfigInvalid, nil)
	if _, err := host.site.SetDesired(ctx, ref, life.MethodRestart, backoff.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	running := waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)
	assertView(id, life.ObservedRunning, life.ReasonNone, nil)
	// RUNNING can be published before the first restart releases its work slot.
	env.waitFor("second restart admission", func() bool {
		_, err := host.site.SetDesired(ctx, ref, life.MethodRestart, running.DesiredRevision)
		var refusal *life.Refusal
		if errors.As(err, &refusal) && refusal.Code == life.RefusalTransitionBusy {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		return true
	})
	failed := waitForGatewayHostState(t, ctx, host, ref, life.ObservedFailed)
	assertView(id, life.ObservedFailed, failed.Reason, nil)
}

type declaredRecoveryFactory struct {
	driver.Factory
	start func() error
}

func (f declaredRecoveryFactory) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	plans, err := f.Factory.Plan(config)
	for i := range plans {
		// Leave the scheduled retry pending until the test requests a restart.
		plans[i].RetryPolicy = driver.RetryPolicy{
			Budget: 1, InitialDelay: time.Minute, MaxDelay: time.Minute,
			Persistent: driver.PersistentRetry{Enabled: true, InitialDelay: time.Minute, MaxDelay: time.Minute},
		}
	}
	return plans, err
}

func (f declaredRecoveryFactory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return declaredInstanceTestRuntime{open: f.start}, nil
}

type declaredRecoveryOpenError struct{}

func (declaredRecoveryOpenError) Error() string   { return "interface is absent" }
func (declaredRecoveryOpenError) Retryable() bool { return true }
func (e declaredRecoveryOpenError) FailureDetail() life.FailureDetail {
	return life.FailureDetail{Class: life.FailureDialFailed, Cause: e.Error()}
}
