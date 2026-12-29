package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

func TestEbusregReadersFollowRebuiltInstance(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	cfg := rccOwnedConfig()
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime.json")
	cfg.SemanticCachePath = ""
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false

	const requestAddress = 0x61a3
	firstValue := byte(107)
	secondValue := byte(129)
	// Each run of the instance dials the endpoint once and meets its own site.
	endpoint := newScriptedEndpoint(t, false)
	endpoint.mu.Lock()
	endpoint.busReply = func(session *scriptedSession) func(byte, byte) error {
		wire := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()}}
		wire.site.local(0, 0, requestAddress, []byte{map[int]byte{1: firstValue, 2: secondValue}[session.index]})
		return connectedAdapterReplies(wire, session, nil)
	}
	endpoint.mu.Unlock()
	cfg.TransportConfig.Address = endpoint.bound()

	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	factory := heatingFactory()
	host, err := openGatewayHost(ctx, cfg.RuntimeStatePath, []gatewayHostInstance{heatingHostInstance(cfg, true)}, connectedSteppedFactory{
		Factory: factory, ready: make(chan connectedRefresh, 2), now: time.Now, awaitAdmission: factory.AwaitAdmission,
	})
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
	var admission instanceAdmissionState
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg, semregHost: host, adapterStatus: adapterInstanceStatus{
		key: heatingInstanceKey, factory: heatingStatusFactory{factory}, hostState: host.heatingObservedState, readAdmission: admission.current.Load,
	}}
	current := waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	api := &gatewayAPIComposition{ctx: ctx, cfg: &cfg, shell: shell}
	api.composeGraphQLBuilder()
	bindGatewayComposedSurfaces(shell.semregHost, nil, &shell.adapterStatus)
	t.Cleanup(resetGatewayComposedSurfaces)
	query, _, _, server, err := newHTTPControlPlaneSemanticHandlers(api.builder, api.hub, nil)
	if err != nil {
		t.Fatal(err)
	}
	tools := driverTools(t)
	readPortal := gatewayPortalInstallation(gatewayComposedTree)
	namespace := &namespaceHost{ctx: ctx, query: query}
	view := string(heatingRef.Driver) + "_view_" + string(heatingRef.Driver) + "_query"
	// unavailable requires that the driver refuses the request because its
	// instance does not run.
	unavailable := func(queryText string, variables map[string]any) {
		t.Helper()
		payload, err := json.Marshal(map[string]any{"query": queryText, "variables": variables})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload)).WithContext(ctx)
		request.Header.Set("Content-Type", "application/json")
		reply := httptest.NewRecorder()
		query.ServeHTTP(reply, request)
		var message struct {
			Data   map[string]json.RawMessage
			Errors []struct{ Extensions struct{ Code string } }
		}
		if err := json.Unmarshal(reply.Body.Bytes(), &message); err != nil {
			t.Fatalf("HTTP %d: %s (%v)", reply.Code, reply.Body, err)
		}
		for _, value := range message.Data {
			if string(value) != "null" {
				t.Fatalf("served without a running instance: %s", reply.Body)
			}
		}
		if len(message.Errors) != 1 || message.Errors[0].Extensions.Code != "unavailable" {
			t.Fatalf("a stopped instance answers %s", reply.Body)
		}
	}
	// The key outlives the generation that listed it.
	key, found := namespace.members(t)[string(heatingRef.Driver)+" method invoke"]
	if !found {
		t.Fatal("the driver does not list invoke")
	}
	const plane, method = "system", "get_ext_register"
	// check compares the readers of the host, which follow the admission, and the
	// view of the driver, which lists the registry of its running instance.
	check := func(wantCount, viewCount int, running bool, marker byte) {
		t.Helper()
		address := int(connectedSiteAddresses.controller)
		inventory := `query($instance:String!, $address:Int!) { ` + view + `(instance:$instance) {
			devices { address planes { name methods { name } } }
			device(address:$address) { device_id }
		} }`
		variables := map[string]any{"instance": heatingRef.Instance, "address": address}
		if !running {
			unavailable(inventory, variables)
		} else {
			var views map[string]struct {
				Devices []struct {
					Address int
					Planes  []struct {
						Name    string
						Methods []struct{ Name string }
					}
				}
				Device *struct {
					DeviceID string `json:"device_id"`
				}
			}
			namespace.graph(t, inventory, variables, &views)
			served, methods := views[view], 0
			for _, device := range served.Devices {
				for _, listed := range device.Planes {
					if device.Address == address && listed.Name == plane {
						methods += len(listed.Methods)
					}
				}
			}
			if len(served.Devices) != viewCount || (served.Device != nil) != (viewCount != 0) || (methods > 0) != (viewCount != 0) {
				t.Fatalf("GraphQL inventory with %d devices = %+v", viewCount, served)
			}
		}
		if count := readerFixtureCount(server.CurrentRegistry().IterateSnapshots); count != wantCount {
			t.Fatalf("inventory with %d devices: host reader count %d", wantCount, count)
		}
		installation, err := readPortal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		listed := 0
		for _, member := range installation.Members {
			if member.Name == "query.devices" {
				devices, _ := member.Value.([]any)
				listed += len(devices)
			}
		}
		if running && listed != viewCount || !running && listed != 0 {
			t.Fatalf("inventory with %d devices: Portal count %d", viewCount, listed)
		}
		if running {
			devices := driverDocument[[]json.RawMessage](t, driverAttribute(t, tools, "query.devices"))
			if len(devices) != viewCount {
				t.Fatalf("driver inventory with %d devices = %d", viewCount, len(devices))
			}
		} else if value := driverAttribute(t, tools, "query.devices"); len(value) != 0 {
			t.Fatalf("a stopped instance serves %s", value)
		}
		params := map[string]any{"opcode": 2, "group": 0, "instance": 0, "addr": requestAddress}
		args := map[string]any{"address": address, "plane": plane, "method": method, "params": params}
		input, err := json.Marshal(args)
		if err != nil {
			t.Fatal(err)
		}
		var result struct {
			OK     bool
			Result json.RawMessage
		}
		if !running {
			unavailable(`mutation($key:member_key_input!,$input:String) { `+key.Namespace+`_call(key:$key,input:$input) { native error } }`, namespaceVariables(key, input))
		} else if err := json.Unmarshal(namespace.call(t, key, input), &result); err != nil {
			t.Fatal(err)
		}
		member := driverRootMember(t, tools, "invoke")
		if !running {
			if refused := driverToolResult(t, tools, "driver_method_call", map[string]any{"key": member, "input": input}); !refused.isError {
				var outcome struct{ Error string }
				if err := json.Unmarshal(refused.data, &outcome); err != nil || outcome.Error == "" {
					t.Fatalf("a stopped instance invokes: %s", refused.data)
				}
			}
			return
		}
		// The manual member asks for the intent of the call.
		args["intent"], args["allow_dangerous"] = "READ_ONLY", false
		native := driverMethod(t, tools, "invoke", args)
		var served struct {
			OK     bool
			Result json.RawMessage
		}
		if err := json.Unmarshal(native, &served); err != nil {
			t.Fatalf("invoke through the driver tools: %v %s", err, native)
		}
		if marker == 0 {
			if result.OK || served.OK {
				t.Fatalf("invoke succeeded with no admitted instance: GraphQL %+v, MCP %s", result, native)
			}
			return
		}
		var graphResponse struct{ Payload []byte }
		var toolResponse struct {
			Payload struct {
				Value []byte
				Valid bool
			}
		}
		graphErr := json.Unmarshal(result.Result, &graphResponse)
		toolErr := json.Unmarshal(served.Result, &toolResponse)
		if !result.OK || !served.OK || graphErr != nil || toolErr != nil || !toolResponse.Payload.Valid ||
			len(graphResponse.Payload) == 0 || graphResponse.Payload[len(graphResponse.Payload)-1] != marker ||
			!bytes.Equal(graphResponse.Payload, toolResponse.Payload.Value) {
			t.Fatalf("invoke did not return simulated value %d: GraphQL %s, MCP %s", marker, result.Result, native)
		}
	}
	admit := func(extra bool) int {
		t.Helper()
		devices, err := factory.Registry(heatingInstanceKey)
		if err != nil {
			t.Fatal(err)
		}
		registerConnectedDevices(t, devices)
		if extra {
			devices.Register(controllerlessIdentity(0x75, "EXTRA", ""))
		}
		if err := factory.Admit(heatingInstanceKey, 49, 0); err != nil {
			t.Fatal(err)
		}
		admission.transition("active", 49, 0, "")
		return readerFixtureCount(devices.IterateSnapshots)
	}
	check(0, 0, true, 0)
	firstCount := admit(true)
	check(firstCount, firstCount, true, firstValue)
	if err := factory.Withdraw(heatingInstanceKey); err != nil {
		t.Fatal(err)
	}
	admission.transition("", 0, 0, "")
	check(0, firstCount, true, 0)
	requireRecoveryFixtureDecision(t, ctx, shell.semregHost.site, heatingRef, life.MethodStop, current.DesiredRevision)
	stopped := waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, life.ObservedStopped)
	check(0, 0, false, 0)
	requireRecoveryFixtureDecision(t, ctx, shell.semregHost.site, heatingRef, life.MethodStart, stopped.DesiredRevision)
	waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, life.ObservedRunning)
	check(0, 0, true, 0)
	secondCount := admit(false)
	if firstCount == secondCount {
		t.Fatal("the two runs must have different inventories")
	}
	check(secondCount, secondCount, true, secondValue)
}

func readerFixtureCount[S any](iterate func(func(S) bool)) int {
	n := 0
	iterate(func(S) bool { n++; return true })
	return n
}
