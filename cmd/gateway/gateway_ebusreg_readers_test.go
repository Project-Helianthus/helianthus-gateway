package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

func TestEbusregReadersFollowRebuiltInstance(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	cfg := rccOwnedConfig()
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime.json")
	cfg.SemanticCachePath = ""
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false
	processCfg := connectedPublicationConfig()
	process, err := gatewaycore.New(ctx, processCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = process.Close() })
	applyStaticSeedTable(process.Registry)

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
	api := &gatewayAPIComposition{ctx: ctx, cfg: &cfg, shell: shell, gateway: process}
	api.composeGraphQLBuilder()
	bindGatewayComposedSurfaces(shell.semregHost, nil, &shell.adapterStatus)
	t.Cleanup(resetGatewayComposedSurfaces)
	query, _, _, server, err := newHTTPControlPlaneSemanticHandlers(process, api.builder, api.hub, nil)
	if err != nil {
		t.Fatal(err)
	}
	server.SetAdmittedRPCSourceProvider(shell.adapterStatus.admittedSource)
	mcpHandler := server.Handler()
	portalList := gatewayPortalRegistryDevices(server.CurrentRegistry)
	call := func(handler http.Handler, body any) map[string]json.RawMessage {
		t.Helper()
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(payload)).WithContext(ctx)
		request.Header.Set("Content-Type", "application/json")
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, request)
		var message map[string]json.RawMessage
		if err := json.Unmarshal(reply.Body.Bytes(), &message); err != nil || reply.Code != http.StatusOK || len(message["errors"]) > 0 || len(message["error"]) > 0 {
			t.Fatalf("HTTP %d: %s (%v)", reply.Code, reply.Body, err)
		}
		return message
	}
	rpc := func(method string, args any) json.RawMessage {
		t.Helper()
		return call(mcpHandler, map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": args})["result"]
	}
	var tools struct{ Tools []struct{ Name string } }
	if err := json.Unmarshal(rpc("tools/list", map[string]any{}), &tools); err != nil {
		t.Fatal(err)
	}
	tool := func(suffix string) string {
		t.Helper()
		for _, candidate := range tools.Tools {
			if strings.HasSuffix(candidate.Name, suffix) {
				return candidate.Name
			}
		}
		t.Fatalf("tool %q missing", suffix)
		return ""
	}
	mcpCall := func(suffix string, args map[string]any) (json.RawMessage, bool) {
		t.Helper()
		var result struct {
			Content []struct{ Text string }
			IsError bool
		}
		if err := json.Unmarshal(rpc("tools/call", map[string]any{"name": tool(suffix), "arguments": args}), &result); err != nil || len(result.Content) != 1 {
			t.Fatalf("tool %s envelope = %+v (%v)", suffix, result, err)
		}
		var envelope struct{ Data json.RawMessage }
		if err := json.Unmarshal([]byte(result.Content[0].Text), &envelope); err != nil {
			t.Fatal(err)
		}
		return envelope.Data, result.IsError
	}
	graph := func(queryText string, variables map[string]any, out any) {
		t.Helper()
		if err := json.Unmarshal(call(query, map[string]any{"query": queryText, "variables": variables})["data"], out); err != nil {
			t.Fatal(err)
		}
	}
	const plane, method = "system", "get_ext_register"
	check := func(wantCount int, marker byte) {
		t.Helper()
		address := int(connectedSiteAddresses.controller)
		var views struct {
			Devices []json.RawMessage
			Device  *struct {
				DeviceID string `json:"device_id"`
			}
			Planes  []struct{ Name string }
			Methods []struct{ Name string }
		}
		graph(`query($address:Int!, $plane:String!) {
			devices { address }
			device(address:$address) { device_id }
			planes(address:$address) { name }
			methods(address:$address, plane:$plane) { name }
		}`, map[string]any{"address": address, "plane": plane}, &views)
		if len(views.Devices) != wantCount || (views.Device != nil) != (wantCount != 0) ||
			(len(views.Planes) > 0) != (wantCount != 0) || (len(views.Methods) > 0) != (wantCount != 0) {
			t.Fatalf("GraphQL inventory with %d devices = %+v", wantCount, views)
		}
		list, isError := mcpCall("_registry_devices_list", map[string]any{})
		var devices []json.RawMessage
		if err := json.Unmarshal(list, &devices); err != nil || isError || len(devices) != wantCount || len(portalList()) != wantCount {
			t.Fatalf("inventory with %d devices: MCP %s, error flag %t (%v), Portal count %d", wantCount, list, isError, err, len(portalList()))
		}
		params := map[string]any{"opcode": 2, "group": 0, "instance": 0, "addr": requestAddress}
		args := map[string]any{"address": address, "plane": plane, "method": method, "params": params}
		var result struct {
			Invoke struct {
				OK     bool
				Result json.RawMessage
			}
		}
		graph(`mutation($address:Int!, $plane:String!, $method:String!, $params:json) {
			invoke(address:$address, plane:$plane, method:$method, params:$params) { ok result }
		}`, args, &result)
		args["intent"], args["allow_dangerous"] = "READ_ONLY", false
		native, isError := mcpCall("_rpc_invoke", args)
		if marker == 0 {
			if result.Invoke.OK || !isError {
				t.Fatalf("invoke succeeded with no admitted instance: GraphQL %+v, MCP %s", result.Invoke, native)
			}
			return
		}
		var graphResponse struct{ Payload []byte }
		var mcpResponse struct {
			Payload struct {
				Value []byte
				Valid bool
			}
		}
		graphErr := json.Unmarshal(result.Invoke.Result, &graphResponse)
		mcpErr := json.Unmarshal(native, &mcpResponse)
		if !result.Invoke.OK || isError || graphErr != nil || mcpErr != nil || !mcpResponse.Payload.Valid ||
			len(graphResponse.Payload) == 0 || graphResponse.Payload[len(graphResponse.Payload)-1] != marker ||
			!bytes.Equal(graphResponse.Payload, mcpResponse.Payload.Value) {
			t.Fatalf("invoke did not return simulated value %d: GraphQL %s, MCP %s", marker, result.Invoke.Result, native)
		}
	}
	admit := func(seed bool) int {
		t.Helper()
		devices, err := factory.Registry(heatingInstanceKey)
		if err != nil {
			t.Fatal(err)
		}
		registerConnectedDevices(t, devices)
		if seed {
			applyStaticSeedTable(devices)
		}
		if err := factory.Admit(heatingInstanceKey, 49, 0); err != nil {
			t.Fatal(err)
		}
		admission.transition("active", 49, 0, "")
		return readerFixtureCount(devices.IterateSnapshots)
	}
	check(0, 0)
	firstCount := admit(true)
	check(firstCount, firstValue)
	if err := factory.Withdraw(heatingInstanceKey); err != nil {
		t.Fatal(err)
	}
	admission.transition("", 0, 0, "")
	check(0, 0)
	if _, err := shell.semregHost.site.SetDesired(ctx, heatingRef, life.MethodStop, current.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	stopped := waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, life.ObservedStopped)
	check(0, 0)
	if _, err := shell.semregHost.site.SetDesired(ctx, heatingRef, life.MethodStart, stopped.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, life.ObservedRunning)
	check(0, 0)
	secondCount := admit(false)
	if firstCount == secondCount {
		t.Fatal("the two runs must have different inventories")
	}
	check(secondCount, secondValue)
}

func readerFixtureCount[S any](iterate func(func(S) bool)) int {
	n := 0
	iterate(func(S) bool { n++; return true })
	return n
}

func TestEbusregReadersPreserveLentRegistryAndRouter(t *testing.T) {
	cfg := connectedPublicationConfig()
	gateway, err := gatewaycore.New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gateway.Close() }()
	status := &adapterInstanceStatus{
		key: heatingInstanceKey, factory: &instanceStatusFixture{key: heatingInstanceKey, lent: true},
	}
	read := gatewayReaders(gateway.Registry, gateway.Router, status, heatingFactory())
	registry, router := read()
	if registry != gateway.Registry || router != gateway.Router {
		t.Fatal("a lent instance lost the gateway registry or router")
	}
}
