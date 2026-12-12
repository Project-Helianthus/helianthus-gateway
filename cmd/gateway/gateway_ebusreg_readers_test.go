package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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
	cfg := connectedPublicationConfig()
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime.json")
	cfg.BroadcastListen = false

	newGateway := func(cfg gatewaycore.Config) *gatewaycore.Gateway {
		t.Helper()
		gateway, err := gatewaycore.New(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		gateway.Start(ctx)
		t.Cleanup(func() { _ = gateway.Close() })
		return gateway
	}
	lender := newGateway(cfg)
	applyStaticSeedTable(lender.Registry)
	const requestAddress = 0x61a3
	firstValue := byte(107)
	secondValue := byte(129)
	states := make([]*gatewaycore.Gateway, 0, 2)
	for _, marker := range []byte{firstValue, secondValue} {
		wire := newConnectedPublicationWire()
		wire.site.local(0, 0, requestAddress, []byte{marker})
		wireCfg := cfg
		wireCfg.Transport = wire
		states = append(states, newGateway(wireCfg))
	}
	applyStaticSeedTable(states[0].Registry)
	for _, state := range states {
		registerConnectedSite(t, state)
		state.RefreshRouterPlanes()
	}

	firstCount := readerFixtureCount(states[0].Registry.IterateSnapshots)
	secondCount := readerFixtureCount(states[1].Registry.IterateSnapshots)
	if firstCount == secondCount {
		t.Fatal("the two fixture registries must have different inventories")
	}

	previous := activeHeatingFactory
	var builds int
	activeHeatingFactory = newLentHeatingFactory(func(context.Context) (any, any, any, any, func() int, func() string, error) {
		if builds >= len(states) {
			return nil, nil, nil, nil, nil, nil, fmt.Errorf("unexpected instance build %d", builds+1)
		}
		state := states[builds]
		builds++
		if err := heatingFactory().AwaitAdmission(heatingInstanceKey); err != nil {
			return nil, nil, nil, nil, nil, nil, err
		}
		return state.Registry, state.Bus, state.Transport, state.Router, state.RefreshRouterPlanes, nil, nil
	})
	t.Cleanup(func() { activeHeatingFactory = previous })
	factory := heatingFactory()
	instance := heatingHostInstance(cfg, true)
	instance.Transport = []byte(`{"protocol":"tcp-plain","scan_source":49}`)
	instance.Options = []byte(`{"scan":false,"startup_source_override":49}`)
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg, sidecars: &managedSidecars{hostInstances: []gatewayHostInstance{instance}}}
	t.Cleanup(func() {
		if err := shell.runShutdown(nil); err != nil {
			t.Error(err)
		}
	})
	if err := shell.acquireSemRegHost(); err != nil {
		t.Fatal(err)
	}
	// The simulated transports are supplied in memory. Select the same
	// reader branch as a driver that owns its transport in production.
	shell.adapterStatus.factory = &instanceStatusFixture{}
	var admission instanceAdmissionState
	shell.adapterStatus.readAdmission = admission.current.Load
	current := waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, life.ObservedRunning)
	api := &gatewayAPIComposition{ctx: ctx, cfg: &cfg, shell: shell, gateway: lender}
	api.composeGraphQLBuilder()
	bindGatewayComposedSurfaces(shell.semregHost, nil, &shell.adapterStatus)
	t.Cleanup(resetGatewayComposedSurfaces)
	query, _, _, server, err := newHTTPControlPlaneSemanticHandlers(lender, api.builder, api.hub, nil)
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
	admit := func() {
		t.Helper()
		if err := factory.Admit(heatingInstanceKey, 49, 0); err != nil {
			t.Fatal(err)
		}
		admission.transition("active", 49, 0, "")
	}
	check(0, 0)
	admit()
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
	admit()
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
		factory: &instanceStatusFixture{},
		lending: true,
	}
	read := gatewayReaders(gateway.Registry, gateway.Router, status, heatingFactory())
	registry, router := read()
	if registry != gateway.Registry || router != gateway.Router {
		t.Fatal("configured lending lost the gateway registry or router between admissions")
	}
}
