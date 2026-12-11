package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/vaillant/b503session"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	graphqlgo "github.com/graphql-go/graphql"
)

const (
	b503CurrentTool = "ebus_v1_vaillant_errors_get"
	b503HistoryTool = "ebus_v1_vaillant_errors_history_list"
	b503MonitorTool = "ebus_v1_vaillant_live_monitor_get"
	b503SessionTool = "ebus_v1_vaillant_live_monitor_session_get"

	b503CurrentQuery = `{ current: vaillant_errors(target_address:21) { first_active_error slots } }`
	b503HistoryQuery = `{ history: vaillant_errors_history(target_address:21, limit:2) { records { index first_active_error slots } failure { index code message } } }`
	b503MonitorQuery = `{ monitor: vaillant_live_monitor(action:%q, issuer_token:%q, target_address:%d) { %s } }`
	b503SessionQuery = `{ session: vaillant_live_monitor_session(target_address:21) { state owned } }`
)

type b503ParityDispatcher struct {
	failIndex *byte
}

type b503GraphQLErrorDispatcher struct{ err error }

func (dispatcher b503GraphQLErrorDispatcher) Invoke(_ context.Context, _ byte, _ []byte) ([]byte, error) {
	return nil, dispatcher.err
}

func (dispatcher b503GraphQLErrorDispatcher) InvokeB503Outcome(_ context.Context, _ byte, _ []byte) mcp.B503DispatchOutcome {
	return mcp.B503DispatchOutcome{Err: dispatcher.err}
}

func (dispatcher *b503ParityDispatcher) Invoke(_ context.Context, _ byte, payload []byte) ([]byte, error) {
	if len(payload) < 2 {
		return nil, errors.New("short request")
	}
	switch {
	case payload[0] == 0x00 && payload[1] == 0x01:
		return []byte{0x19, 0x01, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, nil
	case payload[0] == 0x01 && payload[1] == 0x01 && len(payload) == 3:
		index := payload[2]
		if dispatcher.failIndex != nil && index == *dispatcher.failIndex {
			return nil, errors.New("history transport failure")
		}
		value := uint16(0x0119) + uint16(index)
		return []byte{index, byte(value), byte(value >> 8), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, nil
	default:
		return nil, errors.New("unsupported request")
	}
}

func newB503ParityRuntime(t *testing.T, dispatcher mcp.RPCDispatcher) (*b503Runtime, *b503GraphQLProvider) {
	t.Helper()
	return newB503ParityRuntimeWithManager(t, dispatcher, b503session.New(
		b503session.TransportKey{AdapterInstanceID: "parity", TransportEpoch: 1},
		30*time.Second,
		nil,
	))
}

func newB503ParityRuntimeWithManager(t *testing.T, dispatcher mcp.RPCDispatcher, manager *b503session.Manager) (*b503Runtime, *b503GraphQLProvider) {
	t.Helper()
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	mcp.RegisterVaillantB503Tools(server, mcp.VaillantB503Options{
		Operations: mcp.LegacyB503Operations(dispatcher, manager), DefaultTarget: defaultVaillantTarget,
	})
	runtime := &b503Runtime{mcpServer: server, manager: manager, dispatcher: dispatcher}
	return runtime, &b503GraphQLProvider{operations: mcp.LegacyB503Operations(dispatcher, manager)}
}

func TestIssue552VaillantB503RefreshingSessionMCPGraphQLParity(t *testing.T) {
	refreshStarted := make(chan struct{})
	allowRefresh := make(chan struct{})
	manager := b503session.New(
		b503session.TransportKey{AdapterInstanceID: "parity", TransportEpoch: 1},
		time.Minute,
		func(context.Context) (b503session.TransportKey, error) {
			close(refreshStarted)
			<-allowRefresh
			return b503session.TransportKey{AdapterInstanceID: "parity", TransportEpoch: 2}, nil
		},
	)
	runtime, provider := newB503ParityRuntimeWithManager(t, &b503ParityDispatcher{}, manager)
	if _, err := manager.Enable(context.Background()); err != nil {
		t.Fatalf("Enable session: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		manager.OnEpochAdvance(context.Background(), 2)
		_, err := manager.ReadOperation(context.Background(), 0, func(context.Context, byte) b503session.DispatchOutcome {
			return b503session.DispatchOutcome{Emitted: true, Native: b503session.NativeACK}
		})
		done <- err
	}()
	<-refreshStarted

	mcpSession := mcpCallToolEnvelope(t, runtime.mcpServer.Handler(), b503SessionTool, `{"target_address":21}`)
	graphSession := b503GraphQLResult(t, provider, b503SessionQuery)
	if len(graphSession.Errors) != 0 {
		t.Fatalf("GraphQL session errors: %+v", graphSession.Errors)
	}
	mcpState := mcpSession["data"].(map[string]any)
	graphState := graphSession.Data.(map[string]any)["session"].(map[string]any)
	if mcpState["state"] != "Refreshing" || mcpState["owned"] != true {
		t.Fatalf("MCP session=%#v; want Refreshing with ownership held", mcpState)
	}
	if mcpState["state"] != graphState["state"] || mcpState["owned"] != graphState["owned"] {
		t.Fatalf("session drift: MCP=%#v GraphQL=%#v", mcpState, graphState)
	}
	close(allowRefresh)
	if err := <-done; err != nil {
		t.Fatalf("triggering read: %v", err)
	}
}

func b503GraphQLResult(t *testing.T, provider *b503GraphQLProvider, query string) *graphqlgo.Result {
	t.Helper()
	builder := graphql.NewBuilder(nil, nil)
	builder.SetVaillantB503Provider(provider)
	schema, err := graphql.NewQuerySchema(builder)
	if err != nil {
		t.Fatalf("NewQuerySchema: %v", err)
	}
	return graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: query})
}

func TestIssue552B503GraphQLPreservesDispatcherErrorCodes(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code string
	}{
		{name: "context cancellation before turnaround", err: errRawFrameUpstreamTimeout, code: "UPSTREAM_RPC_FAILED"},
		{name: "nak crc or protocol failure", err: errRawFrameUpstreamRPCFailed, code: "UPSTREAM_RPC_FAILED"},
		{name: "stale epoch completion", err: errRawFrameStaleEpoch, code: "UPSTREAM_RPC_FAILED"},
		{name: "cleanup pending", err: b503session.ErrCleanupPending, code: "UNKNOWN"},
		{name: "transport down", err: b503session.ErrTransportDown, code: "TRANSPORT_DOWN"},
		{name: "session contention", err: b503session.ErrSessionBusy, code: "SESSION_BUSY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, provider := newB503ParityRuntime(t, b503GraphQLErrorDispatcher{err: tc.err})
			result := b503GraphQLResult(t, provider, b503CurrentQuery)
			if len(result.Errors) != 1 {
				t.Fatalf("GraphQL errors=%+v; want one field-local error", result.Errors)
			}
			if !strings.Contains(result.Errors[0].Message, tc.code) {
				t.Fatalf("GraphQL error=%q; want public code %q", result.Errors[0].Message, tc.code)
			}
		})
	}
}

func TestIssue552B503DispatcherTimeoutMCPGraphQLParity(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mcpTool    string
		mcpArgs    string
		graphQuery string
	}{
		{
			name:       "errors get",
			mcpTool:    b503CurrentTool,
			mcpArgs:    `{"target_address":21}`,
			graphQuery: b503CurrentQuery,
		},
		{
			name:       "live enable",
			mcpTool:    b503MonitorTool,
			mcpArgs:    `{"action":"enable","target_address":21}`,
			graphQuery: fmt.Sprintf(b503MonitorQuery, "enable", "", 21, "issuer_token"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime, provider := newB503ParityRuntime(t, b503GraphQLErrorDispatcher{err: errRawFrameUpstreamTimeout})
			body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + tc.mcpTool + `","arguments":` + tc.mcpArgs + `}}`
			response := mcpRPC(t, runtime.mcpServer.Handler(), body)
			if response.Error != nil || response.Result == nil {
				t.Fatalf("MCP response error=%+v result=%#v", response.Error, response.Result)
			}
			content := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
			if !strings.Contains(content, `"code":"UPSTREAM_RPC_FAILED"`) || strings.Contains(content, `"code":"UPSTREAM_TIMEOUT"`) {
				t.Fatalf("MCP timeout classification drift: %s", content)
			}

			result := b503GraphQLResult(t, provider, tc.graphQuery)
			if len(result.Errors) != 1 {
				t.Fatalf("GraphQL errors=%+v; want one field-local timeout", result.Errors)
			}
			message := result.Errors[0].Message
			if !strings.Contains(message, "UPSTREAM_RPC_FAILED") || strings.Contains(message, "UPSTREAM_TIMEOUT") {
				t.Fatalf("GraphQL timeout classification %q does not match MCP", message)
			}
		})
	}
}

func TestIssue552VaillantB503PromotedMCPGraphQLParity(t *testing.T) {
	runtime, provider := newB503ParityRuntime(t, &b503ParityDispatcher{})
	mcpHistory := mcpCallToolEnvelope(t, runtime.mcpServer.Handler(), b503HistoryTool, `{"target_address":21,"limit":2}`)
	graphResult := b503GraphQLResult(t, provider, b503HistoryQuery)
	if len(graphResult.Errors) != 0 {
		t.Fatalf("GraphQL history errors: %+v", graphResult.Errors)
	}

	mcpData := mcpHistory["data"].(map[string]any)
	mcpRows := mcpData["records"].([]any)
	graphHistory := graphResult.Data.(map[string]any)["history"].(map[string]any)
	graphRows := graphHistory["records"].([]any)
	if len(mcpRows) != len(graphRows) {
		t.Fatalf("history lengths MCP=%d GraphQL=%d", len(mcpRows), len(graphRows))
	}
	for index := range mcpRows {
		mcpRow := mcpRows[index].(map[string]any)
		graphRow := graphRows[index].(map[string]any)
		if int(mcpRow["index"].(float64)) != graphRow["index"] || int(mcpRow["first_active_error"].(float64)) != graphRow["first_active_error"] {
			t.Fatalf("history row %d drift: MCP=%#v GraphQL=%#v", index, mcpRow, graphRow)
		}
		mcpSlots := mcpRow["slots"].([]any)
		graphSlots := graphRow["slots"].([]any)
		if len(mcpSlots) != len(graphSlots) {
			t.Fatalf("history row %d slot length drift", index)
		}
		for slot := range mcpSlots {
			if mcpSlots[slot] == nil && graphSlots[slot] == nil {
				continue
			}
			if mcpSlots[slot] == nil || graphSlots[slot] == nil || int(mcpSlots[slot].(float64)) != graphSlots[slot] {
				t.Fatalf("history row %d slot %d drift: MCP=%#v GraphQL=%#v", index, slot, mcpSlots[slot], graphSlots[slot])
			}
		}
	}

	if _, err := runtime.manager.Enable(context.Background()); err != nil {
		t.Fatalf("Enable session: %v", err)
	}
	mcpSession := mcpCallToolEnvelope(t, runtime.mcpServer.Handler(), b503SessionTool, `{"target_address":21}`)
	graphSession := b503GraphQLResult(t, provider, b503SessionQuery)
	if len(graphSession.Errors) != 0 {
		t.Fatalf("GraphQL session errors: %+v", graphSession.Errors)
	}
	mcpState := mcpSession["data"].(map[string]any)
	graphState := graphSession.Data.(map[string]any)["session"].(map[string]any)
	if mcpState["state"] != graphState["state"] || mcpState["owned"] != graphState["owned"] {
		t.Fatalf("session drift: MCP=%#v GraphQL=%#v", mcpState, graphState)
	}
}

func TestIssue552VaillantB503HistoryMCPGraphQLFailureParity(t *testing.T) {
	failIndex := byte(1)
	runtime, provider := newB503ParityRuntime(t, &b503ParityDispatcher{failIndex: &failIndex})
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + b503HistoryTool + `","arguments":{"limit":2}}}`
	response := mcpRPC(t, runtime.mcpServer.Handler(), body)
	if response.Error != nil {
		t.Fatalf("MCP RPC error: %+v", response.Error)
	}
	content := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
	if !strings.Contains(content, `"records":[{`) || !strings.Contains(content, `"failure":{"index":1,"code":"UPSTREAM_RPC_FAILED"`) {
		t.Fatalf("MCP partial aggregate contract drift: %s", content)
	}

	graphResult := b503GraphQLResult(t, provider, `{
		vaillant_errors_history(limit:2) { records { index } failure { index code message } }
		vaillant_capabilities { vaillant_b503 { reason available } }
	}`)
	if len(graphResult.Errors) != 0 {
		t.Fatalf("GraphQL partial aggregate must remain typed data: %+v", graphResult.Errors)
	}
	if data, ok := graphResult.Data.(map[string]any); ok {
		history := data["vaillant_errors_history"].(map[string]any)
		records := history["records"].([]any)
		failure := history["failure"].(map[string]any)
		if len(records) != 1 || records[0].(map[string]any)["index"] != 0 || failure["index"] != 1 || failure["code"] != "UPSTREAM_RPC_FAILED" {
			t.Fatalf("GraphQL partial history=%#v; want prefix and structured failure", history)
		}
		capability := data["vaillant_capabilities"].(map[string]any)["vaillant_b503"].(map[string]any)
		if capability["reason"] != "AVAILABLE" || capability["available"] != true {
			t.Fatalf("GraphQL lost sibling capability after aggregate failure: %#v", capability)
		}
	} else {
		t.Fatalf("GraphQL aggregate failure discarded all root data: %#v", graphResult.Data)
	}
}

func TestB503RegisteredFactoryMCPGraphQLParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	t.Cleanup(cancel)
	surface := httpSurfaceMCPFixture(t)
	cfg := connectedPublicationConfig()
	cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	cfg.ScanSource = connectedSiteAddresses.initiator
	cfg.ScanSourceAuto = false
	wire := &b503ParityWire{connectedCountingWire: newConnectedPublicationWire()}
	cfg.Transport = wire
	driverBus, err := gatewaycore.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = driverBus.Close() })
	driverBus.Start(ctx)
	registerConnectedSite(t, driverBus)

	decoy := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()}}
	gatewayCfg := cfg
	gatewayCfg.Transport = decoy
	surface.gateway, err = gatewaycore.New(ctx, gatewayCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = surface.gateway.Close() })
	surface.gateway.Start(ctx)
	surface.sourceProvider = func() (byte, bool) { return gatewaySource, true }

	previousFactory := activeHeatingFactory
	activeHeatingFactory = newLentHeatingFactory(func(context.Context) (any, any, any, any, func() int, func() string, error) {
		if err := heatingFactory().AwaitAdmission(heatingInstanceKey); err != nil {
			return nil, nil, nil, nil, nil, nil, err
		}
		return driverBus.Registry, driverBus.Bus, driverBus.Transport, driverBus.Router, driverBus.RefreshRouterPlanes, nil, nil
	})
	t.Cleanup(func() { activeHeatingFactory = previousFactory })
	factory := heatingFactory()
	stepped := connectedSteppedFactory{Factory: factory, ready: make(chan connectedRefresh, 1), now: time.Now}
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{heatingHostInstance(cfg, true)}, stepped)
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
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	if err := factory.Admit(heatingInstanceKey, cfg.ScanSource, resolveStartupScanSourceConfig(cfg).StartupCompanionTarget); err != nil {
		t.Fatal(err)
	}
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	if err := installGatewayHTTPMCPSurface(surface); err != nil {
		t.Fatal(err)
	}
	schema, err := graphql.NewQuerySchema(surface.builder)
	if err != nil {
		t.Fatal(err)
	}
	handler := surface.server.Handler()
	tools := gatewayInventoryProfiles(t)["b503_enabled"]
	toolFor := func(suffix string) string {
		t.Helper()
		index := slices.IndexFunc(tools, func(name string) bool { return strings.HasSuffix(name, suffix) })
		if index < 0 {
			t.Fatalf("no B503 tool ending in %q", suffix)
		}
		return tools[index]
	}
	assertParity := func(tool, args, query, field, wantJSON string) {
		t.Helper()
		envelope := mcpCallToolEnvelope(t, handler, tool, args)
		meta, _ := envelope["meta"].(map[string]any)
		capabilities, _ := meta["capabilities"].(map[string]any)
		capability, _ := capabilities["vaillant_b503"].(map[string]any)
		if meta["data_hash"] == nil || meta["contract"] == nil || capability["reason"] != "UNKNOWN" || capability["available"] != false {
			t.Fatalf("%s envelope = %+v", tool, envelope)
		}
		graph := graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: query, Context: ctx})
		if len(graph.Errors) != 0 {
			t.Fatalf("%s GraphQL errors = %+v", field, graph.Errors)
		}
		for _, data := range []any{envelope["data"], graph.Data.(map[string]any)[field]} {
			encoded, err := json.Marshal(data)
			if err != nil || string(encoded) != wantJSON {
				t.Errorf("%s data = %s, error = %v, want %s", field, encoded, err, wantJSON)
			}
		}
	}
	assertParity(b503CurrentTool, `{"target_address":21}`, b503CurrentQuery, "current", `{"first_active_error":281,"slots":[281,null,null,null,null]}`)
	assertParity(b503CurrentTool, `{}`, strings.Replace(b503CurrentQuery, "(target_address:21)", "", 1), "current", `{"first_active_error":567,"slots":[567,null,null,null,null]}`)
	assertParity(toolFor("_service_current_get"), `{"target_address":21}`,
		`{ service: vaillant_service_current(target_address:21) { first_active_error slots } }`,
		"service", `{"first_active_error":79,"slots":[79,null,null,null,null]}`)
	assertParity(toolFor("_errors_history_get"), `{"target_address":21}`,
		`{ record: vaillant_error_history(target_address:21) { index first_active_error slots } }`,
		"record", `{"first_active_error":70,"index":9,"slots":[70,null,null,null,null]}`)
	assertParity(toolFor("_service_history_get"), `{"target_address":21,"index":7}`,
		`{ record: vaillant_service_history(target_address:21,index:7) { index first_active_error slots } }`,
		"record", `{"first_active_error":74,"index":7,"slots":[74,null,null,null,null]}`)
	assertParity(b503HistoryTool, `{"target_address":21,"limit":2}`, b503HistoryQuery, "history",
		`{"failure":null,"records":[{"first_active_error":338,"index":0,"slots":[338,null,null,null,null]},{"first_active_error":339,"index":1,"slots":[339,null,null,null,null]}]}`)
	assertParity(b503HistoryTool, `{"target_address":21,"limit":4}`, strings.Replace(b503HistoryQuery, "limit:2", "limit:4", 1), "history",
		`{"failure":{"code":"DECODE_FAILED","index":2,"message":"b503: payload shorter than required for selector: Errorhistory wants 11 bytes, got 1"},"records":[{"first_active_error":338,"index":0,"slots":[338,null,null,null,null]},{"first_active_error":339,"index":1,"slots":[339,null,null,null,null]}]}`)
	assertParity(b503SessionTool, `{"target_address":21}`, b503SessionQuery, "session", `{"owned":false,"state":"Idle"}`)

	for _, step := range []struct{ action, code, graphError string }{
		{"enable", "UNKNOWN", "b503mcp: UNKNOWN"},
		{"enable", "UNKNOWN", "b503mcp: UNKNOWN"},
		{"read", "SESSION_BUSY", "b503mcp: SESSION_BUSY"},
		{"disable", "SESSION_BUSY", "b503mcp: SESSION_BUSY"},
		{"0003", "INVALID_ARGUMENT", "invalid action (must be enable|read|disable)"},
	} {
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":{"action":%q,"target_address":21,"issuer_token":"unowned"}}}`, b503MonitorTool, step.action)
		response := mcpRPC(t, handler, body)
		if response.Error != nil || response.Result == nil {
			t.Fatalf("%s MCP response = %+v", step.action, response)
		}
		content := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
		if response.Result["isError"] != true || !strings.Contains(content, `"data":null`) || !strings.Contains(content, `"code":"`+step.code+`"`) {
			t.Errorf("%s MCP response = %s, want %s", step.action, content, step.code)
		}
		graph := graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: fmt.Sprintf(b503MonitorQuery, step.action, "unowned", 21, "issuer_token"), Context: ctx})
		if len(graph.Errors) != 1 || graph.Errors[0].Message != step.graphError {
			t.Errorf("%s GraphQL errors = %+v, want %s", step.action, graph.Errors, step.graphError)
		}
	}
	assertParity(b503SessionTool, `{"target_address":21}`, b503SessionQuery, "session", `{"owned":false,"state":"Idle"}`)
	graph := graphqlgo.Do(graphqlgo.Params{Schema: schema, Context: ctx, RequestString: `{
		capabilities: vaillant_capabilities(target_address:21) { vaillant_b503 { reason available } }
	}`})
	encoded, err := json.Marshal(graph.Data)
	if len(graph.Errors) != 0 || err != nil || string(encoded) != `{"capabilities":{"vaillant_b503":{"available":false,"reason":"UNKNOWN"}}}` {
		t.Errorf("GraphQL availability = %s, errors = %+v, encode error = %v", encoded, graph.Errors, err)
	}

	request := func(target byte, payload string) string {
		return fmt.Sprintf("%02x>%02x b503:%s", cfg.ScanSource, target, payload)
	}
	want := []string{
		request(21, "0001"), request(21, "0001"), request(8, "0001"), request(8, "0001"),
		request(21, "0002"), request(21, "0002"), request(21, "0101"), request(21, "0101"),
		request(21, "010207"), request(21, "010207"),
		request(21, "010100"), request(21, "010101"), request(21, "010100"), request(21, "010101"),
		request(21, "010100"), request(21, "010101"), request(21, "010102"),
		request(21, "010100"), request(21, "010101"), request(21, "010102"),
	}
	if got := wire.frames(); !slices.Equal(got, want) {
		t.Errorf("driver frames = %v, want %v", got, want)
	}
	if got := decoy.sent(); got != (pf02WireActivity{}) {
		t.Errorf("gateway transport activity = %+v, want zero", got)
	}
}

// The ordinary synthetic wire echoes requests. Add fixed read replies at
// telegram completion and retain the requests observed on the driver bus.
type b503ParityWire struct {
	connectedCountingWire
	requests []string
	replied  bool
}

func (wire *b503ParityWire) StartArbitration(source byte) error {
	if err := wire.connectedCountingWire.StartArbitration(source); err != nil {
		return err
	}
	wire.mu.Lock()
	wire.replied = false
	wire.mu.Unlock()
	return nil
}

func (wire *b503ParityWire) Write(payload []byte) (int, error) {
	n, err := wire.connectedCountingWire.Write(payload)
	wire.mu.Lock()
	defer wire.mu.Unlock()
	packet := wire.telegram
	if !wire.answered || wire.replied || len(packet) < 6 || packet[2] != 0xb5 || packet[3] != 3 {
		return n, err
	}
	wire.replied = true
	selector := hex.EncodeToString(packet[5 : len(packet)-1])
	wire.requests = append(wire.requests, fmt.Sprintf("%02x>%02x b503:%s", packet[0], packet[1], selector))
	// Each synthetic reply carries ACK, length, body and CRC.
	reply := ""
	switch selector {
	case "0001":
		switch packet[1] {
		case 21:
			reply = "000a1901ffffffffffffffffbd"
		case 8:
			reply = "000a3702ffffffffffffffff4e"
		}
	case "0002":
		reply = "000a4f00ffffffffffffffff37"
	case "0101":
		reply = "000b094600ffffffffffffffffd2"
	case "010100":
		reply = "000b005201ffffffffffffffff8a"
	case "010101":
		reply = "000b015301ffffffffffffffffda"
	case "010102":
		reply = "0001019a"
	case "010207":
		reply = "000b074a00ffffffffffffffff70"
	}
	encoded, decodeErr := hex.DecodeString(reply)
	wire.pending = append(wire.pending, encoded...)
	return n, errors.Join(err, decodeErr)
}

func (wire *b503ParityWire) frames() []string {
	wire.mu.Lock()
	defer wire.mu.Unlock()
	return slices.Clone(wire.requests)
}
