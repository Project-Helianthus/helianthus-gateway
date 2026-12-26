package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/vaillant/b503session"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

const (
	b503CurrentTool = "ebus_v1_vaillant_errors_get"
	b503HistoryTool = "ebus_v1_vaillant_errors_history_list"
	b503MonitorTool = "ebus_v1_vaillant_live_monitor_get"
	b503SessionTool = "ebus_v1_vaillant_live_monitor_session_get"
)

type b503TimeoutDispatcher struct{}

var errB503Timeout = errors.New("b503dispatcher: ctx canceled before bus turnaround")

func (b503TimeoutDispatcher) Invoke(context.Context, byte, []byte) ([]byte, error) {
	return nil, errB503Timeout
}

func (b503TimeoutDispatcher) InvokeB503Outcome(context.Context, byte, []byte) mcp.B503DispatchOutcome {
	return mcp.B503DispatchOutcome{Err: errB503Timeout}
}

func TestIssue552B503DispatcherTimeoutMCP(t *testing.T) {
	for _, tc := range []struct{ name, tool, args string }{
		{"errors get", b503CurrentTool, `{"target_address":21}`},
		{"live enable", b503MonitorTool, `{"action":"enable","target_address":21}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}
			manager := b503session.New(b503session.TransportKey{AdapterInstanceID: "timeout", TransportEpoch: 1}, 30*time.Second, nil)
			mcp.RegisterVaillantB503Tools(server, mcp.VaillantB503Options{
				Operations: mcp.LegacyB503Operations(b503TimeoutDispatcher{}, manager), DefaultTarget: defaultVaillantTarget,
			})
			response := mcpRPC(t, server.Handler(), `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+tc.tool+`","arguments":`+tc.args+`}}`)
			if response.Error != nil || response.Result == nil {
				t.Fatalf("MCP response error=%+v result=%#v", response.Error, response.Result)
			}
			content := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
			if !strings.Contains(content, `"code":"UPSTREAM_RPC_FAILED"`) || strings.Contains(content, `"code":"UPSTREAM_TIMEOUT"`) {
				t.Fatalf("MCP timeout classification drift: %s", content)
			}
		})
	}
}

// The MCP tools and the methods of the driver's namespace read the same slots. The
// namespace also says what an error or history entry holds: its category and state.
func TestB503RegisteredFactoryMCPGraphQLParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	t.Cleanup(cancel)
	surface := httpSurfaceMCPFixture(t)
	cfg := rccOwnedConfig()
	cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	cfg.ScanSource = connectedSiteAddresses.initiator
	cfg.ScanSourceAuto = false
	cfg.ScanOnStart = false
	cfg.BroadcastListen = false
	wire := &b503ParityWire{connectedCountingWire: newConnectedPublicationWire()}
	endpoint := newScriptedEndpoint(t, false)
	endpoint.mu.Lock()
	endpoint.busReply = wire.serve
	endpoint.mu.Unlock()
	cfg.TransportConfig.Address = endpoint.bound()

	host, _ := startConnectedOwner(t, ctx, cfg, nil, time.Now)
	admitConnectedSite(t, cfg.ScanSource, connectedSiteAddresses.controller)
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	if err := installGatewayHTTPMCPSurface(surface); err != nil {
		t.Fatal(err)
	}
	query, _, _, err := newHTTPControlPlaneGraphQLHandlers(surface.builder, graphql.NewBroadcastHub(nil), func() (mcp.Registry, mcp.Invoker) {
		return emptyMCPRegistry{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	namespace := &namespaceHost{ctx: ctx, host: host, query: query}
	methods := namespace.members(t)
	// call returns the canonical JSON of the native result.
	call := func(method, args string) string {
		t.Helper()
		key, found := methods[string(heatingRef.Driver)+" method "+method]
		if !found {
			t.Fatalf("%s is not listed in %v", method, methods)
		}
		var result any
		if err := json.Unmarshal(namespace.call(t, key, []byte(args)), &result); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		return string(encoded)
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
	assertResults := func(tool, method, args, wantJSON, wantNamespaceJSON string) {
		t.Helper()
		envelope := mcpCallToolEnvelope(t, handler, tool, args)
		meta, _ := envelope["meta"].(map[string]any)
		capabilities, _ := meta["capabilities"].(map[string]any)
		capability, _ := capabilities["vaillant_b503"].(map[string]any)
		if meta["data_hash"] == nil || meta["contract"] == nil || capability["reason"] != "UNKNOWN" || capability["available"] != false {
			t.Fatalf("%s envelope = %+v", tool, envelope)
		}
		if encoded, err := json.Marshal(envelope["data"]); err != nil || string(encoded) != wantJSON {
			t.Errorf("%s data = %s, error = %v, want %s", tool, encoded, err, wantJSON)
		}
		if got := call(method, args); got != wantNamespaceJSON {
			t.Errorf("%s data = %s, want %s", method, got, wantNamespaceJSON)
		}
	}
	assertParity := func(tool, method, args, wantJSON string) {
		t.Helper()
		assertResults(tool, method, args, wantJSON, wantJSON)
	}
	const (
		errorCategory   = `"category":{"grade":"Hypothesis","raw":1},`
		serviceCategory = `"category":{"grade":"Hypothesis","label":"predictive maintenance","raw":2},`
		codeOnly        = `,"state":"code_only"`
	)
	assertResults(b503CurrentTool, "vaillant_errors", `{"target_address":21}`, `{"first_active_error":281,"slots":[281,null,null,null,null]}`,
		`{`+errorCategory+`"first_active_error":281,"slots":[281,null,null,null,null]`+codeOnly+`}`)
	assertResults(b503CurrentTool, "vaillant_errors", `{}`, `{"first_active_error":567,"slots":[567,null,null,null,null]}`,
		`{`+errorCategory+`"first_active_error":567,"slots":[567,null,null,null,null]`+codeOnly+`}`)
	assertParity(toolFor("_service_current_get"), "vaillant_service_current", `{"target_address":21}`,
		`{"first_active_error":79,"slots":[79,null,null,null,null]}`)
	assertResults(toolFor("_errors_history_get"), "vaillant_error_history", `{"target_address":21}`,
		`{"first_active_error":70,"index":9,"slots":[70,null,null,null,null]}`,
		`{`+errorCategory+`"first_active_error":70,"index":9,"slots":[70,null,null,null,null]`+codeOnly+`}`)
	assertResults(toolFor("_service_history_get"), "vaillant_service_history", `{"target_address":21,"index":7}`,
		`{"first_active_error":74,"index":7,"slots":[74,null,null,null,null]}`,
		`{`+serviceCategory+`"first_active_error":74,"index":7,"slots":[74,null,null,null,null]`+codeOnly+`}`)
	assertResults(b503HistoryTool, "vaillant_errors_history", `{"target_address":21,"limit":2}`,
		`{"failure":null,"records":[{"first_active_error":338,"index":0,"slots":[338,null,null,null,null]},{"first_active_error":339,"index":1,"slots":[339,null,null,null,null]}]}`,
		`{"failure":null,"records":[{`+errorCategory+`"first_active_error":338,"index":0,"slots":[338,null,null,null,null]`+codeOnly+`},{`+errorCategory+`"first_active_error":339,"index":1,"slots":[339,null,null,null,null]`+codeOnly+`}]}`)
	assertResults(b503HistoryTool, "vaillant_errors_history", `{"target_address":21,"limit":4}`,
		`{"failure":{"code":"DECODE_FAILED","index":2,"message":"b503: payload shorter than required for selector: Errorhistory wants 11 bytes, got 1"},"records":[{"first_active_error":338,"index":0,"slots":[338,null,null,null,null]},{"first_active_error":339,"index":1,"slots":[339,null,null,null,null]}]}`,
		`{"failure":{"code":"DECODE_FAILED","index":2,"message":"b503: payload shorter than required for selector: Errorhistory wants 11 bytes, got 1"},"records":[{`+errorCategory+`"first_active_error":338,"index":0,"slots":[338,null,null,null,null]`+codeOnly+`},{`+errorCategory+`"first_active_error":339,"index":1,"slots":[339,null,null,null,null]`+codeOnly+`}]}`)
	assertParity(b503SessionTool, "vaillant_live_monitor_session", `{"target_address":21}`, `{"owned":false,"state":"Idle"}`)

	for _, step := range []struct{ action, code, message string }{
		{"enable", "UNKNOWN", "b503mcp: UNKNOWN"},
		{"enable", "UNKNOWN", "b503mcp: UNKNOWN"},
		{"read", "SESSION_BUSY", "b503mcp: SESSION_BUSY"},
		{"disable", "SESSION_BUSY", "b503mcp: SESSION_BUSY"},
		{"0003", "INVALID_ARGUMENT", "invalid action (must be enable|read|disable)"},
	} {
		args := fmt.Sprintf(`{"action":%q,"target_address":21,"issuer_token":"unowned"}`, step.action)
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, b503MonitorTool, args)
		response := mcpRPC(t, handler, body)
		if response.Error != nil || response.Result == nil {
			t.Fatalf("%s MCP response = %+v", step.action, response)
		}
		content := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
		if response.Result["isError"] != true || !strings.Contains(content, `"data":null`) || !strings.Contains(content, `"code":"`+step.code+`"`) {
			t.Errorf("%s MCP response = %s, want %s", step.action, content, step.code)
		}
		if got, want := call("vaillant_live_monitor", args), fmt.Sprintf(`{"error":{"code":%q,"message":%q}}`, step.code, step.message); got != want {
			t.Errorf("%s namespace result = %s, want %s", step.action, got, want)
		}
	}
	assertParity(b503SessionTool, "vaillant_live_monitor_session", `{"target_address":21}`, `{"owned":false,"state":"Idle"}`)
	if got := call("vaillant_capabilities", `{"target_address":21}`); got != `{"vaillant_b503":{"available":false,"reason":"UNKNOWN"}}` {
		t.Errorf("namespace availability = %s", got)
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

	// An eight-byte reply to an indexed request is a record of the category form.
	// Its code has no member in the MCP types, so no tool reports it as read.
	wire.answer("000801ffffffffff190187", "010101", "010207")
	const refused = `"code":"DECODE_FAILED"`
	for _, tc := range []struct{ tool, args string }{
		{toolFor("_errors_history_get"), `{"target_address":21,"index":1}`},
		{toolFor("_service_history_get"), `{"target_address":21,"index":7}`},
	} {
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, tc.tool, tc.args)
		response := mcpRPC(t, handler, body)
		if response.Error != nil || response.Result == nil {
			t.Fatalf("%s MCP response = %+v", tc.tool, response)
		}
		content := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
		if response.Result["isError"] != true || !strings.Contains(content, `"data":null`) || !strings.Contains(content, refused) {
			t.Errorf("%s MCP response = %s, want %s", tc.tool, content, refused)
		}
	}
	wantReads := []string{request(21, "010100"), request(21, "010101")}
	t.Run("MCPCategoryListStopsOnWire", func(t *testing.T) {
		before := len(wire.frames())
		envelope := mcpCallToolEnvelope(t, handler, b503HistoryTool, `{"target_address":21,"limit":3}`)
		encoded, err := json.Marshal(envelope["data"])
		wantList := `{"failure":{` + refused + `,"index":1,"message":"` + b503CategoryRecordMessage + `"},"records":[{"first_active_error":338,"index":0,"slots":[338,null,null,null,null]}]}`
		if err != nil || string(encoded) != wantList {
			t.Errorf("%s data = %s, error = %v, want %s", b503HistoryTool, encoded, err, wantList)
		}
		if got := wire.frames()[before:]; !slices.Equal(got, wantReads) {
			t.Errorf("MCP history requests = %v, want %v", got, wantReads)
		}
	})
	t.Run("GraphQLCategoryListStopsOnWire", func(t *testing.T) {
		before := len(wire.frames())
		target := byte(21)
		result, err := newB503GraphQLProvider().ErrorsHistory(ctx, &target, 3)
		failure := result.Failure
		if err != nil || failure == nil || failure.Index != 1 || failure.Code != "DECODE_FAILED" || failure.Message != b503CategoryRecordMessage {
			t.Errorf("GraphQL history failure = %+v, error = %v, want category decode failure at index 1", failure, err)
		}
		if len(result.Records) != 1 {
			t.Fatalf("GraphQL history records = %+v, want only index 0", result.Records)
		}
		code := 338
		record := result.Records[0]
		if record.Index != 0 || !reflect.DeepEqual(record.FirstActiveError, &code) || !reflect.DeepEqual(record.Slots, []*int{&code, nil, nil, nil, nil}) {
			t.Errorf("GraphQL history record = %+v, want index 0 with first active error %d and four empty slots", record, code)
		}
		if got := wire.frames()[before:]; !slices.Equal(got, wantReads) {
			t.Errorf("GraphQL history requests = %v, want %v", got, wantReads)
		}
	})
}

// The ordinary synthetic wire echoes requests. Add fixed read replies at
// telegram completion and retain the requests observed on the driver bus.
type b503ParityWire struct {
	connectedCountingWire
	requests []string
	replied  bool
	override map[string]string
}

// answer replaces the fixed reply to each of the given selectors.
func (wire *b503ParityWire) answer(reply string, selectors ...string) {
	wire.mu.Lock()
	defer wire.mu.Unlock()
	wire.override = map[string]string{}
	for _, selector := range selectors {
		wire.override[selector] = reply
	}
}

// serve connects the wire to the active connection of an adapter endpoint. The
// adapter sends the source itself once it wins arbitration.
func (wire *b503ParityWire) serve(session *scriptedSession) func(byte, byte) error {
	send := func(symbols ...byte) []byte {
		_, _ = wire.Write(symbols)
		wire.mu.Lock()
		defer wire.mu.Unlock()
		var reply []byte
		for _, symbol := range wire.pending {
			frame := scriptEncode(scriptReplyReceived, symbol)
			reply = append(reply, frame[:]...)
		}
		wire.pending = wire.pending[:0]
		return reply
	}
	return func(command, value byte) error {
		if command == scriptRequestStart {
			if err := wire.StartArbitration(value); err != nil {
				return err
			}
			send(value)
			return session.write(scriptEncode(scriptReplyStarted, value))
		}
		wire.mu.Lock()
		answered := wire.answered
		wire.mu.Unlock()
		switch {
		case value == 0xa9:
			return session.writeRaw(send(0xa9, 0))
		case value == scriptIdleSymbol && !answered:
			return session.writeRaw(send(0xa9, 1))
		default:
			return session.writeRaw(send(value))
		}
	}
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
	if replaced, found := wire.override[selector]; found {
		reply = replaced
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
