package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-ebusreg/router"
)

type testRegistry struct {
	entries map[byte]registry.DeviceEntry
	order   []byte
}

func (r *testRegistry) Iterate(fn func(registry.DeviceEntry) bool) {
	for _, addr := range r.order {
		entry := r.entries[addr]
		if entry == nil {
			continue
		}
		if !fn(entry) {
			return
		}
	}
}

func (r *testRegistry) Lookup(address byte) (registry.DeviceEntry, bool) {
	entry, ok := r.entries[address]
	return entry, ok
}

// LookupSlot satisfies mcp.Registry (added in P3.5 so MCP can project
// AddressSlot discovery_source / verification_state into device JSON).
// The test fake holds no slots; tests that verify the new fields use
// a real registry.DeviceRegistry instead of testRegistry.
func (r *testRegistry) LookupSlot(byte) (*registry.AddressSlot, bool) {
	return nil, false
}

// LookupSlotSnapshot satisfies mcp.Registry (added in P8.3 — value-typed
// snapshot used by lookupDiscoveryLabels for race-free enum reads).
// The test fake holds no slots.
func (r *testRegistry) LookupSlotSnapshot(byte) (registry.AddressSlotSnapshot, bool) {
	return registry.AddressSlotSnapshot{}, false
}

// IterateSnapshots satisfies mcp.Registry (added in P9). The test fake
// has no notion of snapshots; iterate the existing entries map and
// emit a minimal snapshot per entry so tests that exercise the
// snapshot-iteration path still work.
func (r *testRegistry) IterateSnapshots(fn func(registry.DeviceEntrySnapshot) bool) {
	for _, entry := range r.entries {
		snap := registry.DeviceEntrySnapshot{
			PrimaryAddress: entry.PrimaryDisplayAddress(),
			Addresses:      entry.Addresses(),
			Manufacturer:   entry.Manufacturer(),
			DeviceID:       entry.DeviceID(),
		}
		if !fn(snap) {
			return
		}
	}
}

// LookupEntrySnapshot satisfies mcp.Registry (added in P9). Builds a
// minimal snapshot from the test fake's entries map.
func (r *testRegistry) LookupEntrySnapshot(addr byte) (registry.DeviceEntrySnapshot, bool) {
	entry, ok := r.entries[addr]
	if !ok {
		return registry.DeviceEntrySnapshot{}, false
	}
	return registry.DeviceEntrySnapshot{
		PrimaryAddress: entry.PrimaryDisplayAddress(),
		Addresses:      entry.Addresses(),
		Manufacturer:   entry.Manufacturer(),
		DeviceID:       entry.DeviceID(),
	}, true
}

type testInvoker struct {
	calls []invokeCall
}

type invokeCall struct {
	plane  string
	method string
}

func (i *testInvoker) Invoke(ctx context.Context, plane router.Plane, methodName string, params map[string]any) (any, error) {
	i.calls = append(i.calls, invokeCall{plane: plane.Name(), method: methodName})
	return map[string]any{"ok": true}, nil
}

type testStatusProvider struct {
	daemon  ServiceStatus
	adapter ServiceStatus
}

func (p testStatusProvider) DaemonStatus() ServiceStatus {
	return p.daemon
}

func (p testStatusProvider) AdapterStatus() ServiceStatus {
	return p.adapter
}

func TestServer_InitializeAndTools(t *testing.T) {
	reg := &testRegistry{entries: make(map[byte]registry.DeviceEntry)}
	server, err := NewServer(reg, &testInvoker{})
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
	}
	if err := server.SetServerVersion("0.6.56"); err != nil {
		t.Fatalf("SetServerVersion error = %v", err)
	}

	res := doRPC(t, server.Handler(), rpcRequest{JSONRPC: "2.0", ID: 1, Method: "initialize", Params: json.RawMessage(`{}`)})
	if res.Error != nil {
		t.Fatalf("initialize error = %+v", res.Error)
	}
	resultMap, ok := res.Result.(map[string]any)
	if !ok {
		t.Fatalf("initialize result type = %T; want map", res.Result)
	}
	if resultMap["protocolVersion"] == "" {
		t.Fatalf("missing protocolVersion in initialize result")
	}
	if resultMap["sessionId"] == "" {
		t.Fatalf("missing sessionId in initialize result")
	}
	serverInfo, ok := resultMap["serverInfo"].(map[string]any)
	if !ok || serverInfo["name"] != "helianthus-gateway" || serverInfo["version"] != "0.6.56" {
		t.Fatalf("serverInfo = %#v; want the gateway name and the process release version", resultMap["serverInfo"])
	}

	res = doRPC(t, server.Handler(), rpcRequest{JSONRPC: "2.0", ID: 2, Method: "tools/list", Params: nil})
	if res.Error != nil {
		t.Fatalf("tools/list error = %+v", res.Error)
	}
	resultMap, ok = res.Result.(map[string]any)
	if !ok {
		t.Fatalf("tools/list result type = %T; want map", res.Result)
	}
	tools, ok := resultMap["tools"].([]any)
	if !ok || len(tools) != 1 || tools[0].(map[string]any)["name"] != toolRuntimeStatusGetName {
		t.Fatalf("tools = %#v; want only %q", resultMap["tools"], toolRuntimeStatusGetName)
	}
}

func TestServer_ToolsCallRuntimeStatus(t *testing.T) {
	reg := &testRegistry{entries: make(map[byte]registry.DeviceEntry)}
	server, err := NewServer(reg, &testInvoker{})
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
	}
	server.SetStatusProvider(testStatusProvider{
		daemon: ServiceStatus{
			Status:           "running",
			FirmwareVersion:  "1.2.3",
			UpdatesAvailable: false,
			InitiatorAddress: "0x15",
		},
		adapter: ServiceStatus{
			Status:           "connected",
			FirmwareVersion:  "2.0.0",
			UpdatesAvailable: true,
		},
	})

	res := doRPC(t, server.Handler(), rpcRequest{
		JSONRPC: "2.0",
		ID:      1,
		Method:  "tools/call",
		Params:  json.RawMessage(`{"name":"helianthus_runtime_status_get","arguments":{}}`),
	})
	if res.Error != nil {
		t.Fatalf("tools/call runtime status error = %+v", res.Error)
	}
	resultMap, ok := res.Result.(map[string]any)
	if !ok {
		t.Fatalf("runtime status result type = %T; want map", res.Result)
	}
	content, ok := resultMap["content"].([]any)
	if !ok || len(content) != 1 {
		t.Fatalf("runtime status content = %#v; want 1 item", resultMap["content"])
	}
	contentItem, ok := content[0].(map[string]any)
	if !ok {
		t.Fatalf("runtime status content item type = %T; want map", content[0])
	}
	text, _ := contentItem["text"].(string)
	envelope := parseEnvelope(t, text)
	data, ok := envelope["data"].(map[string]any)
	if !ok {
		t.Fatalf("runtime status data type = %T; want map", envelope["data"])
	}
	daemon, ok := data["daemon_status"].(map[string]any)
	if !ok {
		t.Fatalf("daemon_status type = %T; want map", data["daemon_status"])
	}
	if got, _ := daemon["initiator_address"].(string); got != "0x15" {
		t.Fatalf("daemon initiator_address = %q; want 0x15", got)
	}
	adapter, ok := data["adapter_status"].(map[string]any)
	if !ok {
		t.Fatalf("adapter_status type = %T; want map", data["adapter_status"])
	}
	if got, _ := adapter["status"].(string); got != "connected" {
		t.Fatalf("adapter status = %q; want connected", got)
	}
}

func TestClassifyToolError_KnownMappings(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		err         error
		code        string
		retriable   bool
		sourceLayer string
	}{
		{name: "deadline exceeded", err: context.DeadlineExceeded, code: "TIMEOUT", retriable: true, sourceLayer: "gateway"},
		{name: "deadline exceeded wrapped", err: fmt.Errorf("capture: %w", context.DeadlineExceeded), code: "TIMEOUT", retriable: true, sourceLayer: "gateway"},
		{name: "any other error", err: errors.New("fixture"), code: "INTERNAL", retriable: false, sourceLayer: "gateway"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, retriable, sourceLayer := classifyToolError(tc.err)
			if code != tc.code || retriable != tc.retriable || sourceLayer != tc.sourceLayer {
				t.Fatalf("classifyToolError(%s) = (%q,%v,%q); want (%q,%v,%q)",
					tc.name, code, retriable, sourceLayer, tc.code, tc.retriable, tc.sourceLayer)
			}
		})
	}
}

func parseEnvelope(t *testing.T, text string) map[string]any {
	t.Helper()
	var envelope map[string]any
	if err := json.Unmarshal([]byte(text), &envelope); err != nil {
		t.Fatalf("Unmarshal envelope error = %v. text=%q", err, text)
	}
	return envelope
}

func envelopeFromResult(t *testing.T, res rpcResponse) map[string]any {
	t.Helper()
	if res.Error != nil {
		t.Fatalf("unexpected rpc error = %+v", res.Error)
	}
	resultMap, ok := res.Result.(map[string]any)
	if !ok {
		t.Fatalf("result type = %T; want map", res.Result)
	}
	content, ok := resultMap["content"].([]any)
	if !ok || len(content) != 1 {
		t.Fatalf("content = %#v; want 1 item", resultMap["content"])
	}
	contentItem, ok := content[0].(map[string]any)
	if !ok {
		t.Fatalf("content item type = %T; want map", content[0])
	}
	text, _ := contentItem["text"].(string)
	if text == "" {
		t.Fatal("content.text empty")
	}
	return parseEnvelope(t, text)
}

func hasToolName(tools []any, name string) bool {
	for _, raw := range tools {
		toolMap, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if got, _ := toolMap["name"].(string); got == name {
			return true
		}
	}
	return false
}

func assertToolErrorCode(t *testing.T, res rpcResponse, wantCode string) {
	t.Helper()
	if res.Error != nil {
		t.Fatalf("unexpected rpc error = %+v", res.Error)
	}
	resultMap, ok := res.Result.(map[string]any)
	if !ok {
		t.Fatalf("result type = %T; want map", res.Result)
	}
	if isError, _ := resultMap["isError"].(bool); !isError {
		t.Fatalf("isError=false; want true")
	}
	content, ok := resultMap["content"].([]any)
	if !ok || len(content) != 1 {
		t.Fatalf("content = %#v; want 1 item", resultMap["content"])
	}
	contentItem, ok := content[0].(map[string]any)
	if !ok {
		t.Fatalf("content item type = %T; want map", content[0])
	}
	text, _ := contentItem["text"].(string)
	if text == "" {
		t.Fatal("content.text empty")
	}
	envelope := parseEnvelope(t, text)
	errorPayload, ok := envelope["error"].(map[string]any)
	if !ok {
		t.Fatalf("error payload type = %T; want map", envelope["error"])
	}
	if code, _ := errorPayload["code"].(string); code != wantCode {
		t.Fatalf("error code = %q; want %q", code, wantCode)
	}
}

func doRPC(t *testing.T, handler http.Handler, req rpcRequest) rpcResponse {
	t.Helper()

	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("Marshal request error = %v", err)
	}
	r := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(raw))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)

	var res rpcResponse
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
		t.Fatalf("Unmarshal response error = %v. body=%q", err, w.Body.String())
	}
	return res
}
