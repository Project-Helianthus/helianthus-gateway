package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
)

type emptyMCPRegistry struct{}

func (emptyMCPRegistry) Iterate(func(registry.DeviceEntry) bool) {}

func (emptyMCPRegistry) Lookup(byte) (registry.DeviceEntry, bool) {
	return nil, false
}

// LookupSlot satisfies mcp.Registry (added in P3.5 so MCP can project
// AddressSlot discovery_source / verification_state into device JSON).
// Empty test fake returns no slot.
func (emptyMCPRegistry) LookupSlot(byte) (*registry.AddressSlot, bool) {
	return nil, false
}

// LookupSlotSnapshot satisfies mcp.Registry (added in P8.3 — value-typed
// snapshot for race-free enum reads). Empty test fake.
func (emptyMCPRegistry) LookupSlotSnapshot(byte) (registry.AddressSlotSnapshot, bool) {
	return registry.AddressSlotSnapshot{}, false
}

// IterateSnapshots satisfies mcp.Registry (added in P9). Empty fake.
func (emptyMCPRegistry) IterateSnapshots(func(registry.DeviceEntrySnapshot) bool) {}

// LookupEntrySnapshot satisfies mcp.Registry (added in P9). Empty fake.
func (emptyMCPRegistry) LookupEntrySnapshot(byte) (registry.DeviceEntrySnapshot, bool) {
	return registry.DeviceEntrySnapshot{}, false
}

func mcpCallToolEnvelope(t *testing.T, handler http.Handler, name string, arguments string) map[string]any {
	t.Helper()

	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + name + `","arguments":` + arguments + `}}`
	response := mcpRPC(t, handler, body)
	if response.Error != nil {
		t.Fatalf("tools/call %s error = %+v", name, response.Error)
	}
	if response.Result == nil {
		t.Fatalf("tools/call %s result = nil", name)
	}

	content, ok := response.Result["content"].([]any)
	if !ok || len(content) != 1 {
		t.Fatalf("tools/call %s content = %#v; want 1 item", name, response.Result["content"])
	}
	contentItem, ok := content[0].(map[string]any)
	if !ok {
		t.Fatalf("tools/call %s content item type = %T; want map", name, content[0])
	}
	text, _ := contentItem["text"].(string)
	if text == "" {
		t.Fatalf("tools/call %s content.text empty", name)
	}

	var envelope map[string]any
	if err := json.Unmarshal([]byte(text), &envelope); err != nil {
		t.Fatalf("tools/call %s envelope unmarshal: %v", name, err)
	}
	if envelope["error"] != nil {
		t.Fatalf("tools/call %s envelope error = %#v; want nil", name, envelope["error"])
	}
	return envelope
}

type mcpRPCResponse struct {
	Result map[string]any `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func mcpRPC(t *testing.T, handler http.Handler, body string) mcpRPCResponse {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("rpc status = %d; want %d body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}

	var response mcpRPCResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("rpc response unmarshal: %v body=%s", err, rec.Body.String())
	}
	return response
}
