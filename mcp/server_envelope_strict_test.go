package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type p91StatusProvider struct {
	staticStatusProvider
	calls int
}

func (p *p91StatusProvider) DaemonStatus() ServiceStatus {
	p.calls++
	return ServiceStatus{Status: "synthetic"}
}

func p91Server(t *testing.T) (*Server, *p91StatusProvider, *rcFake) {
	t.Helper()
	server, err := NewServer(&testRegistry{}, &testInvoker{})
	if err != nil {
		t.Fatal(err)
	}
	status := &p91StatusProvider{}
	server.SetStatusProvider(status)
	control := &rcFake{}
	if err := RegisterRuntimeControlTools(server, control); err != nil {
		t.Fatal(err)
	}
	return server, status, control
}

func p91Params(tool string) string {
	return fmt.Sprintf(`{"name":%q,"arguments":{}}`, tool)
}

func p91Request(t *testing.T, server *Server, body string) rpcResponse {
	t.Helper()
	recorder := httptest.NewRecorder()
	// ServeHTTP directly: no listener or background goroutine is needed.
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("HTTP status = %d; want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	var response rpcResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return response
}

// p91Refusal sends a body and returns the refusal. It asserts on the serialized
// bytes that the answer carries an explicit null id and no result.
func p91Refusal(t *testing.T, server *Server, body string) rpcError {
	t.Helper()
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("HTTP status = %d; want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(recorder.Body.Bytes(), &members); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if string(members["id"]) != "null" || !strings.Contains(recorder.Body.String(), `"id":null`) {
		t.Fatalf("response = %s; want an explicit null id", recorder.Body.String())
	}
	if _, ok := members["result"]; ok {
		t.Fatalf("response = %s; want no result", recorder.Body.String())
	}
	var refusal rpcError
	if err := json.Unmarshal(members["error"], &refusal); err != nil || refusal.Code != -32600 {
		t.Fatalf("response = %s; want an invalid request error (%v)", recorder.Body.String(), err)
	}
	return refusal
}

// Every member of rpcRequest is doubled in each spelling that encoding/json
// decodes into the same field. An exact-letter comparison lets the case
// variants through, and a fixed refusal text fails the member name. The valid
// id of a refused request is not echoed.
func TestP91DuplicateEnvelopeMembersRejectBeforeTools(t *testing.T) {
	for _, tool := range []string{toolRuntimeStatusGetName, RuntimeControlListTool} {
		t.Run(tool, func(t *testing.T) {
			params := p91Params(tool)
			members := []struct {
				name, extra, doubled string
			}{
				{"method", `"method":"tools/call"`, "method"},
				{"method_title_case", `"Method":"tools/list"`, "method"},
				{"method_upper_case", `"METHOD":"tools/list"`, "method"},
				{"method_escaped", `"meth\u006fd":"tools/call"`, "method"},
				{"method_other_value_type", `"Method":5`, "method"},
				{"params", `"params":` + params, "params"},
				{"params_title_case", `"Params":{}`, "params"},
				{"params_long_s", `"param\u017f":{}`, "params"},
				{"id", `"id":"request-a"`, "id"},
				{"id_other_value", `"id":"request-b"`, "id"},
				{"id_title_case", `"Id":"request-b"`, "id"},
				{"id_upper_case", `"ID":"request-b"`, "id"},
				{"jsonrpc", `"jsonrpc":"2.0"`, "jsonrpc"},
				{"jsonrpc_equivalent_encoding", `"jsonrpc":"2\u002e0"`, "jsonrpc"},
				{"jsonrpc_upper_case", `"JSONRPC":"2.0"`, "jsonrpc"},
				{"jsonrpc_long_s", `"j\u017fonrpc":"2.0"`, "jsonrpc"},
				{"unknown", `"extension":1,"extension":2`, "extension"},
			}
			canonical := fmt.Sprintf(`"jsonrpc":"2.0","id":"request-a","method":"tools/call","params":%s`, params)
			for _, member := range members {
				for _, first := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/first=%t", member.name, first), func(t *testing.T) {
						server, status, control := p91Server(t)
						if !server.hasToolNamed(tool) {
							t.Fatalf("tool %q is not registered", tool)
						}
						body := "{" + canonical + "," + member.extra + "}"
						if first {
							body = "{" + member.extra + "," + canonical + "}"
						}
						refusal := p91Refusal(t, server, body)
						if want := fmt.Sprintf("duplicate jsonrpc request member %q", member.doubled); refusal.Message != want {
							t.Fatalf("message = %q; want %q", refusal.Message, want)
						}
						if status.calls != 0 || control.lists != 0 {
							t.Fatalf("tool providers ran: status=%d lists=%d", status.calls, control.lists)
						}
					})
				}
			}
		})
	}
}

// Members that no field of rpcRequest takes are two members when their letters
// differ, and a notification keeps its empty answer.
func TestP91EnvelopeMembersOutsideTheRequestAndNotifications(t *testing.T) {
	server, _, _ := p91Server(t)
	response := p91Request(t, server, `{"jsonrpc":"2.0","id":"request-a","method":"ping","extension":1,"Extension":2}`)
	if response.Error != nil || response.ID != "request-a" {
		t.Fatalf("response = %+v; want the ping answered", response)
	}
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"jsonrpc":"2.0","method":"ping"}`)))
	if recorder.Code != http.StatusNoContent || recorder.Body.Len() != 0 {
		t.Fatalf("notification answer = %d %q; want 204 without a body", recorder.Code, recorder.Body.String())
	}
}

// The refusal text is the validator's own, so another failure of the validator
// is not reported as a doubled member.
func TestP91EnvelopeValidatorNamesItsOwnFailure(t *testing.T) {
	err := validateRPCEnvelopeMembers([]byte(`{"jsonrpc":`))
	if err == nil || strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("error = %v; want a failure that is not a duplicate", err)
	}
}

func TestP91ValidEnvelopePreservesToolResponses(t *testing.T) {
	for _, tool := range []string{toolRuntimeStatusGetName, RuntimeControlListTool} {
		for _, reordered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reordered=%t", tool, reordered), func(t *testing.T) {
				server, status, control := p91Server(t)
				params := p91Params(tool)
				// The pre-existing dispatch path is the response compatibility oracle.
				result, rpcErr := server.dispatch(context.Background(), "tools/call", json.RawMessage(params))
				if rpcErr != nil {
					t.Fatalf("positive dispatch failed: %+v", rpcErr)
				}
				status.calls, control.lists = 0, 0
				body := fmt.Sprintf(`{"jsonrpc":"2.0","id":"request-a","method":"tools/call","params":%s}`, params)
				if reordered {
					body = fmt.Sprintf(`{"params":%s,"method":"tools/call","id":"request-a","jsonrpc":"2.0"}`, params)
				}
				response := p91Request(t, server, body)
				if response.JSONRPC != "2.0" || response.ID != "request-a" || response.Error != nil || response.Result == nil {
					t.Fatalf("positive response = %+v", response)
				}
				wantStatus, wantLists := 0, 0
				if tool == toolRuntimeStatusGetName {
					wantStatus = 1
				} else {
					wantLists = 1
				}
				if status.calls != wantStatus || control.lists != wantLists {
					t.Fatalf("provider calls status=%d lists=%d; want %d, %d", status.calls, control.lists, wantStatus, wantLists)
				}
				if got, want := p91NormalizedResult(t, response.Result), p91NormalizedResult(t, result); !bytes.Equal(got, want) {
					t.Fatalf("response changed:\ngot  %s\nwant %s", got, want)
				}
			})
		}
	}
}

func p91NormalizedResult(t *testing.T, result any) []byte {
	t.Helper()
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil || len(decoded.Content) != 1 || decoded.IsError {
		t.Fatalf("invalid successful tool result: %s (%v)", encoded, err)
	}
	envelope := parseEnvelope(t, decoded.Content[0].Text)
	meta, ok := envelope["meta"].(map[string]any)
	if !ok {
		t.Fatalf("missing meta: %s", encoded)
	}
	timestamp, ok := meta["data_timestamp"].(string)
	if !ok {
		t.Fatalf("missing data_timestamp: %s", encoded)
	}
	if _, err := time.Parse(time.RFC3339Nano, timestamp); err != nil {
		t.Fatalf("invalid data_timestamp: %v", err)
	}
	// Only the wall-clock field varies between otherwise identical tool calls.
	delete(meta, "data_timestamp")
	text, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	var original map[string]any
	if err := json.Unmarshal(encoded, &original); err != nil {
		t.Fatal(err)
	}
	original["content"].([]any)[0].(map[string]any)["text"] = string(text)
	normalized, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	return normalized
}

func TestP91EnvelopeValidationDoesNotRecurseIntoParams(t *testing.T) {
	server, status, control := p91Server(t)
	response := p91Request(t, server, `{"jsonrpc":"2.0","id":"request-a","method":"ping","params":{"nested":{"value":1,"value":2}}}`)
	if response.Error != nil || response.Result == nil {
		t.Fatalf("nested members affected envelope validation: %+v", response)
	}
	// The request passes the envelope check and reaches the tool, which refuses
	// its own doubled argument.
	for _, second := range []string{"driver_id", "Driver_id"} {
		response = p91Request(t, server, fmt.Sprintf(`{"jsonrpc":"2.0","id":"request-a","method":"tools/call","params":{"name":%q,"arguments":{"driver_id":"ebusreg.primary",%q:"ebusreg.primary"}}}`, RuntimeControlGetTool, second))
		if response.ID != "request-a" {
			t.Fatalf("id = %#v; want the request id", response.ID)
		}
		assertToolErrorCode(t, response, "INVALID_ARGUMENT")
	}
	// A tool without its own duplicate rule answers with invalid params.
	response = p91Request(t, server, fmt.Sprintf(`{"jsonrpc":"2.0","id":"request-a","method":"tools/call","params":{"name":%q,"arguments":{"value":1,"value":2}}}`, toolRuntimeStatusGetName))
	if response.Error == nil || response.Error.Code != -32602 || response.ID != "request-a" {
		t.Fatalf("params duplicate behavior changed: %+v", response)
	}
	if status.calls != 0 || control.gets != 0 {
		t.Fatal("invalid params invoked a provider")
	}
}
