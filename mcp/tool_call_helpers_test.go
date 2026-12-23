package mcp

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type msp06CallResult struct {
	envelope map[string]any
	raw      string
	isError  bool
}

func msp06Call(t *testing.T, handler http.Handler, tool string, arguments map[string]any) msp06CallResult {
	t.Helper()
	return msp06CallWithHeaders(t, handler, tool, arguments, nil)
}

func msp06Map(t *testing.T, value any, path string) map[string]any {
	t.Helper()
	result, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("%s type = %T, want object", path, value)
	}
	return result
}

func msp06Slice(t *testing.T, value any, path string) []any {
	t.Helper()
	result, ok := value.([]any)
	if !ok {
		t.Fatalf("%s type = %T, want array", path, value)
	}
	return result
}

func msp06CallWithHeaders(t *testing.T, handler http.Handler, tool string, arguments map[string]any, headers map[string]string) msp06CallResult {
	t.Helper()
	params, err := json.Marshal(map[string]any{"name": strings.ReplaceAll(tool, ".", "_"), "arguments": arguments})
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: 1, Method: "tools/call", Params: params})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(body))
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	var response rpcResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode RPC response: %v; body=%q", err, recorder.Body.String())
	}
	if response.Error != nil {
		t.Fatalf("tool %s RPC error = %+v", tool, response.Error)
	}
	result := msp06Map(t, response.Result, "result")
	content := msp06Slice(t, result["content"], "result.content")
	if len(content) != 1 {
		t.Fatalf("tool %s content count = %d", tool, len(content))
	}
	raw, _ := msp06Map(t, content[0], "content[0]")["text"].(string)
	var envelope map[string]any
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&envelope); err != nil {
		t.Fatalf("decode envelope: %v; text=%q", err, raw)
	}
	return msp06CallResult{envelope: envelope, raw: raw, isError: result["isError"] == true}
}
