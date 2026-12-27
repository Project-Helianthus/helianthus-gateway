package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

// driver_method_call hands every time program to the driver and returns the
// driver's refusal. A slot with a time outside its range or without a time
// changes nothing in the installation.
func TestMCPDriverMethodCallReturnsTheTimeProgramRefusal(t *testing.T) {
	h := newNamespaceHost(t)
	h.step(t, "discovery", "state")
	server, err := mcp.NewServer(setterCallRegistry{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	handler := server.Handler()

	// call returns the text of the tool result with the native answer decoded.
	call := func(t *testing.T, key namespaceMember, slot map[string]any, text bool) (answer string, written bool) {
		t.Helper()
		var slots any = []any{slot}
		if text {
			encoded, err := json.Marshal(slots)
			if err != nil {
				t.Fatal(err)
			}
			slots = string(encoded)
		}
		arguments := map[string]any{"weekday": 2, "slots": slots}
		if strings.Contains(key.Local, "_zone_") {
			arguments["kind"], arguments["zone"] = "heating", 1
		}
		input, err := json.Marshal(arguments)
		if err != nil {
			t.Fatal(err)
		}
		params, err := json.Marshal(map[string]any{
			"key":   map[string]any{"namespace": key.Namespace, "instance": key.Instance, "node": key.Node, "local": key.Local},
			"input": input,
		})
		if err != nil {
			t.Fatal(err)
		}
		before := h.site.snapshot()
		defer h.site.restore(before)
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"driver_method_call","arguments":%s}}`, params)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)).WithContext(h.ctx))
		var response struct {
			Result struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"result"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil || len(response.Result.Content) != 1 {
			t.Fatalf("response %s: %v", recorder.Body, err)
		}
		answer = response.Result.Content[0].Text
		var envelope struct {
			Data struct {
				Native []byte `json:"native"`
			} `json:"data"`
		}
		if json.Unmarshal([]byte(answer), &envelope) == nil {
			answer += string(envelope.Data.Native)
		}
		return answer, !reflect.DeepEqual(before, h.site.snapshot())
	}

	methods := h.timeProgramMethods(t)
	if len(methods) == 0 {
		t.Fatal("no time program method is listed")
	}
	complete := func(local string) map[string]any {
		slot := map[string]any{"start_hour": 5, "start_minute": 30, "end_hour": 21, "end_minute": 10, "temperature_c": 21.5}
		// The circulation and silent mode programs hold no temperature.
		if strings.Contains(local, "_circulation_") || strings.Contains(local, "_silent_") {
			delete(slot, "temperature_c")
		}
		return slot
	}
	for at, key := range methods {
		t.Run(fmt.Sprintf("%d/%s", at, key.Local), func(t *testing.T) {
			// A method takes its slots either as JSON or as JSON text.
			_, text := call(t, key, complete(key.Local), true)
			if !text {
				if _, written := call(t, key, complete(key.Local), false); !written {
					t.Fatal("the complete program was not written")
				}
			}
			for _, tc := range []struct {
				field   string
				value   any
				refusal string
			}{
				{"start_hour", 25, "slot 0: start_hour 25 out of range 0-24"},
				{"start_minute", 60, "slot 0: start_minute 60 out of range 0-59"},
				{"end_hour", 25, "slot 0: end_hour 25 out of range 0-24"},
				{"end_minute", 60, "slot 0: end_minute 60 out of range 0-59"},
				{"end_minute", nil, "end_minute"},
			} {
				slot := complete(key.Local)
				slot[tc.field] = tc.value
				answer, written := call(t, key, slot, text)
				if written || !strings.Contains(answer, tc.refusal) {
					t.Errorf("%s=%v: written = %t, answer = %s, want the refusal %q", tc.field, tc.value, written, answer, tc.refusal)
				}
			}
		})
	}
}
