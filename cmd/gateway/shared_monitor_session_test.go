//go:build monitor_session_fixture && !release

package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
)

func TestB503RegisteredFactorySettledMonitor(t *testing.T) {
	const target = 21
	const probeFrame = "10>15 b503:0001"
	const monitorFrame = "10>15 b503:0003"
	factory, frames := newOwningHeatingFactory().NewB503SyntheticFixture(t, heatingInstanceKey)
	previousFactory := activeHeatingFactory
	activeHeatingFactory = factory
	t.Cleanup(func() { activeHeatingFactory = previousFactory })

	surface := httpSurfaceMCPFixture(t)
	if err := installGatewayHTTPMCPSurface(surface); err != nil {
		t.Fatal(err)
	}
	handler := surface.server.Handler()

	assertSession := func(state string, owned bool) {
		t.Helper()
		args := fmt.Sprintf(`{"target_address":%d}`, target)
		data := mcpCallToolEnvelope(t, handler, b503SessionTool, args)["data"].(map[string]any)
		if data["state"] != state || data["owned"] != owned {
			t.Fatalf("session = %+v, want %s owned=%t", data, state, owned)
		}
	}
	assertFrames := func(want ...string) {
		t.Helper()
		if got := frames(); !slices.Equal(got, want) {
			t.Fatalf("driver frames = %v, want %v", got, want)
		}
	}
	assertError := func(action, token string, address byte, code string) {
		t.Helper()
		response := mcpRPC(t, handler, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":%s}}`,
			b503MonitorTool, sharedMonitorArguments(action, token, address)))
		if response.Error != nil || response.Result == nil {
			t.Fatalf("%s at %d response = %+v", action, address, response)
		}
		content := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
		if response.Result["isError"] != true || !strings.Contains(content, `"data":null`) || !strings.Contains(content, `"code":"`+code+`"`) {
			t.Fatalf("%s at %d response = %s, want %s", action, address, content, code)
		}
	}

	assertSession("Idle", false)
	assertFrames(probeFrame)
	token, _ := callSharedMonitor(t, handler, "enable", "", target)["issuer_token"].(string)
	if token == "" {
		t.Fatal("enable did not issue an ownership token")
	}
	assertSession("Active", true)
	assertFrames(monitorFrame)
	assertError("enable", "", target, "UNKNOWN")
	assertError("disable", token+"-other", target, "SESSION_BUSY")
	assertError("disable", token, 8, "SESSION_BUSY")
	assertSession("Active", true)
	assertFrames()
	if got := callSharedMonitor(t, handler, "read", token, target)["raw_hex"]; got != "ab01" {
		t.Fatalf("monitor data = %v, want ab01", got)
	}
	assertFrames(monitorFrame)
	if got := callSharedMonitor(t, handler, "disable", token, target)["disabled"]; got != true {
		t.Fatalf("disable = %v, want true", got)
	}
	assertSession("Idle", false)
	assertError("read", token, target, "SESSION_BUSY")
	assertFrames(monitorFrame)
	assertError("enable", "", target, "UNKNOWN")
	assertFrames()
}

func sharedMonitorArguments(action, token string, target byte) string {
	return fmt.Sprintf(`{"action":%q,"issuer_token":%q,"target_address":%d}`, action, token, target)
}

func callSharedMonitor(t *testing.T, handler http.Handler, action, token string, target byte) map[string]any {
	t.Helper()
	return mcpCallToolEnvelope(t, handler, b503MonitorTool, sharedMonitorArguments(action, token, target))["data"].(map[string]any)
}
