package mcp

import (
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
)

func TestNamingContractTools(t *testing.T) {
	seen := map[string]bool{}
	valid := regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	for _, tool := range defaultServerTools() {
		if !valid.MatchString(tool.Name) {
			t.Errorf("invalid tool %s", tool.Name)
		}
		if seen[tool.Name] {
			t.Errorf("duplicate %s", tool.Name)
		}
		seen[tool.Name] = true
		if strings.HasPrefix(tool.Name, "ebus_v1_") {
			t.Errorf("retired tool name registered %s", tool.Name)
		}
	}
	for _, old := range []string{"ebus.invoke", "ebus.devices", "ebus.v1.rpc.invoke"} {
		if seen[old] {
			t.Errorf("old alias registered %s", old)
		}
	}
	if !seen["helianthus_runtime_status_get"] {
		t.Fatal("runtime status read missing")
	}
}

func TestNamingContractRejectedToolsNoDispatch(t *testing.T) {
	invoker := &testInvoker{}
	server, err := NewServer(&testRegistry{}, invoker)
	if err != nil {
		t.Fatal(err)
	}
	for _, old := range []string{"ebus.invoke", "ebus.devices", "ebus.v1.rpc.invoke"} {
		response := doRPC(t, server.Handler(), rpcRequest{JSONRPC: "2.0", ID: 1, Method: "tools/call", Params: json.RawMessage(`{"name":"` + old + `","arguments":{}}`)})
		if response.Error == nil {
			t.Errorf("accepted %s", old)
		}
	}
	if len(invoker.calls) != 0 {
		t.Fatal("old tool performed native dispatch")
	}
	if out := os.Getenv("NAMING_TOOLS_OUTPUT"); out != "" {
		raw, err := json.Marshal(server.tools)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(out, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
