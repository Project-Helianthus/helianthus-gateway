package mcp

import (
	"encoding/json"
	"os"
	"regexp"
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
	}
	for _, old := range []string{"ebus.invoke", "ebus.devices", "ebus.v1.rpc.invoke"} {
		if seen[old] {
			t.Errorf("old alias registered %s", old)
		}
	}
	if !seen["ebus_v1_rpc_invoke"] {
		t.Fatal("versioned invoke missing")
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

func TestNamingContractZonePayload(t *testing.T) {
	zero, humidity := 0.0, 42.5
	b, e := json.Marshal(ZoneState{CurrentTempC: &zero, CurrentHumidityPct: &humidity})
	if e != nil {
		t.Fatal(e)
	}
	var data map[string]any
	if e = json.Unmarshal(b, &data); e != nil {
		t.Fatal(e)
	}
	if data["zone_room_temperature"] != float64(0) || data["zone_room_humidity"] != humidity {
		t.Fatal("zone quantities changed")
	}
	for _, old := range []string{"current_temp_c", "current_humidity_pct"} {
		if _, ok := data[old]; ok {
			t.Fatal("old zone alias emitted")
		}
	}
	b, e = json.Marshal(ZoneState{})
	if e != nil || string(b) != "{}" {
		t.Fatal("unknown zone quantities fabricated")
	}
}
