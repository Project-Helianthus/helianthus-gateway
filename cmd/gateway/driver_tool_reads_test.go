package main

import (
	"bytes"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// driverTools serves the driver and semantic tools over the composed tree of the
// running host, as the gateway's listener does. The caller has bound the host.
func driverTools(t *testing.T) http.Handler {
	t.Helper()
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	return server.Handler()
}

// driverToolResult calls one tool and returns its result as served.
func driverToolResult(t *testing.T, handler http.Handler, name string, arguments any) rctlToolResult {
	t.Helper()
	raw, err := json.Marshal(arguments)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(rctlRPCBody("tools/call", rctlCallParams(name, string(raw)))))
	req.Header.Set("Content-Type", "application/json")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	result, rpcErr := rctlDecodeRPC(t, res.Body.Bytes())
	if rpcErr != nil {
		t.Fatalf("%s: %+v", name, rpcErr)
	}
	return rctlDecodeTool(t, result)
}

// driverToolData calls one tool that must answer and decodes its data.
func driverToolData(t *testing.T, handler http.Handler, name string, arguments, out any) {
	t.Helper()
	result := driverToolResult(t, handler, name, arguments)
	if result.isError {
		t.Fatalf("%s: %s %s", name, result.code, result.message)
	}
	if err := json.Unmarshal(result.data, out); err != nil {
		t.Fatalf("%s: %v %s", name, err, result.data)
	}
}

// driverRootMember is the key of a member of the instance root node, built from
// the root that driver_namespaces_list names.
func driverRootMember(t *testing.T, handler http.Handler, local string) driver.MemberKey {
	t.Helper()
	var namespaces struct {
		Root driver.NodeID `json:"root"`
	}
	driverToolData(t, handler, "driver_namespaces_list", map[string]any{}, &namespaces)
	node, err := tree.ParseNodePath("/" + string(namespaces.Root))
	if err != nil {
		t.Fatal(err)
	}
	node.Driver, node.Instance = heatingRef.Driver, heatingRef.Instance
	return driver.MemberKey{Namespace: heatingKind, Instance: heatingRef.Instance,
		Node: driver.NodeID(strings.TrimPrefix(node.String(), "/")), Local: driver.MemberID(local)}
}

// driverAttribute reads one attribute of the instance through driver_member_get
// and returns its encoded value.
func driverAttribute(t *testing.T, handler http.Handler, local string) []byte {
	t.Helper()
	var member struct {
		Value tree.Value `json:"value"`
	}
	driverToolData(t, handler, "driver_member_get", map[string]any{"key": driverRootMember(t, handler, local)}, &member)
	return member.Value.Encoded
}

// driverMethod calls one method of the instance through driver_method_call and
// returns the answer of the driver.
func driverMethod(t *testing.T, handler http.Handler, local string, arguments any) []byte {
	t.Helper()
	input, err := json.Marshal(arguments)
	if err != nil {
		t.Fatal(err)
	}
	var outcome struct {
		Native []byte `json:"native"`
		Error  string `json:"error"`
	}
	driverToolData(t, handler, "driver_method_call", map[string]any{"key": driverRootMember(t, handler, local), "input": input}, &outcome)
	if outcome.Error != "" {
		t.Fatalf("%s: %s", local, outcome.Error)
	}
	return outcome.Native
}

// driverDocument decodes one JSON document of a driver answer.
func driverDocument[T any](t *testing.T, document []byte) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(document, &value); err != nil {
		t.Fatalf("driver document: %v %s", err, document)
	}
	return value
}

// Each kind of data that a removed tool gave is read from a hosted driver
// through the driver tools.
func TestDriverToolsReadTheHostedInstallation(t *testing.T) {
	h := newNamespaceHost(t)
	h.step(t, "discovery", "config", "state")
	tools := driverTools(t)
	const address = 21
	object := func(local string) map[string]any {
		t.Helper()
		return driverDocument[map[string]any](t, driverAttribute(t, tools, local))
	}

	t.Run("system", func(t *testing.T) {
		properties, _ := object("query.system")["properties"].(map[string]any)
		if properties["hydraulic_scheme_code"] != float64(1) || properties["functional_module_configuration_code"] != float64(1) {
			t.Fatalf("system properties = %v", properties)
		}
	})
	t.Run("devices with planes and methods", func(t *testing.T) {
		type device struct {
			Address  int    `json:"address"`
			DeviceID string `json:"device_id"`
			Planes   []struct {
				Name    string `json:"name"`
				Methods []struct {
					Name string `json:"name"`
				} `json:"methods"`
			} `json:"planes"`
		}
		devices := driverDocument[[]device](t, driverAttribute(t, tools, "query.devices"))
		byAddress := driverDocument[map[string]device](t, driverAttribute(t, tools, "query.device"))
		var found []string
		for _, listed := range devices {
			if listed.Address != address {
				continue
			}
			for _, plane := range listed.Planes {
				for _, method := range plane.Methods {
					found = append(found, plane.Name+"."+method.Name)
				}
			}
		}
		if !slices.Contains(found, "system.get_ext_register") {
			t.Fatalf("methods of device %d = %v", address, found)
		}
		if held := byAddress[strconv.Itoa(address)]; held.DeviceID == "" || len(held.Planes) == 0 {
			t.Fatalf("device %d = %+v", address, held)
		}
	})
	t.Run("raw call", func(t *testing.T) {
		h.site.setZoneTemperature(23.5)
		params := map[string]any{"opcode": 2, "group": 3, "instance": 0, "addr": 0x000F}
		answer := driverDocument[struct {
			OK     bool `json:"ok"`
			Result struct {
				Payload struct {
					Value []byte
					Valid bool
				} `json:"payload"`
			} `json:"result"`
		}](t, driverMethod(t, tools, "invoke", map[string]any{"address": address, "plane": "system", "method": "get_ext_register", "params": params, "intent": "READ_ONLY", "allow_dangerous": false}))
		if payload := answer.Result.Payload; !answer.OK || !payload.Valid || !bytes.HasSuffix(payload.Value, siteF32(23.5)) {
			t.Fatalf("raw call = %+v", answer)
		}
	})
	t.Run("boiler setting", func(t *testing.T) {
		before := h.site.snapshot()
		answer := driverDocument[map[string]any](t, driverMethod(t, tools, "set_boiler_config",
			map[string]any{"field": "maximum_heating_flow_temperature_setpoint", "value": "60"}))
		if answer["success"] != true {
			t.Fatalf("boiler setting = %v", answer)
		}
		if changed := h.site.changes(before); len(changed) == 0 {
			t.Fatal("the boiler setting reached no stored value")
		}
	})
	t.Run("standard services", func(t *testing.T) {
		services, _ := driverDocument[map[string]any](t, driverMethod(t, tools, "standard_services", map[string]any{}))["services"].([]any)
		if len(services) == 0 {
			t.Fatal("no standard service listed")
		}
		const primary, secondary = 3, 4
		const payload = "0102"
		decoded := driverDocument[struct {
			ID  string `json:"command_id"`
			Raw []int  `json:"raw_bytes"`
		}](t, driverMethod(t, tools, "standard_decode", map[string]any{
			"pb": primary, "sb": secondary, "direction": "request", "frame_type": "addressed", "payload_hex": payload,
		}))
		if decoded.ID == "" || !slices.Equal(decoded.Raw, []int{1, 2}) {
			t.Fatalf("decoded command = %+v", decoded)
		}
		type command struct {
			ID string `json:"id"`
			PB int    `json:"pb"`
			SB int    `json:"sb"`
		}
		list := driverDocument[struct {
			Commands []command `json:"commands"`
		}](t, driverMethod(t, tools, "standard_commands", map[string]any{"pb": primary}))
		// A listed command carries pb and sb itself, a looked up one in its identity.
		got := driverDocument[struct {
			Command struct {
				ID       string  `json:"id"`
				Identity command `json:"identity"`
			} `json:"command"`
		}](t, driverMethod(t, tools, "standard_command", map[string]any{"id": decoded.ID}))
		want := command{ID: decoded.ID, PB: primary, SB: secondary}
		looked := command{ID: got.Command.ID, PB: got.Command.Identity.PB, SB: got.Command.Identity.SB}
		if looked != want || !slices.Contains(list.Commands, want) {
			t.Fatalf("catalogue command = %+v, listed = %+v, want %+v", looked, list.Commands, want)
		}
	})
	t.Run("errors", func(t *testing.T) {
		h.site.diagnostics()
		answer := driverDocument[map[string]any](t, driverMethod(t, tools, driverErrorsMethod, map[string]any{"target_address": address}))
		slots, _ := answer["slots"].([]any)
		if answer["error"] != nil || answer["first_active_error"] != float64(1) && len(slots) == 0 {
			t.Fatalf("errors = %v", answer)
		}
		if heard := h.site.diagnostics(); !slices.Contains(heard, "21:0001") {
			t.Fatalf("diagnostic requests = %v", heard)
		}
	})
	// A freshly started instance keeps its restart fence: the session is idle,
	// an enable is refused without wire traffic and a foreign token owns nothing.
	t.Run("live monitor", func(t *testing.T) {
		session := driverDocument[map[string]any](t, driverMethod(t, tools, driverMonitorSessionMethod, map[string]any{"target_address": address}))
		if session["state"] != "Idle" || session["owned"] != false {
			t.Fatalf("monitor session = %v", session)
		}
		h.site.diagnostics()
		for _, tc := range []struct{ action, token, code string }{
			{"enable", "", "UNKNOWN"}, {"read", "foreign", "SESSION_BUSY"}, {"disable", "foreign", "SESSION_BUSY"},
		} {
			answer := driverDocument[map[string]any](t, driverMethod(t, tools, driverMonitorMethod,
				map[string]any{"action": tc.action, "issuer_token": tc.token, "target_address": address}))
			failure, _ := answer["error"].(map[string]any)
			if failure["code"] != tc.code {
				t.Errorf("%s = %v, want %s", tc.action, answer, tc.code)
			}
		}
		if heard := h.site.diagnostics(); len(heard) != 0 {
			t.Fatalf("refused monitor calls reached the wire: %v", heard)
		}
	})
	t.Run("regulator capability", func(t *testing.T) {
		if got := driverDocument[string](t, driverAttribute(t, tools, driverRegulatorAttribute)); got != "PRESENT" {
			t.Fatalf("regulator capability = %q", got)
		}
	})
	t.Run("watch summary", func(t *testing.T) {
		counts, _ := object("query.watch_summary")["activation_counts"].(map[string]any)
		if keys, _ := counts["active_keys"].(float64); keys == 0 {
			t.Fatalf("watch summary activation counts = %v", counts)
		}
	})
	t.Run("bus observations", func(t *testing.T) {
		for _, local := range []string{"query.bus_summary", "query.bus_periodicity", "query.bus_identification_evidence"} {
			if len(object(local)) == 0 {
				t.Errorf("%s is empty", local)
			}
		}
		if items, _ := object("query.bus_messages")["items"].([]any); len(items) == 0 {
			t.Error("no bus message observed")
		}
		if specimens := driverAttribute(t, tools, "query.bus_protocol_specimens"); !bytes.HasPrefix(specimens, []byte("[")) {
			t.Errorf("protocol specimens = %s", specimens)
		}
	})
}

// TestDriverToolsManualInvokeAdmissionAndReplay exercises the manual contract
// through the generic MCP call and counts writes at the synthetic transport.
func TestDriverToolsManualInvokeAdmissionAndReplay(t *testing.T) {
	h := newNamespaceHost(t)
	h.step(t, "discovery", "state")
	tools := driverTools(t)
	write := map[string]any{
		"address": int(connectedSiteAddresses.controller), "plane": "system", "method": "set_ext_register",
		"params": map[string]any{"opcode": 2, "group": 2, "instance": 1, "addr": 15, "data": []int{0, 0, 160, 63}},
		"intent": "MUTATE", "allow_dangerous": true, "idempotency_key": "synthetic-first",
	}
	var first []byte
	for _, tc := range []struct {
		name, field string
		value       any
		code        string
		sends       int
	}{
		{name: "missing intent", field: "intent", code: "INVALID_ARGUMENT"},
		{name: "missing confirmation", field: "allow_dangerous", code: "INVALID_ARGUMENT"},
		{name: "false confirmation", field: "allow_dangerous", value: false, code: "PERMISSION_DENIED"},
		{name: "missing key", field: "idempotency_key", code: "PERMISSION_DENIED"},
		{name: "write with read intent", field: "intent", value: "READ_ONLY", code: "PERMISSION_DENIED"},
		{name: "first mutation", sends: 1},
		{name: "same key and payload"},
		{name: "same key and changed payload", field: "params", value: map[string]any{
			"opcode": 2, "group": 2, "instance": 1, "addr": 15, "data": []int{0, 0, 128, 63},
		}, code: "CONFLICT"},
		{name: "distinct key", field: "idempotency_key", value: "synthetic-second", sends: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := maps.Clone(write)
			if tc.field != "" {
				if tc.value == nil {
					delete(args, tc.field)
				} else {
					args[tc.field] = tc.value
				}
			}
			before := h.site.registerWrites()
			reply := driverMethod(t, tools, "invoke", args)
			if got := h.site.registerWrites() - before; got != tc.sends {
				t.Errorf("sent %d register writes, want %d", got, tc.sends)
			}
			result := driverDocument[struct {
				OK    bool `json:"ok"`
				Error *struct {
					Code string `json:"code"`
				} `json:"error"`
			}](t, reply)
			if tc.code != "" {
				if result.OK || result.Error == nil || result.Error.Code != tc.code {
					t.Fatalf("want %s, got %s", tc.code, reply)
				}
				return
			}
			if !result.OK || result.Error != nil {
				t.Fatalf("want success, got %s", reply)
			}
			if tc.name == "first mutation" {
				first = reply
			}
			if tc.name == "same key and payload" && !bytes.Equal(first, reply) {
				t.Fatalf("replayed reply = %s, want %s", reply, first)
			}
		})
	}
}
