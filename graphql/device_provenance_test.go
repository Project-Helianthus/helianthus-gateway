package graphql

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

func queryMCPDeviceTool(t *testing.T, reg *registry.DeviceRegistry, name string, arguments map[string]any) any {
	t.Helper()
	server, err := mcp.NewServer(reg, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error = %v", err)
	}
	payload := map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": name, "arguments": arguments},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(raw))
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	var response map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("MCP response JSON error = %v: %s", err, recorder.Body.String())
	}
	result := response["result"].(map[string]any)
	content := result["content"].([]any)
	text := content[0].(map[string]any)["text"].(string)
	var envelope map[string]any
	if err := json.Unmarshal([]byte(text), &envelope); err != nil {
		t.Fatalf("MCP envelope JSON error = %v: %s", err, text)
	}
	return envelope["data"]
}

func queryMCPDeviceProvenance(t *testing.T, reg *registry.DeviceRegistry, address int) map[string]any {
	t.Helper()
	data, ok := queryMCPDeviceTool(t, reg, "ebus_v1_registry_devices_get", map[string]any{"address": address}).(map[string]any)
	if !ok {
		t.Fatalf("MCP device get data has unexpected type")
	}
	return data
}

func queryMCPDeviceListProvenance(t *testing.T, reg *registry.DeviceRegistry) []any {
	t.Helper()
	data, ok := queryMCPDeviceTool(t, reg, "ebus_v1_registry_devices_list", map[string]any{}).([]any)
	if !ok {
		t.Fatalf("MCP device list data has unexpected type")
	}
	return data
}

func requireDeviceProvenance(t *testing.T, device map[string]any, want [2]string) {
	t.Helper()
	if device["discovery_source"] != want[0] || device["verification_state"] != want[1] {
		t.Fatalf("device %v provenance = (%v,%v); want (%s,%s)", device["address"], device["discovery_source"], device["verification_state"], want[0], want[1])
	}
}

func TestDeviceProvenance_DeviceAddressArgumentSelectsAliasFaceWithoutChangingIdentity(t *testing.T) {
	reg := registry.NewDeviceRegistry(nil)
	now := time.Date(2026, time.September, 6, 9, 0, 0, 0, time.UTC)
	identity := registry.DeviceInfo{Manufacturer: "Vaillant", DeviceID: "same-device", SerialNumber: "serial-1"}
	primary := identity
	primary.Address = 0x03
	reg.RegisterStaticSeed(primary, registry.SlotRoleMaster, now)
	alias := identity
	alias.Address = 0x08
	reg.RegisterPassiveObserved(alias, registry.SlotRoleSlave, now.Add(time.Second))

	for address, want := range map[int][2]string{
		0x03: {"static_seed", "candidate"},
		0x08: {"passive_observed", "corroborated"},
	} {
		device := queryMCPDeviceProvenance(t, reg, address)
		if device["address"] != float64(3) || device["device_id"] != "same-device" {
			t.Fatalf("0x%02X stable identity = %+v; want canonical address 3 and same-device", address, device)
		}
		requireDeviceProvenance(t, device, want)
	}
}

func TestDeviceProvenance_WithdrawnLegacyToolFailsClosed(t *testing.T) {
	server, err := mcp.NewServer(registry.NewDeviceRegistry(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ebus.devices","arguments":{}}}`)))
	var rejected map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &rejected); err != nil {
		t.Fatal(err)
	}
	if rejected["error"] == nil {
		t.Fatalf("withdrawn legacy tool accepted: %s", recorder.Body.String())
	}
}

func TestDeviceProvenance_ListGetAliasesAndAllStates(t *testing.T) {
	reg := registry.NewDeviceRegistry(nil)
	now := time.Date(2026, time.September, 6, 9, 0, 0, 0, time.UTC)
	reg.RegisterStaticSeed(registry.DeviceInfo{Address: 0x04, Manufacturer: "seed", DeviceID: "candidate"}, registry.SlotRoleMaster, now)
	reg.RegisterPassiveObserved(registry.DeviceInfo{Address: 0xF1, Manufacturer: "passive", DeviceID: "observed"}, registry.SlotRoleMaster, now)
	reg.Register(registry.DeviceInfo{Address: 0x15, Manufacturer: "active", DeviceID: "confirmed", SerialNumber: "active-confirmed-15"})

	aliasIdentity := registry.DeviceInfo{Manufacturer: "Vaillant", DeviceID: "alias-device", SerialNumber: "alias-parity"}
	aliasPrimary := aliasIdentity
	aliasPrimary.Address = 0x21
	reg.Register(aliasPrimary)
	zeroAlias := aliasIdentity
	zeroAlias.Address = 0x00
	reg.RegisterStaticSeed(zeroAlias, registry.SlotRoleMaster, now.Add(time.Second))

	want := map[int][2]string{
		0x04: {"static_seed", "candidate"},
		0xF1: {"passive_observed", "corroborated"},
		0x15: {"active_confirmed", "identity_confirmed"},
		0x21: {"active_confirmed", "identity_confirmed"},
	}
	list := queryMCPDeviceListProvenance(t, reg)
	if len(list) != len(want) {
		t.Fatalf("device list length = %d; want %d", len(list), len(want))
	}
	for _, raw := range list {
		device := raw.(map[string]any)
		expected, ok := want[int(device["address"].(float64))]
		if !ok {
			t.Fatalf("unexpected list device = %+v", device)
		}
		requireDeviceProvenance(t, device, expected)
	}

	for _, tc := range []struct {
		address   int
		canonical int
		want      [2]string
	}{
		{address: 0x04, canonical: 0x04, want: want[0x04]},
		{address: 0xF1, canonical: 0xF1, want: want[0xF1]},
		{address: 0x15, canonical: 0x15, want: want[0x15]},
		{address: 0x21, canonical: 0x21, want: want[0x21]},
		{address: 0x00, canonical: 0x21, want: [2]string{"static_seed", "candidate"}},
	} {
		device := queryMCPDeviceProvenance(t, reg, tc.address)
		if int(device["address"].(float64)) != tc.canonical {
			t.Fatalf("canonical address for 0x%02X = %v; want %d", tc.address, device["address"], tc.canonical)
		}
		requireDeviceProvenance(t, device, tc.want)
	}
}

func TestDeviceProvenance_RetainsOriginalSourceAfterIdentityConfirmation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		address    byte
		admit      func(*registry.DeviceRegistry, registry.DeviceInfo, time.Time)
		wantSource string
	}{
		{
			name: "static seed", address: 0x30, wantSource: "static_seed",
			admit: func(reg *registry.DeviceRegistry, info registry.DeviceInfo, observedAt time.Time) {
				reg.RegisterStaticSeed(info, registry.SlotRoleSlave, observedAt)
			},
		},
		{
			name: "passive observation", address: 0x31, wantSource: "passive_observed",
			admit: func(reg *registry.DeviceRegistry, info registry.DeviceInfo, observedAt time.Time) {
				reg.RegisterPassiveObserved(info, registry.SlotRoleSlave, observedAt)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := registry.NewDeviceRegistry(nil)
			info := registry.DeviceInfo{
				Address: tc.address, Manufacturer: "Vaillant", DeviceID: "source-retention",
				SerialNumber: fmt.Sprintf("source-retention-%02x", tc.address),
			}
			tc.admit(reg, info, time.Date(2026, time.September, 6, 14, 0, 0, 0, time.UTC))
			reg.Register(info)

			requireDeviceProvenance(t, queryMCPDeviceProvenance(t, reg, int(tc.address)), [2]string{tc.wantSource, "identity_confirmed"})
		})
	}
}
