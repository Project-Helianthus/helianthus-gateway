package main

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
)

// TestH08RecordCarriesEveryEndpointOption varies every field of one endpoint
// entry. Each change must change exactly the operand it names, and only the
// label and the family may change the instance key.
func TestH08RecordCarriesEveryEndpointOption(t *testing.T) {
	base := func() ebusgateway.ModbusTCPEndpointConfig {
		return ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: "huawei.emma", Endpoint: h08EndpointA, DialTimeout: 2 * time.Second, Units: []byte{1, 2},
			Pacing: ebusgateway.ModbusTCPPacing{Gap: 300 * time.Millisecond, Settle: 2 * time.Second, Cycle: 45 * time.Second, BackoffFloor: 6 * time.Second, BackoffCeiling: 200 * time.Second}}
	}
	record := func(entry ebusgateway.ModbusTCPEndpointConfig) (string, map[string]any) {
		t.Helper()
		records, err := modbusTCPHostInstances(ebusgateway.ModbusTCPConfig{Enabled: true, Endpoints: []ebusgateway.ModbusTCPEndpointConfig{entry}})
		if err != nil || len(records) != 1 || !records[0].Enabled || records[0].Kind != managedHostKind() || records[0].Instance != string(records[0].statusID) {
			t.Fatalf("records=%+v err=%v", records, err)
		}
		operands := map[string]any{}
		for section, raw := range map[string]json.RawMessage{"transport": records[0].Transport, "options": records[0].Options} {
			var members map[string]any
			if err := json.Unmarshal(raw, &members); err != nil {
				t.Fatal(err)
			}
			for name, value := range members {
				if pacing, ok := value.(map[string]any); ok {
					for field, duration := range pacing {
						operands[section+"."+name+"."+field] = duration
					}
					continue
				}
				operands[section+"."+name] = value
			}
		}
		return records[0].Instance, operands
	}
	key, want := record(base())
	if expected := map[string]any{
		"transport.endpoint": h08EndpointA, "transport.dial_timeout": 2e9, "options.label": "roof", "options.family": "huawei.emma", "options.units": []any{1.0, 2.0},
		"options.pacing.gap": 3e8, "options.pacing.settle": 2e9, "options.pacing.cycle": 45e9, "options.pacing.backoff_floor": 6e9, "options.pacing.backoff_ceiling": 200e9,
	}; key != "modbus.huawei.emma.roof" || !reflect.DeepEqual(want, expected) {
		t.Fatalf("instance=%s operands=%v; want %v", key, want, expected)
	}
	for operand, tc := range map[string]struct {
		mutate func(*ebusgateway.ModbusTCPEndpointConfig)
		value  any
		key    string
	}{
		"transport.endpoint":             {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Endpoint = h08EndpointB }, h08EndpointB, key},
		"transport.dial_timeout":         {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.DialTimeout = 3 * time.Second }, 3e9, key},
		"options.label":                  {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Label = "barn" }, "barn", "modbus.huawei.emma.barn"},
		"options.family":                 {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Family = "huawei.sdongle" }, "huawei.sdongle", "modbus.huawei.sdongle.roof"},
		"options.units":                  {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Units = []byte{3} }, []any{3.0}, key},
		"options.pacing.gap":             {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.Gap = 400 * time.Millisecond }, 4e8, key},
		"options.pacing.settle":          {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.Settle = 3 * time.Second }, 3e9, key},
		"options.pacing.cycle":           {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.Cycle = 50 * time.Second }, 50e9, key},
		"options.pacing.backoff_floor":   {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.BackoffFloor = 7 * time.Second }, 7e9, key},
		"options.pacing.backoff_ceiling": {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.BackoffCeiling = 250 * time.Second }, 250e9, key},
	} {
		t.Run(operand, func(t *testing.T) {
			entry := base()
			tc.mutate(&entry)
			gotKey, got := record(entry)
			expected := map[string]any{}
			for name, value := range want {
				expected[name] = value
			}
			expected[operand] = tc.value
			if gotKey != tc.key || !reflect.DeepEqual(got, expected) {
				t.Fatalf("instance=%s operands=%v; want %s %v", gotKey, got, tc.key, expected)
			}
		})
	}
}

// TestH08EveryFamilyReachesTheDriver: the gateway withholds no family. Each
// entry is planned by the driver, or reported with the driver's own reason.
func TestH08EveryFamilyReachesTheDriver(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = h08V2(
		ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: h08EndpointA},
		ebusgateway.ModbusTCPEndpointConfig{Label: "site-a", Family: "huawei.smartlogger", Endpoint: "tcp://logger-a.example.invalid:502", Units: []byte{1, 2}},
		ebusgateway.ModbusTCPEndpointConfig{Label: "site-b", Family: "huawei.sdongle", Endpoint: "tcp://dongle-b.example.invalid:502", Units: []byte{1}},
		ebusgateway.ModbusTCPEndpointConfig{Label: "site-c", Family: "huawei.emma", Endpoint: "tcp://emma-c.example.invalid:502", Units: []byte{1}},
	)
	records, err := modbusTCPHostInstances(cfg.ModbusTCPConfig)
	if err != nil || len(records) != 4 {
		t.Fatalf("records = %+v, %v", records, err)
	}
	planned, refused := configuredHostInstances(records, nil)
	if len(planned) != 4 || len(refused) != 0 {
		t.Fatalf("planned %d records, refused %+v", len(planned), refused)
	}
	sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), rctlGUID, nil, nil)
	var ids []runtimecontrol.DriverID
	for _, record := range h08HostRecords(sidecars) {
		ids = append(ids, record.statusID)
	}
	want := []runtimecontrol.DriverID{managedSunSpecID, "modbus.huawei.smartlogger.site-a", "modbus.huawei.sdongle.site-b", "modbus.huawei.emma.site-c"}
	if !slices.Equal(ids, want) || !slices.Equal(sidecars.lateStarts(), want) || !slices.Equal(sidecars.endpoints, want) {
		t.Fatalf("host records = %v retried = %v endpoints = %v; want %v", ids, sidecars.lateStarts(), sidecars.endpoints, want)
	}
}

const dongleFamily = "huawei.sdongle"

// TestInstanceStatusCarriesEveryDriverField varies every field of the driver
// answer that the status tool shows, one at a time.
func TestInstanceStatusCarriesEveryDriverField(t *testing.T) {
	const base = `{"disposition":"COMPLETE","qualified":true,"children":[{"unit":3,"family":"inverter","profile":"profile-a","evidence":"current","reason":"none","resource":"resource:a","identity_link_state":"qualified","binding_incarnations":2,"refusal":""}],"published_resources":["resource:a"],"loss":["timeout"]}`
	var answer atomic.Value
	answer.Store(base)
	dongleID := h08Roof(dongleFamily)
	bindings := scriptedBindings(t, &scriptedDrivers{methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{dongleID: scriptedAnswer("read-instance-status", &answer)}}, dongleID)
	provider := h08Provider(bindings, h08RoofConfig(dongleFamily))
	asset := string(managedInstanceAsset(dongleID))
	want := func() mcp.HuaweiInstanceStatus {
		return mcp.HuaweiInstanceStatus{Instance: "roof", Family: dongleFamily, Disposition: "COMPLETE", Qualified: true, PublishedAssetIDs: []string{asset}, Loss: []string{"timeout"},
			Children: []mcp.HuaweiInstanceChildStatus{{Unit: 3, Family: "inverter", Profile: "profile-a", Evidence: "current", Reason: "none", AssetID: asset, IdentityLinkState: "qualified", BindingIncarnations: 2, SourceDescriptors: 1}}}
	}
	child := func(change func(*mcp.HuaweiInstanceChildStatus)) func(*mcp.HuaweiInstanceStatus) {
		return func(status *mcp.HuaweiInstanceStatus) { change(&status.Children[0]) }
	}
	for name, tc := range map[string]struct {
		old, new string
		change   func(*mcp.HuaweiInstanceStatus)
	}{
		"unchanged":     {"", "", func(*mcp.HuaweiInstanceStatus) {}},
		"disposition":   {`"COMPLETE"`, `"PARTIAL"`, func(s *mcp.HuaweiInstanceStatus) { s.Disposition = "PARTIAL" }},
		"no cycle yet":  {`"COMPLETE"`, `""`, func(s *mcp.HuaweiInstanceStatus) { s.Disposition = "INCOMPLETE" }},
		"qualified":     {`"qualified":true`, `"qualified":false`, func(s *mcp.HuaweiInstanceStatus) { s.Qualified = false }},
		"unit":          {`"unit":3`, `"unit":4`, child(func(c *mcp.HuaweiInstanceChildStatus) { c.Unit = 4 })},
		"child family":  {`"family":"inverter"`, `"family":"meter"`, child(func(c *mcp.HuaweiInstanceChildStatus) { c.Family = "meter" })},
		"child profile": {`"profile-a"`, `"profile-b"`, child(func(c *mcp.HuaweiInstanceChildStatus) { c.Profile = "profile-b" })},
		"evidence":      {`"evidence":"current"`, `"evidence":"stale"`, child(func(c *mcp.HuaweiInstanceChildStatus) { c.Evidence = "stale" })},
		"reason":        {`"reason":"none"`, `"reason":"offline"`, child(func(c *mcp.HuaweiInstanceChildStatus) { c.Reason = "offline" })},
		"refusal":       {`"refusal":""`, `"refusal":"not_published"`, child(func(c *mcp.HuaweiInstanceChildStatus) { c.Refusal = "not_published" })},
		"incarnations":  {`"binding_incarnations":2`, `"binding_incarnations":5`, child(func(c *mcp.HuaweiInstanceChildStatus) { c.BindingIncarnations = 5 })},
		"link state": {`"identity_link_state":"qualified"`, `"identity_link_state":"withdrawn"`, child(func(c *mcp.HuaweiInstanceChildStatus) {
			c.IdentityLinkState, c.AssetID = "withdrawn", ""
		})},
		"never linked": {`"identity_link_state":"qualified"`, `"identity_link_state":""`, child(func(c *mcp.HuaweiInstanceChildStatus) {
			c.IdentityLinkState, c.AssetID, c.SourceDescriptors = "", "", 0
		})},
		"published": {`"published_resources":["resource:a"]`, `"published_resources":[]`, func(s *mcp.HuaweiInstanceStatus) { s.PublishedAssetIDs = []string{} }},
		"loss":      {`["timeout"]`, `["timeout","unit"]`, func(s *mcp.HuaweiInstanceStatus) { s.Loss = []string{"timeout", "unit"} }},
	} {
		answer.Store(strings.Replace(base, tc.old, tc.new, 1))
		expected := want()
		tc.change(&expected)
		if got, err := provider.HuaweiInstanceStatus(context.Background(), dongleFamily, "roof"); err != nil || !reflect.DeepEqual(got, expected) {
			t.Errorf("%s: status = %+v, %v; want %+v", name, got, err, expected)
		}
	}
	for _, unknown := range [][2]string{{dongleFamily, "barn"}, {"huawei.smartlogger", "roof"}, {"sunspec", "roof"}} {
		if got, err := provider.HuaweiInstanceStatus(context.Background(), unknown[0], unknown[1]); err == nil {
			t.Errorf("%v returned %+v", unknown, got)
		}
	}
}

// TestInstanceStatusToolsFollowTheConfiguredFamily: each tool is listed for
// its own family and for a valid endpoint set only.
func TestInstanceStatusToolsFollowTheConfiguredFamily(t *testing.T) {
	tools := map[string]string{mcp.HuaweiSmartLoggerV1StatusGetTool: "huawei.smartlogger", mcp.HuaweiSDongleV1StatusGetTool: dongleFamily, mcp.HuaweiEMMAV1StatusGetTool: "huawei.emma"}
	for _, family := range []string{"huawei.smartlogger", dongleFamily, "huawei.emma", "sunspec"} {
		for tool, of := range tools {
			if got := h08ListsTool(tool, family); got != (of == family) {
				t.Errorf("%s with %s configured: available = %t", tool, family, got)
			}
			if h08ListsTool(tool, family, family) {
				t.Errorf("%s is available for a refused endpoint set", tool)
			}
		}
	}
}

// TestInstancePortalPanelIsPublishedForItsInstance: a configured instance has
// its diagnostics panel under its own identifier, and only the closed member
// set of the status contract is a member of it.
func TestInstancePortalPanelIsPublishedForItsInstance(t *testing.T) {
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	prepareManagedSidecars(context.Background(), h08RoofConfig(dongleFamily), newTestSemanticHub(t), rctlGUID, contributions, nil)
	accepted := contributions.snapshot().Accepted
	if len(accepted) != 1 || accepted[0].Manifest.Contributor.DriverID != string(h08Roof(dongleFamily)) || accepted[0].Manifest.ManifestID != huaweiPortalManifestID || len(accepted[0].Manifest.Diagnostics) != len(huaweiPortalDiagnostics) {
		t.Fatalf("accepted = %+v", accepted)
	}
	for _, diagnostic := range huaweiPortalDiagnostics {
		if !huaweiPortalNativeMember(huaweiPortalNativeContract, "field", diagnostic.member) {
			t.Errorf("%s is refused", diagnostic.member)
		}
	}
	other := huaweiPortalNativeContract
	other.Version = "2.0.0"
	for name, refused := range map[string]bool{
		"contract": huaweiPortalNativeMember(other, "field", "family"), "empty contract": huaweiPortalNativeMember(contributionv1.NativeContractRef{}, "field", "family"),
		"kind": huaweiPortalNativeMember(huaweiPortalNativeContract, "method", "family"), "member": huaweiPortalNativeMember(huaweiPortalNativeContract, "field", "register"),
	} {
		if refused {
			t.Errorf("another %s is a member", name)
		}
	}
}
