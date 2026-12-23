package graphql

import (
	"reflect"
	"testing"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	graphqlgo "github.com/graphql-go/graphql"
)

type promotedLegacyFM5Provider struct {
	SemanticProvider
	mode Fm5SemanticMode
}

func (provider promotedLegacyFM5Provider) FM5SemanticMode() Fm5SemanticMode {
	return provider.mode
}

func TestPromotedSemanticGraphQL_AllEighteenValuesFillOnlyMissing(t *testing.T) {
	base := NewLiveSemanticProvider()
	ebusTemp := 19.5
	base.SetZones([]Zone{{ID: "zone-1", Name: "Kitchen", State: ZoneState{CurrentTempC: &ebusTemp}}, {ID: "zone-2", Name: "Office"}})
	base.SetDHW(&DhwStatus{})
	base.SetSystem(&SystemStatus{})
	o := PromotedSemanticOverlay{Zones: map[string]PromotedZoneOverlay{
		"zone-1": {CurrentTempC: f(99), TargetTempC: f(21), OperatingMode: s("auto"), OperationModeChangeable: b(true), SourceLabel: s("zone 1")},
		"zone-2": {CurrentTempC: f(20), TargetTempC: f(22), OperatingMode: s("heat"), OperationModeChangeable: b(false), SourceLabel: s("zone 2")},
	}, DHW: PromotedDHWOverlay{CurrentTempC: f(48), TargetTempC: f(52), OperatingMode: s("auto"), OperationModeChangeable: b(true), OverrunActive: b(false)}, System: PromotedSystemOverlay{OutdoorTemperature: f(7), GatewayBrand: s("Vaillant"), GatewayVendor: s("Vaillant Group")}}
	builder := NewBuilder(nil, nil)
	builder.SetSemanticProvider(NewPromotedSemanticProvider(base, func() PromotedSemanticOverlay { return o }))
	schema, err := NewQuerySchema(builder)
	if err != nil {
		t.Fatal(err)
	}
	result := graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: `{ zones { id name state { zone_room_temperature } config { target_temp_c operating_mode operation_mode_changeable source_label } } dhw { state { dhw_temperature overrun_active } config { dhw_temperature_setpoint dhw_operating_mode operation_mode_changeable } } system { gateway_brand gateway_vendor state { outdoor_temperature } } }`})
	if len(result.Errors) != 0 {
		t.Fatalf("query errors: %v", result.Errors)
	}
	data := result.Data.(map[string]any)
	zones := data["zones"].([]any)
	zone1 := zones[0].(map[string]any)
	zone2 := zones[1].(map[string]any)
	if zone1["id"] != "zone-1" || zone2["id"] != "zone-2" {
		t.Fatalf("zone identities drifted: %#v", zones)
	}
	if zone1["name"] != "Kitchen" || zone1["state"].(map[string]any)["zone_room_temperature"] != 19.5 {
		t.Fatalf("eBUS values overwritten: %#v", zone1)
	}
	assertPromotedFields(t, zone1, 21, "auto", true, "zone 1")
	assertPromotedFields(t, zone2, 22, "heat", false, "zone 2")
	dhw := data["dhw"].(map[string]any)
	ds := dhw["state"].(map[string]any)
	dc := dhw["config"].(map[string]any)
	if ds["dhw_temperature"] != 48.0 || ds["overrun_active"] != false || dc["dhw_temperature_setpoint"] != 52.0 || dc["dhw_operating_mode"] != "auto" || dc["operation_mode_changeable"] != true {
		t.Fatalf("dhw = %#v", dhw)
	}
	system := data["system"].(map[string]any)
	if system["gateway_brand"] != "Vaillant" || system["gateway_vendor"] != "Vaillant Group" || system["state"].(map[string]any)["outdoor_temperature"] != 7.0 {
		t.Fatalf("system = %#v", system)
	}
}

func TestPromotedSemanticOverlayDoesNotCreateZonesOrSurviveClear(t *testing.T) {
	base := NewLiveSemanticProvider()
	base.SetZones([]Zone{{ID: "zone-1"}})
	o := PromotedSemanticOverlay{Zones: map[string]PromotedZoneOverlay{"zone-2": {SourceLabel: s("zone 2")}}}
	provider := NewPromotedSemanticProvider(base, func() PromotedSemanticOverlay { return o })
	if zones := provider.Zones(); len(zones) != 1 || zones[0].ID != "zone-1" {
		t.Fatalf("overlay created or renamed zone: %#v", zones)
	}
	o = PromotedSemanticOverlay{}
	if zones := provider.Zones(); zones[0].Config.SourceLabel != nil {
		t.Fatalf("cleared overlay retained value: %#v", zones[0])
	}
}

func TestPromotedSemanticProvider_LegacyOnlyFM5InterpretationIsUnavailable(t *testing.T) {
	base := promotedLegacyFM5Provider{
		SemanticProvider: NewLiveSemanticProvider(),
		mode:             Fm5SemanticModeGPIOOnly,
	}
	provider := NewPromotedSemanticProvider(base, func() PromotedSemanticOverlay {
		return PromotedSemanticOverlay{}
	})

	if got := provider.FM5SemanticMode(); got != Fm5SemanticModeGPIOOnly {
		t.Fatalf("legacy FM5 scalar = %s; want stable GPIO_ONLY", got)
	}
	interpretationProvider, ok := provider.(FM5InterpretationProvider)
	if !ok {
		t.Fatal("promoted provider does not expose FM5InterpretationProvider")
	}
	if got := interpretationProvider.FM5Interpretation(); got != (Fm5Interpretation{}) {
		t.Fatalf("legacy-only promoted FM5 interpretation = %#v; want unavailable zero tuple", got)
	}
}

func assertPromotedFields(t *testing.T, zone map[string]any, target float64, mode string, changeable bool, label string) {
	t.Helper()
	config := zone["config"].(map[string]any)
	if config["target_temp_c"] != target || config["operating_mode"] != mode || config["operation_mode_changeable"] != changeable || config["source_label"] != label {
		t.Fatalf("zone config = %#v", config)
	}
}
func f(v float64) *float64 { return &v }
func s(v string) *string   { return &v }
func b(v bool) *bool       { return &v }

// graphFact is a current fact of a resource, as a driver publishes it.
func graphFact(resource string, id semreg.DefinitionID, value semreg.Value) semreg.FactEnvelope {
	return semreg.FactEnvelope{
		Key: semreg.FactKey{FactID: id, Dimensions: []semreg.Dimension{{ID: "dimension", Value: semreg.Value{Kind: semreg.ValueText, Text: &resource}}}},
		Candidates: []semreg.FactCandidate{{Value: &value, Quality: semreg.Quality{
			Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh,
		}}},
	}
}

func graphKelvin(coefficient string) semreg.Value {
	return semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: coefficient, Exponent10: -2}, Unit: "unit.kelvin"}}
}

func graphToken(token string) semreg.Value {
	return semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Token: token, Known: true}}
}

func graphResource(id string, kind semreg.DefinitionID) semreg.Resource {
	slot := "slot/" + id
	return semreg.Resource{ResourceID: semreg.ResourceID(id), Kind: kind, State: semreg.ResourceCurrent, Anchor: semreg.ResourceAnchor{Slot: &slot}}
}

// graphOfOneNode is a snapshot in which every overlay field has a value.
func graphOfOneNode() (semreg.Snapshot, map[string]map[string]string) {
	return semreg.Snapshot{
		Resources: []semreg.Resource{
			graphResource("system", "resource.thermal_system"), graphResource("tank", "resource.domestic_hot_water"), graphResource("zone", "resource.zone"),
		},
		Facts: []semreg.FactEnvelope{
			graphFact("system", "thermal.measurement.outdoor_air_temperature", graphKelvin("28065")),
			graphFact("system", "thermal.overrun.one_time_dhw", graphToken("active")),
			graphFact("tank", "thermal.measurement.dhw_temperature", graphKelvin("32165")),
			graphFact("tank", "thermal.setpoint.dhw_temperature_setpoint", graphKelvin("32315")),
			graphFact("tank", "thermal.mode.dhw", graphToken("on")),
			graphFact("zone", "thermal.measurement.air_temperature", graphKelvin("29325")),
			graphFact("zone", "thermal.setpoint.temperature_setpoint", graphKelvin("29425")),
			graphFact("zone", "thermal.mode.zone", graphToken("auto")),
		},
	}, map[string]map[string]string{
		"slot/system": {"gateway_brand": "Brand", "gateway_vendor": "Vendor"},
		"slot/tank":   {"mode_changeable": "false"},
		"slot/zone":   {"zone_name": "Zone 4", "mode_changeable": "true"},
	}
}

func graphOverlay() PromotedSemanticOverlay {
	return PromotedSemanticOverlay{
		Zones:  map[string]PromotedZoneOverlay{"zone-4": {CurrentTempC: f(20.1), TargetTempC: f(21.1), OperatingMode: s("auto"), OperationModeChangeable: b(true), SourceLabel: s("Zone 4")}},
		DHW:    PromotedDHWOverlay{CurrentTempC: f(48.5), TargetTempC: f(50), OperatingMode: s("on"), OperationModeChangeable: b(false), OverrunActive: b(true)},
		System: PromotedSystemOverlay{OutdoorTemperature: f(7.5), GatewayBrand: s("Brand"), GatewayVendor: s("Vendor")},
	}
}

func TestPromotedSemanticFromGraphReadsEveryField(t *testing.T) {
	snapshot, texts := graphOfOneNode()
	if got, want := PromotedSemanticFromGraph([]semreg.Snapshot{snapshot}, texts, nil), graphOverlay(); !reflect.DeepEqual(got, want) {
		t.Fatalf("overlay = %#v; want %#v", got, want)
	}
	if got := PromotedSemanticFromGraph(nil, nil, nil); !reflect.DeepEqual(got, PromotedSemanticOverlay{}) {
		t.Fatalf("overlay of an empty graph = %#v", got)
	}
}

// Each case changes one part of the graph. Only the fields it feeds may go,
// because a doubtful value must stay out rather than reach the wrong field.
func TestPromotedSemanticFromGraphLeavesDoubtfulValuesOut(t *testing.T) {
	tankTemperature := func(edit func(*semreg.FactCandidate)) func(*semreg.Snapshot, map[string]map[string]string) {
		return func(snapshot *semreg.Snapshot, _ map[string]map[string]string) {
			edit(&snapshot.Facts[2].Candidates[0])
		}
	}
	noTankTemperature := func(o *PromotedSemanticOverlay) { o.DHW.CurrentTempC = nil }
	noZone := func(o *PromotedSemanticOverlay) { o.Zones = nil }
	zoneName := func(name string) func(*semreg.Snapshot, map[string]map[string]string) {
		return func(_ *semreg.Snapshot, texts map[string]map[string]string) { texts["slot/zone"]["zone_name"] = name }
	}
	for _, tc := range []struct {
		name string
		edit func(*semreg.Snapshot, map[string]map[string]string)
		want func(*PromotedSemanticOverlay)
	}{
		{"withdrawn value", tankTemperature(func(c *semreg.FactCandidate) { c.Value = nil }), noTankTemperature},
		{"invalid value", tankTemperature(func(c *semreg.FactCandidate) { c.Quality.Validity = semreg.ValiditySuspect }), noTankTemperature},
		{"unavailable value", tankTemperature(func(c *semreg.FactCandidate) { c.Quality.Availability = semreg.AvailabilityUnavailable }), noTankTemperature},
		{"stale value", tankTemperature(func(c *semreg.FactCandidate) { c.Quality.Freshness = semreg.FreshnessStale }), noTankTemperature},
		{"other unit", tankTemperature(func(c *semreg.FactCandidate) { c.Value.Quantity.Unit = "unit.watt" }), noTankTemperature},
		{"two candidates", func(snapshot *semreg.Snapshot, _ map[string]map[string]string) {
			snapshot.Facts[2].Candidates = append(snapshot.Facts[2].Candidates, snapshot.Facts[2].Candidates[0])
		}, noTankTemperature},
		{"unknown symbol", func(snapshot *semreg.Snapshot, _ map[string]map[string]string) {
			snapshot.Facts[4].Candidates[0].Value.Symbol.Known = false
		}, func(o *PromotedSemanticOverlay) { o.DHW.OperatingMode = nil }},
		{"other overrun state", func(snapshot *semreg.Snapshot, _ map[string]map[string]string) {
			snapshot.Facts[1].Candidates[0].Value.Symbol.Token = "paused"
		}, func(o *PromotedSemanticOverlay) { o.DHW.OverrunActive = nil }},
		{"other changeable text", func(_ *semreg.Snapshot, texts map[string]map[string]string) {
			texts["slot/tank"]["mode_changeable"] = "unknown"
		}, func(o *PromotedSemanticOverlay) { o.DHW.OperationModeChangeable = nil }},
		{"retired tank", func(snapshot *semreg.Snapshot, _ map[string]map[string]string) {
			snapshot.Resources[1].State = semreg.ResourceRetired
		}, func(o *PromotedSemanticOverlay) { o.DHW = PromotedDHWOverlay{} }},
		{"two tanks", func(snapshot *semreg.Snapshot, _ map[string]map[string]string) {
			snapshot.Resources = append(snapshot.Resources, graphResource("tank-2", "resource.domestic_hot_water"))
		}, func(o *PromotedSemanticOverlay) { o.DHW = PromotedDHWOverlay{} }},
		{"two outdoor sensors", func(snapshot *semreg.Snapshot, _ map[string]map[string]string) {
			snapshot.Resources = append(snapshot.Resources, graphResource("system-2", "resource.thermal_system"))
			snapshot.Facts = append(snapshot.Facts, graphFact("system-2", "thermal.measurement.outdoor_air_temperature", graphKelvin("27315")))
		}, func(o *PromotedSemanticOverlay) { o.System.OutdoorTemperature = nil }},
		{"two brands", func(snapshot *semreg.Snapshot, texts map[string]map[string]string) {
			snapshot.Resources = append(snapshot.Resources, graphResource("system-2", "resource.thermal_system"))
			texts["slot/system-2"] = map[string]string{"gateway_brand": "Other"}
		}, func(o *PromotedSemanticOverlay) { o.System.GatewayBrand = nil }},
		{"zone without a name", zoneName(""), noZone},
		{"zone with a household name", zoneName("Kitchen"), noZone},
		{"zone zero", zoneName("Zone 0"), noZone},
		{"padded zone number", zoneName("Zone 04"), noZone},
		{"two zones of one number", func(snapshot *semreg.Snapshot, texts map[string]map[string]string) {
			snapshot.Resources = append(snapshot.Resources, graphResource("zone-2", "resource.zone"))
			texts["slot/zone-2"] = map[string]string{"zone_name": "Zone 4"}
		}, noZone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot, texts := graphOfOneNode()
			tc.edit(&snapshot, texts)
			want := graphOverlay()
			tc.want(&want)
			if got := PromotedSemanticFromGraph([]semreg.Snapshot{snapshot}, texts, nil); !reflect.DeepEqual(got, want) {
				t.Fatalf("overlay = %#v; want %#v", got, want)
			}
		})
	}
}

// The instance names only zones that the user labelled. Each case gives the
// published zones in address order with their names; "" is an unlabelled zone.
// Every zone has its own temperature, so a value in the wrong zone is seen.
func TestPromotedSemanticFromGraphNumbersUnlabelledZones(t *testing.T) {
	const none = ""
	for _, tc := range []struct {
		name  string
		names []string
		known []Zone
		want  map[string]int
	}{
		{"one zone", []string{none}, []Zone{{ID: "zone-1"}}, map[string]int{"zone-1": 0}},
		{"all unlabelled", []string{none, none, none}, []Zone{{ID: "zone-1"}, {ID: "zone-2"}, {ID: "zone-3"}}, map[string]int{"zone-1": 0, "zone-2": 1, "zone-3": 2}},
		{"first unlabelled", []string{none, "Zone 2"}, []Zone{{ID: "zone-1"}, {ID: "zone-2"}, {ID: "zone-3"}}, map[string]int{"zone-1": 0, "zone-2": 1}},
		{"middle unlabelled", []string{"Zone 1", none, "Zone 3"}, []Zone{{ID: "zone-3"}}, map[string]int{"zone-1": 0, "zone-2": 1, "zone-3": 2}},
		{"last unlabelled", []string{"Zone 1", none}, []Zone{{ID: "zone-1"}, {ID: "zone-2"}}, map[string]int{"zone-1": 0, "zone-2": 1}},
		{"more zones than known", []string{none, none}, []Zone{{ID: "zone-1"}}, map[string]int{"zone-1": 0, "zone-2": 1}},
		// A zone without values is not published, so these places prove nothing.
		{"one of two known zones", []string{none}, []Zone{{ID: "zone-1"}, {ID: "zone-2"}}, nil},
		{"gap between names", []string{none, "Zone 3"}, []Zone{{ID: "zone-3"}}, map[string]int{"zone-3": 1}},
		{"gap after the last name", []string{"Zone 1", none}, []Zone{{ID: "zone-3"}}, map[string]int{"zone-1": 0}},
		{"household name keeps its place", []string{"Kitchen", none}, []Zone{{ID: "zone-2"}}, map[string]int{"zone-2": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var snapshot semreg.Snapshot
			texts := map[string]map[string]string{}
			temperatures := []string{"29315", "29415", "29515"}
			// Entity 12 follows 3 as an address but precedes it as text.
			entities := []string{"2", "3", "12"}
			for index, name := range tc.names {
				id := "zone at " + entities[index]
				zone := graphResource(id, "resource.zone")
				slot := "device/synthetic/entity/" + entities[index]
				zone.Anchor.Slot = &slot
				// Published in reverse, so that only the address orders them.
				snapshot.Resources = append([]semreg.Resource{zone}, snapshot.Resources...)
				snapshot.Facts = append(snapshot.Facts, graphFact(id, "thermal.measurement.air_temperature", graphKelvin(temperatures[index])))
				if name != none {
					texts[slot] = map[string]string{"zone_name": name}
				}
			}
			var want map[string]PromotedZoneOverlay
			for id, index := range tc.want {
				if want == nil {
					want = map[string]PromotedZoneOverlay{}
				}
				zone := PromotedZoneOverlay{CurrentTempC: f(float64(20 + index))}
				if tc.names[index] != none {
					zone.SourceLabel = s(tc.names[index])
				}
				want[id] = zone
			}
			if got := PromotedSemanticFromGraph([]semreg.Snapshot{snapshot}, texts, tc.known).Zones; !reflect.DeepEqual(got, want) {
				t.Fatalf("zones = %#v; want %#v", got, want)
			}
		})
	}
}
