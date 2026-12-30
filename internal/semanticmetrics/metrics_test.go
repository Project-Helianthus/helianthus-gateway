package semanticmetrics

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/infrastructure"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

func m36JSON(t *testing.T, value any) []byte {
	t.Helper()
	b, e := json.Marshal(value)
	if e != nil {
		t.Fatal(e)
	}
	return b
}
func m36Base(t *testing.T) semreg.Snapshot {
	t.Helper()
	// Entirely synthetic: one source, binding, candidate and referenced fact.
	digest := sha256.Sum256([]byte("synthetic projection revision axes evidence"))
	evidence := semreg.EvidenceRef{
		Owner: "owner.test", Kind: "evidence.test", Digest: semreg.Digest(fmt.Sprintf("sha256:%x", digest)),
		Contract: "test.contract/v1", Access: semreg.EvidenceAccessPublic, Redaction: semreg.RedactionNone,
	}
	source := semreg.SourceID("source:test")
	epoch := semreg.SourceEpochID("epoch:test")
	binding := semreg.NativeBindingID("binding:test")
	generation := semreg.Uint64("1")
	point := semreg.TimePoint{UnixNanoseconds: "1", ClockID: "clock.test", UncertaintyNS: "0"}
	monotonic := semreg.MonotonicPoint{ClockEpochID: "clock-epoch:test", Nanoseconds: "1"}
	key := semreg.FactKey{PackID: "pack.test", PackVersion: "1.0.0", FactID: "fact.test", Dimensions: []semreg.Dimension{}}
	value := true
	snapshot := semreg.Snapshot{
		Contract: semreg.ContractKernelV1, AssetID: "asset:test",
		Revisions:   semreg.RevisionVector{Semantic: "2", Identity: "3", Facts: "4", Services: "5", Capabilities: "6"},
		EvaluatedAt: point, EvaluateMonotonic: monotonic,
		Sources: []semreg.SourceDescriptor{{
			SourceID: source, SourceEpochID: epoch, ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "test-1",
			RegistryEvidence: evidence, StartedAt: point, State: semreg.SourceCurrent, Revision: "1",
		}},
		Bindings: []semreg.NativeBinding{{
			BindingID: binding, AssetID: "asset:test", SourceID: source, SourceEpochID: epoch, DriverGeneration: generation,
			NativeResource: evidence, State: semreg.BindingCurrent, Revision: "1",
		}},
		IdentityLinks: []semreg.IdentityLink{},
		Facts: []semreg.FactEnvelope{{
			AssetID: "asset:test", Key: key, Revision: "1", Conflicts: []semreg.Conflict{},
			Candidates: []semreg.FactCandidate{{
				CandidateID: "candidate:test", Key: key, Value: &semreg.Value{Kind: semreg.ValueBoolean, Boolean: &value},
				Quality: semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified,
					Promotion: semreg.PromotionPromoted, Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable,
					Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
				Times:           semreg.Times{ReceivedAt: point, ReceiptMonotonic: monotonic, EvaluatedAt: point, EvaluateMonotonic: monotonic},
				FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy:test", Version: "1.0.0", FreshForNS: "1", RetainForNS: "2", MaxWallUncertaintyNS: "0"},
				BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
				Origin: semreg.OriginRef{OriginID: "origin:test", Kind: semreg.OriginNativeObservation,
					SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: []semreg.EvidenceRef{evidence}},
				Evidence: []semreg.EvidenceRef{evidence}, Revision: "1",
			}},
		}},
		Services: []semreg.ServiceInstance{}, Capabilities: []semreg.CapabilityInstance{}, Fences: []semreg.GenerationFence{},
		Cursors: []semreg.PublicationCursor{{SourceID: source, SourceEpochID: epoch, DriverGeneration: generation,
			LastSequence: "1", LastBatchDigest: evidence.Digest}},
	}
	var document map[string]any
	if err := json.Unmarshal(m36JSON(t, snapshot), &document); err != nil {
		t.Fatal(err)
	}
	delete(document, "snapshot_id")
	snapshotDigest := sha256.Sum256(m36JSON(t, document))
	snapshot.SnapshotID = semreg.SnapshotID(fmt.Sprintf("sha256:%x", snapshotDigest))
	if err := snapshot.Validate(); err != nil {
		t.Fatalf("synthetic snapshot: %v", err)
	}
	return snapshot
}

func m36Seal(t *testing.T, s *semreg.Snapshot) {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(m36JSON(t, s), &doc); err != nil {
		t.Fatal(err)
	}
	delete(doc, "snapshot_id")
	digest := sha256.Sum256(m36JSON(t, doc))
	s.SnapshotID = semreg.SnapshotID(fmt.Sprintf("sha256:%x", digest))
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
}
func m36View(t *testing.T, s semreg.Snapshot) semanticview.View {
	t.Helper()
	m36Seal(t, &s)
	e, err := semreg.EvaluateSnapshot(s, semreg.EvaluationContext{EvaluatedAt: s.EvaluatedAt, EvaluateMonotonic: s.EvaluateMonotonic})
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := packs.NewMetadataRegistry()
	if err != nil {
		t.Fatal(err)
	}
	v, err := semanticview.Build(metadata, []semanticview.Input{{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e}})
	if err != nil {
		t.Fatal(err)
	}
	return v
}
func m36Fixture(t *testing.T, field string, value semreg.Value) (semreg.Snapshot, Registry) {
	t.Helper()
	s := m36Base(t)
	domain := strings.Split(field, ".")[0]
	metadata := thermal.Metadata()
	if domain == "infrastructure" {
		metadata = infrastructure.Metadata()
	}
	var f semreg.FieldMetadata
	for _, x := range metadata.Fields {
		if string(x.Ref.ID) == field {
			f = x
		}
	}
	dim := "opaque"
	key := semreg.FactKey{PackID: metadata.Pack.ID, PackVersion: metadata.Pack.Version, FactID: f.Ref.ID, Dimensions: []semreg.Dimension{{ID: f.Dimension.ID, Value: semreg.Value{Kind: semreg.ValueText, Text: &dim}}}}
	c := &s.Facts[0].Candidates[0]
	c.Key = key
	c.Value = &value
	s.Facts[0].Key = key
	serviceID := semreg.ServiceInstanceID("service:synthetic")
	// Every field's one dimension is its subject's resource dimension, and the
	// service of that subject keys its facts by the same dimension.
	serviceName := domain + ".service." + strings.TrimPrefix(string(f.Dimension.ID), domain+".dimension.")
	capName := strings.Replace(serviceName, ".service.", ".capability.read.", 1)
	ref := func(id string) semreg.DefinitionRef {
		return semreg.DefinitionRef{Pack: metadata.Pack, ID: semreg.DefinitionID(id), Version: metadata.Pack.Version}
	}
	binding := s.Bindings[0]
	s.Services = []semreg.ServiceInstance{{InstanceID: serviceID, AssetID: s.AssetID, Definition: ref(serviceName), BindingID: binding.BindingID, SourceEpochID: binding.SourceEpochID, DriverGeneration: binding.DriverGeneration, Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Revision: "1"}}
	s.Capabilities = []semreg.CapabilityInstance{{InstanceID: "capability:synthetic", AssetID: s.AssetID, ServiceInstance: serviceID, Definition: ref(capName), BindingID: binding.BindingID, SourceEpochID: binding.SourceEpochID, DriverGeneration: binding.DriverGeneration, Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Constraints: []semreg.TypedField{}, ActivationEvidence: []semreg.EvidenceRef{binding.NativeResource}, Revision: "1"}}
	r := Registry{Validated: true, Bindings: []Binding{{Domain: domain, Slot: 0, ResourceID: semreg.ResourceID(dim), AssetID: s.AssetID, SourceID: binding.SourceID, SourceEpochID: binding.SourceEpochID, BindingID: binding.BindingID, DriverGeneration: binding.DriverGeneration, ServiceInstance: serviceID, Dimensions: key.Dimensions, Fields: []semreg.DefinitionID{f.Ref.ID}}}}
	return s, r
}

// m36Decimal reads a plain decimal text into the registry's canonical decimal.
func m36Decimal(number string) semreg.Decimal {
	var exponent int32
	if dot := strings.IndexByte(number, '.'); dot >= 0 {
		exponent = -int32(len(number) - dot - 1)
		number = number[:dot] + number[dot+1:]
	}
	sign := ""
	if strings.HasPrefix(number, "-") {
		sign, number = "-", strings.TrimPrefix(number, "-")
	}
	number = strings.TrimLeft(number, "0")
	if number == "" {
		return semreg.Decimal{Coefficient: "0"}
	}
	for strings.HasSuffix(number, "0") {
		number = strings.TrimSuffix(number, "0")
		exponent++
	}
	return semreg.Decimal{Coefficient: sign + number, Exponent10: exponent}
}
func m36UnadmittedView(t *testing.T, s semreg.Snapshot) semanticview.View {
	t.Helper()
	m36Seal(t, &s)
	e, err := semreg.EvaluateSnapshot(s, semreg.EvaluationContext{EvaluatedAt: s.EvaluatedAt, EvaluateMonotonic: s.EvaluateMonotonic})
	if err != nil {
		t.Fatal(err)
	}
	return semanticview.View{Assets: []semanticview.Asset{{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e}}}
}
func m36Quantity(number, unit string) semreg.Value {
	return semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: m36Decimal(number), Unit: semreg.DefinitionID(unit)}}
}
func m36Render(t *testing.T, v semanticview.View, r Registry) string {
	t.Helper()
	text, err := Render(v, r)
	if err != nil {
		t.Fatal(err)
	}
	return text
}
func m36Available(text string, b Binding, field semreg.DefinitionID, available int) bool {
	return strings.Contains(text, fmt.Sprintf("%s{domain=\"%s\",field=\"%s\",slot=\"%d\"} %d\n", availabilityName, b.Domain, field, b.Slot, available))
}

// m36UnitLabels is the expected unit label of each registry unit that has one.
var m36UnitLabels = map[semreg.DefinitionID]string{
	"unit.ampere": "amperes", "unit.cubic_metre_per_second": "cubic_meters_per_second", "unit.hertz": "hertz",
	"unit.joule": "joules", "unit.kelvin": "kelvin", "unit.volt": "volts", "unit.volt_ampere": "volt_amperes",
	"unit.volt_ampere_reactive": "vars", "unit.watt": "watts",
}

// TestM36TableNamesCarryNoUnit goes through the whole table: no name ends in a
// unit, a quantity with a unit renders exactly one constant unit label, and a
// state or a ratio renders none.
func TestM36TableNamesCarryNoUnit(t *testing.T) {
	suffixes := []string{"_celsius", "_seconds", "_bytes", "_pascals", "_percent"}
	for unit, label := range m36UnitLabels {
		suffixes = append(suffixes, "_"+label, "_"+strings.TrimPrefix(string(unit), "unit."))
	}
	for _, m := range metrics {
		t.Run(string(m.field), func(t *testing.T) {
			for _, suffix := range suffixes {
				if strings.HasSuffix(m.name, suffix) {
					t.Fatalf("%s ends in the unit %s", m.name, suffix)
				}
			}
			var value semreg.Value
			want := `slot="0"`
			switch m.unit {
			case "":
				value = semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: m.field, Token: m.symbols[0], Known: true}}
			case "unit.ratio":
				value = m36Quantity("1", string(m.unit))
			default:
				label := m36UnitLabels[m.unit]
				if label == "" {
					t.Fatalf("%s: no unit label expected for %s", m.name, m.unit)
				}
				// The thermal pack bounds temperatures and flow rates.
				number := map[semreg.DefinitionID]string{"unit.kelvin": "303.15", "unit.cubic_metre_per_second": "0.001"}[m.unit]
				if number == "" {
					number = "1"
				}
				value = m36Quantity(number, string(m.unit))
				want += `,unit="` + label + `"`
			}
			s, r := m36Fixture(t, string(m.field), value)
			text := m36Render(t, m36View(t, s), r)
			var got []string
			for _, line := range strings.Split(text, "\n") {
				if labels, ok := strings.CutPrefix(line, m.name+"{"); ok {
					got = append(got, labels[:strings.LastIndex(labels, "}")])
				}
			}
			if len(got) != 1 || got[0] != want {
				t.Fatalf("%s labels = %q; want exactly {%s}\n%s", m.name, got, want, text)
			}
		})
	}
}

func TestM36Quantities(t *testing.T) {
	tests := []struct{ field, name, unit, number, want string }{
		// Thermal registry values are SI and are exported unchanged.
		{"thermal.demand.level", "helianthus_thermal_demand_ratio", "unit.ratio", "0.25", "0.25"},
		{"thermal.demand.level", "helianthus_thermal_demand_ratio", "unit.ratio", "0.57", "0.57"},
		{"thermal.measurement.air_temperature", "helianthus_thermal_air_temperature", "unit.kelvin", "261.15", "261.15"},
		{"thermal.measurement.circuit_flow_temperature", "helianthus_thermal_circuit_flow_temperature", "unit.kelvin", "315.15", "315.15"},
		{"thermal.measurement.dhw_temperature", "helianthus_thermal_dhw_temperature", "unit.kelvin", "321.65", "321.65"},
		{"thermal.measurement.flow_rate", "helianthus_thermal_flow", "unit.cubic_metre_per_second", "0.001", "0.001"},
		{"thermal.measurement.flow_rate", "helianthus_thermal_flow", "unit.cubic_metre_per_second", "0.0001167", "0.0001167"},
		{"thermal.measurement.heat_generator_flow_temperature", "helianthus_thermal_heat_generator_flow_temperature", "unit.kelvin", "323.2125", "323.2125"},
		{"thermal.measurement.humidity", "helianthus_thermal_relative_humidity_ratio", "unit.ratio", "0.5", "0.5"},
		{"thermal.measurement.thermal_power", "helianthus_thermal_power", "unit.watt", "-12", "-12"},
		{"thermal.setpoint.dhw_temperature_setpoint", "helianthus_thermal_dhw_setpoint", "unit.kelvin", "328.15", "328.15"},
		{"thermal.setpoint.temperature_setpoint", "helianthus_thermal_temperature_setpoint", "unit.kelvin", "293.15", "293.15"},
		{"infrastructure.ac.active_power", "helianthus_infrastructure_ac_active_power", "unit.watt", "-12", "-12"},
		{"infrastructure.ac.apparent_power", "helianthus_infrastructure_ac_apparent_power", "unit.volt_ampere", "12", "12"},
		{"infrastructure.ac.current", "helianthus_infrastructure_ac_current", "unit.ampere", "12", "12"},
		{"infrastructure.ac.frequency", "helianthus_infrastructure_ac_frequency", "unit.hertz", "50", "50"},
		{"infrastructure.ac.power_factor", "helianthus_infrastructure_ac_power_factor_ratio", "unit.ratio", "-1", "-1"},
		{"infrastructure.ac.reactive_power", "helianthus_infrastructure_ac_reactive_power", "unit.volt_ampere_reactive", "-12", "-12"},
		{"infrastructure.ac.voltage", "helianthus_infrastructure_ac_voltage", "unit.volt", "230", "230"},
		{"infrastructure.energy.export", "helianthus_infrastructure_energy_export", "unit.joule", "2", "2"},
		{"infrastructure.energy.import", "helianthus_infrastructure_energy_import", "unit.joule", "3", "3"},
		{"infrastructure.power.apparent", "helianthus_infrastructure_apparent_power", "unit.volt_ampere", "12", "12"},
		{"infrastructure.power.export_active", "helianthus_infrastructure_export_active_power", "unit.watt", "12", "12"},
		{"infrastructure.power.export_reactive", "helianthus_infrastructure_export_reactive_power", "unit.volt_ampere_reactive", "12", "12"},
		{"infrastructure.power.import_active", "helianthus_infrastructure_import_active_power", "unit.watt", "12", "12"},
		{"infrastructure.power.import_reactive", "helianthus_infrastructure_import_reactive_power", "unit.volt_ampere_reactive", "12", "12"},
	}
	for _, tt := range tests {
		t.Run(tt.field, func(t *testing.T) {
			s, r := m36Fixture(t, tt.field, m36Quantity(tt.number, tt.unit))
			v := m36View(t, s)
			before := m36JSON(t, v)
			text := m36Render(t, v, r)
			labels := `slot="0"`
			if unit := m36UnitLabels[semreg.DefinitionID(tt.unit)]; unit != "" {
				labels += `,unit="` + unit + `"`
			}
			if !strings.Contains(text, fmt.Sprintf("%s{%s} %s\n", tt.name, labels, tt.want)) || !strings.Contains(text, "# TYPE "+tt.name+" gauge\n") || !strings.Contains(text, "# HELP "+tt.name+" "+tt.field+" (") || !m36Available(text, r.Bindings[0], semreg.DefinitionID(tt.field), 1) {
				t.Fatal(text)
			}
			if strings.Contains(text, "helianthus_thermal_dhw_setpoint_celsius") || strings.Contains(text, "helianthus_thermal_water_temperature_celsius") {
				t.Fatalf("stale public-only row emitted:\n%s", text)
			}
			if text != m36Render(t, v, r) || !reflect.DeepEqual(before, m36JSON(t, v)) {
				t.Fatal("nondeterministic or mutating render")
			}
		})
	}
}
func TestM36Symbols(t *testing.T) {
	tests := []struct {
		field, name string
		symbols     []string
	}{
		{"thermal.action.state", "helianthus_thermal_action_state", []string{"idle", "heating", "cooling", "dhw", "ventilating"}},
		{"thermal.mode.system", "helianthus_thermal_system_mode", []string{"off", "auto", "heat", "cool"}},
		{"thermal.mode.zone", "helianthus_thermal_zone_mode", []string{"off", "auto", "comfort", "eco"}},
		{"thermal.status.fault", "helianthus_thermal_fault_present", []string{"clear", "present"}},
		{"thermal.status.operation", "helianthus_thermal_operation_active", []string{"idle", "active"}},
		{"infrastructure.status.breaker", "helianthus_infrastructure_breaker_open", []string{"closed", "open"}},
		{"infrastructure.status.connection", "helianthus_infrastructure_connection_connected", []string{"disconnected", "connected"}},
		{"infrastructure.status.fault", "helianthus_infrastructure_fault_present", []string{"clear", "present"}},
		{"infrastructure.status.readiness", "helianthus_infrastructure_ready", []string{"not_ready", "ready"}},
	}
	for _, tt := range tests {
		for i, symbol := range append(tt.symbols, "unknown") {
			t.Run(tt.field+"/"+symbol, func(t *testing.T) {
				value := semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: semreg.DefinitionID(tt.field), Token: symbol, Known: true}}
				s, r := m36Fixture(t, tt.field, value)
				var v semanticview.View
				if symbol == "unknown" {
					v = m36UnadmittedView(t, s)
				} else {
					v = m36View(t, s)
				}
				text := m36Render(t, v, r)
				if symbol == "unknown" {
					if strings.Contains(text, tt.name+"{slot=") || !m36Available(text, r.Bindings[0], semreg.DefinitionID(tt.field), 0) {
						t.Fatal(text)
					}
				} else if !strings.Contains(text, fmt.Sprintf("%s{slot=\"0\"} %d\n", tt.name, i)) {
					t.Fatal(text)
				}
			})
		}
	}
}

func TestM36RetiredInterlockFieldsAreRejected(t *testing.T) {
	for _, field := range []semreg.DefinitionID{
		"storage.status.interlock",
		"evse.status.interlock",
		"infrastructure.status.interlock",
	} {
		t.Run(string(field), func(t *testing.T) {
			_, registry := m36Fixture(t, "infrastructure.status.readiness", semreg.Value{
				Kind:   semreg.ValueSymbol,
				Symbol: &semreg.Symbol{Namespace: "infrastructure.status.readiness", Token: "ready", Known: true},
			})
			registry.Bindings[0].Fields = append(registry.Bindings[0].Fields, field)
			if _, ok := MetricDomain(field); ok {
				t.Fatal("retired field has a metric domain")
			}
			if text, err := Render(semanticview.View{}, registry); err == nil || text != "" {
				t.Fatalf("retired binding rendered text %q, error %v", text, err)
			}
		})
	}
}

func TestM36Unavailable(t *testing.T) {
	changes := map[string]func(*semreg.Snapshot, *Registry){
		"ambiguous_candidates": func(s *semreg.Snapshot, _ *Registry) {
			c := s.Facts[0].Candidates[0]
			c.CandidateID = "candidate:two"
			s.Facts[0].Candidates = append(s.Facts[0].Candidates, c)
		},
		"withheld_reason": func(s *semreg.Snapshot, _ *Registry) {
			s.Facts[0].Candidates[0].Quality.Reasons = []semreg.DefinitionID{"unknown_pending_normative_source"}
		},

		"unqualified": func(s *semreg.Snapshot, _ *Registry) {
			s.Facts[0].Candidates[0].Quality.Qualification = semreg.QualificationUnknown
			s.Facts[0].Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
		},
		"invalid": func(s *semreg.Snapshot, _ *Registry) {
			s.Facts[0].Candidates[0].Quality.Validity = semreg.ValidityBad
			s.Facts[0].Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
		},
		"absent": func(s *semreg.Snapshot, _ *Registry) {
			s.Facts[0].Candidates[0].Value = nil
			s.Facts[0].Candidates[0].Quality.Qualification = semreg.QualificationUnsupported
			s.Facts[0].Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
		},
		"withdrawn": func(s *semreg.Snapshot, _ *Registry) {
			s.Facts[0].Candidates[0].Value = nil
			s.Facts[0].Candidates[0].Quality.Availability = semreg.AvailabilityWithdrawn
			s.Facts[0].Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
		},
		"stale":      func(s *semreg.Snapshot, _ *Registry) { s.EvaluateMonotonic.Nanoseconds = "2" },
		"expired":    func(s *semreg.Snapshot, _ *Registry) { s.EvaluateMonotonic.Nanoseconds = "3" },
		"wrong_unit": func(s *semreg.Snapshot, _ *Registry) { s.Facts[0].Candidates[0].Value.Quantity.Unit = "unit.volt" },
		"negative_directional": func(s *semreg.Snapshot, _ *Registry) {
			s.Facts[0].Candidates[0].Value.Quantity.Number.Coefficient = "-1"
		},
		"retired_slot":         func(_ *semreg.Snapshot, r *Registry) { r.Bindings[0].Retired = true },
		"registry_unvalidated": func(_ *semreg.Snapshot, r *Registry) { r.Validated = false },
		"service_unqualified":  func(s *semreg.Snapshot, _ *Registry) { s.Services[0].Qualification = semreg.QualificationUnknown },
		"capability_withdrawn": func(s *semreg.Snapshot, _ *Registry) { s.Capabilities[0].Availability = semreg.AvailabilityWithdrawn },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			s, r := m36Fixture(t, "infrastructure.power.import_active", m36Quantity("12", "unit.watt"))
			change(&s, &r)
			var v semanticview.View
			if name == "wrong_unit" || name == "negative_directional" {
				v = m36UnadmittedView(t, s)
			} else {
				v = m36View(t, s)
			}
			text := m36Render(t, v, r)
			if strings.Contains(text, "helianthus_infrastructure_import_active_power{slot=") || !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
				t.Fatal(text)
			}
		})
	}
	s, r := m36Fixture(t, "thermal.demand.level", m36Quantity("0", "unit.ratio"))
	withheld := semanticview.View{Assets: []semanticview.Asset{{AssetID: s.AssetID, UnavailableReason: "semantic.read.reason.publication_withheld"}}}
	if text := m36Render(t, withheld, r); !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
		t.Fatal(text)
	}
	if text := m36Render(t, m36View(t, s), r); !strings.Contains(text, "helianthus_thermal_demand_ratio{slot=\"0\"} 0\n") {
		t.Fatal("known zero omitted")
	}
}

func TestM36BindingIdentity(t *testing.T) {
	// Provenance is not the slot identity: a new source epoch still exports.
	provenance := map[string]func(*Binding){
		"asset": func(b *Binding) { b.AssetID = "asset:other" }, "source": func(b *Binding) { b.SourceID = "source:other" },
		"epoch": func(b *Binding) { b.SourceEpochID = "epoch:other" }, "native_binding": func(b *Binding) { b.BindingID = "binding:other" },
		"generation": func(b *Binding) { b.DriverGeneration = "2" }, "service": func(b *Binding) { b.ServiceInstance = "service:other" },
	}
	for name, change := range provenance {
		t.Run(name, func(t *testing.T) {
			s, r := m36Fixture(t, "infrastructure.ac.voltage", m36Quantity("230", "unit.volt"))
			v := m36View(t, s)
			change(&r.Bindings[0])
			text := m36Render(t, v, r)
			if !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 1) || !strings.Contains(text, "helianthus_infrastructure_ac_voltage{slot=\"0\",unit=\"volts\"} 230") {
				t.Fatal(text)
			}
		})
	}
	identity := map[string]func(*Binding){
		"resource":        func(b *Binding) { b.ResourceID = "resource:other" },
		"dimension_id":    func(b *Binding) { b.Dimensions[0].ID = "infrastructure.dimension.meter" },
		"dimension_value": func(b *Binding) { value := "other"; b.Dimensions[0].Value.Text = &value },
		"field":           func(b *Binding) { b.Fields[0] = "infrastructure.ac.current" },
		"domain": func(b *Binding) {
			b.Domain = "thermal"
			b.Fields = []semreg.DefinitionID{"thermal.measurement.thermal_power"}
		},
	}
	for name, change := range identity {
		t.Run(name, func(t *testing.T) {
			s, r := m36Fixture(t, "infrastructure.ac.voltage", m36Quantity("230", "unit.volt"))
			v := m36View(t, s)
			change(&r.Bindings[0])
			text := m36Render(t, v, r)
			if !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
				t.Fatal(text)
			}
		})
	}
	s, r := m36Fixture(t, "infrastructure.ac.voltage", m36Quantity("230", "unit.volt"))
	r.Bindings[0].Slot = 15
	if text := m36Render(t, m36View(t, s), r); !strings.Contains(text, "helianthus_infrastructure_ac_voltage{slot=\"15\",unit=\"volts\"} 230") {
		t.Fatal(text)
	}
}

func TestM36CoherenceAndSiblings(t *testing.T) {
	s, r := m36Fixture(t, "thermal.measurement.air_temperature", m36Quantity("294.15", "unit.kelvin"))
	sibling := s.Facts[0]
	sibling.Candidates = append([]semreg.FactCandidate(nil), sibling.Candidates...)
	sibling.Key.FactID = "thermal.measurement.humidity"
	sibling.Candidates[0].CandidateID = "candidate:sibling"
	sibling.Candidates[0].Key = sibling.Key
	sibling.Candidates[0].Value = nil
	sibling.Candidates[0].Quality.Qualification = semreg.QualificationUnsupported
	sibling.Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
	s.Facts = append(s.Facts, sibling)
	r.Bindings[0].Fields = append(r.Bindings[0].Fields, sibling.Key.FactID)
	v := m36View(t, s)
	text := m36Render(t, v, r)
	if !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 1) || !m36Available(text, r.Bindings[0], sibling.Key.FactID, 0) {
		t.Fatal(text)
	}
	for _, axis := range []string{"semantic", "identity", "facts", "services", "capabilities", "snapshot", "evaluation"} {
		t.Run(axis, func(t *testing.T) {
			var changed semanticview.View
			if err := json.Unmarshal(m36JSON(t, v), &changed); err != nil {
				t.Fatal(err)
			}
			e := changed.Assets[0].Evaluation
			switch axis {
			case "semantic":
				e.Revisions.Semantic = "7"
			case "identity":
				e.Revisions.Identity = "7"
			case "facts":
				e.Revisions.Facts = "7"
			case "services":
				e.Revisions.Services = "7"
			case "capabilities":
				e.Revisions.Capabilities = "7"
			case "snapshot":
				d := sha256.Sum256([]byte("different synthetic snapshot"))
				e.SnapshotID = semreg.SnapshotID(fmt.Sprintf("sha256:%x", d))
			case "evaluation":
				e.Context.EvaluateMonotonic.Nanoseconds = "3"
			}
			text := m36Render(t, changed, r)
			if !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
				t.Fatal(text)
			}
		})
	}
}

func TestM36Cardinality(t *testing.T) {
	s, r := m36Fixture(t, "infrastructure.ac.voltage", m36Quantity("230", "unit.volt"))
	v := m36View(t, s)
	for i := 0; i < 2000; i++ {
		v.Assets = append(v.Assets, semanticview.Asset{AssetID: semreg.AssetID(fmt.Sprintf("asset:opaque-%d", i)), UnavailableReason: "semantic.read.reason.asset_unknown"})
	}
	// A capture may hold more assets than the builder takes at a time. The
	// series stay those of the registry: no other asset gets one.
	text := m36Render(t, v, r)
	if strings.Contains(text, "opaque") || strings.Count(text, "{slot=") != 1 || !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 1) {
		t.Fatal(text)
	}
	// One asset twice withholds every value, also when the two are in two groups.
	twice := semanticview.View{Assets: append(append([]semanticview.Asset{}, v.Assets...), v.Assets[0])}
	text = m36Render(t, twice, r)
	if strings.Count(text, "{slot=") != 0 || !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
		t.Fatal(text)
	}
	// So do two evaluation instants in two groups.
	bound := v.Assets[0]
	var second semreg.Snapshot
	renamed := strings.ReplaceAll(string(m36JSON(t, bound.Snapshot)), string(bound.AssetID), "asset:second")
	if err := json.Unmarshal([]byte(renamed), &second); err != nil {
		t.Fatal(err)
	}
	m36Seal(t, &second)
	metadata, err := packs.NewMetadataRegistry()
	if err != nil {
		t.Fatal(err)
	}
	for offset, whole := range map[int64]bool{0: true, 1: false} {
		at := bound.Evaluation.Context
		nanoseconds, err := strconv.ParseInt(string(at.EvaluatedAt.UnixNanoseconds), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		at.EvaluatedAt.UnixNanoseconds = semreg.Int64(strconv.FormatInt(nanoseconds+offset, 10))
		evaluation, err := semreg.EvaluateSnapshot(second, at)
		if err != nil {
			t.Fatal(err)
		}
		inputs := []semanticview.Input{{AssetID: bound.AssetID, Snapshot: bound.Snapshot, Evaluation: bound.Evaluation}}
		for _, asset := range v.Assets[1:32] {
			inputs = append(inputs, semanticview.Input{AssetID: asset.AssetID, UnavailableReason: asset.UnavailableReason})
		}
		inputs = append(inputs, semanticview.Input{AssetID: second.AssetID, Snapshot: &second, Evaluation: &evaluation})
		if _, err = View(metadata, inputs); (err == nil) != whole {
			t.Fatalf("instant offset %d: %v", offset, err)
		}
	}
	// A normal bounded capture also cannot dynamically allocate unconfigured assets.
	v.Assets = v.Assets[:32]
	text = m36Render(t, v, r)
	if !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 1) || strings.Contains(text, "opaque") {
		t.Fatal(text)
	}
	r.Bindings[0].Slot = -1
	if _, err := Render(v, r); err == nil {
		t.Fatal("negative slot accepted")
	}
	r.Bindings[0].Slot = 16
	if text, err := Render(v, r); err != nil || !strings.Contains(text, "helianthus_infrastructure_ac_voltage{slot=\"16\",unit=\"volts\"} 230") {
		t.Fatalf("slot 16: %v\n%s", err, text)
	}
	r.Bindings[0].Slot = 0
	r.Bindings = append(r.Bindings, r.Bindings[0])
	if _, err := Render(v, r); err == nil {
		t.Fatal("slot collision accepted")
	}
	r.Bindings[1].Slot = 1
	if _, err := Render(v, r); err == nil {
		t.Fatal("tuple collision accepted")
	}
}

func TestM36FactKeyAndCandidateRevision(t *testing.T) {
	for _, axis := range []string{"pack_id", "pack_version", "candidate_revision"} {
		t.Run(axis, func(t *testing.T) {
			s, r := m36Fixture(t, "infrastructure.ac.voltage", m36Quantity("230", "unit.volt"))
			v := m36View(t, s)
			c := &v.Assets[0].Snapshot.Facts[0].Candidates[0]
			switch axis {
			case "pack_id":
				v.Assets[0].Snapshot.Facts[0].Key.PackID = "helianthus.pack.thermal"
				c.Key.PackID = "helianthus.pack.thermal"
			case "pack_version":
				v.Assets[0].Snapshot.Facts[0].Key.PackVersion = "1.0.1"
				c.Key.PackVersion = "1.0.1"
			case "candidate_revision":
				c.Revision = "2"
			}
			// Re-seal the publication while retaining the old evaluation: neither
			// a different key nor candidate revision may borrow its availability.
			m36Seal(t, v.Assets[0].Snapshot)
			text := m36Render(t, v, r)
			if !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
				t.Fatal(text)
			}
		})
	}
}

func TestM36WithheldProjection(t *testing.T) {
	for _, sibling := range []string{"withdrawn_dimension", "unavailable_capability"} {
		t.Run(sibling, func(t *testing.T) {
			s, r := m36Fixture(t, "infrastructure.ac.voltage", m36Quantity("230", "unit.volt"))
			kind, id := projection.ItemFact, r.Bindings[0].Fields[0]
			if sibling == "withdrawn_dimension" {
				var second semreg.FactEnvelope
				if err := json.Unmarshal(m36JSON(t, s.Facts[0]), &second); err != nil {
					t.Fatal(err)
				}
				dimension := "second"
				second.Key.Dimensions[0].Value.Text = &dimension
				second.Candidates[0].Key = second.Key
				second.Candidates[0].CandidateID = "candidate:second"
				second.Candidates[0].Value = nil
				second.Candidates[0].Quality.Availability = semreg.AvailabilityWithdrawn
				second.Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
				s.Facts = append(s.Facts, second)
			} else {
				second := s.Capabilities[0]
				second.InstanceID = "capability:zz-second"
				second.Availability = semreg.AvailabilityUnavailable
				s.Capabilities = append(s.Capabilities, second)
				kind, id = projection.ItemCapability, second.Definition.ID
			}
			v := m36View(t, s)
			withheld := false
			for _, d := range v.Assets[0].Projection.Dispositions {
				if d.Kind == kind && d.ItemID == id {
					withheld = d.Outcome == projection.ProjectionWithheld
					if sibling == "withdrawn_dimension" && len(d.SourceKeys) != 2 {
						t.Fatal("missing sibling source key")
					}
				}
			}
			if !withheld {
				t.Fatal("fixture must withhold the shared projection")
			}
			text := m36Render(t, v, r)
			if strings.Contains(text, "helianthus_infrastructure_ac_voltage{slot=") ||
				!m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
				t.Fatal(text)
			}
		})
	}
}

func TestM36UnknownSymbolAndEmptyView(t *testing.T) {
	s, r := m36Fixture(t, "thermal.mode.system", semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: "native.synthetic", Token: "auto", Known: false}})
	s.Facts[0].Candidates[0].Quality.Qualification = semreg.QualificationUnknown
	s.Facts[0].Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
	for _, v := range []semanticview.View{m36UnadmittedView(t, s), {}} {
		text := m36Render(t, v, r)
		if strings.Contains(text, "helianthus_thermal_system_mode{slot=") || !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
			t.Fatal(text)
		}
	}
	if text := m36Render(t, semanticview.View{}, Registry{}); strings.Contains(text, "{slot=") || strings.Contains(text, "{domain=") {
		t.Fatal(text)
	}
}

func TestM36BindingOrder(t *testing.T) {
	s, r := m36Fixture(t, "infrastructure.ac.voltage", m36Quantity("230", "unit.volt"))
	other := r.Bindings[0]
	other.Slot = 3
	other.Dimensions = append([]semreg.Dimension(nil), other.Dimensions...)
	dimension := "other"
	other.Dimensions[0].Value.Text = &dimension
	_, thermalRegistry := m36Fixture(t, "thermal.measurement.thermal_power", m36Quantity("12", "unit.watt"))
	thermalBinding := thermalRegistry.Bindings[0]
	thermalBinding.Slot = 2
	thermalBinding.AssetID = "asset:other"
	bindings := []Binding{r.Bindings[0], other, thermalBinding}
	v := m36View(t, s)
	v.Assets = append(v.Assets, semanticview.Asset{AssetID: thermalBinding.AssetID, UnavailableReason: "semantic.read.reason.asset_unknown"})
	want := m36Render(t, v, Registry{Validated: true, Bindings: bindings})
	if !strings.Contains(want, "helianthus_infrastructure_ac_voltage{slot=\"0\",unit=\"volts\"} 230") {
		t.Fatal(want)
	}
	for _, order := range [][]int{{2, 1, 0}, {1, 0, 2}, {0, 2, 1}} {
		shuffled := []Binding{bindings[order[0]], bindings[order[1]], bindings[order[2]]}
		if got := m36Render(t, v, Registry{Validated: true, Bindings: shuffled}); got != want {
			t.Fatalf("binding order changed output:\n%s", got)
		}
	}
}

// m36ConflictIdentity is the record whose digest names a value conflict.
type m36ConflictIdentity struct {
	Contract   semreg.ContractVersion `json:"contract"`
	AssetID    semreg.AssetID         `json:"asset_id"`
	Key        semreg.FactKey         `json:"key"`
	Kind       semreg.ConflictKind    `json:"kind"`
	Candidates []semreg.CandidateID   `json:"candidates"`
}

func (m36ConflictIdentity) Validate() error { return nil }

// m36AddContributor adds a second current source with its own binding to the
// fixture and a candidate of the same key observed through it. The kernel's
// conflicts are recomputed for the envelope.
func m36AddContributor(t *testing.T, s *semreg.Snapshot, value semreg.Value) {
	t.Helper()
	source, epoch, binding := semreg.SourceID("source:contributor"), semreg.SourceEpochID("epoch:contributor"), semreg.NativeBindingID("binding:contributor")
	descriptor, nativeBinding, cursor := s.Sources[0], s.Bindings[0], s.Cursors[0]
	descriptor.SourceID, descriptor.SourceEpochID = source, epoch
	nativeBinding.BindingID, nativeBinding.SourceID, nativeBinding.SourceEpochID = binding, source, epoch
	cursor.SourceID, cursor.SourceEpochID = source, epoch
	// Each collection is ordered by identifier; the contributor sorts first.
	s.Sources = append([]semreg.SourceDescriptor{descriptor}, s.Sources...)
	s.Bindings = append([]semreg.NativeBinding{nativeBinding}, s.Bindings...)
	s.Cursors = append([]semreg.PublicationCursor{cursor}, s.Cursors...)
	envelope := &s.Facts[0]
	c := envelope.Candidates[0]
	c.CandidateID = "candidate:test-contributor"
	c.Value = &value
	c.BindingID, c.SourceEpochID = &binding, &epoch
	c.Origin.OriginID = "origin:contributor"
	c.Origin.SourceID, c.Origin.SourceEpochID, c.Origin.BindingID = &source, &epoch, &binding
	envelope.Candidates = append(envelope.Candidates, c)
	m36Rederive(t, envelope)
}

// m36Rederive recomputes the conflicts the kernel derives for an envelope:
// promoted, qualified, valued candidates with differing values.
func m36Rederive(t *testing.T, envelope *semreg.FactEnvelope) {
	t.Helper()
	values := map[string]bool{}
	ids := []semreg.CandidateID{}
	for _, c := range envelope.Candidates {
		if c.Value == nil || c.Quality.Qualification != semreg.QualificationQualified || c.Quality.Promotion != semreg.PromotionPromoted {
			continue
		}
		raw, err := semreg.CanonicalJSON(*c.Value)
		if err != nil {
			t.Fatal(err)
		}
		values[string(raw)] = true
		ids = append(ids, c.CandidateID)
	}
	envelope.Conflicts = []semreg.Conflict{}
	if len(values) < 2 {
		return
	}
	id, err := semreg.DigestRecord(m36ConflictIdentity{"helianthus.semantic.conflict-id/v1", envelope.AssetID, envelope.Key, semreg.ConflictValue, ids})
	if err != nil {
		t.Fatal(err)
	}
	// Every fixture candidate carries the same single evidence reference.
	envelope.Conflicts = []semreg.Conflict{{ConflictID: semreg.ConflictID(id), Kind: semreg.ConflictValue, Candidates: ids, Evidence: envelope.Candidates[0].Evidence, State: semreg.ConflictOpen}}
}

// m36Pick is a synthetic presentation policy that names one candidate.
type m36Pick struct {
	policy    semreg.PolicyID
	candidate semreg.CandidateID
}

func (p m36Pick) PolicyID() semreg.PolicyID     { return p.policy }
func (m36Pick) Version() semreg.SemanticVersion { return "1.0.0" }
func (p m36Pick) Select(semreg.FactEnvelope, []semreg.EvaluatedFact) (semreg.CandidateID, error) {
	return p.candidate, nil
}

// m36SelectedView builds the view with one kernel-validated presentation
// selection of the first fact per pick.
func m36SelectedView(t *testing.T, s semreg.Snapshot, picks ...m36Pick) semanticview.View {
	t.Helper()
	m36Seal(t, &s)
	e, err := semreg.EvaluateSnapshot(s, semreg.EvaluationContext{EvaluatedAt: s.EvaluatedAt, EvaluateMonotonic: s.EvaluateMonotonic})
	if err != nil {
		t.Fatal(err)
	}
	selections := []semreg.Selection{}
	for _, pick := range picks {
		kernel, err := semreg.NewSelectionKernel(pick)
		if err != nil {
			t.Fatal(err)
		}
		selection, err := kernel.SelectPresentation(s, e, s.Facts[0].Key, pick.policy, "1.0.0")
		if err != nil {
			t.Fatal(err)
		}
		selections = append(selections, selection)
	}
	metadata, err := packs.NewMetadataRegistry()
	if err != nil {
		t.Fatal(err)
	}
	v, err := semanticview.Build(metadata, []semanticview.Input{{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e, Selections: selections}})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// TestM36TwoSourceSelection: with a second source's candidate on the slot's
// key, the slot exports the candidate named by the view's one presentation
// selection of that key. The stored source path is provenance, not a pin, so
// a selection that names the contributor still exports that candidate. The
// field stays withheld without a selection, with two selections, when the
// named candidate is not exportable, and when the key is conflicted.
func TestM36TwoSourceSelection(t *testing.T) {
	const slot, contributor = semreg.CandidateID("candidate:test"), semreg.CandidateID("candidate:test-contributor")
	owner := func(id semreg.CandidateID) m36Pick { return m36Pick{policy: "policy:test-owner-first", candidate: id} }
	for _, tc := range []struct {
		name      string
		value     string
		promote   [2]bool // promotion of the slot's and the contributor's candidate
		picks     []m36Pick
		available int
	}{
		{name: "selected slot candidate", value: "230", promote: [2]bool{true, true}, picks: []m36Pick{owner(slot)}, available: 1},
		// Single-candidate rendering never needed a selection; two candidates
		// without one stay withheld.
		{name: "no selection", value: "230", promote: [2]bool{true, true}, available: 0},
		// Two selections of one key under different policies are ambiguous.
		{name: "two selections", value: "230", promote: [2]bool{true, true}, picks: []m36Pick{owner(slot), {policy: "policy:test-other", candidate: slot}}, available: 0},
		// Provenance does not pin the slot: the selected contributor is the value.
		{name: "selected contributor candidate", value: "230", promote: [2]bool{true, true}, picks: []m36Pick{owner(contributor)}, available: 1},
		// The selected candidate still passes every per-candidate check.
		{name: "selected slot candidate unpromoted", value: "231", promote: [2]bool{false, true}, picks: []m36Pick{owner(slot)}, available: 0},
		{name: "contributor unpromoted", value: "231", promote: [2]bool{true, false}, picks: []m36Pick{owner(slot)}, available: 1},
		// A conflicted key is never exact, whichever candidate is selected.
		{name: "conflicting values", value: "231", promote: [2]bool{true, true}, picks: []m36Pick{owner(slot)}, available: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, r := m36Fixture(t, "infrastructure.ac.voltage", m36Quantity("230", "unit.volt"))
			m36AddContributor(t, &s, m36Quantity(tc.value, "unit.volt"))
			for index, promoted := range tc.promote {
				if !promoted {
					s.Facts[0].Candidates[index].Quality.Promotion = semreg.PromotionUnpromoted
				}
			}
			m36Rederive(t, &s.Facts[0])
			v := m36SelectedView(t, s, tc.picks...)
			text := m36Render(t, v, r)
			if !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], tc.available) {
				t.Fatal(text)
			}
			if exported := strings.Contains(text, "helianthus_infrastructure_ac_voltage{slot=\"0\",unit=\"volts\"} 230\n"); exported != (tc.available == 1) {
				t.Fatalf("value exported %v want %v:\n%s", exported, tc.available == 1, text)
			}
		})
	}
}

// TestM36ThermalRowsFollowPackMetadata ties every thermal row to the pinned
// pack: the row's field is a pack field, a quantity row exports the field's
// canonical SI unit unchanged and a symbol row has no unit. The thermal rows
// are exactly the re-keyed fields the gateway maps, and no thermal series name
// carries a customary unit.
func TestM36ThermalRowsFollowPackMetadata(t *testing.T) {
	fields := map[semreg.DefinitionID]semreg.FieldMetadata{}
	for _, f := range thermal.Metadata().Fields {
		fields[f.Ref.ID] = f
	}
	want := []semreg.DefinitionID{
		"thermal.action.state", "thermal.demand.level", "thermal.measurement.air_temperature",
		"thermal.measurement.circuit_flow_temperature", "thermal.measurement.dhw_temperature", "thermal.measurement.flow_rate",
		"thermal.measurement.heat_generator_flow_temperature", "thermal.measurement.humidity", "thermal.measurement.thermal_power",
		"thermal.mode.system", "thermal.mode.zone", "thermal.setpoint.dhw_temperature_setpoint",
		"thermal.setpoint.temperature_setpoint", "thermal.status.fault", "thermal.status.operation",
	}
	var got []semreg.DefinitionID
	for _, m := range metrics {
		if !strings.HasPrefix(string(m.field), "thermal.") {
			continue
		}
		got = append(got, m.field)
		f, ok := fields[m.field]
		if !ok {
			t.Fatalf("%s is not a field of the pinned thermal pack", m.field)
		}
		switch {
		case m.unit == "" && f.CanonicalUnit != nil:
			t.Fatalf("%s: symbol row for a quantity field", m.field)
		case m.unit != "" && (f.CanonicalUnit == nil || f.CanonicalUnit.ID != m.unit || m.factor != 1):
			t.Fatalf("%s: row unit %s factor %v; the pack's canonical unit is exported unchanged", m.field, m.unit, m.factor)
		}
		if strings.Contains(m.name, "celsius") || strings.Contains(m.help, "Celsius") || strings.Contains(m.help, "percent") || strings.Contains(m.help, "litre") {
			t.Fatalf("%s: customary unit in %s / %s", m.field, m.name, m.help)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("thermal rows = %v\nwant %v", got, want)
	}
}

// TestM36ThermalServiceMustOwnTheFieldSubject withholds a zone field read
// through a service whose fact-key dimension is another subject's.
func TestM36ThermalServiceMustOwnTheFieldSubject(t *testing.T) {
	s, r := m36Fixture(t, "thermal.measurement.air_temperature", m36Quantity("294.15", "unit.kelvin"))
	if text := m36Render(t, m36View(t, s), r); !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 1) {
		t.Fatalf("zone control withheld:\n%s", text)
	}
	s.Services[0].Definition.ID = "thermal.service.system"
	s.Capabilities[0].Definition.ID = "thermal.capability.read.system"
	text := m36Render(t, m36View(t, s), r)
	if strings.Contains(text, "helianthus_thermal_air_temperature{slot=") || !m36Available(text, r.Bindings[0], r.Bindings[0].Fields[0], 0) {
		t.Fatalf("zone field exported through the system service:\n%s", text)
	}
}

// TestM36RetiredInstanceAdmissionIsTheSharedViews: the scrape emits a value
// only where the shared view admits the capability of the same cut, with the
// history of a retired binding beside the current instance and without one.
func TestM36RetiredInstanceAdmissionIsTheSharedViews(t *testing.T) {
	const field = "infrastructure.status.connection"
	value := semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: field, Token: "connected", Known: true}}
	for name, current := range map[string]bool{"current instance": true, "history only": false} {
		t.Run(name, func(t *testing.T) {
			s, r := m36Fixture(t, field, value)
			source := s.Sources[0]
			source.SourceID, source.SourceEpochID, source.State = "source:history", "epoch:history", semreg.SourceRetired
			binding := s.Bindings[0]
			binding.BindingID, binding.SourceID, binding.SourceEpochID, binding.State = "binding:history", source.SourceID, source.SourceEpochID, semreg.BindingRetired
			cursor := s.Cursors[0]
			cursor.SourceID, cursor.SourceEpochID = source.SourceID, source.SourceEpochID
			service := s.Services[0]
			service.InstanceID, service.BindingID, service.SourceEpochID, service.Availability = "service:history", binding.BindingID, source.SourceEpochID, semreg.AvailabilityWithdrawn
			capability := s.Capabilities[0]
			capability.InstanceID, capability.ServiceInstance, capability.BindingID, capability.SourceEpochID, capability.Availability = "capability:history", service.InstanceID, binding.BindingID, source.SourceEpochID, semreg.AvailabilityWithdrawn
			if !current {
				s.Capabilities = []semreg.CapabilityInstance{}
			}
			s.Sources = append([]semreg.SourceDescriptor{source}, s.Sources...)
			s.Bindings = append([]semreg.NativeBinding{binding}, s.Bindings...)
			s.Cursors = append([]semreg.PublicationCursor{cursor}, s.Cursors...)
			s.Services = append([]semreg.ServiceInstance{service}, s.Services...)
			s.Capabilities = append([]semreg.CapabilityInstance{capability}, s.Capabilities...)
			v := m36View(t, s)
			want := 0
			if current {
				want = 1
			}
			text := m36Render(t, v, r)
			exact := projectionExact(v.Assets[0], projection.ItemCapability, capability.Definition.ID)
			if exact != current || strings.Count(text, "{slot=") != want || !m36Available(text, r.Bindings[0], field, want) {
				t.Fatalf("shared view admits the capability: %t; scrape:\n%s", exact, text)
			}
		})
	}
}
