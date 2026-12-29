// Package semanticmetrics renders semantic gauges without acquisition.
package semanticmetrics

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/infrastructure"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

// Binding is one durable slot. Its identity is the resource, the fact
// definition and the qualifier values. Source, epoch, binding, generation,
// service and asset are the provenance recorded at assignment, not identity.
// The collector persists assignments before publication, keeps a retired slot
// reserved for its target, and revalidates the stored registry after restart.
type Binding struct {
	Domain           string
	Slot             int
	ResourceID       semreg.ResourceID
	AssetID          semreg.AssetID
	SourceID         semreg.SourceID
	SourceEpochID    semreg.SourceEpochID
	BindingID        semreg.NativeBindingID
	DriverGeneration semreg.Uint64
	ServiceInstance  semreg.ServiceInstanceID
	Dimensions       []semreg.Dimension
	Fields           []semreg.DefinitionID
	Retired          bool
}

// Registry carries an externally persisted registry's validation result. A
// missing or corrupt registry sets Validated false; the renderer never
// allocates or reuses slots. Configured availability remains zero until
// revalidation. StoreError is the reason a store object could not be read.
// StoreDirectory is the caller-supplied location and is not part of the
// stored document.
type Registry struct {
	Validated      bool
	Bindings       []Binding
	StoreError     string `json:"-"`
	StoreDirectory string `json:"-"`
}

// MetricDomain is the renderer domain of a declared field. A fact the
// renderer does not declare is not a slot.
func MetricDomain(fact semreg.DefinitionID) (string, bool) {
	for _, row := range metrics {
		if row.field != fact {
			continue
		}
		switch {
		case len(fact) >= len("thermal.") && string(fact[:len("thermal.")]) == "thermal.":
			return "thermal", true
		case len(fact) >= len("infrastructure.") && string(fact[:len("infrastructure.")]) == "infrastructure.":
			return "infrastructure", true
		}
	}
	return "", false
}

// metric is one exported row. A thermal quantity row exports the registry
// value unchanged in the pack's SI canonical unit (factor 1); the pack's
// metadata must name the row's unit as the field's canonical unit.
type metric struct {
	field      semreg.DefinitionID
	name, help string
	unit       semreg.DefinitionID
	factor     float64 // Divisor of the registry quantity. Rows use 1 and export the pack unit unchanged.
	symbols    []string
}

var metrics = []metric{
	{"thermal.action.state", "helianthus_thermal_action_state", "thermal.action.state (enum: idle=0, heating=1, cooling=2, dhw=3, ventilating=4).", "", 1, []string{"idle", "heating", "cooling", "dhw", "ventilating"}},
	{"thermal.demand.level", "helianthus_thermal_demand_ratio", "thermal.demand.level (ratio 0 to 1; registry value).", "unit.ratio", 1, []string{}},
	{"thermal.measurement.air_temperature", "helianthus_thermal_air_temperature", "thermal.measurement.air_temperature (kelvin; registry value).", "unit.kelvin", 1, []string{}},
	{"thermal.measurement.circuit_flow_temperature", "helianthus_thermal_circuit_flow_temperature", "thermal.measurement.circuit_flow_temperature (kelvin; registry value).", "unit.kelvin", 1, []string{}},
	{"thermal.measurement.dhw_temperature", "helianthus_thermal_dhw_temperature", "thermal.measurement.dhw_temperature (kelvin; registry value).", "unit.kelvin", 1, []string{}},
	{"thermal.measurement.flow_rate", "helianthus_thermal_flow", "thermal.measurement.flow_rate (m^3/s; registry value).", "unit.cubic_metre_per_second", 1, []string{}},
	{"thermal.measurement.heat_generator_flow_temperature", "helianthus_thermal_heat_generator_flow_temperature", "thermal.measurement.heat_generator_flow_temperature (kelvin; registry value).", "unit.kelvin", 1, []string{}},
	{"thermal.measurement.humidity", "helianthus_thermal_relative_humidity_ratio", "thermal.measurement.humidity (ratio 0 to 1; registry value).", "unit.ratio", 1, []string{}},
	{"thermal.measurement.thermal_power", "helianthus_thermal_power", "thermal.measurement.thermal_power (watts; registry value; preserve sign).", "unit.watt", 1, []string{}},
	{"thermal.mode.system", "helianthus_thermal_system_mode", "thermal.mode.system (enum: off=0, auto=1, heat=2, cool=3).", "", 1, []string{"off", "auto", "heat", "cool"}},
	{"thermal.mode.zone", "helianthus_thermal_zone_mode", "thermal.mode.zone (enum: off=0, auto=1, comfort=2, eco=3).", "", 1, []string{"off", "auto", "comfort", "eco"}},
	{"thermal.setpoint.dhw_temperature_setpoint", "helianthus_thermal_dhw_setpoint", "thermal.setpoint.dhw_temperature_setpoint (kelvin; registry value; read-only observation).", "unit.kelvin", 1, []string{}},
	{"thermal.setpoint.temperature_setpoint", "helianthus_thermal_temperature_setpoint", "thermal.setpoint.temperature_setpoint (kelvin; registry value; read-only observation).", "unit.kelvin", 1, []string{}},
	{"thermal.status.fault", "helianthus_thermal_fault_present", "thermal.status.fault (boolean: clear=0, present=1).", "", 1, []string{"clear", "present"}},
	{"thermal.status.operation", "helianthus_thermal_operation_active", "thermal.status.operation (boolean: idle=0, active=1).", "", 1, []string{"idle", "active"}},
	{"infrastructure.ac.active_power", "helianthus_infrastructure_ac_active_power", "infrastructure.ac.active_power (watts; preserve sign).", "unit.watt", 1, []string{}},
	{"infrastructure.ac.apparent_power", "helianthus_infrastructure_ac_apparent_power", "infrastructure.ac.apparent_power (VA; identity).", "unit.volt_ampere", 1, []string{}},
	{"infrastructure.ac.current", "helianthus_infrastructure_ac_current", "infrastructure.ac.current (amperes; identity).", "unit.ampere", 1, []string{}},
	{"infrastructure.ac.frequency", "helianthus_infrastructure_ac_frequency", "infrastructure.ac.frequency (hertz; identity).", "unit.hertz", 1, []string{}},
	{"infrastructure.ac.power_factor", "helianthus_infrastructure_ac_power_factor_ratio", "infrastructure.ac.power_factor (ratio; preserve sign).", "unit.ratio", 1, []string{}},
	{"infrastructure.ac.reactive_power", "helianthus_infrastructure_ac_reactive_power", "infrastructure.ac.reactive_power (var; preserve sign).", "unit.volt_ampere_reactive", 1, []string{}},
	{"infrastructure.ac.voltage", "helianthus_infrastructure_ac_voltage", "infrastructure.ac.voltage (volts; identity).", "unit.volt", 1, []string{}},
	{"infrastructure.energy.export", "helianthus_infrastructure_energy_export", "infrastructure.energy.export (joules; registry value; gauge).", "unit.joule", 1, []string{}},
	{"infrastructure.energy.import", "helianthus_infrastructure_energy_import", "infrastructure.energy.import (joules; registry value; gauge).", "unit.joule", 1, []string{}},
	{"infrastructure.power.apparent", "helianthus_infrastructure_apparent_power", "infrastructure.power.apparent (VA; identity).", "unit.volt_ampere", 1, []string{}},
	{"infrastructure.power.export_active", "helianthus_infrastructure_export_active_power", "infrastructure.power.export_active (watts; nonnegative directional value).", "unit.watt", 1, []string{}},
	{"infrastructure.power.export_reactive", "helianthus_infrastructure_export_reactive_power", "infrastructure.power.export_reactive (var; nonnegative directional value).", "unit.volt_ampere_reactive", 1, []string{}},
	{"infrastructure.power.import_active", "helianthus_infrastructure_import_active_power", "infrastructure.power.import_active (watts; nonnegative directional value).", "unit.watt", 1, []string{}},
	{"infrastructure.power.import_reactive", "helianthus_infrastructure_import_reactive_power", "infrastructure.power.import_reactive (var; nonnegative directional value).", "unit.volt_ampere_reactive", 1, []string{}},
	{"infrastructure.status.breaker", "helianthus_infrastructure_breaker_open", "infrastructure.status.breaker (boolean: closed=0, open=1).", "", 1, []string{"closed", "open"}},
	{"infrastructure.status.connection", "helianthus_infrastructure_connection_connected", "infrastructure.status.connection (boolean: disconnected=0, connected=1).", "", 1, []string{"disconnected", "connected"}},
	{"infrastructure.status.fault", "helianthus_infrastructure_fault_present", "infrastructure.status.fault (boolean: clear=0, present=1).", "", 1, []string{"clear", "present"}},
	{"infrastructure.status.readiness", "helianthus_infrastructure_ready", "infrastructure.status.readiness (boolean: not_ready=0, ready=1).", "", 1, []string{"not_ready", "ready"}},
}

const availabilityName = "helianthus_semantic_field_available"

// unitLabels spells the constant unit label of a row's registry unit. A state
// (no unit) and a ratio have no entry and no label.
var unitLabels = map[semreg.DefinitionID]string{
	"unit.ampere":                 "amperes",
	"unit.cubic_metre_per_second": "cubic_meters_per_second",
	"unit.hertz":                  "hertz",
	"unit.joule":                  "joules",
	"unit.kelvin":                 "kelvin",
	"unit.volt":                   "volts",
	"unit.volt_ampere":            "volt_amperes",
	"unit.volt_ampere_reactive":   "vars",
	"unit.watt":                   "watts",
}

// View is the shared read view of the inputs of one capture, whatever their
// number. The shared builder takes at most 32 assets at a time, so a larger
// capture is built in groups. What the builder requires of one group holds for
// the whole capture: each asset is there once and every evaluation has one
// instant. Any failure fails the whole view.
func View(metadata *semreg.PackMetadataRegistry, inputs []semanticview.Input) (semanticview.View, error) {
	var view semanticview.View
	seen := map[semreg.AssetID]bool{}
	var instant *semreg.TimePoint
	for group := range slices.Chunk(inputs, 32) {
		built, err := semanticview.Build(metadata, group)
		if err != nil {
			return semanticview.View{}, err
		}
		for _, asset := range built.Assets {
			if seen[asset.AssetID] {
				return semanticview.View{}, fmt.Errorf("asset %s is twice in one capture", asset.AssetID)
			}
			seen[asset.AssetID] = true
			if asset.Evaluation == nil {
				continue
			}
			if instant != nil && *instant != asset.Evaluation.Context.EvaluatedAt {
				return semanticview.View{}, fmt.Errorf("evaluations of one capture have two instants")
			}
			instant = &asset.Evaluation.Context.EvaluatedAt
		}
		view.Assets = append(view.Assets, built.Assets...)
	}
	sort.Slice(view.Assets, func(i, j int) bool { return view.Assets[i].AssetID < view.Assets[j].AssetID })
	return view, nil
}

// Render uses one detached M08 view for all samples. The caller must not mutate
// its inputs during the call. No provider, device, process clock or global
// registration is consulted. Malformed configuration fails before any text is
// returned; invalid/withheld selections omit values and emit availability zero.
func Render(view semanticview.View, registry Registry) (string, error) {
	metadata, err := packs.NewMetadataRegistry()
	if err != nil {
		return "", err
	}
	bindings := append([]Binding(nil), registry.Bindings...)
	slots, tuples := map[string]bool{}, map[string]bool{}
	for _, b := range bindings {
		if (b.Domain != "thermal" && b.Domain != "infrastructure") || b.Slot < 0 ||
			b.ResourceID.Validate() != nil || b.AssetID.Validate() != nil || b.SourceID.Validate() != nil || b.SourceEpochID.Validate() != nil ||
			b.BindingID.Validate() != nil || b.DriverGeneration.Validate() != nil || b.ServiceInstance.Validate() != nil || len(b.Fields) == 0 || len(b.Dimensions) != 1 {
			return "", fmt.Errorf("invalid semantic metric binding")
		}
		slot := fmt.Sprintf("%s/%d", b.Domain, b.Slot)
		raw, err := json.Marshal(bindingIdentity(b))
		if err != nil || slots[slot] || tuples[string(raw)] {
			return "", fmt.Errorf("ambiguous semantic metric binding")
		}
		slots[slot], tuples[string(raw)] = true, true
		fields := map[semreg.DefinitionID]bool{}
		for _, field := range b.Fields {
			if _, ok := findMetric(field); !ok || !strings.HasPrefix(string(field), b.Domain+".") || fields[field] {
				return "", fmt.Errorf("invalid semantic metric field")
			}
			fields[field] = true
			key := semreg.FactKey{PackID: semreg.DefinitionID("helianthus.pack." + b.Domain), PackVersion: "1.0.0", FactID: field, Dimensions: b.Dimensions}
			if key.Validate() != nil {
				return "", fmt.Errorf("invalid semantic metric dimensions")
			}
		}
	}
	sort.Slice(bindings, func(i, j int) bool {
		if bindings[i].Domain != bindings[j].Domain {
			return bindings[i].Domain < bindings[j].Domain
		}
		return bindings[i].Slot < bindings[j].Slot
	})
	// Rebuild to validate snapshot/evaluation correspondence and discard mutable
	// derived projections supplied by a caller. Failure withholds every value.
	inputs := make([]semanticview.Input, 0, len(view.Assets))
	for _, a := range view.Assets {
		inputs = append(inputs, semanticview.Input{AssetID: a.AssetID, Snapshot: a.Snapshot, Evaluation: a.Evaluation, Selections: a.Selections, UnavailableReason: a.UnavailableReason})
	}
	detached, buildErr := View(metadata, inputs)
	assets := map[semreg.AssetID]semanticview.Asset{}
	if buildErr == nil {
		for _, a := range detached.Assets {
			assets[a.AssetID] = a
		}
	}
	var values, availability strings.Builder
	fmt.Fprintf(&availability, "# HELP %s Whether a configured semantic field is current, admitted, qualified, valid and fresh (0 or 1).\n# TYPE %s gauge\n", availabilityName, availabilityName)
	for _, m := range metrics {
		var samples strings.Builder
		for _, b := range bindings {
			configured := false
			for _, field := range b.Fields {
				configured = configured || field == m.field
			}
			if !configured {
				continue
			}
			value, ok := sample(metricAsset(assets, b), b, m, metadata)
			ok = ok && registry.Validated && !b.Retired
			available := 0
			if ok {
				available = 1
				unitLabel := ""
				if label := unitLabels[m.unit]; label != "" {
					unitLabel = ",unit=\"" + label + "\""
				}
				fmt.Fprintf(&samples, "%s{slot=\"%d\"%s} %s\n", m.name, b.Slot, unitLabel, strconv.FormatFloat(value, 'g', -1, 64))
			}
			fmt.Fprintf(&availability, "%s{domain=\"%s\",field=\"%s\",slot=\"%d\"} %d\n", availabilityName, b.Domain, m.field, b.Slot, available)
		}
		if samples.Len() > 0 {
			fmt.Fprintf(&values, "# HELP %s %s\n# TYPE %s gauge\n%s", m.name, m.help, m.name, samples.String())
		}
	}
	return values.String() + availability.String(), nil
}

func findMetric(field semreg.DefinitionID) (metric, bool) {
	for _, m := range metrics {
		if m.field == field {
			return m, true
		}
	}
	return metric{}, false
}

// projectionExact consumes the shared view's disposition rather than deriving
// public exactness from an individual candidate or native capability instance.
func projectionExact(a semanticview.Asset, kind projection.ItemKind, id semreg.DefinitionID) bool {
	if a.Projection != nil {
		for _, d := range a.Projection.Dispositions {
			if d.Kind == kind && d.ItemID == id {
				return d.Outcome == projection.ProjectionExact
			}
		}
	}
	return false
}

// readCapabilityExact keeps the projection's admission rules for live
// capabilities. A recovered snapshot can also retain withdrawn capabilities
// from retired bindings. Those historical instances cannot withhold the
// current instance of the same read capability.
func readCapabilityExact(a semanticview.Asset, id semreg.DefinitionID) bool {
	if projectionExact(a, projection.ItemCapability, id) {
		return true
	}
	if a.Projection == nil {
		return false
	}
	withheldByUnavailable := slices.ContainsFunc(a.Projection.Dispositions, func(d projection.ProjectionDisposition) bool {
		return d.Kind == projection.ItemCapability && d.ItemID == id &&
			d.Outcome == projection.ProjectionWithheld && d.Reason != nil && *d.Reason == "semantic.read.reason.capability_unavailable"
	})
	if !withheldByUnavailable {
		return false
	}
	retired := map[semreg.NativeBindingID]bool{}
	for _, binding := range a.Snapshot.Bindings {
		retired[binding.BindingID] = binding.State == semreg.BindingRetired
	}
	for _, capability := range a.Snapshot.Capabilities {
		if capability.Definition.ID != id {
			continue
		}
		if capability.Availability == semreg.AvailabilityWithdrawn && retired[capability.BindingID] {
			continue
		}
		if capability.Qualification != semreg.QualificationQualified ||
			capability.Availability == semreg.AvailabilityUnavailable || capability.Availability == semreg.AvailabilityWithdrawn {
			return false
		}
	}
	return true
}

// presentedCandidate returns the only presentation selection of key. No
// selection, or several under different policies, presents nothing.
func presentedCandidate(selections []semreg.Selection, key semreg.FactKey) (semreg.Selection, bool) {
	want, err := semreg.CanonicalJSON(key)
	if err != nil {
		return semreg.Selection{}, false
	}
	var found []semreg.Selection
	for _, selection := range selections {
		got, err := semreg.CanonicalJSON(selection.Key)
		if err == nil && string(got) == string(want) {
			found = append(found, selection)
		}
	}
	if len(found) != 1 {
		return semreg.Selection{}, false
	}
	return found[0], true
}

// bindingIdentity is the slot key: resource, fact definitions and qualifiers.
// Provenance and the slot number are not part of it, and a retired slot keeps
// the key so the series is not assigned again.
func bindingIdentity(b Binding) Binding {
	b.Slot = 0
	b.Retired = false
	b.AssetID = ""
	b.SourceID = ""
	b.SourceEpochID = ""
	b.BindingID = ""
	b.DriverGeneration = ""
	b.ServiceInstance = ""
	return b
}

// metricAsset returns the one asset whose current resource is the binding's
// resource. A snapshot that carries no resources matches when its qualifier
// text is that resource identifier and the snapshot itself carries that
// qualifier, so a sibling asset of the same capture is not selected. Zero or
// several matches select nothing. The captured snapshot is the one read.
func metricAsset(assets map[semreg.AssetID]semanticview.Asset, b Binding) semanticview.Asset {
	if b.ResourceID.Validate() != nil {
		return semanticview.Asset{}
	}
	ids := make([]semreg.AssetID, 0, len(assets))
	for id := range assets {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var found semanticview.Asset
	matches := 0
	for _, id := range ids {
		asset := assets[id]
		if asset.UnavailableReason != "" || asset.Snapshot == nil || !metricAssetMatches(asset, b) {
			continue
		}
		found = asset
		matches++
	}
	if matches != 1 {
		return semanticview.Asset{}
	}
	return found
}

func metricAssetMatches(asset semanticview.Asset, b Binding) bool {
	if len(asset.Snapshot.Resources) > 0 {
		for _, resource := range asset.Snapshot.Resources {
			if resource.ResourceID == b.ResourceID && resource.State == semreg.ResourceCurrent {
				return true
			}
		}
		return false
	}
	if len(b.Dimensions) != 1 || b.Dimensions[0].Value.Text == nil || *b.Dimensions[0].Value.Text != string(b.ResourceID) {
		return false
	}
	for _, fact := range asset.Snapshot.Facts {
		if reflect.DeepEqual(fact.Key.Dimensions, b.Dimensions) {
			return true
		}
	}
	return false
}

func sample(a semanticview.Asset, b Binding, m metric, metadata *semreg.PackMetadataRegistry) (float64, bool) {
	if a.UnavailableReason != "" || a.Snapshot == nil || a.Evaluation == nil || !projectionExact(a, projection.ItemFact, m.field) {
		return 0, false
	}
	s, e := a.Snapshot, a.Evaluation
	sourceOK, bindingOK := false, false
	for _, source := range s.Sources {
		if source.State == semreg.SourceCurrent {
			sourceOK = true
		}
	}
	for _, binding := range s.Bindings {
		if binding.State == semreg.BindingCurrent {
			bindingOK = true
		}
	}
	if !sourceOK || !bindingOK {
		return 0, false
	}
	pack := semreg.PackRef{ID: semreg.DefinitionID("helianthus.pack." + b.Domain), Version: "1.0.0"}
	field := semreg.DefinitionRef{Pack: pack, ID: m.field, Version: pack.Version}
	if canonical, ok := metadata.CanonicalUnit(field); m.unit != "" && (!ok || canonical.ID != m.unit) {
		return 0, false
	}

	serviceOK := false
	for _, service := range s.Services {
		if service.Qualification != semreg.QualificationQualified || service.Availability != semreg.AvailabilityAvailable {
			continue
		}
		for _, cap := range s.Capabilities {
			if cap.ServiceInstance == service.InstanceID && cap.Qualification == semreg.QualificationQualified && cap.Availability == semreg.AvailabilityAvailable && service.Definition.Pack == pack && metadata.FieldMatches(field, service.Definition, cap.Definition) && strings.HasPrefix(string(cap.Definition.ID), b.Domain+".capability.read.") && readCapabilityExact(a, cap.Definition.ID) {
				serviceOK = true
			}
		}
	}
	if !serviceOK {
		return 0, false
	}
	key := semreg.FactKey{PackID: pack.ID, PackVersion: pack.Version, FactID: m.field, Dimensions: b.Dimensions}
	for _, fact := range s.Facts {
		if !reflect.DeepEqual(fact.Key, key) {
			continue
		}
		if len(fact.Conflicts) != 0 || len(fact.Candidates) == 0 {
			return 0, false
		}
		c := fact.Candidates[0]
		if len(fact.Candidates) > 1 {
			// Candidates of several sources: the slot renders only the candidate
			// named by the view's one presentation selection for this key.
			selected, ok := presentedCandidate(a.Selections, key)
			if !ok {
				return 0, false
			}
			found := false
			for _, candidate := range fact.Candidates {
				if candidate.CandidateID == selected.SelectedCandidate && candidate.Revision == selected.CandidateRevision {
					c, found = candidate, true
				}
			}
			if !found {
				return 0, false
			}
		}
		if c.Value == nil || c.Quality.Qualification != semreg.QualificationQualified || c.Quality.Promotion != semreg.PromotionPromoted || c.Quality.Validity != semreg.ValidityGood {
			return 0, false
		}
		fresh := false
		for _, v := range e.Facts {
			if v.CandidateID == c.CandidateID && v.CandidateRevision == c.Revision && v.Freshness == semreg.FreshnessFresh && v.EffectiveAvailability == semreg.AvailabilityAvailable {
				fresh = true
			}
		}
		if !fresh {
			return 0, false
		}
		for _, reason := range c.Quality.Reasons {
			if reason == semanticview.PendingNormativeSourceReason {
				return 0, false
			}
		}
		validator := thermal.New()
		if b.Domain == "infrastructure" {
			validator = infrastructure.New()
		}
		if validator.ValidateFact(key, c.Value) != nil {
			return 0, false
		}
		if m.unit == "" {
			if c.Value.Symbol == nil || !c.Value.Symbol.Known {
				return 0, false
			}
			for i, symbol := range m.symbols {
				if c.Value.Symbol.Token == symbol {
					return float64(i), true
				}
			}
			return 0, false
		}
		q := c.Value.Quantity
		if q == nil || q.Unit != m.unit {
			return 0, false
		}
		number, err := strconv.ParseFloat(q.Number.Coefficient+"e"+strconv.FormatInt(int64(q.Number.Exponent10), 10), 64)
		number /= m.factor
		return number, err == nil && !math.IsNaN(number) && !math.IsInf(number, 0)
	}
	return 0, false
}
