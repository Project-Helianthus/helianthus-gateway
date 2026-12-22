package main

import (
	"encoding/json"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

// These are adapter-local native roles, not new semantic definitions or role tokens.
type thermalZoneSetpointRole string

const (
	thermalZoneSetpointHeatingManual    thermalZoneSetpointRole = "heating_manual"
	thermalZoneSetpointHeatingEffective thermalZoneSetpointRole = "heating_effective"
	thermalZoneSetpointCoolingManual    thermalZoneSetpointRole = "cooling_manual"
	thermalZoneSetpointCoolingEffective thermalZoneSetpointRole = "cooling_effective"
	thermalZoneSetpointVeto             thermalZoneSetpointRole = "veto"
	thermalZoneSetpointHoliday          thermalZoneSetpointRole = "holiday"
)

type thermalZoneSetpointSelector struct {
	PB, SB, Opcode, OperationType, Group, Instance byte
	Register                                       uint16
	Direction                                      string
}

// Association and service identity are independent of display labels and source paths.
type thermalZoneSetpointIdentity struct {
	Asset               semreg.AssetID
	Service             semreg.ServiceInstanceID
	Source              semreg.SourceID
	Epoch               semreg.SourceEpochID
	Generation          semreg.Uint64
	Binding             semreg.NativeBindingID
	BindingRevision     semreg.Uint64
	AssociationRevision semreg.Uint64
	Selector            thermalZoneSetpointSelector
}

type thermalZoneSetpointObservation struct {
	Identity      thermalZoneSetpointIdentity
	Role          thermalZoneSetpointRole
	Present       bool
	Value         semreg.Quantity
	Codec         string
	Validity      semreg.Validity
	Qualification semreg.Qualification
	Freshness     semreg.Freshness
	ReceivedAt    semreg.TimePoint
	Receipt       semreg.MonotonicPoint
	FreshForNS    semreg.Uint64
	NativePayload []byte
	Evidence      []semreg.EvidenceRef
	// The caller supplies independently qualified interval semantics. Dates alone
	// never establish activity; an unknown or elapsed interval is withheld.
	WindowKnown bool
	Active      bool
	Until       semreg.MonotonicPoint
}

// No mappings are supplied by default. Approved means the native owner has
// independently established this exact role/key, topology, unit, codec and bounds.
// Pack validation alone is not evidence of representability or qualification.
type thermalZoneSetpointMapping struct {
	Identity         thermalZoneSetpointIdentity
	Role             thermalZoneSetpointRole
	Approved         bool
	Qualification    semreg.Qualification
	Field            semreg.DefinitionRef
	Key              semreg.FactKey
	SemanticRevision semreg.Uint64
	Unit             semreg.DefinitionID
	Codec            string
	BoundsKnown      bool
	Minimum, Maximum semreg.Decimal
	Evidence         []semreg.EvidenceRef
}

type thermalZoneSetpointHistory struct {
	Observation thermalZoneSetpointObservation
	Mapping     *thermalZoneSetpointMapping
	Current     bool
	Reason      string
}

// History is a diagnostic window, not an append-only event log. Keep at most
// this many prior records, in addition to every record evaluated on this call.
const thermalZoneSetpointRetainedHistoryLimit = 64

type thermalZoneSetpointSelection struct {
	Observation thermalZoneSetpointObservation
	Key         semreg.FactKey
	// Value is the registry quantity in kelvin; the native degree Celsius value
	// stays in Observation.
	Value            semreg.Value
	Field            semreg.DefinitionRef
	SemanticRevision semreg.Uint64
	MappingEvidence  []semreg.EvidenceRef
}

// The caller resolves this reference against its reason registry and checks that
// its meaning applies to this withheld projection. Syntax alone is insufficient.
type thermalZoneSetpointReasonContext struct {
	Definition        semreg.DefinitionRef
	RegistryValidated bool
}

type thermalZoneSetpointInput struct {
	// Mappings describe only the caller's current bindings. Observations are a
	// partial update: omitted roles may retain a still-fresh prior selection;
	// Present=false explicitly records a missing read without refreshing it.
	Mappings         []thermalZoneSetpointMapping
	Observations     []thermalZoneSetpointObservation
	Previous         []thermalZoneSetpointHistory
	Evaluation       semreg.EvaluationContext
	SemanticRevision semreg.Uint64
	Requested        []projection.RequestedItem
	// Already projected items from other sources must survive this source's loss.
	OtherDispositions []projection.ProjectionDisposition
	WithheldReason    *thermalZoneSetpointReasonContext
}

type thermalZoneSetpointResult struct {
	Selected     []thermalZoneSetpointSelection
	History      []thermalZoneSetpointHistory
	Dispositions []projection.ProjectionDisposition
	Evaluation   semreg.EvaluationContext
}

// mapThermalZoneSetpoints is a detached read-only mapping, not publication or
// completed cutover. Native losses live in History, outside requested accounting.
// Copy failure returns an error; the caller still owns its unchanged prior state.
func mapThermalZoneSetpoints(input thermalZoneSetpointInput) (thermalZoneSetpointResult, error) {
	in, err := thermalZoneSetpointCopy(input)
	if err != nil {
		return thermalZoneSetpointResult{}, err
	}
	out := thermalZoneSetpointResult{Evaluation: in.Evaluation}
	// Prefer the immediately preceding selections over older diagnostic records.
	thermalZoneSetpointSortHistory(in.Previous)
	retained := map[string]bool{}
	for _, previous := range in.Previous {
		if previous.Current {
			replaced := false
			for _, observation := range in.Observations {
				if observation.Identity == previous.Observation.Identity && observation.Role == previous.Observation.Role {
					count := 0
					var mapping thermalZoneSetpointMapping
					for _, candidate := range in.Mappings {
						if candidate.Identity == observation.Identity && candidate.Role == observation.Role {
							count++
							mapping = candidate
						}
					}
					if count == 1 && thermalZoneSetpointAdmission(in, mapping, observation) == "" {
						replaced = true
					}
				}
			}
			if !replaced {
				in.Observations = append(in.Observations, previous.Observation)
			}
		}
		previous.Current = false
		if previous.Reason == "" {
			previous.Reason = "retained_non_current"
		}
		// Current records are re-evaluated above even when the diagnostic window
		// is full; truncation must never discard a still-fresh selection.
		record, err := json.Marshal(previous)
		if err != nil {
			return thermalZoneSetpointResult{}, err
		}
		if !retained[string(record)] && len(out.History) < thermalZoneSetpointRetainedHistoryLimit {
			out.History = append(out.History, previous)
			retained[string(record)] = true
		}
	}
	matched := make([]bool, len(in.Mappings))
	for _, observation := range in.Observations {
		reason := "unresolved_role"
		var context *thermalZoneSetpointMapping
		mappingIndex, count := -1, 0
		for i, mapping := range in.Mappings {
			if mapping.Identity == observation.Identity && mapping.Role == observation.Role {
				matched[i] = true
				mappingIndex, count = i, count+1
			}
		}
		if count == 1 {
			mapping := in.Mappings[mappingIndex]
			context = &mapping
			reason = thermalZoneSetpointAdmission(in, mapping, observation)
			if reason == "" {
				value, _ := thermalZoneSetpointValue(observation.Value)
				out.Selected = append(out.Selected, thermalZoneSetpointSelection{
					Observation: observation, Key: mapping.Key, Value: value, Field: mapping.Field,
					SemanticRevision: mapping.SemanticRevision, MappingEvidence: mapping.Evidence,
				})
			}
		} else if count > 1 {
			reason = "ambiguous_mapping"
		}
		out.History = append(out.History, thermalZoneSetpointHistory{Observation: observation, Mapping: context, Current: reason == "", Reason: reason})
	}
	for i, mapping := range in.Mappings {
		if !matched[i] {
			out.History = append(out.History, thermalZoneSetpointHistory{
				Observation: thermalZoneSetpointObservation{Identity: mapping.Identity, Role: mapping.Role}, Mapping: &mapping, Reason: "missing",
			})
		}
	}
	// Equal numbers do not resolve competing candidates or role/key collisions.
	counts := map[string]int{}
	for _, selection := range out.Selected {
		counts[thermalZoneSetpointKey(selection.Observation.Identity.Asset, selection.Key)]++
	}
	selected := out.Selected[:0]
	for _, selection := range out.Selected {
		if counts[thermalZoneSetpointKey(selection.Observation.Identity.Asset, selection.Key)] != 1 {
			for i := range out.History {
				if out.History[i].Current && out.History[i].Observation.Identity == selection.Observation.Identity && out.History[i].Observation.Role == selection.Observation.Role {
					out.History[i].Current, out.History[i].Reason = false, "conflicting_meaning"
				}
			}
			continue
		}
		selected = append(selected, selection)
	}
	out.Selected = selected
	// Only caller-requested IDs are accounted for. Never manufacture a definition
	// for a native role or emit per-source losses as extra shared dispositions.
	seen := map[projection.RequestedItem]bool{}
	for _, requested := range in.Requested {
		if seen[requested] {
			continue
		}
		seen[requested] = true
		d := projection.ProjectionDisposition{
			Kind: requested.Kind, ItemID: requested.ItemID, Outcome: projection.ProjectionWithheld,
			SourceKeys: []semreg.FactKey{}, Loss: []projection.LossDetail{},
		}

		transformed := false
		for _, other := range in.OtherDispositions {
			if other.Kind != requested.Kind || other.ItemID != requested.ItemID {
				continue
			}
			other, err = thermalZoneSetpointDisposition(other)
			if err != nil {
				return thermalZoneSetpointResult{}, err
			}
			if other.Outcome == projection.ProjectionExact || other.Outcome == projection.ProjectionTransformed {
				d.Outcome = projection.ProjectionExact
				transformed = transformed || other.Outcome == projection.ProjectionTransformed
			}
			d.SourceKeys = append(d.SourceKeys, other.SourceKeys...)
			d.Loss = append(d.Loss, other.Loss...)
		}
		if requested.Kind == projection.ItemFact && requested.ItemID == thermalZoneSetpointField {
			for _, selection := range out.Selected {
				if d.Outcome == projection.ProjectionWithheld {
					d.Reason = nil
					d.Outcome = projection.ProjectionExact
				}
				d.SourceKeys = append(d.SourceKeys, selection.Key)
			}
		}
		if d.Outcome == projection.ProjectionWithheld {
			context := in.WithheldReason
			if context == nil || !context.RegistryValidated || context.Definition.Validate() != nil {
				return thermalZoneSetpointResult{}, fmt.Errorf("zone setpoint withholding requires a registry-validated reason context")
			}
			reason := context.Definition.ID
			d.Reason = &reason
			if requested.Kind == projection.ItemFact && requested.ItemID == thermalZoneSetpointField {
				d.Loss = append(d.Loss, projection.LossDetail{Kind: projection.LossPolicy, SourceItems: []semreg.DefinitionID{}, Description: "No current independently qualified role-preserving zone setpoint is selected; native role losses remain separate.", Reversible: true})
			}
		} else if transformed || len(d.Loss) > 0 {
			d.Outcome = projection.ProjectionTransformed
		}
		d, err = thermalZoneSetpointDisposition(d)
		if err != nil {
			return thermalZoneSetpointResult{}, err
		}
		out.Dispositions = append(out.Dispositions, d)
	}
	thermalZoneSetpointSort(out.Selected)
	thermalZoneSetpointSort(out.History)
	thermalZoneSetpointSort(out.Dispositions)
	// Also detach the separate output collections from one another.
	return thermalZoneSetpointCopy(out)
}

func thermalZoneSetpointAdmission(in thermalZoneSetpointInput, m thermalZoneSetpointMapping, o thermalZoneSetpointObservation) string {
	if !thermalZoneSetpointIdentityValid(m.Identity) || !thermalZoneSetpointSelectorValid(o.Role, o.Identity.Selector) {
		return "native_identity"
	}
	if !o.Present {
		return "missing"
	}
	if !m.Approved || m.Qualification != semreg.QualificationQualified || o.Qualification != semreg.QualificationQualified || len(m.Evidence) == 0 || len(o.Evidence) == 0 {
		return "unqualified_role"
	}
	for _, evidence := range append(append([]semreg.EvidenceRef{}, m.Evidence...), o.Evidence...) {
		if evidence.Validate() != nil {
			return "invalid_evidence"
		}
	}
	if in.SemanticRevision == "" || m.SemanticRevision != in.SemanticRevision || m.SemanticRevision.Validate() != nil {
		return "semantic_revision"
	}
	if o.Validity != semreg.ValidityGood {
		return "invalid"
	}
	if o.Freshness != semreg.FreshnessFresh || !thermalZoneSetpointFresh(o, in.Evaluation) {
		return "not_fresh"
	}
	if o.Role == thermalZoneSetpointVeto || o.Role == thermalZoneSetpointHoliday {
		until, err := strconv.ParseUint(string(o.Until.Nanoseconds), 10, 64)
		now, nowErr := strconv.ParseUint(string(in.Evaluation.EvaluateMonotonic.Nanoseconds), 10, 64)
		if !o.WindowKnown || !o.Active || o.Until.ClockEpochID != in.Evaluation.EvaluateMonotonic.ClockEpochID || err != nil || nowErr != nil || now >= until {
			return "inactive_or_unknown_interval"
		}
	}
	if m.Unit != thermalNativeCelsius || o.Value.Unit != m.Unit || m.Codec != "f32_le" || o.Codec != m.Codec {
		return "unit_or_codec"
	}
	if !m.BoundsKnown || m.Minimum.Validate() != nil || m.Maximum.Validate() != nil || o.Value.Number.Validate() != nil {
		return "invalid_native_bounds_or_value"
	}
	minimum, maximum, number := thermalZoneSetpointNumber(m.Minimum), thermalZoneSetpointNumber(m.Maximum), thermalZoneSetpointNumber(o.Value.Number)
	if minimum.Cmp(maximum) > 0 || number.Cmp(minimum) < 0 || number.Cmp(maximum) > 0 {
		return "native_range"
	}
	pack := thermal.New()
	ref := semreg.DefinitionRef{Pack: pack.Pack(), ID: thermalZoneSetpointField, Version: pack.Pack().Version}
	value, ok := thermalZoneSetpointValue(o.Value)
	if !ok || m.Field != ref || m.Key.FactID != ref.ID || pack.ValidateFact(m.Key, &value) != nil {
		return "unrepresentable_key_or_pack_range"
	}
	if strings.TrimSpace(*m.Key.Dimensions[0].Value.Text) == "" {
		return "unrepresentable_key_or_pack_range"
	}
	for _, other := range in.Mappings {
		if other.Approved && other.Qualification == semreg.QualificationQualified && other.Identity.Asset == m.Identity.Asset &&
			(other.Role != m.Role || other.Identity.Service != m.Identity.Service) && thermalZoneSetpointKey(other.Identity.Asset, other.Key) == thermalZoneSetpointKey(m.Identity.Asset, m.Key) {
			return "role_key_collision"
		}
	}
	// Both declared native endpoints must also lie inside the pack range. A
	// partially overlapping range is not widened or silently intersected.
	for _, bound := range []semreg.Decimal{m.Minimum, m.Maximum} {
		v, ok := thermalZoneSetpointValue(semreg.Quantity{Number: bound, Unit: m.Unit})
		if !ok || pack.ValidateFact(m.Key, &v) != nil {
			return "incoherent_pack_bounds"
		}
	}
	return ""
}

// thermalZoneSetpointField is the zone setpoint field of the accepted thermal
// placement; its one dimension is the zone's resource dimension.
const thermalZoneSetpointField semreg.DefinitionID = "thermal.setpoint.temperature_setpoint"

// thermalZoneSetpointValue converts a native degree Celsius quantity to the
// registry's kelvin, exactly, at the source boundary.
func thermalZoneSetpointValue(native semreg.Quantity) (semreg.Value, bool) {
	if native.Unit != thermalNativeCelsius {
		return semreg.Value{}, false
	}
	kelvin, ok := thermalKelvinFromCelsius(native.Number)
	return semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: kelvin, Unit: thermalKelvin}}, ok
}

func thermalZoneSetpointIdentityValid(id thermalZoneSetpointIdentity) bool {
	return id.Asset.Validate() == nil && id.Service.Validate() == nil && id.Source.Validate() == nil && id.Epoch.Validate() == nil &&
		id.Binding.Validate() == nil && id.Generation.Validate() == nil && id.BindingRevision.Validate() == nil && id.AssociationRevision.Validate() == nil
}

func thermalZoneSetpointSelectorValid(role thermalZoneSetpointRole, s thermalZoneSetpointSelector) bool {
	registers := map[thermalZoneSetpointRole]uint16{
		thermalZoneSetpointHeatingManual: 0x0022, thermalZoneSetpointHeatingEffective: 0x0014,
		thermalZoneSetpointCoolingManual: 0x0023, thermalZoneSetpointCoolingEffective: 0x0015,
		thermalZoneSetpointVeto: 0x0008, thermalZoneSetpointHoliday: 0x0005,
	}
	r, ok := registers[role]
	return ok && s.PB == 0xb5 && s.SB == 0x24 && s.Opcode == 0x02 && s.OperationType == 0x00 && s.Group == 0x03 && s.Register == r && s.Direction == "target_to_initiator"
}

func thermalZoneSetpointFresh(o thermalZoneSetpointObservation, e semreg.EvaluationContext) bool {
	if o.ReceivedAt.Validate() != nil || o.Receipt.Validate() != nil || e.EvaluatedAt.Validate() != nil || e.EvaluateMonotonic.Validate() != nil || o.Receipt.ClockEpochID != e.EvaluateMonotonic.ClockEpochID {
		return false
	}
	received, a := strconv.ParseUint(string(o.Receipt.Nanoseconds), 10, 64)
	now, b := strconv.ParseUint(string(e.EvaluateMonotonic.Nanoseconds), 10, 64)
	maxAge, c := strconv.ParseUint(string(o.FreshForNS), 10, 64)
	return a == nil && b == nil && c == nil && maxAge > 0 && now >= received && now-received < maxAge
}

func thermalZoneSetpointNumber(d semreg.Decimal) *big.Rat {
	n, _ := new(big.Rat).SetString(d.Coefficient)
	power := int64(d.Exponent10)
	if power < 0 {
		power = -power
	}
	scale := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(power), nil))
	if d.Exponent10 < 0 {
		return n.Quo(n, scale)
	}
	return n.Mul(n, scale)
}

func thermalZoneSetpointKey(asset semreg.AssetID, key semreg.FactKey) string {
	b, _ := json.Marshal(struct {
		Asset semreg.AssetID
		Key   semreg.FactKey
	}{asset, key})
	return string(b)
}

func thermalZoneSetpointCopy[T any](v T) (T, error) {
	var out T
	b, err := json.Marshal(v)
	if err == nil {
		err = json.Unmarshal(b, &out)
	}
	return out, err
}

func thermalZoneSetpointSort[T any](values []T) {
	type keyed struct {
		value T
		key   string
	}
	entries := make([]keyed, len(values))
	for i, value := range values {
		key, _ := json.Marshal(value)
		entries[i] = keyed{value, string(key)}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].key < entries[j].key })
	for i, entry := range entries {
		values[i] = entry.value
	}
}

func thermalZoneSetpointSortHistory(values []thermalZoneSetpointHistory) {
	type keyed struct {
		value thermalZoneSetpointHistory
		key   string
	}
	entries := make([]keyed, len(values))
	for i, value := range values {
		key, _ := json.Marshal(value)
		entries[i] = keyed{value, string(key)}
	}
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].value.Current != entries[j].value.Current {
			return entries[i].value.Current
		}
		return entries[i].key < entries[j].key
	})
	for i, entry := range entries {
		values[i] = entry.value
	}
}

// Normalize each source independently before validation so aggregation cannot
// repair a malformed outcome with another source's evidence.
func thermalZoneSetpointDisposition(d projection.ProjectionDisposition) (projection.ProjectionDisposition, error) {
	// Loss identity excludes Reversible. Conflicting declarations of the
	// same loss conservatively retain the irreversible interpretation.
	losses := map[string]projection.LossDetail{}
	for _, loss := range d.Loss {
		sourceItems := map[semreg.DefinitionID]bool{}
		for _, item := range loss.SourceItems {
			sourceItems[item] = true
		}
		loss.SourceItems = make([]semreg.DefinitionID, 0, len(sourceItems))
		for item := range sourceItems {
			loss.SourceItems = append(loss.SourceItems, item)
		}
		sort.Slice(loss.SourceItems, func(i, j int) bool { return loss.SourceItems[i] < loss.SourceItems[j] })
		sources, _ := json.Marshal(loss.SourceItems)
		key := string(loss.Kind) + "\x00" + string(sources) + "\x00" + loss.Description
		if prior, ok := losses[key]; ok {
			loss.Reversible = prior.Reversible && loss.Reversible
		}
		losses[key] = loss
	}
	lossKeys := make([]string, 0, len(losses))
	for key := range losses {
		lossKeys = append(lossKeys, key)
	}
	sort.Strings(lossKeys)
	d.Loss = make([]projection.LossDetail, 0, len(losses))
	for _, key := range lossKeys {
		d.Loss = append(d.Loss, losses[key])
	}
	keys := map[string]semreg.FactKey{}
	for _, key := range d.SourceKeys {
		canonical, err := semreg.CanonicalJSON(key)
		if err != nil {
			return projection.ProjectionDisposition{}, err
		}
		keys[string(canonical)] = key
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	d.SourceKeys = make([]semreg.FactKey, 0, len(keys))
	for _, key := range ordered {
		d.SourceKeys = append(d.SourceKeys, keys[key])
	}
	if err := d.Validate(); err != nil {
		return projection.ProjectionDisposition{}, err
	}
	return d, nil
}

// The registry's thermal units are SI. A mapper converts a native quantity
// once, at its source boundary; the native value and its unit stay in the
// native evidence. Native units carry the native prefix: they are evidence
// vocabulary, never registry units.
const (
	thermalKelvin        semreg.DefinitionID = "unit.kelvin"
	thermalRatio         semreg.DefinitionID = "unit.ratio"
	thermalNativeCelsius semreg.DefinitionID = "native.celsius"
)

// thermalPlacement returns the pinned thermal pack's metadata of a field: its
// definition, its one resource dimension and its canonical unit.
func thermalPlacement(field semreg.DefinitionID) (semreg.FieldMetadata, bool) {
	for _, metadata := range thermal.Metadata().Fields {
		if metadata.Ref.ID == field {
			return metadata, true
		}
	}
	return semreg.FieldMetadata{}, false
}

// thermalDecimal normalizes coefficient*10^exponent to the registry's
// canonical decimal; the caller validates the exponent range.
func thermalDecimal(coefficient *big.Int, exponent int32) semreg.Decimal {
	c := new(big.Int).Set(coefficient)
	if c.Sign() == 0 {
		return semreg.Decimal{Coefficient: "0"}
	}
	ten, remainder := big.NewInt(10), new(big.Int)
	for {
		quotient, mod := new(big.Int).QuoRem(c, ten, remainder)
		if mod.Sign() != 0 {
			break
		}
		c, exponent = quotient, exponent+1
	}
	return semreg.Decimal{Coefficient: c.String(), Exponent10: exponent}
}

// thermalShift returns d + offset*10^offsetExponent, exactly.
func thermalShift(d semreg.Decimal, offset int64, offsetExponent int32) (semreg.Decimal, bool) {
	coefficient, ok := new(big.Int).SetString(d.Coefficient, 10)
	if !ok || d.Validate() != nil {
		return semreg.Decimal{}, false
	}
	exponent := d.Exponent10
	if offsetExponent < exponent {
		exponent = offsetExponent
	}
	scale := func(value *big.Int, from int32) *big.Int {
		return new(big.Int).Mul(value, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(from-exponent)), nil))
	}
	result := thermalDecimal(new(big.Int).Add(scale(coefficient, d.Exponent10), scale(big.NewInt(offset), offsetExponent)), exponent)
	return result, result.Validate() == nil
}

// thermalKelvinFromCelsius converts degree Celsius + 273.15, exactly.
func thermalKelvinFromCelsius(celsius semreg.Decimal) (semreg.Decimal, bool) {
	return thermalShift(celsius, 27315, -2)
}

// thermalRatioFromPercent converts percent / 100 to a 0 to 1 ratio, exactly.
func thermalRatioFromPercent(percent semreg.Decimal) (semreg.Decimal, bool) {
	if percent.Validate() != nil {
		return semreg.Decimal{}, false
	}
	if percent.Coefficient == "0" {
		return percent, true
	}
	ratio := semreg.Decimal{Coefficient: percent.Coefficient, Exponent10: percent.Exponent10 - 2}
	return ratio, ratio.Validate() == nil
}
