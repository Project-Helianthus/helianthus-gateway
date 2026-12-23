package graphql

import (
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// NewPromotedSemanticProvider composes a narrow, protocol-neutral overlay
// over the established semantic provider. Existing non-null values always win.
func NewPromotedSemanticProvider(base SemanticProvider, overlay func() PromotedSemanticOverlay) SemanticProvider {
	if base == nil || overlay == nil {
		return base
	}
	return promotedSemanticProvider{base: base, overlay: overlay}
}

type promotedSemanticProvider struct {
	base    SemanticProvider
	overlay func() PromotedSemanticOverlay
}

// PromotedSemanticFromGraph reads the heating overlay from the published
// snapshots of one driver instance. texts holds the native texts the instance
// publishes beside its facts, by resource slot and then by name.
//
// Hot-water, outdoor and gateway values are read only when exactly one resource
// supplies them. A zone is identified by the number in its zone_name text. The
// instance publishes that text only for a zone the user labelled, so any other
// zone takes its number from its place in the entity address order, where that
// order and the known zones prove it. A zone whose number stays open, or one of
// two zones with the same number, is left out, because its values could
// otherwise reach another zone.
func PromotedSemanticFromGraph(snapshots []semreg.Snapshot, texts map[string]map[string]string, known []Zone) PromotedSemanticOverlay {
	graph := promotedGraph{
		slots: map[semreg.DefinitionID][]promotedResource{},
		facts: map[semreg.ResourceID]map[semreg.DefinitionID]*semreg.Value{},
		texts: texts,
	}
	for _, snapshot := range snapshots {
		graph.add(snapshot)
	}
	var overlay PromotedSemanticOverlay
	systems := graph.slots["resource.thermal_system"]
	overlay.System.OutdoorTemperature = promotedCelsius(graph.only(systems, "thermal.measurement.outdoor_air_temperature"))
	overlay.System.GatewayBrand = graph.onlyText(systems, "gateway_brand")
	overlay.System.GatewayVendor = graph.onlyText(systems, "gateway_vendor")
	if tanks := graph.slots["resource.domestic_hot_water"]; len(tanks) == 1 {
		overlay.DHW.CurrentTempC = promotedCelsius(graph.fact(tanks[0], "thermal.measurement.dhw_temperature"))
		overlay.DHW.TargetTempC = promotedCelsius(graph.fact(tanks[0], "thermal.setpoint.dhw_temperature_setpoint"))
		overlay.DHW.OperatingMode = promotedToken(graph.fact(tanks[0], "thermal.mode.dhw"))
		overlay.DHW.OperationModeChangeable = graph.flag(tanks[0], "mode_changeable")
		overlay.DHW.OverrunActive = promotedOverrun(graph.only(systems, "thermal.overrun.one_time_dhw"))
	}
	zones := graph.slots["resource.zone"]
	numbers := graph.zoneNumbers(zones, highestZoneNumber(known))
	uses := map[uint64]int{}
	for _, number := range numbers {
		uses[number]++
	}
	for _, zone := range zones {
		number := numbers[zone.id]
		if number == 0 || uses[number] != 1 {
			continue
		}
		item := PromotedZoneOverlay{
			CurrentTempC:            promotedCelsius(graph.fact(zone, "thermal.measurement.air_temperature")),
			TargetTempC:             promotedCelsius(graph.fact(zone, "thermal.setpoint.temperature_setpoint")),
			OperatingMode:           promotedToken(graph.fact(zone, "thermal.mode.zone")),
			OperationModeChangeable: graph.flag(zone, "mode_changeable"),
		}
		if graph.zoneName(zone) != "" {
			label := "Zone " + strconv.FormatUint(number, 10)
			item.SourceLabel = &label
		}
		if item == (PromotedZoneOverlay{}) {
			continue
		}
		if overlay.Zones == nil {
			overlay.Zones = map[string]PromotedZoneOverlay{}
		}
		overlay.Zones["zone-"+strconv.FormatUint(number, 10)] = item
	}
	return overlay
}

type promotedResource struct {
	id   semreg.ResourceID
	slot string
}

type promotedGraph struct {
	slots map[semreg.DefinitionID][]promotedResource
	facts map[semreg.ResourceID]map[semreg.DefinitionID]*semreg.Value
	texts map[string]map[string]string
}

func (graph promotedGraph) add(snapshot semreg.Snapshot) {
	for _, resource := range snapshot.Resources {
		if resource.State == semreg.ResourceCurrent && resource.Anchor.Slot != nil {
			graph.slots[resource.Kind] = append(graph.slots[resource.Kind], promotedResource{id: resource.ResourceID, slot: *resource.Anchor.Slot})
		}
	}
	for _, envelope := range snapshot.Facts {
		if len(envelope.Key.Dimensions) != 1 || envelope.Key.Dimensions[0].Value.Text == nil {
			continue
		}
		var current []*semreg.Value
		for _, candidate := range envelope.Candidates {
			quality := candidate.Quality
			if candidate.Value != nil && quality.Validity == semreg.ValidityGood &&
				quality.Availability == semreg.AvailabilityAvailable && quality.Freshness == semreg.FreshnessFresh {
				current = append(current, candidate.Value)
			}
		}
		if len(current) != 1 {
			continue
		}
		subject := semreg.ResourceID(*envelope.Key.Dimensions[0].Value.Text)
		if graph.facts[subject] == nil {
			graph.facts[subject] = map[semreg.DefinitionID]*semreg.Value{}
		}
		graph.facts[subject][envelope.Key.FactID] = current[0]
	}
}

func (graph promotedGraph) fact(resource promotedResource, id semreg.DefinitionID) *semreg.Value {
	return graph.facts[resource.id][id]
}

// only returns the value of a fact that exactly one of the resources has.
func (graph promotedGraph) only(resources []promotedResource, id semreg.DefinitionID) *semreg.Value {
	var found *semreg.Value
	for _, resource := range resources {
		value := graph.fact(resource, id)
		if value == nil {
			continue
		}
		if found != nil {
			return nil
		}
		found = value
	}
	return found
}

func (graph promotedGraph) onlyText(resources []promotedResource, name string) *string {
	var found *string
	for _, resource := range resources {
		text := graph.texts[resource.slot][name]
		if text == "" {
			continue
		}
		if found != nil {
			return nil
		}
		found = &text
	}
	return found
}

func (graph promotedGraph) flag(resource promotedResource, name string) *bool {
	switch graph.texts[resource.slot][name] {
	case "true":
		value := true
		return &value
	case "false":
		value := false
		return &value
	}
	return nil
}

func (graph promotedGraph) zoneName(zone promotedResource) string {
	return graph.texts[zone.slot]["zone_name"]
}

// zoneNumbers returns the number of every zone that has a proven one. The
// zones of a device are numbered in the order of their entity addresses, and a
// zone without any value is not published. So the zones between two named ones
// have a number only if they fill the gap exactly, and those after the last
// named one only if they reach the highest known zone.
func (graph promotedGraph) zoneNumbers(zones []promotedResource, highest uint64) map[semreg.ResourceID]uint64 {
	type placedZone struct {
		id      semreg.ResourceID
		address []uint64
		name    string
	}
	numbers := map[semreg.ResourceID]uint64{}
	devices := map[string][]placedZone{}
	for _, zone := range zones {
		name := graph.zoneName(zone)
		if number, ok := positiveNumber(name, "Zone "); ok {
			numbers[zone.id] = number
		}
		if device, address, ok := entityAddress(zone.slot); ok {
			devices[device] = append(devices[device], placedZone{zone.id, address, name})
		}
	}
	for _, placed := range devices {
		slices.SortFunc(placed, func(left, right placedZone) int { return slices.Compare(left.address, right.address) })
		last, open := uint64(0), []placedZone(nil)
		settle := func() {
			for index, zone := range open {
				// A name that is no zone number keeps its place but gives none.
				if zone.name == "" {
					numbers[zone.id] = last + uint64(index) + 1
				}
			}
		}
		for _, zone := range placed {
			number := numbers[zone.id]
			if number == 0 {
				open = append(open, zone)
				continue
			}
			if last+uint64(len(open))+1 == number {
				settle()
			}
			last, open = number, nil
		}
		if last+uint64(len(open)) >= highest {
			settle()
		}
	}
	return numbers
}

// entityAddress splits the slot "<device>/entity/<n>.<n>" of an entity.
func entityAddress(slot string) (string, []uint64, bool) {
	const separator = "/entity/"
	at := strings.LastIndex(slot, separator)
	if at < 0 {
		return "", nil, false
	}
	var address []uint64
	for _, part := range strings.Split(slot[at+len(separator):], ".") {
		value, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return "", nil, false
		}
		address = append(address, value)
	}
	return slot[:at], address, true
}

func highestZoneNumber(zones []Zone) uint64 {
	var highest uint64
	for _, zone := range zones {
		if number, ok := positiveNumber(zone.ID, "zone-"); ok {
			highest = max(highest, number)
		}
	}
	return highest
}

// positiveNumber reads the canonical positive number after the prefix.
func positiveNumber(text, prefix string) (uint64, bool) {
	number, ok := strings.CutPrefix(text, prefix)
	if !ok {
		return 0, false
	}
	value, err := strconv.ParseUint(number, 10, 32)
	if err != nil || value == 0 || strconv.FormatUint(value, 10) != number {
		return 0, false
	}
	return value, true
}

// promotedCelsius converts a kelvin quantity exactly before it rounds to the
// GraphQL float.
func promotedCelsius(value *semreg.Value) *float64 {
	if value == nil || value.Quantity == nil || value.Quantity.Unit != "unit.kelvin" {
		return nil
	}
	number := value.Quantity.Number
	kelvin, ok := new(big.Rat).SetString(number.Coefficient + "e" + strconv.Itoa(int(number.Exponent10)))
	if !ok {
		return nil
	}
	celsius, _ := kelvin.Sub(kelvin, big.NewRat(27315, 100)).Float64()
	return &celsius
}

func promotedToken(value *semreg.Value) *string {
	if value == nil || value.Symbol == nil || !value.Symbol.Known {
		return nil
	}
	token := value.Symbol.Token
	return &token
}

func promotedOverrun(value *semreg.Value) *bool {
	token := promotedToken(value)
	if token == nil {
		return nil
	}
	var active bool
	switch *token {
	case "active", "running":
		active = true
	case "inactive", "finished":
	default:
		return nil
	}
	return &active
}

func (p promotedSemanticProvider) Zones() []Zone {
	zones := p.base.Zones()
	overlay := p.overlay()
	for i := range zones {
		item, ok := overlay.Zones[zones[i].ID]
		if !ok {
			continue
		}
		if zones[i].State.CurrentTempC == nil {
			zones[i].State.CurrentTempC = copyFloat(item.CurrentTempC)
		}
		if zones[i].Config.TargetTempC == nil {
			zones[i].Config.TargetTempC = copyFloat(item.TargetTempC)
		}
		if zones[i].Config.OperatingMode == "" && item.OperatingMode != nil {
			zones[i].Config.OperatingMode = *item.OperatingMode
		}
		if zones[i].Config.OperationModeChangeable == nil {
			zones[i].Config.OperationModeChangeable = copyBool(item.OperationModeChangeable)
		}
		if zones[i].Config.SourceLabel == nil {
			zones[i].Config.SourceLabel = copyString(item.SourceLabel)
		}
	}
	return zones
}

func (p promotedSemanticProvider) DHW() *DhwStatus {
	status := p.base.DHW()
	if status == nil {
		status = &DhwStatus{}
	}
	o := p.overlay().DHW
	if status.State.CurrentTempC == nil {
		status.State.CurrentTempC = copyFloat(o.CurrentTempC)
	}
	if status.Config.TargetTempC == nil {
		status.Config.TargetTempC = copyFloat(o.TargetTempC)
	}
	if status.Config.OperatingMode == "" && o.OperatingMode != nil {
		status.Config.OperatingMode = *o.OperatingMode
	}
	if status.Config.OperationModeChangeable == nil {
		status.Config.OperationModeChangeable = copyBool(o.OperationModeChangeable)
	}
	if status.State.OverrunActive == nil {
		status.State.OverrunActive = copyBool(o.OverrunActive)
	}
	if status.State.CurrentTempC == nil && status.Config.TargetTempC == nil && status.Config.OperatingMode == "" && status.Config.OperationModeChangeable == nil && status.State.OverrunActive == nil {
		return p.base.DHW()
	}
	return status
}

func (p promotedSemanticProvider) System() *SystemStatus {
	status := p.base.System()
	if status == nil {
		status = &SystemStatus{}
	}
	o := p.overlay().System
	if status.State.OutdoorTemperature == nil {
		status.State.OutdoorTemperature = copyFloat(o.OutdoorTemperature)
	}
	if status.GatewayBrand == nil {
		status.GatewayBrand = copyString(o.GatewayBrand)
	}
	if status.GatewayVendor == nil {
		status.GatewayVendor = copyString(o.GatewayVendor)
	}
	if status.State.OutdoorTemperature == nil && status.GatewayBrand == nil && status.GatewayVendor == nil {
		return p.base.System()
	}
	return status
}

func (p promotedSemanticProvider) Circuits() []CircuitStatus        { return p.base.Circuits() }
func (p promotedSemanticProvider) RadioDevices() []RadioDevice      { return p.base.RadioDevices() }
func (p promotedSemanticProvider) FM5SemanticMode() Fm5SemanticMode { return p.base.FM5SemanticMode() }
func (p promotedSemanticProvider) FM5Interpretation() Fm5Interpretation {
	if provider, ok := p.base.(FM5InterpretationProvider); ok {
		return provider.FM5Interpretation()
	}
	return Fm5Interpretation{}
}
func (p promotedSemanticProvider) Solar() *SolarStatus         { return p.base.Solar() }
func (p promotedSemanticProvider) Cylinders() []CylinderStatus { return p.base.Cylinders() }
func (p promotedSemanticProvider) EnergyTotals() *EnergyTotals { return p.base.EnergyTotals() }

func (p promotedSemanticProvider) energyTotalsAt(reference time.Time) *EnergyTotals {
	if base, ok := p.base.(interface{ energyTotalsAt(time.Time) *EnergyTotals }); ok {
		return base.energyTotalsAt(reference)
	}
	return p.base.EnergyTotals()
}

func (p promotedSemanticProvider) EnergyReferenceTime() time.Time {
	if base, ok := p.base.(interface{ EnergyReferenceTime() time.Time }); ok {
		return base.EnergyReferenceTime()
	}
	return time.Time{}
}
func (p promotedSemanticProvider) BoilerStatus() *BoilerStatus { return p.base.BoilerStatus() }
func (p promotedSemanticProvider) Schedules() *ScheduleStatus  { return p.base.Schedules() }
func (p promotedSemanticProvider) AdapterHardwareInfo() *AdapterHardwareInfo {
	return p.base.AdapterHardwareInfo()
}
func (p promotedSemanticProvider) VaillantRegulatorCapability() VaillantRegulatorCapability {
	if provider, ok := p.base.(VaillantRegulatorCapabilityProvider); ok {
		return provider.VaillantRegulatorCapability()
	}
	return VaillantRegulatorCapabilityUnknown
}

// BaseSemanticProvider returns the owner-local provider beneath this public
// projection. Owner-only consumers such as stable eBUS MCP tools must unwrap
// the projection instead of observing cross-protocol fill values.
func (p promotedSemanticProvider) BaseSemanticProvider() SemanticProvider { return p.base }

func copyFloat(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}
func copyBool(value *bool) *bool {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}
func copyString(value *string) *string {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}
