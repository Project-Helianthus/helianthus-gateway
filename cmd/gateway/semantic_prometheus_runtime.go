package main

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

var errHostSemanticUnavailable = errors.New("host semantic publication unavailable")

// The domains with a typed current read. Each one is the asset set of one pack
// in the host cut.
var (
	hostPVPack      = registryPack("helianthus.pack.pv")
	hostStoragePack = registryPack("helianthus.pack.storage")
	hostEVSEPack    = registryPack("helianthus.pack.evse")
)

// registryPacks is every value group of the shared registry, ordered by pack.
func registryPacks() []contributionv1.PackRef {
	sources := semanticview.PackSources()
	refs := make([]contributionv1.PackRef, 0, len(sources))
	for _, source := range sources {
		pack := source.Metadata.Pack
		refs = append(refs, contributionv1.PackRef{ID: string(pack.ID), Version: string(pack.Version)})
	}
	return refs
}

// registryPack is the value group of the shared registry with this name.
func registryPack(name string) contributionv1.PackRef {
	for _, pack := range registryPacks() {
		if pack.ID == name {
			return pack
		}
	}
	panic("the shared registry has no value group " + name)
}

// hostSemanticCurrent is one published asset of the host cut, evaluated at the
// instant of the read. The photovoltaic projection keeps the items of the
// gateway target. Every other projection lists the published facts of the pack
// as exact, because the driver states the semantic facts itself; the facts of
// the battery family keep the outcomes and losses of hostBatteryItems.
type hostSemanticCurrent struct {
	Snapshot   semreg.Snapshot             `json:"snapshot"`
	Evaluation semreg.EvaluationView       `json:"evaluation"`
	Selections []semreg.Selection          `json:"selections"`
	Projection projection.ProjectionReport `json:"projection"`
}

// hostAssetFailure is one asset of a cut that cannot be served at the instant
// of the read. The other assets of the cut are not affected.
type hostAssetFailure struct {
	asset semreg.AssetID
	err   error
}

func (f *hostAssetFailure) Error() string { return "asset " + string(f.asset) + ": " + f.err.Error() }
func (f *hostAssetFailure) Unwrap() error { return f.err }

func hostPackDomain(pack contributionv1.PackRef) string {
	return pack.ID[strings.LastIndexByte(pack.ID, '.')+1:]
}

// hostSemanticCurrents reads the assets that publish a fact or a service of
// the pack, in cut order; named assets limit the read to those. It reads one
// cut and starts no native work.
//
// The cut is taken first and now is called once after it, so a publication that
// arrives while the read starts is never later than the instant. A caller that
// names an instant passes a function that returns it. An asset that cannot be
// evaluated is left out and joined to the error as a hostAssetFailure; the
// other assets are returned beside that error.
func hostSemanticCurrents(ctx context.Context, graphTree *tree.Tree, pack contributionv1.PackRef, now func() time.Time, assets ...semreg.AssetID) ([]hostSemanticCurrent, error) {
	if graphTree == nil {
		return nil, errHostSemanticUnavailable
	}
	input := graphTree.SemanticInput(driver.Filter{})
	snapshots, _, cut, err := captureHostRead(ctx, input, assets...)
	if err != nil {
		return nil, err
	}
	at := now()
	var out []hostSemanticCurrent
	var failures []error
	for _, snapshot := range snapshots {
		if !hostPublishes(snapshot, pack) {
			continue
		}
		lens := hostTargetLens(ctx, input, cut, snapshot, semreg.DefinitionID(pack.ID), hostPackDispositions(snapshot, pack))
		current, err := hostSemanticCurrentWithLens(snapshot, pack, at, lens)
		if err != nil {
			failures = append(failures, &hostAssetFailure{asset: snapshot.AssetID, err: err})
			continue
		}
		out = append(out, current)
	}
	return out, errors.Join(failures...)
}

// hostPublishes reports that the snapshot states a fact or a service of the
// pack.
func hostPublishes(snapshot semreg.Snapshot, pack contributionv1.PackRef) bool {
	return slices.ContainsFunc(snapshot.Facts, func(envelope semreg.FactEnvelope) bool {
		return string(envelope.Key.PackID) == pack.ID
	}) || slices.ContainsFunc(snapshot.Services, func(service semreg.ServiceInstance) bool {
		return string(service.Definition.Pack.ID) == pack.ID && service.Availability != semreg.AvailabilityWithdrawn
	})
}

func hostSemanticCurrentAt(snapshot semreg.Snapshot, pack contributionv1.PackRef, at time.Time) (hostSemanticCurrent, error) {
	return hostSemanticCurrentWithLens(snapshot, pack, at, nil)
}

func hostSemanticCurrentWithLens(snapshot semreg.Snapshot, pack contributionv1.PackRef, at time.Time, lens *graph.LensResult) (hostSemanticCurrent, error) {
	evaluationContext, err := hostEvaluationContext(snapshot, at)
	if err != nil {
		return hostSemanticCurrent{}, err
	}
	evaluation, err := semreg.EvaluateSnapshot(snapshot, evaluationContext)
	if err != nil {
		return hostSemanticCurrent{}, err
	}
	report, err := hostFactProjection(snapshot, pack, lens)
	if err != nil {
		return hostSemanticCurrent{}, err
	}
	return hostSemanticCurrent{Snapshot: snapshot, Evaluation: evaluation, Selections: []semreg.Selection{}, Projection: report}, nil
}

// hostEvaluationContext advances an aging coordinate by the wall time elapsed
// since it was read. A read before that instant fails. The coordinate is the
// publication's own, unless a receipt can be aged only in its driver's epoch.
func hostEvaluationContext(snapshot semreg.Snapshot, at time.Time) (semreg.EvaluationContext, error) {
	coordinate, wall := snapshot.EvaluateMonotonic, snapshot.EvaluatedAt
	if receipt, ok := hostReceiptCoordinate(snapshot); ok {
		coordinate, wall = receipt.ReceiptMonotonic, receipt.ReceivedAt
	}
	base, baseOK := new(big.Int).SetString(string(coordinate.Nanoseconds), 10)
	then, thenOK := new(big.Int).SetString(string(wall.UnixNanoseconds), 10)
	if !baseOK || !thenOK {
		return semreg.EvaluationContext{}, &semreg.Error{ID: semreg.InvalidTime}
	}
	elapsed := new(big.Int).Sub(big.NewInt(at.UnixNano()), then)
	ticks := new(big.Int).Add(base, elapsed)
	if elapsed.Sign() < 0 || !ticks.IsUint64() {
		return semreg.EvaluationContext{}, &semreg.Error{ID: semreg.InvalidTime}
	}
	return semreg.EvaluationContext{
		EvaluatedAt:       semreg.TimePoint{UnixNanoseconds: semreg.Int64(strconv.FormatInt(at.UnixNano(), 10)), ClockID: "clock.utc", UncertaintyNS: "0"},
		EvaluateMonotonic: semreg.MonotonicPoint{ClockEpochID: coordinate.ClockEpochID, Nanoseconds: semreg.Uint64(ticks.String())},
	}, nil
}

// hostReceiptCoordinate returns the times to age the facts from when the
// driver stamped them on its own clock epoch and names the process wall clock
// "wall.utc". SemReg compares neither with the host's coordinate, so such a
// fact has a known age only in its own epoch. A context holds one epoch: the
// newest receipt names it, and the latest point in it is the base, so that no
// receipt of the epoch follows the evaluation. Receipts on "clock.utc" are
// aged by wall time in any epoch.
func hostReceiptCoordinate(snapshot semreg.Snapshot) (semreg.Times, bool) {
	var receipts []semreg.Times
	for _, envelope := range snapshot.Facts {
		for _, candidate := range envelope.Candidates {
			if times := candidate.Times; times.ReceivedAt.ClockID == "wall.utc" && times.ReceiptMonotonic.ClockEpochID != snapshot.EvaluateMonotonic.ClockEpochID {
				receipts = append(receipts, times)
			}
		}
	}
	if len(receipts) == 0 {
		return semreg.Times{}, false
	}
	newest := slices.MaxFunc(receipts, func(a, b semreg.Times) int {
		return compareNanoseconds(string(a.ReceivedAt.UnixNanoseconds), string(b.ReceivedAt.UnixNanoseconds))
	})
	receipts = slices.DeleteFunc(receipts, func(times semreg.Times) bool {
		return times.ReceiptMonotonic.ClockEpochID != newest.ReceiptMonotonic.ClockEpochID
	})
	return slices.MaxFunc(receipts, func(a, b semreg.Times) int {
		return compareNanoseconds(string(a.ReceiptMonotonic.Nanoseconds), string(b.ReceiptMonotonic.Nanoseconds))
	}), true
}

// compareNanoseconds orders two decimal counts of a validated snapshot.
func compareNanoseconds(a, b string) int {
	left, _ := new(big.Int).SetString(a, 10)
	right, _ := new(big.Int).SetString(b, 10)
	if left == nil || right == nil {
		return strings.Compare(a, b)
	}
	return left.Cmp(right)
}

// hostPVItem is one item of the gateway's photovoltaic target. An item without
// a fact has no semantic equivalent and stays withheld.
type hostPVItem struct {
	native   semreg.DefinitionID
	fact     semreg.DefinitionID
	phase    string
	loss     projection.LossKind
	lossText string
	reason   semreg.DefinitionID
}

// hostPVItems is in the order of the item identifiers.
var hostPVItems = []hostPVItem{
	{native: "inverter.ac.current.phase_a", fact: "pv.ac.current", phase: "L1"},
	{native: "inverter.ac.current.phase_b", fact: "pv.ac.current", phase: "L2"},
	{native: "inverter.ac.current.phase_c", fact: "pv.ac.current", phase: "L3"},
	{native: "inverter.ac.current.total", loss: projection.LossProvenance, lossText: "provenance: aggregate current has no accepted semantic equivalence", reason: "mapping.semantic_equivalence_unavailable"},
	{native: "inverter.ac.energy_lifetime", fact: "pv.energy.generated", loss: projection.LossPolicy, lossText: "counter_continuity_unavailable; native baseline/reset/rollover/delta evidence remains native", reason: "counter_continuity_unavailable"},
	{native: "inverter.ac.frequency", fact: "pv.ac.frequency"},
	{native: "inverter.ac.power.active", fact: "pv.ac.aggregate_active_power"},
	{native: "inverter.ac.voltage.phase_a", fact: "pv.ac.voltage", phase: "L1"},
	{native: "inverter.ac.voltage.phase_b", fact: "pv.ac.voltage", phase: "L2"},
	{native: "inverter.ac.voltage.phase_c", fact: "pv.ac.voltage", phase: "L3"},
	{native: "inverter.events.1", loss: projection.LossProvenance, lossText: "provenance: event word has no accepted semantic mapping", reason: "mapping.semantic_equivalence_unavailable"},
	{native: "inverter.events.2", loss: projection.LossProvenance, lossText: "provenance: event word has no accepted semantic mapping", reason: "mapping.semantic_equivalence_unavailable"},
	{native: "inverter.operating_state", fact: "pv.status.operating", loss: projection.LossSymbol, lossText: "symbol: native operating state mapped to generating"},
	{native: "inverter.temperature.cabinet", fact: "pv.temperature.inverter", loss: projection.LossProvenance, lossText: "provenance: cabinet sensor specificity reduced to inverter"},
}

// disposition accounts for the item in one snapshot. The target names the
// generating state alone; another state is withheld here and stays in the
// snapshot.
func (item hostPVItem) disposition(snapshot semreg.Snapshot, phases map[string]string) projection.ProjectionDisposition {
	out := projection.ProjectionDisposition{Kind: projection.ItemFact, ItemID: "projection.gateway.pv." + item.native, Outcome: projection.ProjectionExact, SourceKeys: []semreg.FactKey{}, Loss: []projection.LossDetail{}}
	withhold := func(reason semreg.DefinitionID, kind projection.LossKind, text string) {
		out.Outcome, out.Reason = projection.ProjectionWithheld, &reason
		out.Loss = []projection.LossDetail{{Kind: kind, SourceItems: []semreg.DefinitionID{item.native}, Description: text}}
	}
	if item.fact == "" {
		withhold(item.reason, item.loss, item.lossText)
		return out
	}
	otherState := false
	for _, envelope := range snapshot.Facts {
		if envelope.Key.FactID != item.fact || item.phase != "" && !slices.ContainsFunc(envelope.Key.Dimensions, func(dimension semreg.Dimension) bool {
			return dimension.Value.Text != nil && phases[*dimension.Value.Text] == item.phase
		}) {
			continue
		}
		if item.loss == projection.LossSymbol && !slices.ContainsFunc(envelope.Candidates, func(candidate semreg.FactCandidate) bool {
			return candidate.Value != nil && candidate.Value.Symbol != nil && candidate.Value.Symbol.Token == "generating"
		}) {
			otherState = true
			continue
		}
		out.SourceKeys = append(out.SourceKeys, envelope.Key)
	}
	switch {
	case len(out.SourceKeys) == 0 && otherState:
		withhold("mapping.symbol_unavailable", projection.LossSymbol, "policy: native field failed accepted PV validation")
	case len(out.SourceKeys) == 0:
		withhold("mapping.native_fact_missing", projection.LossProvenance, "provenance: native field absent")
	case item.loss != "":
		out.Outcome = projection.ProjectionTransformed
		out.Loss = []projection.LossDetail{{Kind: item.loss, SourceItems: []semreg.DefinitionID{item.native}, Description: item.lossText}}
		if item.reason != "" {
			out.Reason = &item.reason
		}
	}
	return out
}

// hostPhases names the phase of each phase resource.
func hostPhases(snapshot semreg.Snapshot) map[string]string {
	phases := map[string]string{}
	for _, resource := range snapshot.Resources {
		if resource.Kind == "resource.phase" && resource.Anchor.Slot != nil {
			phases[string(resource.ResourceID)] = *resource.Anchor.Slot
		}
	}
	return phases
}

func hostPVDispositions(snapshot semreg.Snapshot) []projection.ProjectionDisposition {
	phases, out := hostPhases(snapshot), make([]projection.ProjectionDisposition, 0, len(hostPVItems))
	for _, item := range hostPVItems {
		out = append(out, item.disposition(snapshot, phases))
	}
	return out
}

// hostBatteryItem is one storage item of the battery family whose native value
// loses something in the semantic fact. The cut carries the fact and not the
// loss of its mapping, so the loss is stated here.
type hostBatteryItem struct {
	native   semreg.DefinitionID
	loss     projection.LossKind
	lossText string
}

const hostBatteryOperating semreg.DefinitionID = "storage.status.operating"

var hostBatteryItems = map[semreg.DefinitionID]hostBatteryItem{
	"storage.capacity.charge":    {hostBatteryNative + "cumulative_charge_amp_hours", projection.LossPolicy, "counter continuity/reset/wrap remains native evidence"},
	"storage.capacity.discharge": {hostBatteryNative + "cumulative_discharge_amp_hours", projection.LossPolicy, "counter continuity/reset/wrap remains native evidence"},
	"storage.pack.current":       {hostBatteryNative + "pack_current_amps", projection.LossProvenance, "native current sign reference is retained as provenance"},
	hostBatteryOperating:         {hostBatteryNative + "operating_state", projection.LossSymbol, "charging and discharging collapse to active"},
}

func (item hostBatteryItem) detail(text string) []projection.LossDetail {
	return []projection.LossDetail{{Kind: item.loss, SourceItems: []semreg.DefinitionID{item.native}, Description: text}}
}

// hostBatteryDispositions states the losses of the battery family on the facts
// that its own sources publish. A fact with a candidate of another source keeps
// its disposition. The soft starting state has no operating symbol: the driver
// publishes the starting direction and no operating fact, and the item is
// withheld.
func hostBatteryDispositions(snapshot semreg.Snapshot, dispositions []projection.ProjectionDisposition) []projection.ProjectionDisposition {
	battery := map[semreg.SourceEpochID]bool{}
	for _, source := range snapshot.Sources {
		if source.ProfileID == hostBatteryProfile {
			battery[source.SourceEpochID] = true
		}
	}
	published, starting := map[semreg.DefinitionID]bool{}, false
	for _, envelope := range snapshot.Facts {
		id := envelope.Key.FactID
		own := len(envelope.Candidates) != 0 && !slices.ContainsFunc(envelope.Candidates, func(candidate semreg.FactCandidate) bool {
			return candidate.SourceEpochID == nil || !battery[*candidate.SourceEpochID]
		})
		if before, seen := published[id]; seen {
			own = own && before
		}
		published[id] = own
		starting = starting || own && id == "storage.status.charge_direction" && slices.ContainsFunc(envelope.Candidates, func(candidate semreg.FactCandidate) bool {
			return candidate.Value != nil && candidate.Value.Symbol != nil && candidate.Value.Symbol.Token == "starting"
		})
	}
	for i := range dispositions {
		if item, lossy := hostBatteryItems[dispositions[i].ItemID]; lossy && published[dispositions[i].ItemID] {
			dispositions[i].Outcome, dispositions[i].Loss = projection.ProjectionTransformed, item.detail(item.lossText)
		}
	}
	if _, operating := published[hostBatteryOperating]; starting && !operating {
		reason := semreg.DefinitionID("unsupported_or_withheld")
		at, _ := slices.BinarySearchFunc(dispositions, hostBatteryOperating, func(disposition projection.ProjectionDisposition, id semreg.DefinitionID) int {
			return strings.Compare(string(disposition.ItemID), string(id))
		})
		dispositions = slices.Insert(dispositions, at, projection.ProjectionDisposition{
			Kind: projection.ItemFact, ItemID: hostBatteryOperating, Outcome: projection.ProjectionWithheld, Reason: &reason,
			SourceKeys: []semreg.FactKey{}, Loss: hostBatteryItems[hostBatteryOperating].detail("soft_starting is withheld"),
		})
	}
	return dispositions
}

func hostFactDispositions(snapshot semreg.Snapshot, domain string) []projection.ProjectionDisposition {
	keys := map[semreg.DefinitionID][]semreg.FactKey{}
	var items []semreg.DefinitionID
	for _, envelope := range snapshot.Facts {
		id := envelope.Key.FactID
		if !strings.HasPrefix(string(id), domain+".") {
			continue
		}
		if _, seen := keys[id]; !seen {
			items = append(items, id)
		}
		keys[id] = append(keys[id], envelope.Key)
	}
	slices.Sort(items)
	dispositions := make([]projection.ProjectionDisposition, 0, len(items))
	for _, id := range items {
		dispositions = append(dispositions, projection.ProjectionDisposition{
			Kind: projection.ItemFact, ItemID: id, Outcome: projection.ProjectionExact, SourceKeys: keys[id], Loss: []projection.LossDetail{},
		})
	}
	return dispositions
}

// hostPackDispositions accounts for the facts of the pack in one snapshot.
func hostPackDispositions(snapshot semreg.Snapshot, pack contributionv1.PackRef) []projection.ProjectionDisposition {
	switch pack {
	case hostPVPack:
		return hostPVDispositions(snapshot)
	case hostStoragePack:
		return hostBatteryDispositions(snapshot, hostFactDispositions(snapshot, hostPackDomain(pack)))
	}
	return hostFactDispositions(snapshot, hostPackDomain(pack))
}

func hostFactProjection(snapshot semreg.Snapshot, pack contributionv1.PackRef, lens *graph.LensResult) (projection.ProjectionReport, error) {
	dispositions := hostPackDispositions(snapshot, pack)
	requested := make([]projection.RequestedItem, 0, len(dispositions))
	for _, disposition := range dispositions {
		requested = append(requested, projection.RequestedItem{Kind: disposition.Kind, ItemID: disposition.ItemID})
	}
	return semanticview.ProjectWithLens(snapshot, projection.ProjectionManifest{
		TargetID: semreg.TargetID("target:gateway-semantic-" + hostPackDomain(pack)), TargetVersion: "1.0.0", KernelVersion: semreg.ContractKernelV1,
		PackVersions: []semreg.PackRef{{ID: semreg.DefinitionID(pack.ID), Version: semreg.SemanticVersion(pack.Version)}}, MappingRevision: "1",
	}, requested, dispositions, lens)
}

// hostSemanticCurrentRead is the typed current read of one pack: the asset the
// caller names must publish that pack in the host cut.
func hostSemanticCurrentRead(graphTree func() *tree.Tree, pack contributionv1.PackRef, now func() time.Time) func(context.Context, string) (json.RawMessage, bool) {
	return func(ctx context.Context, asset string) (json.RawMessage, bool) {
		currents, err := hostSemanticCurrents(ctx, graphTree(), pack, now, semreg.AssetID(asset))
		if err != nil || len(currents) != 1 {
			return nil, false
		}
		encoded, err := json.Marshal(currents[0])
		return encoded, err == nil
	}
}

// hostSemanticPacks are the domains with a projection availability series.
var hostSemanticPacks = []contributionv1.PackRef{
	registryPack("helianthus.pack.thermal"),
	hostPVPack,
	hostStoragePack,
	hostEVSEPack,
	registryPack("helianthus.pack.infrastructure"),
}

// hostMetricItems are the storage and charger facts that the scrape has a
// projection item for. Every other published fact of these two packs has its
// per-fact series alone; a driver states more of them than the target names.
var hostMetricItems = map[contributionv1.PackRef][]semreg.DefinitionID{
	hostStoragePack: {"storage.capacity.charge", "storage.capacity.discharge", "storage.pack.current", "storage.pack.voltage",
		"storage.state.soc", hostBatteryOperating, "storage.temperature.pack"},
	hostEVSEPack: {"evse.limit.allocated_current", "evse.limit.configured_current"},
}

// hostSemanticDomains renders each captured fact under its own pack. The report
// of a publication selects and labels its own facts, so their series do not
// depend on the other publications of the pack. One publication per pack
// supplies its projection metrics. Storage prefers a battery publication,
// whose projection includes its mapping losses.
func hostSemanticDomains(cut gatewayHostCut) []ebusgateway.SemanticMetricsDomain {
	var domains []ebusgateway.SemanticMetricsDomain
	for _, pack := range hostSemanticPacks {
		start := len(domains)
		projectionIndex := -1
		battery := false
		name := hostPackDomain(pack)
		for _, publication := range cut.published {
			snapshot := publication.snapshot
			if !hostPublishes(snapshot, pack) {
				continue
			}
			isBattery := pack == hostStoragePack && slices.ContainsFunc(snapshot.Sources, func(source semreg.SourceDescriptor) bool {
				return source.ProfileID == hostBatteryProfile
			})
			report := projection.ProjectionReport{SnapshotID: snapshot.SnapshotID, Revisions: snapshot.Revisions}
			if pack == hostPVPack || pack == hostStoragePack || pack == hostEVSEPack {
				// The scrape renders every source key of an item. A SemReg
				// report bounds the keys of one disposition, so none is built
				// here.
				report.Dispositions = hostPackDispositions(snapshot, pack)
				// The renderer counts an item that it has no series for as
				// omitted input.
				if items, limited := hostMetricItems[pack]; limited {
					report.Dispositions = slices.DeleteFunc(report.Dispositions, func(disposition projection.ProjectionDisposition) bool {
						return !slices.Contains(items, disposition.ItemID)
					})
				}
			}
			domain := metricDomainOf(publication, name, func(fact semreg.FactEnvelope) bool {
				return string(fact.Key.PackID) == pack.ID
			})
			domain.Projection, domain.FactsOnly = report, true
			if projectionIndex < 0 || isBattery && !battery {
				if projectionIndex >= 0 {
					domains[projectionIndex].FactsOnly = true
				}
				projectionIndex, battery = len(domains), isBattery
				domain.FactsOnly = false
			}
			domains = append(domains, domain)
		}
		if len(domains) == start {
			domains = append(domains, ebusgateway.SemanticMetricsDomain{Name: name})
		}
	}
	// Facts of other packs retain their per-fact series without a separate
	// projection record.
	for _, publication := range cut.published {
		domain := metricDomainOf(publication, "", func(fact semreg.FactEnvelope) bool {
			return !slices.ContainsFunc(hostSemanticPacks, func(pack contributionv1.PackRef) bool {
				return string(fact.Key.PackID) == pack.ID
			})
		})
		if len(domain.Snapshot.Facts) > 0 {
			domains = append(domains, domain)
		}
	}
	return domains
}

func metricDomainOf(publication metricPublication, name string, keep func(semreg.FactEnvelope) bool) ebusgateway.SemanticMetricsDomain {
	snapshot := publication.snapshot
	snapshot.Facts = slices.DeleteFunc(slices.Clone(snapshot.Facts), func(fact semreg.FactEnvelope) bool {
		return !keep(fact)
	})
	return ebusgateway.SemanticMetricsDomain{Name: name, Snapshot: snapshot, Evaluation: publication.evaluation, Available: true}
}
