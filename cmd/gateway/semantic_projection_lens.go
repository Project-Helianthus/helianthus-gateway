package main

import (
	"context"
	"slices"
	"sync"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

// projectionLenses names the catalog lens that the projection reports of a
// value group cite: the energy flow of the electrical groups and the thermal
// view of the thermal group. The equipment group describes the devices of every
// other group and has no lens of its own.
var projectionLenses = map[semreg.DefinitionID]semreg.DefinitionID{
	"helianthus.pack.energy_management": "lens.energy_flow",
	"helianthus.pack.evse":              "lens.energy_flow",
	"helianthus.pack.infrastructure":    "lens.energy_flow",
	"helianthus.pack.pv":                "lens.energy_flow",
	"helianthus.pack.storage":           "lens.energy_flow",
	"helianthus.pack.thermal":           "lens.thermal",
}

// captureHostRead reads the named assets, or every asset when none is named,
// from the cut of the whole host. The public lens reads that same cut, so a
// lens reaches a resource through the assets that the caller did not name. It
// returns the snapshots, the named assets that have none, and the cut to read
// a lens from.
//
// The whole cut leaves out an asset that shares a resource identity with
// another one, and one asset can fail the capture of all. The named assets are
// then read in a cut of their own. The whole cut can still serve the lens if
// its identifier is the same before and after the fallback.
func captureHostRead(ctx context.Context, input driver.GroupedSemanticInput, assets ...semreg.AssetID) ([]semreg.Snapshot, []graph.NotIncludedAsset, graph.CutRef, error) {
	return captureHostGroups(ctx, input, assets)
}

// captureHostGroups is captureHostRead for assets that are admitted in separate
// groups. An asset of one group does not withhold an asset of another: when no
// cut holds all named assets due to a shared resource identity, SemReg
// assembles the group cuts independently from one frozen host view.
func captureHostGroups(ctx context.Context, input driver.GroupedSemanticInput, groups ...[]semreg.AssetID) ([]semreg.Snapshot, []graph.NotIncludedAsset, graph.CutRef, error) {
	assets := slices.Concat(groups...)
	if err := (driver.Filter{Assets: assets}).Validate(); err != nil {
		return nil, nil, graph.CutRef{}, err
	}
	whole, err := input.Capture(ctx, driver.Filter{})
	if len(assets) == 0 {
		return whole.Snapshots, whole.Ref.NotIncluded, whole.Ref, err
	}
	served, lens := []driver.SemanticCut{whole}, whole.Ref
	if err != nil || leavesOut(whole, assets) {
		evaluated := err == nil
		if served, err = captureNamedAssets(ctx, input, assets, groups); err != nil {
			return nil, nil, graph.CutRef{}, err
		}
		lens = graph.CutRef{}
		if evaluated {
			// The identifier covers the revision of every asset of the host.
			if after, err := input.Capture(ctx, driver.Filter{}); err == nil && after.Ref.CutID == whole.Ref.CutID {
				lens = after.Ref
			}
		}
	}
	var snapshots []semreg.Snapshot
	var omitted []graph.NotIncludedAsset
	for _, cut := range served {
		for _, snapshot := range cut.Snapshots {
			if slices.Contains(assets, snapshot.AssetID) {
				snapshots = append(snapshots, snapshot)
			}
		}
		for _, row := range cut.Ref.NotIncluded {
			if slices.Contains(assets, row.AssetID) {
				omitted = append(omitted, row)
			}
		}
	}
	return snapshots, omitted, lens, nil
}

// captureNamedAssets reads the assets in one cut, or each group in its own cut
// when that one excludes an asset over a shared resource identity.
func captureNamedAssets(ctx context.Context, input driver.GroupedSemanticInput, assets []semreg.AssetID, groups [][]semreg.AssetID) ([]driver.SemanticCut, error) {
	joint, err := input.Capture(ctx, driver.Filter{Assets: assets})
	if err != nil {
		return nil, err
	}
	if !leavesOut(joint, assets) {
		return []driver.SemanticCut{joint}, nil
	}
	filters := make([]driver.Filter, 0, len(groups))
	for _, group := range groups {
		// An empty filter would select every asset of the host.
		if len(group) != 0 {
			filters = append(filters, driver.Filter{Assets: group})
		}
	}
	if len(filters) < 2 {
		return []driver.SemanticCut{joint}, nil
	}
	grouped, err := input.CaptureGroups(ctx, filters)
	if err != nil {
		return nil, err
	}
	cuts := make([]driver.SemanticCut, 0, len(grouped.Groups))
	for _, group := range grouped.Groups {
		cuts = append(cuts, group.SemanticCut)
	}
	return cuts, nil
}

// leavesOut reports that the cut excludes one of the assets for a resource
// identity that it shares with another member.
func leavesOut(cut driver.SemanticCut, assets []semreg.AssetID) bool {
	return slices.ContainsFunc(cut.Ref.NotIncluded, func(row graph.NotIncludedAsset) bool {
		return row.Reason == graph.NotIncludedExcluded && slices.Contains(assets, row.AssetID)
	})
}

// hostProjectionLens retrieves from the host the lens that the snapshot report
// of one asset cites, read from the cut of the whole host. That report accounts
// for the facts of snapshotReportKeys and for every capability. It returns nil
// when no such lens exists: the groups have no common lens, the lens can hold
// nothing of the report at a current resource, the host refuses the read, or
// the answer is not the one that was asked for. The report then names no lens.
func hostProjectionLens(ctx context.Context, input driver.SemanticInput, cut graph.CutRef, snapshot semreg.Snapshot, packs ...semreg.DefinitionID) *graph.LensResult {
	return retrieveReportLens(ctx, input, cut, snapshot, packs, snapshotReportKeys(snapshot), snapshot.Services)
}

// snapshotReportKeys is every fact key that the snapshot report names as a
// source key. The report has one disposition for each fact definition, and
// SemReg bounds the source keys of a disposition: the first ones in the order
// of the snapshot are kept. The report cites no resource for the others.
func snapshotReportKeys(snapshot semreg.Snapshot) []semreg.FactKey {
	const maxDispositionSourceKeys = 32
	named := map[semreg.DefinitionID]int{}
	var keys []semreg.FactKey
	for _, envelope := range snapshot.Facts {
		if id := envelope.Key.FactID; named[id] < maxDispositionSourceKeys {
			named[id]++
			keys = append(keys, envelope.Key)
		}
	}
	return keys
}

// hostTargetLens is hostProjectionLens for the report of one value group. That
// report accounts only for the facts that its dispositions name.
func hostTargetLens(ctx context.Context, input driver.SemanticInput, cut graph.CutRef, snapshot semreg.Snapshot, pack semreg.DefinitionID, dispositions []projection.ProjectionDisposition) *graph.LensResult {
	return retrieveReportLens(ctx, input, cut, snapshot, []semreg.DefinitionID{pack}, dispositionKeys(dispositions), nil)
}

// dispositionKeys is every fact key that the dispositions account for.
func dispositionKeys(dispositions []projection.ProjectionDisposition) []semreg.FactKey {
	var keys []semreg.FactKey
	for _, disposition := range dispositions {
		keys = append(keys, disposition.SourceKeys...)
	}
	return keys
}

func retrieveReportLens(ctx context.Context, input driver.SemanticInput, cut graph.CutRef, snapshot semreg.Snapshot, packs []semreg.DefinitionID, keys []semreg.FactKey, services []semreg.ServiceInstance) *graph.LensResult {
	lens, ok := projectionLens(packs)
	if !ok {
		return nil
	}
	entry, ok := projectionLensEntry(lens, snapshot, keys, services)
	if !ok {
		return nil
	}
	request := graph.LensRequest{
		Lens: lens.ID, Entry: graph.EntryPoint{Kind: graph.EntryResource, Resource: entry},
		Direction: graph.DirectionBoth, Depth: lens.MaxDepth, PageSize: graph.MaxPageSize,
	}
	if request.Depth == 0 {
		request.Depth = graph.MaxTraversalDepth
	}
	result, err := input.RetrieveLens(ctx, cut, request)
	if err != nil || result.Lens != request.Lens || result.Entry != request.Entry || result.Cut.CutID != cut.CutID ||
		!slices.Contains(result.Cut.Members, graph.CutMember{AssetID: snapshot.AssetID, SnapshotID: snapshot.SnapshotID}) {
		return nil
	}
	return &result
}

// projectionLens is the one catalog lens that the groups are read through. A
// group without a lens of its own does not change the lens of the others.
func projectionLens(packs []semreg.DefinitionID) (graph.Lens, bool) {
	var id semreg.DefinitionID
	for _, pack := range packs {
		lens, ok := projectionLenses[pack]
		if !ok {
			continue
		}
		if id != "" && lens != id {
			return graph.Lens{}, false
		}
		id = lens
	}
	catalog, err := graph.Embedded()
	if err != nil {
		return graph.Lens{}, false
	}
	lenses := catalog.Lenses()
	at := slices.IndexFunc(lenses, func(lens graph.Lens) bool { return lens.ID == id })
	if at < 0 {
		return graph.Lens{}, false
	}
	return lenses[at], true
}

// projectionLensEntry is the current resource of the asset at which the lens
// holds the most of the facts and services that the report accounts for; the
// lower identifier decides between equals. The lens always holds its entry, so
// the report cites that resource whatever the relations of the asset are. A
// fact or service outside the planes of the lens does not count: the lens does
// not hold it, even at the entry. A service counts through a capability, which
// is what a report cites it for.
//
// An expired fact counts, because the lens holds it with its evaluation.
func projectionLensEntry(lens graph.Lens, snapshot semreg.Snapshot, keys []semreg.FactKey, services []semreg.ServiceInstance) (semreg.ResourceID, bool) {
	catalog, err := graph.Embedded()
	if err != nil {
		return "", false
	}
	subjects := map[semreg.ResourceID]int{}
	facts := catalogFacts()
	for _, key := range keys {
		element, ok := facts[catalogFact{semreg.PackRef{ID: key.PackID, Version: key.PackVersion}, key.FactID}]
		if !ok || !lensHolds(lens, element) {
			continue
		}
		if subject, ok := semanticview.FactSubject(catalog, key); ok {
			subjects[subject]++
		}
	}
	held := func(definition semreg.DefinitionRef, availability semreg.Availability) bool {
		element, ok := catalog.PackEntry(definition)
		return ok && availability != semreg.AvailabilityWithdrawn && lensHolds(lens, element)
	}
	for _, service := range services {
		if service.Resource != nil && held(service.Definition, service.Availability) &&
			slices.ContainsFunc(snapshot.Capabilities, func(capability semreg.CapabilityInstance) bool {
				return capability.ServiceInstance == service.InstanceID && held(capability.Definition, capability.Availability)
			}) {
			subjects[*service.Resource]++
		}
	}
	var entry semreg.ResourceID
	for _, resource := range snapshot.Resources {
		id := resource.ResourceID
		if resource.State != semreg.ResourceCurrent || subjects[id] == 0 {
			continue
		}
		if entry == "" || subjects[id] > subjects[entry] || subjects[id] == subjects[entry] && id < entry {
			entry = id
		}
	}
	return entry, entry != ""
}

// lensHolds reports that the element is a member of a plane of the lens.
func lensHolds(lens graph.Lens, element graph.Element) bool {
	return element.Disposition == graph.DispositionMember && slices.ContainsFunc(element.Planes, func(plane graph.PlaneID) bool {
		return slices.Contains(lens.Planes, plane)
	})
}

// catalogFact is what a fact key tells of its definition. The key does not
// carry the version of the definition, which the catalog lookup asks for.
type catalogFact struct {
	pack semreg.PackRef
	id   semreg.DefinitionID
}

// catalogFacts is the catalog element of every fact.
var catalogFacts = sync.OnceValue(func() map[catalogFact]graph.Element {
	facts := map[catalogFact]graph.Element{}
	catalog, err := graph.Embedded()
	if err != nil {
		return facts
	}
	for _, element := range catalog.Elements() {
		if definition, ok := element.Ref.DefinitionRef(); ok && element.ElementKind == graph.KindFact {
			facts[catalogFact{definition.Pack, definition.ID}] = element
		}
	}
	return facts
})

// snapshotPacks is every value group that the snapshot publishes.
func snapshotPacks(snapshot semreg.Snapshot) []semreg.DefinitionID {
	var packs []semreg.DefinitionID
	for _, envelope := range snapshot.Facts {
		packs = append(packs, envelope.Key.PackID)
	}
	for _, service := range snapshot.Services {
		packs = append(packs, service.Definition.Pack.ID)
	}
	for _, capability := range snapshot.Capabilities {
		packs = append(packs, capability.Definition.Pack.ID)
	}
	slices.Sort(packs)
	return slices.Compact(packs)
}
