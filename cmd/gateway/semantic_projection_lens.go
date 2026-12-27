package main

import (
	"context"
	"slices"
	"strings"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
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
// then read by themselves, and no lens of the whole cut holds them.
func captureHostRead(ctx context.Context, input driver.SemanticInput, assets ...semreg.AssetID) ([]semreg.Snapshot, []graph.NotIncludedAsset, graph.CutRef, error) {
	if err := (driver.Filter{Assets: assets}).Validate(); err != nil {
		return nil, nil, graph.CutRef{}, err
	}
	cut, err := input.Capture(ctx, driver.Filter{})
	if len(assets) == 0 {
		return cut.Snapshots, cut.Ref.NotIncluded, cut.Ref, err
	}
	var snapshots []semreg.Snapshot
	var omitted []graph.NotIncludedAsset
	alone := assets
	if err == nil {
		alone = nil
		for _, snapshot := range cut.Snapshots {
			if slices.Contains(assets, snapshot.AssetID) {
				snapshots = append(snapshots, snapshot)
			}
		}
		for _, row := range cut.Ref.NotIncluded {
			switch {
			case !slices.Contains(assets, row.AssetID):
			case row.Reason == graph.NotIncludedExcluded:
				alone = append(alone, row.AssetID)
			default:
				omitted = append(omitted, row)
			}
		}
	}
	if len(alone) != 0 {
		own, err := input.Capture(ctx, driver.Filter{Assets: alone})
		if err != nil {
			return nil, nil, graph.CutRef{}, err
		}
		snapshots, omitted = append(snapshots, own.Snapshots...), append(omitted, own.Ref.NotIncluded...)
		slices.SortFunc(snapshots, func(a, b semreg.Snapshot) int { return strings.Compare(string(a.AssetID), string(b.AssetID)) })
	}
	return snapshots, omitted, cut.Ref, nil
}

// hostProjectionLens retrieves from the host the lens that the projection
// report of one asset cites, read from the cut of the whole host. It
// returns nil when no such lens exists: the groups have no common lens, no
// current resource carries a fact or a service, the host refuses the read, or
// the answer is not the one that was asked for. The report then names no lens.
func hostProjectionLens(ctx context.Context, input driver.SemanticInput, cut graph.CutRef, snapshot semreg.Snapshot, packs ...semreg.DefinitionID) *graph.LensResult {
	lens, ok := projectionLens(packs)
	if !ok {
		return nil
	}
	entry, ok := projectionLensEntry(snapshot)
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

// projectionLensEntry is the current resource of the asset that is the subject
// of the most facts and services; the lower identifier decides between equals.
// The lens is followed from the entry in both directions, so everything the
// asset relates to it is reached.
func projectionLensEntry(snapshot semreg.Snapshot) (semreg.ResourceID, bool) {
	catalog, err := graph.Embedded()
	if err != nil {
		return "", false
	}
	subjects := map[semreg.ResourceID]int{}
	for _, envelope := range snapshot.Facts {
		if subject, ok := semanticview.FactSubject(catalog, envelope.Key); ok {
			subjects[subject]++
		}
	}
	for _, service := range snapshot.Services {
		if service.Resource != nil {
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
