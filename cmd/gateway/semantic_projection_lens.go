package main

import (
	"context"
	"slices"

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
// another one, and one asset can fail the capture of all. All named assets are
// then read again in one cut of their own, so that the snapshots of a read are
// of one cut. The whole cut still serves the lens when the host published
// nothing around that second read; otherwise the read has no lens, because a
// relation that the lens follows may be gone.
func captureHostRead(ctx context.Context, input driver.SemanticInput, assets ...semreg.AssetID) ([]semreg.Snapshot, []graph.NotIncludedAsset, graph.CutRef, error) {
	return captureHostGroups(ctx, input, assets)
}

// captureHostGroups is captureHostRead for assets that are admitted in separate
// groups. An asset of one group does not withhold an asset of another: when no
// cut holds all named assets, each group is read in a cut of its own, at
// revisions that the host held together.
func captureHostGroups(ctx context.Context, input driver.SemanticInput, groups ...[]semreg.AssetID) ([]semreg.Snapshot, []graph.NotIncludedAsset, graph.CutRef, error) {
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
// when that one leaves an asset out. The groups are then read in turn until the
// host is known to have held the served revisions together: a group that has the
// same revisions in two reads held them at every read in between. One group may
// therefore publish before each read while another one is unchanged. When every
// group keeps publishing, the reads go on until the context ends.
func captureNamedAssets(ctx context.Context, input driver.SemanticInput, assets []semreg.AssetID, groups [][]semreg.AssetID) ([]driver.SemanticCut, error) {
	joint, err := input.Capture(ctx, driver.Filter{Assets: assets})
	if err != nil {
		return nil, err
	}
	// An empty filter would select every asset of the host.
	named := slices.DeleteFunc(slices.Clone(groups), func(group []semreg.AssetID) bool { return len(group) == 0 })
	if len(named) < 2 || !leavesOut(joint, assets) {
		return []driver.SemanticCut{joint}, nil
	}
	cuts := make([]driver.SemanticCut, len(named))
	// The first and the last read that found the revisions in cuts.
	first, last := make([]int, len(named)), make([]int, len(named))
	for read := 0; ; read++ {
		at := read % len(named)
		cut, err := input.Capture(ctx, driver.Filter{Assets: named[at]})
		if err != nil {
			return nil, err
		}
		if read < len(named) || !slices.Equal(cut.Ref.Members, cuts[at].Ref.Members) {
			first[at] = read
		}
		cuts[at], last[at] = cut, read
		if read >= len(named) && slices.Max(first) <= slices.Min(last) {
			return cuts, nil
		}
	}
}

// leavesOut reports that the cut excludes one of the assets for a resource
// identity that it shares with another member.
func leavesOut(cut driver.SemanticCut, assets []semreg.AssetID) bool {
	return slices.ContainsFunc(cut.Ref.NotIncluded, func(row graph.NotIncludedAsset) bool {
		return row.Reason == graph.NotIncludedExcluded && slices.Contains(assets, row.AssetID)
	})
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
