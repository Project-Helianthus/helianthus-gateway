package semanticview

import (
	"slices"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

// ProjectWithLens accounts for the dispositions of one snapshot and cites the
// lens result they are compared with. The report names the lens, and each
// disposition names the resources under which the lens holds its facts or its
// capability (TGT-1, TGT-2). Outcomes, losses and reasons are not changed. A
// disposition that the lens holds nothing for names no resource.
//
// Without a lens, or with a cut that lists the asset as ungraphed (ACT-5), the
// report names no lens. A lens of another revision, another asset or another
// selection is refused.
func ProjectWithLens(snapshot semreg.Snapshot, manifest projection.ProjectionManifest, requested []projection.RequestedItem, dispositions []projection.ProjectionDisposition, lens *graph.LensResult) (projection.ProjectionReport, error) {
	if lens == nil || assetUngraphed(lens, snapshot.AssetID) {
		return projection.Project(snapshot, manifest, requested, dispositions, nil)
	}
	catalog, err := graph.Embedded()
	if err != nil {
		return projection.ProjectionReport{}, err
	}
	held := map[semreg.ResourceID]bool{}
	for _, resource := range snapshot.Resources {
		held[resource.ResourceID] = resource.State == semreg.ResourceCurrent
	}
	if lens.Entry.Kind == graph.EntryResource && !held[lens.Entry.Resource] {
		return projection.ProjectionReport{}, &semreg.Error{ID: semreg.DanglingReference, Detail: "projection lens entry"}
	}
	// A resource the lens attributes to another asset is not this asset's.
	reached := map[semreg.ResourceID]bool{}
	for _, row := range lens.Resources {
		if row.AssetID == snapshot.AssetID && held[row.Resource.ResourceID] {
			reached[row.Resource.ResourceID] = true
		}
	}
	cited := slices.Clone(dispositions)
	for i, disposition := range cited {
		var resources []semreg.ResourceID
		if disposition.Kind == projection.ItemCapability {
			resources = capabilityResources(snapshot, lens, disposition.ItemID)
		} else {
			resources = factResources(catalog, snapshot, lens, disposition.SourceKeys)
		}
		resources = slices.DeleteFunc(resources, func(id semreg.ResourceID) bool { return !reached[id] })
		slices.Sort(resources)
		cited[i].Resources = nil
		if len(resources) != 0 {
			cited[i].Resources = slices.Compact(resources)
		}
	}
	if manifest.Lens == nil {
		id := lens.Lens
		manifest.Lens = &id
	}
	// The owner checks the lens identity, the catalog and that the cut holds
	// this very snapshot.
	return projection.Project(snapshot, manifest, requested, cited, nil, lens)
}

// FactSubject is the resource that a fact key is about. The catalog names the
// one dimension that holds it. The other dimensions qualify the fact, and
// their text may equal a resource identifier.
func FactSubject(catalog *graph.Catalog, key semreg.FactKey) (semreg.ResourceID, bool) {
	subject, ok := catalog.FactSubject(semreg.PackRef{ID: key.PackID, Version: key.PackVersion}, key.FactID)
	if !ok || !subject.Resolved {
		return "", false
	}
	at := slices.IndexFunc(key.Dimensions, func(dimension semreg.Dimension) bool { return dimension.ID == subject.Dimension })
	if at < 0 || key.Dimensions[at].Value.Text == nil {
		return "", false
	}
	return semreg.ResourceID(*key.Dimensions[at].Value.Text), true
}

// factResources are the subjects of the lens facts that carry one of the keys
// at the revision the snapshot has. A row that names another subject than its
// key is no evidence.
func factResources(catalog *graph.Catalog, snapshot semreg.Snapshot, lens *graph.LensResult, keys []semreg.FactKey) []semreg.ResourceID {
	var out []semreg.ResourceID
	for _, fact := range lens.Facts {
		same := func(key semreg.FactKey) bool { return factKeyEqual(key, fact.Key) }
		if fact.AssetID != snapshot.AssetID || !slices.ContainsFunc(keys, same) {
			continue
		}
		if subject, ok := FactSubject(catalog, fact.Key); !ok || subject != fact.Subject {
			continue
		}
		if slices.ContainsFunc(snapshot.Facts, func(envelope semreg.FactEnvelope) bool {
			return envelope.Revision == fact.Revision && same(envelope.Key)
		}) {
			out = append(out, fact.Subject)
		}
	}
	return out
}

// capabilityResources are the resources of the services whose capability of
// this definition the lens holds at the revision the snapshot has.
func capabilityResources(snapshot semreg.Snapshot, lens *graph.LensResult, id semreg.DefinitionID) []semreg.ResourceID {
	var out []semreg.ResourceID
	for _, capability := range snapshot.Capabilities {
		if capability.Definition.ID != id || !slices.ContainsFunc(lens.Capabilities, func(row semreg.CapabilityInstance) bool {
			return row.AssetID == snapshot.AssetID && row.InstanceID == capability.InstanceID && row.Definition == capability.Definition && row.Revision == capability.Revision
		}) {
			continue
		}
		for _, service := range snapshot.Services {
			if service.InstanceID == capability.ServiceInstance && service.Resource != nil {
				out = append(out, *service.Resource)
			}
		}
	}
	return out
}
