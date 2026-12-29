package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

var errPortalInstallationUnavailable = errors.New("the shared graph is unavailable")

// gatewayPortalInstallation reads what the Portal tools show: the resources and
// facts of the shared graph and the members of the driver namespaces.
func gatewayPortalInstallation(current func() *tree.Tree) func(context.Context) (portal.Installation, error) {
	return func(ctx context.Context) (portal.Installation, error) {
		runtime := current()
		if runtime == nil {
			return portal.Installation{}, errPortalInstallationUnavailable
		}
		cut, err := runtime.SemanticInput(driver.Filter{}).Capture(ctx, driver.Filter{})
		if err != nil {
			return portal.Installation{}, err
		}
		installation, err := portalGraphCut(cut)
		if err != nil {
			return portal.Installation{}, err
		}
		installation.Members, err = portalDriverMembers(ctx, runtime)
		if err != nil {
			return portal.Installation{}, err
		}
		return installation, nil
	}
}

// portalGraphCut returns the resources of a graph cut and names the assets that
// the cut does not include.
func portalGraphCut(cut driver.SemanticCut) (portal.Installation, error) {
	var resources []portal.GraphResource
	for _, snapshot := range cut.Snapshots {
		protocols := map[semreg.SourceEpochID]string{}
		for _, source := range snapshot.Sources {
			protocols[source.SourceEpochID] = string(source.ProtocolID)
		}
		placedResources, err := portalSnapshotResources(snapshot, protocols)
		if err != nil {
			return portal.Installation{}, err
		}
		resources = append(resources, placedResources...)
	}
	if err := portalRelations(cut.Snapshots, cut.Ref.Completeness, resources); err != nil {
		return portal.Installation{}, err
	}
	slices.SortStableFunc(resources, func(a, b portal.GraphResource) int {
		return strings.Compare(a.AssetID+"\x00"+a.ResourceID, b.AssetID+"\x00"+b.ResourceID)
	})
	installation := portal.Installation{Resources: resources}
	for _, row := range cut.Ref.NotIncluded {
		installation.NotIncluded = append(installation.NotIncluded, portal.OmittedAsset{
			AssetID: string(row.AssetID), Reason: string(row.Reason),
		})
	}
	return installation, nil
}

// portalRelations gives each resource the current relations that start or end
// at it, which are the ones that the graph reads follow.
func portalRelations(snapshots []semreg.Snapshot, completeness graph.Completeness, resources []portal.GraphResource) error {
	catalog, err := graph.Embedded()
	if err != nil {
		return err
	}
	cut, err := graph.AssembleCut(snapshots, catalog, completeness)
	if err != nil {
		return err
	}
	placed := map[string]int{}
	for i, resource := range resources {
		if resource.ResourceID != "" {
			placed[resource.ResourceID] = i
		}
	}
	for _, relation := range cut.Relations() {
		if relation.State != semreg.LinkQualified || relation.Coherence != graph.CoherenceCoherent {
			continue
		}
		served := portal.GraphRelation{
			Definition: string(relation.Definition.ID), From: string(relation.From), To: string(relation.To),
		}
		planes, _ := catalog.PlanesOf(relation.Definition)
		for _, plane := range planes {
			served.Planes = append(served.Planes, string(plane))
		}
		ends := []string{served.From, served.To}
		for _, end := range slices.Compact(ends) {
			if at, ok := placed[end]; ok {
				resources[at].Relations = append(resources[at].Relations, served)
			}
		}
	}
	return nil
}

// portalSnapshotResources returns the current resources of one asset with their
// facts. The facts that name none of them go to an entry of the asset itself,
// which has no resource ID.
func portalSnapshotResources(snapshot semreg.Snapshot, protocols map[semreg.SourceEpochID]string) ([]portal.GraphResource, error) {
	var resources []portal.GraphResource
	placed := map[string]int{}
	for _, resource := range snapshot.Resources {
		if resource.State != semreg.ResourceCurrent {
			continue
		}
		placed[string(resource.ResourceID)] = len(resources)
		resources = append(resources, portal.GraphResource{
			AssetID: string(snapshot.AssetID), ResourceID: string(resource.ResourceID), Kind: string(resource.Kind),
		})
	}
	catalog, err := graph.Embedded()
	if err != nil {
		return nil, err
	}
	asset := -1
	for _, envelope := range snapshot.Facts {
		// A fact names its resource in a text dimension that the catalog gives
		// the resource role. Every other dimension is part of what tells the
		// fact from its siblings.
		pack := semreg.PackRef{ID: envelope.Key.PackID, Version: envelope.Key.PackVersion}
		at := -1
		var dimensions []string
		for _, dimension := range envelope.Key.Dimensions {
			var text string
			if dimension.Value.Text != nil {
				text = *dimension.Value.Text
				element, known := catalog.PackEntry(semreg.DefinitionRef{Pack: pack, ID: dimension.ID, Version: pack.Version})
				namesResource := known && element.Dimension != nil && element.Dimension.Role == graph.RoleResource
				if found, ok := placed[text]; ok && namesResource && at < 0 {
					at = found
					continue
				}
			} else {
				raw, err := json.Marshal(dimension.Value)
				if err != nil {
					return nil, err
				}
				text = string(raw)
			}
			dimensions = append(dimensions, string(dimension.ID)+"="+text)
		}
		if at < 0 {
			if asset < 0 {
				asset = len(resources)
				resources = append(resources, portal.GraphResource{AssetID: string(snapshot.AssetID), Kind: "asset"})
			}
			at = asset
		}
		for _, candidate := range envelope.Candidates {
			fact := portal.GraphFact{
				FactID: string(envelope.Key.FactID), Dimensions: dimensions, Origin: string(candidate.Origin.Kind),
				Candidate: portalCandidate(candidate),
				Validity:  string(candidate.Quality.Validity), Availability: string(candidate.Quality.Availability),
				Freshness: string(candidate.Quality.Freshness),
			}
			if candidate.SourceEpochID != nil {
				fact.Source = protocols[*candidate.SourceEpochID]
			}
			if candidate.Value != nil {
				raw, err := json.Marshal(candidate.Value)
				if err != nil {
					return nil, err
				}
				fact.Value = raw
			}
			resources[at].Facts = append(resources[at].Facts, fact)
		}
	}
	return resources, nil
}

// portalCandidate names a candidate by a digest of its source and its ID. The
// host ends the ID with a mark of the source epoch, which is left out so that a
// restarted source keeps the name. The ID itself is not served, as it may hold
// the name of the value that it carries.
func portalCandidate(candidate semreg.FactCandidate) string {
	id := string(candidate.CandidateID)
	if candidate.SourceEpochID != nil {
		sum := sha256.Sum256([]byte(*candidate.SourceEpochID))
		id = strings.TrimSuffix(id, "@"+hex.EncodeToString(sum[:4]))
	}
	var source semreg.SourceID
	if candidate.Origin.SourceID != nil {
		source = *candidate.Origin.SourceID
	}
	sum := sha256.Sum256([]byte(string(source) + "\x00" + id))
	return hex.EncodeToString(sum[:8])
}

// portalMemberValue decodes the JSON text of a driver member. A number that a
// float64 would round stays as its own text, so a comparison sees its changes.
// Anything that is not JSON is served as text.
func portalMemberValue(encoded []byte) any {
	if !json.Valid(encoded) {
		return string(encoded)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var value any
	if decoder.Decode(&value) != nil {
		return string(encoded)
	}
	return portalExactNumbers(value)
}

func portalExactNumbers(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		for key, item := range typed {
			typed[key] = portalExactNumbers(item)
		}
	case []any:
		for i, item := range typed {
			typed[i] = portalExactNumbers(item)
		}
	case json.Number:
		number, err := typed.Float64()
		if err != nil {
			return typed
		}
		exact, ok := new(big.Rat).SetString(typed.String())
		shortest, _ := new(big.Rat).SetString(strconv.FormatFloat(number, 'g', -1, 64))
		if ok && exact.Cmp(shortest) == 0 {
			return number
		}
	}
	return value
}

// portalDriverMembers returns every attribute that a driver instance serves
// with a readable value, and names those that cannot be read now.
func portalDriverMembers(ctx context.Context, runtime *tree.Tree) ([]portal.DriverMember, error) {
	cut, err := runtime.Capture(ctx, tree.CutOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = cut.Close() }()
	root := cut.InstallationRoot()
	instances, err := portalNodeEntries(ctx, cut, root)
	if err != nil {
		return nil, err
	}
	var members []portal.DriverMember
	var visit func(tree.Descriptor, string) error
	visit = func(descriptor tree.Descriptor, prefix string) error {
		node := tree.NodeRef{Bridge: root.Bridge, ID: semreg.ResourceID(strings.TrimPrefix(string(descriptor.Ref), "/"))}
		entries, err := portalNodeEntries(ctx, cut, node)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.Kind == tree.EntryNode {
				// Qualify child attributes without exposing private node IDs.
				sum := sha256.Sum256([]byte(entry.Ref))
				if err := visit(entry, hex.EncodeToString(sum[:16])+"/"); err != nil {
					return err
				}
				continue
			}
			if entry.Kind != tree.EntryAttribute || entry.Instance.Driver == "" {
				continue
			}
			member := portal.DriverMember{
				Driver: string(entry.Instance.Driver), Instance: string(entry.Instance.Instance), Name: prefix + string(entry.Local),
			}
			// A failed or outdated read is named, so that it does not look
			// like a member that has left. An absent value is left out.
			value, err := cut.Read(ctx, entry.Ref, tree.ReadOptions{})
			switch {
			case err != nil:
				member.Unreadable = string(tree.StatusUnavailable)
			case value.Status == tree.StatusUnavailable || value.Status == tree.StatusStale:
				member.Unreadable = string(value.Status)
			case len(value.Encoded) == 0:
				continue
			default:
				member.Value = portalMemberValue(value.Encoded)
			}
			members = append(members, member)
		}
		return nil
	}
	for _, instance := range instances {
		if instance.Kind == tree.EntryNode {
			if err := visit(instance, ""); err != nil {
				return nil, err
			}
		}
	}
	slices.SortStableFunc(members, func(a, b portal.DriverMember) int {
		return strings.Compare(a.Driver+"\x00"+a.Instance+"\x00"+a.Name, b.Driver+"\x00"+b.Instance+"\x00"+b.Name)
	})
	return members, nil
}

func portalNodeEntries(ctx context.Context, cut *tree.TreeCut, node tree.NodeRef) ([]tree.Descriptor, error) {
	var entries []tree.Descriptor
	page := tree.Page{Size: 4096}
	for {
		listed, err := cut.List(ctx, node, page)
		if err != nil {
			return nil, err
		}
		entries = append(entries, listed.Entries...)
		if listed.Next == "" {
			return entries, nil
		}
		page.Token = listed.Next
	}
}

func normalizeMountPath(path string, fallback string) string {
	normalized := strings.TrimSpace(path)
	if normalized == "" {
		normalized = fallback
	}
	if !strings.HasPrefix(normalized, "/") {
		normalized = "/" + normalized
	}
	if normalized != "/" {
		normalized = strings.TrimRight(normalized, "/")
	}
	if normalized == "/" {
		return fallback
	}
	return normalized
}
