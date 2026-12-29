package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-gateway/portalgraphql"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs"
)

type gatewayPortalCatalogContributionOwner interface {
	PortalCatalogContributions() *gatewayPortalCatalogContributions
}

// newPortalCatalogV1Handler captures the long-lived Gateway contribution
// registry on every request. Gateway composition may publish only accepted
// descriptors and detached sources; no legacy/public API is consulted as a
// fallback.
func newPortalCatalogV1Handler(source catalogv1.SourceCapture) http.Handler {
	owner, ok := source.(gatewayPortalCatalogContributionOwner)
	if !ok || owner.PortalCatalogContributions() == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "portal contribution registry unavailable", http.StatusServiceUnavailable)
		})
	}
	contributions := owner.PortalCatalogContributions()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requested := source
		if concrete, ok := source.(*gatewayPortalCatalogSource); ok {
			requested = gatewayPortalRequestSource{source: concrete, ctx: r.Context()}
		}
		composer, err := contributions.composer(requested)
		if err != nil {
			http.Error(w, "portal descriptor registry unavailable", http.StatusServiceUnavailable)
			return
		}
		portalgraphql.Handler{Catalog: composer, TargetCatalog: contributions.index.catalogElements}.ServeHTTP(w, r)
	})
}

// gatewayPortalSemanticIndex is deliberately thin: SemReg owns every semantic
// relation and the drivers own their native members.
type gatewayPortalSemanticIndex struct {
	metadata *semreg.PackMetadataRegistry
	catalog  *graph.Catalog
	hostMu   sync.RWMutex
	host     *tree.Tree
	assets   instanceAssets
	drivers  []driver.Factory

	// A cut reads every attribute of every instance, so one cut answers every
	// membership question until the tree changes. members are the registrations
	// that membersOf held at position membersAt of its change log.
	membersMu sync.Mutex
	members   map[gatewayPortalMemberName][]gatewayPortalMemberSource
	membersOf *tree.Tree
	membersAt uint64
}

type gatewayPortalMemberName struct {
	kind  tree.ChangeKind
	local string
}

type gatewayPortalMemberSource struct{ owner, schema, contract string }

func newGatewayPortalSemanticIndex() (*gatewayPortalSemanticIndex, error) {
	r, err := packs.NewMetadataRegistry()
	if err != nil {
		return nil, err
	}
	catalog, err := graph.Embedded()
	if err != nil {
		return nil, err
	}
	return &gatewayPortalSemanticIndex{metadata: r, catalog: catalog}, nil
}

func (i *gatewayPortalSemanticIndex) bindHostTree(graphTree *tree.Tree) {
	if i == nil {
		return
	}
	i.hostMu.Lock()
	i.host = graphTree
	i.hostMu.Unlock()
}

func (i *gatewayPortalSemanticIndex) hostTree() *tree.Tree {
	if i == nil {
		return nil
	}
	i.hostMu.RLock()
	defer i.hostMu.RUnlock()
	return i.host
}

func (i *gatewayPortalSemanticIndex) bindInstanceAssets(assets instanceAssets) {
	if i == nil {
		return
	}
	i.hostMu.Lock()
	i.assets = assets
	i.hostMu.Unlock()
}

func (i *gatewayPortalSemanticIndex) instanceAssets() instanceAssets {
	if i == nil {
		return nil
	}
	i.hostMu.RLock()
	defer i.hostMu.RUnlock()
	return i.assets
}

func (i *gatewayPortalSemanticIndex) bindDrivers(factories []driver.Factory) {
	if i == nil {
		return
	}
	i.hostMu.Lock()
	i.drivers = slices.Clone(factories)
	i.hostMu.Unlock()
}

func (i *gatewayPortalSemanticIndex) driverFactories() []driver.Factory {
	if i == nil {
		return nil
	}
	i.hostMu.RLock()
	defer i.hostMu.RUnlock()
	return i.drivers
}

// catalogElements is the element catalog the Portal target report reads.
// Presentation rows stay in that report and are not graph content.
func (i *gatewayPortalSemanticIndex) catalogElements(context.Context) ([]graph.Element, error) {
	if i == nil || i.catalog == nil {
		return nil, fmt.Errorf("portal target catalog unavailable")
	}
	return i.catalog.Elements(), nil
}

func (i *gatewayPortalSemanticIndex) HasLens(id string) bool {
	if i == nil || i.catalog == nil {
		return false
	}
	for _, lens := range i.catalog.Lenses() {
		if string(lens.ID) == id {
			return true
		}
	}
	return false
}

func semanticPack(p contributionv1.PackRef) semreg.PackRef {
	return semreg.PackRef{ID: semreg.DefinitionID(p.ID), Version: semreg.SemanticVersion(p.Version)}
}
func semanticRef(r contributionv1.DefinitionRef) semreg.DefinitionRef {
	return semreg.DefinitionRef{Pack: semanticPack(r.Pack), ID: semreg.DefinitionID(r.ID), Version: semreg.SemanticVersion(r.Version)}
}
func (i *gatewayPortalSemanticIndex) HasPack(p contributionv1.PackRef) bool {
	if i == nil || i.metadata == nil {
		return false
	}
	for _, got := range i.metadata.Packs() {
		if got == semanticPack(p) {
			return true
		}
	}
	return false
}
func (i *gatewayPortalSemanticIndex) HasDefinition(r contributionv1.DefinitionRef) bool {
	return i != nil && i.metadata != nil && i.metadata.HasDefinition(semanticRef(r))
}
func (i *gatewayPortalSemanticIndex) CanonicalUnit(r contributionv1.DefinitionRef) (contributionv1.DefinitionRef, bool) {
	if i == nil || i.metadata == nil {
		return contributionv1.DefinitionRef{}, false
	}
	u, ok := i.metadata.CanonicalUnit(semanticRef(r))
	return contributionv1.DefinitionRef{Pack: contributionv1.PackRef{ID: string(u.Pack.ID), Version: string(u.Pack.Version)}, ID: string(u.ID), Version: string(u.Version)}, ok
}
func (i *gatewayPortalSemanticIndex) ServiceOwnsCapability(s, c contributionv1.DefinitionRef) bool {
	return i != nil && i.metadata != nil && i.metadata.ServiceOwnsCapability(semanticRef(s), semanticRef(c))
}
func (i *gatewayPortalSemanticIndex) FieldMatches(f, s, c contributionv1.DefinitionRef) bool {
	return i != nil && i.metadata != nil && i.metadata.FieldMatches(semanticRef(f), semanticRef(s), semanticRef(c))
}
func (i *gatewayPortalSemanticIndex) OperationMatches(o, c, s, a, e contributionv1.DefinitionRef) bool {
	return i != nil && i.metadata != nil && i.metadata.OperationMatches(semanticRef(o), semanticRef(c), semanticRef(s), semanticRef(a), semanticRef(e))
}

// HasNativeMember checks fields against the declared reply when one exists.
// Otherwise it checks the live namespace registry, whose descriptors carry no
// native contract version. A live member matches by local id and kind, and by
// namespace owner, schema, or contract.
func (i *gatewayPortalSemanticIndex) HasNativeMember(contract contributionv1.NativeContractRef, kind, member string) bool {
	if kind == "field" {
		if found, declared := driverReplyDeclares(i.driverFactories(), contract.Owner, contract.Contract, contract.Version, member); declared {
			return found
		}
	}
	return i.namespaceHasMember(contract, kind, member)
}

func (i *gatewayPortalSemanticIndex) namespaceHasMember(contract contributionv1.NativeContractRef, kind, member string) bool {
	if i == nil || member == "" {
		return false
	}
	graphTree := i.hostTree()
	if graphTree == nil || graphTree.Registry == nil {
		return false
	}
	var want tree.ChangeKind
	switch kind {
	case "field", "diagnostic":
		want = tree.ChangeMember
	case "action":
		want = tree.ChangeMethod
	default:
		return false
	}
	for _, source := range i.treeMembers(graphTree)[gatewayPortalMemberName{want, member}] {
		if source.owner == contract.Owner || source.schema == contract.Contract || source.contract == contract.Contract {
			return true
		}
	}
	return false
}

// treeMembers lists the fields and methods that the tree currently holds.
func (i *gatewayPortalSemanticIndex) treeMembers(graphTree *tree.Tree) map[gatewayPortalMemberName][]gatewayPortalMemberSource {
	i.membersMu.Lock()
	defer i.membersMu.Unlock()
	// The position is read first: a change during the cut leads to another cut.
	position := graphTree.Registry.Position()
	if i.membersOf == graphTree && i.membersAt == position {
		return i.members
	}
	changes, ok := graphTree.Registry.Since(0)
	if !ok {
		return nil
	}
	ctx := context.Background()
	cut, err := graphTree.Capture(ctx, tree.CutOptions{})
	if err != nil {
		return nil
	}
	defer func() { _ = cut.Close() }()
	owners := map[driver.NamespaceID]driver.DriverKind{}
	for _, entry := range cut.Roster() {
		owners[entry.Key] = entry.Owner
	}
	members := map[gatewayPortalMemberName][]gatewayPortalMemberSource{}
	for _, change := range changes {
		if change.Kind != tree.ChangeMember && change.Kind != tree.ChangeMethod {
			continue
		}
		descriptor, err := cut.Describe(ctx, change.Ref)
		if err != nil || descriptor.Withdrawn {
			continue
		}
		name := gatewayPortalMemberName{change.Kind, string(descriptor.Local)}
		members[name] = append(members[name], gatewayPortalMemberSource{
			owner: string(owners[descriptor.Namespace]), schema: string(descriptor.Schema), contract: string(descriptor.Contract),
		})
	}
	i.members, i.membersOf, i.membersAt = members, graphTree, position
	return members
}

const portalInverterLens = "lens.equipment_composition"

type gatewayPortalCatalogSource struct {
	contributions *gatewayPortalCatalogContributions
	// drivers resolves the driver of a binding's source. Without it a
	// resource is kept only while its asset holds one current source.
	drivers gatewayPortalSourceDrivers
	// served reads catalog rows from the host cut, keyed by resource id.
	servedMu sync.Mutex
	served   func(context.Context) (catalogv1.Capture, error)
	// dropped is the last logged set of dropped-resource diagnostics, so an
	// unchanged set is logged once and not on every capture.
	droppedMu sync.Mutex
	dropped   string
	// now is read after each host cut.
	now func() time.Time
}

func newGatewayPortalCatalogSource(contributions *gatewayPortalCatalogContributions) catalogv1.SourceCapture {
	return &gatewayPortalCatalogSource{contributions: contributions, now: time.Now}
}
func (s *gatewayPortalCatalogSource) PortalCatalogContributions() *gatewayPortalCatalogContributions {
	if s == nil {
		return nil
	}
	return s.contributions
}

// bindServedCut installs the host cut reader. Nil removes it.
func (s *gatewayPortalCatalogSource) bindServedCut(read func(context.Context) (catalogv1.Capture, error)) {
	if s == nil {
		return
	}
	s.servedMu.Lock()
	s.served = read
	s.servedMu.Unlock()
}

func (s *gatewayPortalCatalogSource) servedCapture(ctx context.Context) (catalogv1.Capture, error) {
	if s == nil {
		return catalogv1.Capture{}, nil
	}
	s.servedMu.Lock()
	read := s.served
	s.servedMu.Unlock()
	if read == nil {
		return catalogv1.Capture{}, nil
	}
	return read(ctx)
}

// gatewayServedPortalCapture reads the resource identities, the values and the
// lens members of the rows from one retained cut. A publication that follows
// the capture is served by the next read. When SemReg no longer retains the
// cut, there are no rows.
func gatewayServedPortalCapture(ctx context.Context, graphTree *tree.Tree, contributions *gatewayPortalCatalogContributions, now func() time.Time) (catalogv1.Capture, error) {
	if graphTree == nil || contributions == nil {
		return catalogv1.Capture{}, nil
	}
	input := graphTree.SemanticInput(driver.Filter{})
	cut, err := input.Capture(ctx, driver.Filter{})
	if err != nil {
		return catalogv1.Capture{}, err
	}
	at := now()
	entries, err := gatewayListCapturedPortalCut(ctx, graphTree.ListResources, cut.Ref.CutID)
	if err != nil {
		return catalogv1.Capture{}, err
	}
	accepted := contributions.snapshot().Accepted
	members := gatewayPortalLensMembers(ctx, input, cut.Ref, accepted, contributions.index.catalog.Lenses())
	if err := ctx.Err(); err != nil {
		return catalogv1.Capture{}, err
	}
	out := catalogv1.Capture{LensMembers: members}
	snapshots := make(map[semreg.AssetID]semreg.Snapshot, len(cut.Snapshots))
	for _, snapshot := range cut.Snapshots {
		snapshots[snapshot.AssetID] = snapshot
	}
	panels := map[contributionv1.DescriptorKey]driverPageInstance{}
	for _, panel := range contributions.driverPanels() {
		if isMultiInverterPanel(panel.descriptor) {
			panels[contributionv1.DescriptorKey{
				DriverID: panel.descriptor.Contributor.DriverID, ManifestID: panel.descriptor.ManifestID, ManifestVersion: panel.descriptor.ManifestVersion,
			}] = panel.instance
		}
	}
	assets := contributions.index.instanceAssets()
	envelopes := make(map[semreg.AssetID]catalogv1.Source)
	for _, entry := range entries {
		descriptor, resourceContext, ok := gatewayDescriptorForResource(accepted, entry, panels, assets)
		if !ok || !gatewayPortalResourceInLens(descriptor.Manifest, entry.ResourceID, entry.AssetID, members) {
			continue
		}
		instance, multiInverter := panels[descriptor.Key]
		snapshot := snapshots[entry.AssetID]
		row, ok := gatewayResourceFromCut(descriptor, resourceContext, snapshot, entry, cut.Ref.CutID, instance.epoch)
		if !ok {
			continue
		}
		if multiInverter {
			// Inverters on the same asset have individual bindings to the
			// complete semantic envelope of the same cut.
			source, captured := envelopes[entry.AssetID]
			if !captured {
				current, err := hostSemanticCurrentAt(snapshot, descriptor.Manifest.Requires.Packs[0], at)
				if err != nil {
					log.Printf("portal catalog: asset %q not evaluated: %s", entry.AssetID, err)
				} else {
					source = portalSourceEnvelope(current.Snapshot, current.Evaluation, current.Selections, current.Projection)
				}
				envelopes[entry.AssetID] = source
			}
			if source.SnapshotID == "" {
				continue
			}
			source.BindingID = row.Source.BindingID
			source.SourceEpoch = row.Source.SourceEpoch
			source.DriverGeneration = row.Source.DriverGeneration
			row.Source = source
		}
		out.Resources = append(out.Resources, row)
	}
	return out, nil
}

func gatewayPortalLensMembers(ctx context.Context, input driver.SemanticInput, cut graph.CutRef, accepted []contributionv1.AcceptedDescriptor, lenses []graph.Lens) map[string][]catalogv1.LensMember {
	requested := map[string]bool{}
	for _, descriptor := range accepted {
		for _, view := range descriptor.Manifest.Views {
			if view.Slot == "lens" && view.Lens != "" {
				requested[view.Lens] = true
			}
		}
	}
	members := make(map[string][]catalogv1.LensMember, len(requested))
	for _, lens := range lenses {
		id := string(lens.ID)
		if !requested[id] {
			continue
		}
		request := graph.LensRequest{
			Lens: lens.ID, Entry: graph.EntryPoint{Kind: graph.EntryLensRoots, Lens: lens.ID},
			Direction: graph.DirectionOutgoing, Depth: lens.MaxDepth, PageSize: graph.MaxPageSize,
		}
		for {
			result, err := input.RetrieveLens(ctx, cut, request)
			if err != nil {
				log.Printf("portal catalog: lens %s not read: %s", id, err)
				delete(members, id)
				break
			}
			for _, row := range result.Resources {
				members[id] = append(members[id], catalogv1.LensMember{ResourceID: string(row.Resource.ResourceID), AssetID: string(row.AssetID)})
			}
			if result.NextPage == nil {
				break
			}
			request.PageToken = *result.NextPage
		}
	}
	return members
}

func gatewayPortalResourceInLens(manifest contributionv1.Manifest, resource semreg.ResourceID, asset semreg.AssetID, members map[string][]catalogv1.LensMember) bool {
	named := false
	member := catalogv1.LensMember{ResourceID: string(resource), AssetID: string(asset)}
	for _, view := range manifest.Views {
		if view.Slot != "lens" || view.Lens == "" {
			continue
		}
		named = true
		if slices.Contains(members[view.Lens], member) {
			return true
		}
	}
	return !named
}

func gatewayDescriptorForResource(accepted []contributionv1.AcceptedDescriptor, entry graph.ResourceEntry, panels map[contributionv1.DescriptorKey]driverPageInstance, assets instanceAssets) (contributionv1.AcceptedDescriptor, string, bool) {
	for _, descriptor := range accepted {
		if isMultiInverterPanel(descriptor.Manifest) {
			if instance, ok := panels[descriptor.Key]; ok && entry.Kind == "resource.inverter" && entry.AssetID == assets.of(instance.ref) {
				return descriptor, portalResourceContext(descriptor.Manifest), true
			}
			continue
		}
		for _, group := range descriptor.Manifest.Groups {
			if group.ResourceContext == string(entry.ResourceID) {
				return descriptor, group.ResourceContext, true
			}
		}
	}
	return contributionv1.AcceptedDescriptor{}, "", false
}

func isMultiInverterPanel(manifest contributionv1.Manifest) bool {
	return manifest.ManifestID == "portal.pv" &&
		len(manifest.Views) == 1 && manifest.Views[0].Lens == portalInverterLens
}

// gatewayResourceRefs selects the service and capability of the group whose
// resource context is this resource. A field of that group wins, then an
// action of that group. Another group's references are not this resource's.
func gatewayResourceRefs(manifest contributionv1.Manifest, resourceID string) (contributionv1.DefinitionRef, contributionv1.DefinitionRef, bool) {
	groups := map[string]bool{}
	for _, group := range manifest.Groups {
		if group.ResourceContext == resourceID {
			groups[group.ID] = true
		}
	}
	for _, field := range manifest.Fields {
		if groups[field.Group] && field.ServiceRef.ID != "" && field.CapabilityRef.ID != "" {
			return field.ServiceRef, field.CapabilityRef, true
		}
	}
	for _, action := range manifest.Actions {
		if groups[action.Group] && action.ServiceRef.ID != "" && action.CapabilityRef.ID != "" {
			return action.ServiceRef, action.CapabilityRef, true
		}
	}
	return contributionv1.DefinitionRef{}, contributionv1.DefinitionRef{}, false
}

func gatewayResourceFromCut(descriptor contributionv1.AcceptedDescriptor, resourceContext string, snapshot semreg.Snapshot, entry graph.ResourceEntry, cut semreg.Digest, epoch semreg.SourceEpochID) (catalogv1.Resource, bool) {
	if len(descriptor.Manifest.Requires.Packs) != 1 {
		return catalogv1.Resource{}, false
	}
	service, capability, ok := gatewayResourceRefs(descriptor.Manifest, resourceContext)
	if !ok {
		return catalogv1.Resource{}, false
	}
	// A snapshot can carry instances of the same service on other resources.
	// Restrict the existing binding and capability resolution to this resource.
	scoped := snapshot
	scoped.Services = nil
	for _, candidate := range snapshot.Services {
		if candidate.Resource != nil && *candidate.Resource == entry.ResourceID && (epoch == "" || candidate.SourceEpochID == epoch) {
			scoped.Services = append(scoped.Services, candidate)
		}
	}
	paths, _ := portalSnapshotPaths(scoped, service, capability)
	if len(paths) != 1 {
		return catalogv1.Resource{}, false
	}
	path := paths[0]
	if path.service.Qualification != semreg.QualificationQualified || path.service.Availability != semreg.AvailabilityAvailable ||
		path.capability.Qualification != semreg.QualificationQualified || path.capability.Availability != semreg.AvailabilityAvailable {
		return catalogv1.Resource{}, false
	}
	body, err := json.Marshal(entry)
	if err != nil {
		return catalogv1.Resource{}, false
	}
	return catalogv1.Resource{
		ID:                          string(entry.ResourceID),
		Domain:                      descriptor.Manifest.Requires.Packs[0].ID,
		ServiceID:                   service.ID,
		CapabilityID:                capability.ID,
		ContributionDriverID:        descriptor.Key.DriverID,
		ContributionManifestID:      descriptor.Key.ManifestID,
		ContributionManifestVersion: descriptor.Key.ManifestVersion,
		State:                       "CURRENT",
		Source: catalogv1.Source{
			AssetID:          string(snapshot.AssetID),
			SnapshotID:       string(snapshot.SnapshotID),
			Revision:         string(cut),
			BindingID:        string(path.capability.BindingID),
			SourceEpoch:      string(path.capability.SourceEpochID),
			DriverGeneration: path.generation,
			Snapshot:         body,
			Evaluation:       json.RawMessage(`{}`),
			Selections:       json.RawMessage(`[]`),
			Projection:       json.RawMessage(`{}`),
		},
	}, true
}

// errGatewaySemanticActionUnavailable is the portal result for an admitted
// action that names a semantic operation. This invoker dispatches native
// setup procedures only.
var errGatewaySemanticActionUnavailable = errors.New("portal semantic action unavailable")

// gatewayNativeDispatchBarrier runs after lookup and before preparation.
var gatewayNativeDispatchBarrier func()

// gatewayNativeCallMemory remembers one native execution of a claim. The
// idempotency key selects that execution. It is not the procedure argument. A
// claim refused before its native call has no execution to remember.
type gatewayNativeCallMemory struct {
	mu    sync.Mutex
	calls map[string]*gatewayNativeCall
}

type gatewayNativeCall struct {
	wait       chan struct{}
	dispatched bool
	body       json.RawMessage
	err        error
}

// once runs fn unless the key already has an execution. fn calls dispatch before
// it returns, unless the native method certainly did not run. Without it the key
// is free after fn, and a claim that waited on the refused one runs its own fn.
// The key is held while fn runs. The execution that a claim finds can belong to
// a renewed claim on a newer cut, so current checks the claim after each such
// lookup, and again after the wait, before it takes the result. The claim that
// ran fn gets its outcome without that check.
func (m *gatewayNativeCallMemory) once(key string, current func() error, fn func(dispatch func()) (json.RawMessage, error)) (json.RawMessage, error) {
	if m == nil {
		return fn(func() {})
	}
	for {
		m.mu.Lock()
		if m.calls == nil {
			m.calls = map[string]*gatewayNativeCall{}
		}
		if call, ok := m.calls[key]; ok {
			m.mu.Unlock()
			if err := current(); err != nil {
				return nil, err
			}
			<-call.wait
			if !call.dispatched {
				continue
			}
			// A publication can arrive during the wait.
			if err := current(); err != nil {
				return nil, err
			}
			return append(json.RawMessage(nil), call.body...), call.err
		}
		call := &gatewayNativeCall{wait: make(chan struct{})}
		m.calls[key] = call
		m.mu.Unlock()
		call.body, call.err = fn(func() { call.dispatched = true })
		if !call.dispatched {
			m.mu.Lock()
			delete(m.calls, key)
			m.mu.Unlock()
		}
		close(call.wait)
		return append(json.RawMessage(nil), call.body...), call.err
	}
}

func gatewayNativeClaimKey(claim catalogv1.Claims) string {
	return strings.Join([]string{
		claim.IdempotencyKey,
		claim.ActionID,
		claim.ResourceID,
		claim.DriverID,
		claim.ManifestID,
		claim.ManifestVersion,
		claim.CapabilityID,
		claim.SnapshotID,
		strconv.FormatUint(claim.DriverGeneration, 10),
	}, "\x00")
}

// gatewayHostActionAdmission is the host invoker and revalidator. A native
// action is a setup procedure on an instance or transport node. A semantic
// action has no dispatcher here and is unavailable. The revalidator repeats
// the detached source identity of the action the catalog just built. Copies
// of the admission share the call memory, because the composer stores the
// value.
type gatewayHostActionAdmission struct {
	tree   *tree.Tree
	status func(life.Ref) (life.Status, error)
	calls  *gatewayNativeCallMemory
	assets instanceAssets
	// contributions names the owner behind the contributor of an action.
	contributions *gatewayPortalCatalogContributions
	// accepted is the contribution snapshot used by this request's composer.
	accepted []contributionv1.AcceptedDescriptor
}

func newGatewayHostActionAdmission(graphTree *tree.Tree, status func(life.Ref) (life.Status, error)) gatewayHostActionAdmission {
	return gatewayHostActionAdmission{tree: graphTree, status: status, calls: &gatewayNativeCallMemory{}}
}

func (a gatewayHostActionAdmission) Revalidate(action catalogv1.Action, claim catalogv1.Claims) error {
	if claim.ResourceID == "" || claim.ResourceID != action.ResourceID || claim.Revision != action.Source.Revision || claim.BindingID != action.Source.BindingID || claim.SourceEpoch != action.Source.SourceEpoch || claim.SnapshotID != action.Source.SnapshotID {
		return catalogv1.ErrStale
	}
	if claim.Deadline.IsZero() || !time.Now().Before(claim.Deadline) {
		return catalogv1.ErrStale
	}
	return nil
}

func (a gatewayHostActionAdmission) Invoke(action catalogv1.Action, claim catalogv1.Claims) (json.RawMessage, error) {
	if action.NativeMemberID == "" {
		return nil, errGatewaySemanticActionUnavailable
	}
	if a.tree == nil {
		return nil, fmt.Errorf("portal action %s has no host tree", action.ID)
	}
	ctx, cancel := context.WithDeadline(context.Background(), claim.Deadline)
	defer cancel()
	current := func() error {
		_, err := gatewayListClaimedPortalCut(ctx, a.tree.ListResources, claim.Revision)
		return err
	}
	// A remembered result is no authority for a superseded cut, so the claim
	// meets the newest cut before the call memory can answer.
	if err := current(); err != nil {
		return nil, err
	}
	return a.calls.once(gatewayNativeClaimKey(claim), current, func(dispatch func()) (json.RawMessage, error) {
		cut, err := a.tree.Capture(ctx, tree.CutOptions{})
		if err != nil {
			return nil, err
		}
		defer func() { _ = cut.Close() }()
		owner, live := a.contributions.actionOwner(claim)
		if !live || !owner.publishes(claim) {
			return nil, catalogv1.ErrStale
		}
		if a.accepted != nil && portalClaimPublication(a.accepted, claim) != owner.publication {
			return nil, catalogv1.ErrStale
		}
		method, instance, err := gatewayNativeActionMethod(ctx, a.tree, a.assets, cut, action, claim, owner.ref)
		if err != nil {
			return nil, err
		}
		status, err := a.status(instance)
		if err != nil || string(status.Epoch) != claim.SourceEpoch || uint64(status.Generation) != claim.DriverGeneration {
			return nil, catalogv1.ErrStale
		}
		if gatewayNativeDispatchBarrier != nil {
			gatewayNativeDispatchBarrier()
		}
		if !time.Now().Before(claim.Deadline) {
			return nil, context.DeadlineExceeded
		}
		// Prepare and call against the same native registration selected by
		// lookup. A replacement registration invalidates that prepared method.
		prepared, err := a.tree.Prepare(ctx, cut.ID(), method, tree.Input{})
		if err != nil {
			return nil, err
		}
		// The dispatch cut is frozen and does not show a publication that
		// followed it, so the claim meets the newest cut again before the call.
		if err := current(); err != nil {
			return nil, err
		}
		// Admit against the same publication after preparation. The registry lock
		// orders this check with withdrawal and is released before driver code.
		if current, live := a.contributions.actionOwner(claim); !live || current != owner {
			return nil, catalogv1.ErrStale
		}
		if !time.Now().Before(claim.Deadline) {
			return nil, context.DeadlineExceeded
		}
		// A publication can still follow that comparison. SemReg admits the call
		// only while the claimed cut is the committed one, and otherwise refuses it
		// before the native method. The claimed cut is a capture of every asset.
		receipt, err := a.tree.Call(ctx, prepared, tree.CallOptions{ExpectedCut: &tree.CutCondition{
			CutID: semreg.Digest(claim.Revision), Scope: driver.Filter{},
		}})
		if errors.Is(err, tree.ErrCutCondition) {
			return nil, catalogv1.ErrStale
		}
		// SemReg answers unavailable only when it refuses a withdrawn or replaced
		// registration, and with the context's error only when the claim expired
		// before the admission. Both precede the native method. An error of the
		// method itself is in the outcome. After any other answer the method may
		// have run.
		if !errors.Is(err, tree.ErrUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
			dispatch()
		}
		if err != nil {
			return nil, err
		}
		outcome, err := a.tree.Outcome(ctx, receipt.ID)
		if err != nil {
			return nil, err
		}
		if outcome.Error != "" {
			return nil, fmt.Errorf("portal action %s: %s", action.ID, outcome.Error)
		}
		return json.Marshal(map[string]string{"native": string(outcome.Native)})
	})
}

// gatewayNativeActionMethod resolves the authorized resource and the native
// registration on one cut. An instance method takes precedence over a
// transport method on that instance. Only a method in a namespace of the owner's
// driver kind matches and, where the owner names an instance, only one of that
// instance.
func gatewayNativeActionMethod(ctx context.Context, graphTree *tree.Tree, assets instanceAssets, cut *tree.TreeCut, action catalogv1.Action, claim catalogv1.Claims, owner life.Ref) (tree.MethodRef, life.Ref, error) {
	local := action.NativeMemberID
	ref := life.Ref{}
	if graphTree.Registry == nil || action.ResourceID == "" {
		return "", ref, fmt.Errorf("native action %s is not registered", local)
	}
	entries, err := gatewayListClaimedPortalCut(ctx, cut.ListResources, claim.Revision)
	if err != nil {
		return "", ref, err
	}
	var asset semreg.AssetID
	for _, row := range entries {
		if string(row.ResourceID) == action.ResourceID && string(row.AssetID) == action.Source.AssetID {
			asset = row.AssetID
			break
		}
	}
	changes, ok := graphTree.Registry.Since(0)
	if asset == "" || !ok {
		return "", ref, fmt.Errorf("native action %s is not registered", local)
	}
	owners := map[driver.NamespaceID]driver.DriverKind{}
	for _, entry := range cut.Roster() {
		owners[entry.Key] = entry.Owner
	}
	instanceMethods := map[tree.MethodRef]life.Ref{}
	transportMethods := map[tree.MethodRef]life.Ref{}
	for _, change := range changes {
		if change.Kind != tree.ChangeMethod {
			continue
		}
		descriptor, err := cut.Describe(ctx, change.Ref)
		if err != nil || descriptor.Withdrawn || descriptor.Local != local || owners[descriptor.Namespace] != owner.Driver {
			continue
		}
		parsed, err := tree.ParseKey(string(change.Ref))
		if err != nil || assets.of(life.Ref{Driver: parsed.Node.Driver, Instance: parsed.Node.Instance}) != asset {
			continue
		}
		if owner.Instance != "" && parsed.Node.Instance != owner.Instance {
			continue
		}
		level, err := parsed.Node.Level()
		if err != nil {
			continue
		}
		instance := life.Ref{Driver: parsed.Node.Driver, Instance: parsed.Node.Instance}
		switch level {
		case tree.LevelInstance:
			instanceMethods[change.Ref] = instance
		case tree.LevelTransport:
			transportMethods[change.Ref] = instance
		}
	}
	if len(instanceMethods) == 0 {
		instanceMethods = transportMethods
	}
	switch len(instanceMethods) {
	case 0:
		return "", ref, fmt.Errorf("native action %s is not registered", local)
	case 1:
		for method, instance := range instanceMethods {
			return method, instance, nil
		}
	}
	return "", ref, fmt.Errorf("native action %s matches more than one node", local)
}

// gatewayListCapturedPortalCut lists the captured cut itself. An unpinned
// listing answers from the newest cut, which a publication can replace after
// the capture or between two pages.
func gatewayListCapturedPortalCut(ctx context.Context, list func(context.Context, graph.ListRequest) (tree.ListResult, error), captured semreg.Digest) ([]graph.ResourceEntry, error) {
	pinned := func(ctx context.Context, request graph.ListRequest) (tree.ListResult, error) {
		request.CutID = &captured
		return list(ctx, request)
	}
	entries, err := gatewayListPortalCut(ctx, pinned, string(captured))
	if err == nil {
		// SemReg can still return the last page after a cancellation.
		err = ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// gatewayListClaimedPortalCut lists the cut that an action claims. It does not
// pin the claim: SemReg can still retain a superseded cut, and an action whose
// claim names one is stale. SemReg refuses the token of the next page, or a cut
// it dropped, with a revision conflict, which is the same stale claim.
func gatewayListClaimedPortalCut(ctx context.Context, list func(context.Context, graph.ListRequest) (tree.ListResult, error), claimed string) ([]graph.ResourceEntry, error) {
	entries, err := gatewayListPortalCut(ctx, list, claimed)
	if semreg.ErrorIdentifier(err) == semreg.RevisionConflict {
		return nil, catalogv1.ErrStale
	}
	return entries, err
}

// gatewayListPortalCut reads every resource page and refuses a page of another
// cut than the claimed one.
func gatewayListPortalCut(ctx context.Context, list func(context.Context, graph.ListRequest) (tree.ListResult, error), claimed string) ([]graph.ResourceEntry, error) {
	request := graph.ListRequest{PageSize: graph.MaxPageSize}
	seen := map[string]bool{}
	var entries []graph.ResourceEntry
	for {
		if seen[request.PageToken] {
			return nil, fmt.Errorf("portal catalog page repeated")
		}
		seen[request.PageToken] = true
		result, err := list(ctx, request)
		if err != nil {
			return nil, err
		}
		if string(result.Page.CutID) != claimed {
			return nil, catalogv1.ErrStale
		}
		entries = append(entries, result.Page.Resources...)
		if result.Page.NextPage == "" {
			return entries, nil
		}
		request.PageToken = result.Page.NextPage
	}
}

// gatewayInstanceAsset is the asset the host derives for one driver instance
// without a configured one.
func gatewayInstanceAsset(kind driver.DriverKind, instance driver.InstanceKey) semreg.AssetID {
	sum := sha256.Sum256([]byte(life.Ref{Driver: kind, Instance: instance}.ID()))
	return semreg.AssetID("asset:instance:" + hex.EncodeToString(sum[:8]))
}

// Capture evaluates each row after its cut. The composer's instant precedes the
// cut, so a publication between the two would be later than it.
func (s *gatewayPortalCatalogSource) Capture(time.Time) (catalogv1.Capture, error) {
	return s.captureFor(context.Background())
}

// gatewayPortalRequestSource is the catalog source of one HTTP request. The
// composer gives a source no context, so the request brings its own.
type gatewayPortalRequestSource struct {
	source *gatewayPortalCatalogSource
	ctx    context.Context
}

func (r gatewayPortalRequestSource) Capture(time.Time) (catalogv1.Capture, error) {
	return r.source.captureFor(r.ctx)
}

// captureFor is Capture with the served cut read under ctx.
func (s *gatewayPortalCatalogSource) captureFor(ctx context.Context) (catalogv1.Capture, error) {
	now := time.Now
	if s != nil && s.now != nil {
		now = s.now
	}
	resources, fields, diagnostics, err := s.CaptureDiagnostics(now)
	s.logDropped(diagnostics)
	// These packs are the domains this source serves. The composer does not
	// invent them, and a capture may add another admitted domain beside them.
	domains := registryPacks()
	served, servedErr := s.servedCapture(ctx)
	if servedErr != nil {
		log.Printf("portal catalog: served cut not read: %s", servedErr.Error())
	}
	return catalogv1.Capture{Domains: domains, Resources: append(resources, served.Resources...), Fields: fields, LensMembers: served.LensMembers}, err
}

// logDropped reports every dropped resource with its reason whenever the set
// changes, so a dropped resource is visible outside the diagnostics method.
func (s *gatewayPortalCatalogSource) logDropped(diagnostics []gatewayPortalCatalogDiagnostic) {
	if s == nil {
		return
	}
	encoded, err := json.Marshal(diagnostics)
	if err != nil {
		return
	}
	s.droppedMu.Lock()
	changed := s.dropped != string(encoded)
	s.dropped = string(encoded)
	s.droppedMu.Unlock()
	if !changed || len(diagnostics) == 0 {
		return
	}
	for _, d := range diagnostics {
		log.Printf("portal catalog: resource %q of asset %q not kept: %s (driver %q, manifest %q)", d.ResourceID, d.AssetID, d.Reason, d.DriverID, d.ManifestID)
	}
}

// CaptureDiagnostics is Capture plus one diagnostic for every resource the
// capture could not keep, so a dropped resource always carries its reason. now
// gives the instant of each row and is read after the cut of that row.
func (s *gatewayPortalCatalogSource) CaptureDiagnostics(now func() time.Time) ([]catalogv1.Resource, []catalogv1.Field, []gatewayPortalCatalogDiagnostic, error) {
	out := portalCapture{resources: []catalogv1.Resource{}, fields: []catalogv1.Field{}, diagnostics: []gatewayPortalCatalogDiagnostic{}}
	if s == nil {
		return out.resources, out.fields, out.diagnostics, nil
	}
	if s.contributions == nil || s.contributions.index == nil {
		return out.resources, out.fields, out.diagnostics, nil
	}
	graphTree := s.contributions.index.hostTree()
	if graphTree == nil {
		return out.resources, out.fields, out.diagnostics, nil
	}
	attribution := s.attribution()
	// A panel is the page of one instance, so its row comes from the asset of
	// that instance and from no other publisher of the pack.
	var rows []portalPanelRow
	for _, panel := range s.contributions.driverPanels() {
		descriptor := panel.descriptor
		if isMultiInverterPanel(descriptor) {
			continue
		}
		currents, err := hostSemanticCurrents(context.Background(), graphTree, descriptor.Requires.Packs[0], now,
			s.contributions.index.instanceAssets().of(panel.instance.ref))
		var failed *hostAssetFailure
		if errors.As(err, &failed) {
			out.drop(descriptor, failed.asset, portalDropEvaluationFailed)
		} else if err != nil {
			return out.resources, out.fields, out.diagnostics, err
		}
		for _, current := range currents {
			resource, reason := portalSnapshotResource(attribution.publishedIn(panel.instance.epoch), descriptor, current.Snapshot, current.Evaluation, current.Selections, current.Projection)
			if reason != "" {
				out.drop(descriptor, current.Snapshot.AssetID, reason)
				continue
			}
			rows = append(rows, portalPanelRow{panel: panel, resource: resource})
		}
	}
	out.addPanelRows(rows)
	return out.resources, out.fields, out.diagnostics, nil
}

// attribution captures what a capture needs to name a binding's driver: the
// source-to-driver resolution and the admitted descriptors. The composition
// does not supply a resolver yet, so a production capture keeps the
// single-source rule.
func (s *gatewayPortalCatalogSource) attribution() portalAttribution {
	if s == nil || s.drivers == nil || s.contributions == nil {
		return portalAttribution{}
	}
	return portalAttribution{drivers: s.drivers, accepted: s.contributions.snapshot().Accepted}
}

// gatewayPortalSourceDrivers resolves the driver that holds a source. The
// publication hub satisfies it.
type gatewayPortalSourceDrivers interface {
	Source(semreg.SourceID) (semhub.SourceInfo, bool)
}

var _ gatewayPortalSourceDrivers = (*semhub.Hub)(nil)

// gatewayPortalCatalogDiagnostic names a resource the catalog source did not
// keep and why. DriverID and ManifestID name the descriptor that asked for it.
type gatewayPortalCatalogDiagnostic struct {
	Domain     string `json:"domain"`
	AssetID    string `json:"asset_id"`
	ResourceID string `json:"resource_id"`
	DriverID   string `json:"driver_id"`
	ManifestID string `json:"manifest_id"`
	Reason     string `json:"reason"`
}

// Reasons a resource is not kept.
const (
	// The descriptor names no single pack, field or resource context.
	portalDropDescriptorUnusable = "descriptor_unusable"
	// A service instance names a binding the snapshot does not hold.
	portalDropBindingUnresolved = "binding_unresolved"
	// No source holds a complete current service and capability path.
	portalDropCapabilityUnbound = "capability_unbound"
	// One source holds several instances, or several owner or contributor
	// paths qualify and none is the owner's.
	portalDropCapabilityAmbiguous = "capability_ambiguous"
	// The asset holds several sources and the owner's source or the driver of
	// a path's source is not known.
	portalDropDriverUnresolved = "contributor_driver_unresolved"
	// The contributor that carries the capability has no admitted descriptor
	// for the resource.
	portalDropContributorUnadmitted = "contributor_unadmitted"
	// The snapshot's revisions or evaluation cannot be recorded.
	portalDropSourceIncomplete = "source_record_incomplete"
	// The publication cannot be evaluated at the instant of the read.
	portalDropEvaluationFailed = "evaluation_failed"
	// An earlier instance has the row of this resource context. The catalog
	// holds one resource of an id.
	portalDropResourceHeld = "resource_context_held"
)

type portalAttribution struct {
	drivers  gatewayPortalSourceDrivers
	accepted []contributionv1.AcceptedDescriptor
	// owner is the source the asset is declared with by the publication the
	// capture read the snapshot from. Only that source's path is the owner's
	// and is attributed to the descriptor the publication contributes; a
	// contributor admitted under the same driver is still a contributor.
	owner semreg.SourceID
	// epoch is the source epoch of the instance whose page asks. An asset that
	// several instances name holds a path of each of them.
	epoch semreg.SourceEpochID
}

// publishedIn names the source epoch of the instance behind the descriptor.
func (a portalAttribution) publishedIn(epoch semreg.SourceEpochID) portalAttribution {
	a.epoch = epoch
	return a
}

// ownedBy names the owner's source of the publication a snapshot was read
// from.
func (a portalAttribution) ownedBy(source semreg.SourceID) portalAttribution {
	a.owner = source
	return a
}

type portalCapture struct {
	resources   []catalogv1.Resource
	fields      []catalogv1.Field
	diagnostics []gatewayPortalCatalogDiagnostic
}

func (c *portalCapture) add(attribution portalAttribution, descriptor contributionv1.Manifest, snapshot semreg.Snapshot, evaluation any, selections any, projection any) {
	resource, reason := portalSnapshotResource(attribution, descriptor, snapshot, evaluation, selections, projection)
	if reason != "" {
		c.drop(descriptor, snapshot.AssetID, reason)
		return
	}
	c.resources = append(c.resources, resource)
}

// portalPanelRow is the row one driver page can show.
type portalPanelRow struct {
	panel    driverPanel
	resource catalogv1.Resource
}

// addPanelRows keeps one row of each resource context: that of the instance
// configured first among those that have one, or of its unlabelled instance
// where that one has a row too. rows are in configured order.
func (c *portalCapture) addPanelRows(rows []portalPanelRow) {
	kept := map[string]int{}
	for i, row := range rows {
		at, held := kept[row.resource.ID]
		if !held || row.panel.instance.unlabelledSiblingOf(rows[at].panel.instance) {
			kept[row.resource.ID] = i
		}
	}
	for i, row := range rows {
		if kept[row.resource.ID] == i {
			c.resources = append(c.resources, row.resource)
			continue
		}
		c.drop(row.panel.descriptor, semreg.AssetID(row.resource.Source.AssetID), portalDropResourceHeld)
	}
}

func (c *portalCapture) drop(descriptor contributionv1.Manifest, asset semreg.AssetID, reason string) {
	diagnostic := gatewayPortalCatalogDiagnostic{AssetID: string(asset), ResourceID: portalResourceContext(descriptor), DriverID: descriptor.Contributor.DriverID, ManifestID: descriptor.ManifestID, Reason: reason}
	if len(descriptor.Requires.Packs) == 1 {
		diagnostic.Domain = descriptor.Requires.Packs[0].ID
	}
	c.diagnostics = append(c.diagnostics, diagnostic)
}

// portalSnapshotCapture captures one asset snapshot for one descriptor.
func portalSnapshotCapture(attribution portalAttribution, descriptor contributionv1.Manifest, snapshot semreg.Snapshot, evaluation any, selections any, projection any) ([]catalogv1.Resource, []catalogv1.Field, []gatewayPortalCatalogDiagnostic) {
	out := portalCapture{resources: []catalogv1.Resource{}, fields: []catalogv1.Field{}, diagnostics: []gatewayPortalCatalogDiagnostic{}}
	out.add(attribution, descriptor, snapshot, evaluation, selections, projection)
	return out.resources, out.fields, out.diagnostics
}

func rawPortal(v any) (json.RawMessage, string) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, ""
	}
	return json.RawMessage(b), string(b)
}
func portalDigest(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func appendPortalSnapshot(resources []catalogv1.Resource, fields []catalogv1.Field, descriptor contributionv1.Manifest, snapshot semreg.Snapshot, evaluation any, selections any, projection any) ([]catalogv1.Resource, []catalogv1.Field) {
	r, f, _ := portalSnapshotCapture(portalAttribution{}, descriptor, snapshot, evaluation, selections, projection)
	return append(resources, r...), append(fields, f...)
}

func portalResourceContext(descriptor contributionv1.Manifest) string {
	if len(descriptor.Fields) == 0 {
		return ""
	}
	for _, group := range descriptor.Groups {
		if group.ID == descriptor.Fields[0].Group {
			return group.ResourceContext
		}
	}
	return ""
}

func portalSnapshotResource(attribution portalAttribution, descriptor contributionv1.Manifest, snapshot semreg.Snapshot, evaluation any, selections any, projection any) (catalogv1.Resource, string) {
	resourceID := portalResourceContext(descriptor)
	if len(descriptor.Requires.Packs) != 1 || resourceID == "" {
		return catalogv1.Resource{}, portalDropDescriptorUnusable
	}
	paths, reason := portalSnapshotPaths(snapshot, descriptor.Fields[0].ServiceRef, descriptor.Fields[0].CapabilityRef)
	if reason != "" {
		return catalogv1.Resource{}, reason
	}
	path, contributor, reason := attribution.choose(descriptor, resourceID, snapshot, paths)
	if reason != "" {
		return catalogv1.Resource{}, reason
	}
	source := portalSourceEnvelope(snapshot, evaluation, selections, projection)
	if source.SnapshotID == "" {
		return catalogv1.Resource{}, portalDropSourceIncomplete
	}
	source.BindingID = string(path.capability.BindingID)
	source.SourceEpoch = string(path.capability.SourceEpochID)
	source.DriverGeneration = path.generation
	return catalogv1.Resource{ID: resourceID, Domain: descriptor.Requires.Packs[0].ID, ServiceID: string(path.service.Definition.ID), CapabilityID: string(path.capability.Definition.ID), State: "CURRENT", Source: source, ContributionDriverID: contributor.driver, ContributionManifestID: contributor.manifest, ContributionManifestVersion: contributor.version}, ""
}

func portalSourceEnvelope(snapshot semreg.Snapshot, evaluation any, selections any, projection any) catalogv1.Source {
	snap, _ := rawPortal(snapshot)
	eval, evalText := rawPortal(evaluation)
	sels, _ := rawPortal(selections)
	proj, _ := rawPortal(projection)
	revisions, revisionText := rawPortal(snapshot.Revisions)
	if len(revisions) == 0 || len(evalText) == 0 {
		return catalogv1.Source{}
	}
	// A source snapshot is the complete fact/projection envelope.  Do not make
	// a second, lossy field table with null values or reconstructed quality.
	return catalogv1.Source{AssetID: string(snapshot.AssetID), SnapshotID: string(snapshot.SnapshotID), Revision: revisionText, EvaluationDigest: portalDigest(evaluation), Snapshot: snap, Evaluation: eval, Selections: sels, Projection: proj}
}

// portalPath is one source's complete current service and capability path.
type portalPath struct {
	source     semreg.SourceID
	service    semreg.ServiceInstance
	capability semreg.CapabilityInstance
	generation uint64
}

type portalContributor struct{ driver, manifest, version string }

// portalSnapshotPaths groups the service instances of the descriptor's
// definition by the source of their binding and returns each source's path.
// Within one source the rules are those of a single-source asset: exactly one
// service instance, exactly one capability instance on it, and a current
// binding and source epoch that agree with both.
func portalSnapshotPaths(snapshot semreg.Snapshot, serviceRef, capabilityRef contributionv1.DefinitionRef) ([]portalPath, string) {
	wantService, wantCapability := semanticRef(serviceRef), semanticRef(capabilityRef)
	bindingSource := make(map[semreg.NativeBindingID]semreg.SourceID, len(snapshot.Bindings))
	for _, binding := range snapshot.Bindings {
		if binding.AssetID != snapshot.AssetID {
			continue
		}
		if known, ok := bindingSource[binding.BindingID]; ok && known != binding.SourceID {
			return nil, portalDropBindingUnresolved
		}
		bindingSource[binding.BindingID] = binding.SourceID
	}
	services := make(map[semreg.SourceID][]semreg.ServiceInstance)
	for _, candidate := range snapshot.Services {
		if candidate.AssetID != snapshot.AssetID || candidate.Definition != wantService {
			continue
		}
		source, ok := bindingSource[candidate.BindingID]
		if !ok || source == "" {
			return nil, portalDropBindingUnresolved
		}
		services[source] = append(services[source], candidate)
	}
	sources := make([]semreg.SourceID, 0, len(services))
	for source := range services {
		sources = append(sources, source)
	}
	sort.Slice(sources, func(i, j int) bool { return sources[i] < sources[j] })
	paths := make([]portalPath, 0, len(sources))
	// A source that publishes an ambiguous path is invalid on its own; the
	// other sources still decide the resource.
	ambiguous := false
	for _, source := range sources {
		if len(services[source]) != 1 {
			ambiguous = true
			continue
		}
		path, reason := portalSourcePath(snapshot, source, services[source][0], wantCapability)
		if reason == portalDropCapabilityAmbiguous {
			ambiguous = true
			continue
		}
		if reason == "" {
			paths = append(paths, path)
		}
	}
	if len(paths) == 0 {
		if ambiguous {
			return nil, portalDropCapabilityAmbiguous
		}
		return nil, portalDropCapabilityUnbound
	}
	return paths, ""
}

func portalSourcePath(snapshot semreg.Snapshot, source semreg.SourceID, service semreg.ServiceInstance, wantCapability semreg.DefinitionRef) (portalPath, string) {
	var capability semreg.CapabilityInstance
	capabilityMatches := 0
	for _, candidate := range snapshot.Capabilities {
		if candidate.AssetID == snapshot.AssetID && candidate.Definition == wantCapability && candidate.ServiceInstance == service.InstanceID && candidate.BindingID == service.BindingID && candidate.SourceEpochID == service.SourceEpochID && candidate.DriverGeneration == service.DriverGeneration {
			capability, capabilityMatches = candidate, capabilityMatches+1
		}
	}
	if capabilityMatches > 1 {
		return portalPath{}, portalDropCapabilityAmbiguous
	}
	if capabilityMatches != 1 {
		return portalPath{}, portalDropCapabilityUnbound
	}
	generation, err := strconv.ParseUint(string(capability.DriverGeneration), 10, 64)
	if err != nil || generation == 0 {
		return portalPath{}, portalDropCapabilityUnbound
	}
	if service.BindingID == "" || service.SourceEpochID == "" || capability.BindingID == "" || capability.SourceEpochID == "" || service.BindingID != capability.BindingID || service.SourceEpochID != capability.SourceEpochID || service.DriverGeneration != capability.DriverGeneration {
		return portalPath{}, portalDropCapabilityUnbound
	}
	bindingMatches := 0
	for _, candidate := range snapshot.Bindings {
		if candidate.BindingID == capability.BindingID && candidate.AssetID == snapshot.AssetID && candidate.SourceID == source && candidate.SourceEpochID == capability.SourceEpochID && candidate.DriverGeneration == capability.DriverGeneration && candidate.State == semreg.BindingCurrent {
			bindingMatches++
		}
	}
	if bindingMatches != 1 {
		return portalPath{}, portalDropCapabilityUnbound
	}
	sourceMatches := 0
	for _, candidate := range snapshot.Sources {
		if candidate.SourceID == source && candidate.SourceEpochID == capability.SourceEpochID && candidate.State == semreg.SourceCurrent {
			sourceMatches++
		}
	}
	if sourceMatches != 1 {
		return portalPath{}, portalDropCapabilityUnbound
	}
	return portalPath{source: source, service: service, capability: capability, generation: generation}, ""
}

// choose keeps the owner's path, or the path of the one contributor whose
// binding carries the capability, and names the driver of that binding. The
// owner is the source the publication the snapshot was read from declares the
// asset with, compared by source and never by driver; its path is attributed
// to the descriptor that publication contributes, while a contributor's path
// is attributed to its own driver's admitted descriptor.
func (a portalAttribution) choose(descriptor contributionv1.Manifest, resourceID string, snapshot semreg.Snapshot, paths []portalPath) (portalPath, portalContributor, string) {
	owner := portalContributor{driver: descriptor.Contributor.DriverID, manifest: descriptor.ManifestID, version: descriptor.ManifestVersion}
	if a.epoch != "" {
		own := slices.DeleteFunc(slices.Clone(paths), func(path portalPath) bool { return path.capability.SourceEpochID != a.epoch })
		switch len(own) {
		case 0:
			return portalPath{}, portalContributor{}, portalDropCapabilityUnbound
		case 1:
			return own[0], owner, ""
		}
		return portalPath{}, portalContributor{}, portalDropCapabilityAmbiguous
	}
	if a.drivers == nil || a.owner == "" {
		// Without driver resolution or the owner's source only a
		// single-source asset can be attributed: its one source is the
		// descriptor's driver.
		if portalCurrentSources(snapshot) > 1 {
			return portalPath{}, portalContributor{}, portalDropDriverUnresolved
		}
		if len(paths) != 1 {
			return portalPath{}, portalContributor{}, portalDropCapabilityAmbiguous
		}
		return paths[0], owner, ""
	}
	drivers := make([]string, len(paths))
	ownerPath := -1
	for index, path := range paths {
		info, ok := a.drivers.Source(path.source)
		if !ok || info.Driver == "" {
			return portalPath{}, portalContributor{}, portalDropDriverUnresolved
		}
		drivers[index] = info.Driver
		if path.source == a.owner {
			ownerPath = index
		}
	}
	if ownerPath >= 0 {
		return paths[ownerPath], owner, ""
	}
	if len(paths) != 1 {
		return portalPath{}, portalContributor{}, portalDropCapabilityAmbiguous
	}
	contributor, ok := a.descriptorOf(drivers[0], descriptor, resourceID)
	if !ok {
		return portalPath{}, portalContributor{}, portalDropContributorUnadmitted
	}
	return paths[0], contributor, ""
}

// descriptorOf returns the one admitted descriptor of driver that declares the
// same pack, resource context, service and capability as descriptor.
func (a portalAttribution) descriptorOf(driver string, descriptor contributionv1.Manifest, resourceID string) (portalContributor, bool) {
	var found portalContributor
	matches := 0
	for _, accepted := range a.accepted {
		if accepted.Key.DriverID != driver || len(accepted.Manifest.Requires.Packs) != 1 || accepted.Manifest.Requires.Packs[0] != descriptor.Requires.Packs[0] {
			continue
		}
		groups := make(map[string]bool, len(accepted.Manifest.Groups))
		for _, group := range accepted.Manifest.Groups {
			if group.ResourceContext == resourceID {
				groups[group.ID] = true
			}
		}
		for _, field := range accepted.Manifest.Fields {
			if groups[field.Group] && field.ServiceRef == descriptor.Fields[0].ServiceRef && field.CapabilityRef == descriptor.Fields[0].CapabilityRef {
				found, matches = portalContributor{driver: accepted.Key.DriverID, manifest: accepted.Key.ManifestID, version: accepted.Key.ManifestVersion}, matches+1
				break
			}
		}
	}
	return found, matches == 1
}

// portalCurrentSources counts the distinct sources with a current epoch.
func portalCurrentSources(snapshot semreg.Snapshot) int {
	sources := make(map[semreg.SourceID]struct{}, len(snapshot.Sources))
	for _, source := range snapshot.Sources {
		if source.State == semreg.SourceCurrent {
			sources[source.SourceID] = struct{}{}
		}
	}
	return len(sources)
}
