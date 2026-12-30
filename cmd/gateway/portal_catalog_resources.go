package main

import (
	"cmp"
	"context"
	"log"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

// gatewayPortalCut is one retained cut of the host with everything that the
// catalog rows are read from. No row reads another cut.
type gatewayPortalCut struct {
	input       driver.SemanticInput
	ref         graph.CutRef
	at          time.Time
	entries     []graph.ResourceEntry
	snapshots   map[semreg.AssetID]semreg.Snapshot
	members     map[string][]catalogv1.LensMember
	catalog     *graph.Catalog
	attribution portalAttribution
	evaluated   map[semreg.AssetID]portalEvaluation
}

type portalEvaluation struct {
	view semreg.EvaluationView
	err  error
}

// readGatewayPortalCut reads the resource identities, the values and the lens
// members of the rows from one retained cut. A publication that follows the
// capture is served by the next read. When SemReg no longer retains the cut,
// there are no rows. A resource that a page asked for and that has no row is an
// omission of the capture.
func readGatewayPortalCut(ctx context.Context, graphTree *tree.Tree, contributions *gatewayPortalCatalogContributions, now func() time.Time, attribution portalAttribution) (catalogv1.Capture, error) {
	if graphTree == nil || contributions == nil {
		return catalogv1.Capture{}, nil
	}
	return readGatewayPortalInput(ctx, graphTree.SemanticInput(driver.Filter{}), graphTree.ListResources, contributions, now, attribution)
}

// portalCutInput keeps the refusal of a lens read whose cut SemReg no longer
// retains. The readers of the members and of the reports give no lens then, and
// a row without its lens would look complete.
type portalCutInput struct {
	driver.SemanticInput
	expired error
}

func (i *portalCutInput) RetrieveLens(ctx context.Context, cut graph.CutRef, request graph.LensRequest) (graph.LensResult, error) {
	if err := ctx.Err(); err != nil {
		return graph.LensResult{}, err
	}
	result, err := i.SemanticInput.RetrieveLens(ctx, cut, request)
	if semreg.ErrorIdentifier(err) == semreg.RevisionConflict {
		i.expired = err
	}
	return result, err
}

func readGatewayPortalInput(ctx context.Context, host driver.SemanticInput, list func(context.Context, graph.ListRequest) (tree.ListResult, error), contributions *gatewayPortalCatalogContributions, now func() time.Time, attribution portalAttribution) (catalogv1.Capture, error) {
	input := &portalCutInput{SemanticInput: host}
	captured, err := input.Capture(ctx, driver.Filter{})
	if err != nil {
		return catalogv1.Capture{}, err
	}
	at := now()
	entries, err := gatewayListCapturedPortalCut(ctx, list, captured.Ref.CutID)
	if err != nil {
		return catalogv1.Capture{}, err
	}
	accepted := contributions.snapshot().Accepted
	cut := &gatewayPortalCut{
		input: input, ref: captured.Ref, at: at, entries: entries,
		snapshots: make(map[semreg.AssetID]semreg.Snapshot, len(captured.Snapshots)),
		members:   gatewayPortalLensMembers(ctx, input, captured.Ref, accepted, contributions.index.catalog.Lenses()),
		catalog:   contributions.index.catalog, attribution: attribution,
		evaluated: map[semreg.AssetID]portalEvaluation{},
	}
	for _, snapshot := range captured.Snapshots {
		cut.snapshots[snapshot.AssetID] = snapshot
	}
	assets := contributions.index.instanceAssets()
	paged := map[contributionv1.DescriptorKey]bool{}
	var out portalCapture
	var rows []portalPanelRow
	for _, panel := range contributions.rowPanels() {
		paged[contributionv1.DescriptorKey{
			DriverID: panel.descriptor.Contributor.DriverID, ManifestID: panel.descriptor.ManifestID, ManifestVersion: panel.descriptor.ManifestVersion,
		}] = true
		rows = append(rows, cut.pageRows(ctx, panel, assets.of(panel.instance.ref), &out)...)
	}
	out.addPanelRows(rows)
	held := make(map[string]bool, len(out.resources))
	for _, row := range out.resources {
		held[row.ID] = true
	}
	targets := portalNamedTargets(accepted, entries, paged)
	for _, entry := range entries {
		descriptor, ok := gatewayDescriptorForResource(accepted, entry, paged)
		if !ok || !gatewayPortalResourceInLens(descriptor.Manifest, entry.ResourceID, entry.AssetID, cut.members) {
			continue
		}
		row, ok := gatewayResourceFromCut(ctx, cut, descriptor, entry)
		if !ok {
			continue
		}
		if held[row.ID] {
			out.drop(descriptor.Manifest, entry.AssetID, row.ID, portalDropResourceHeld)
			continue
		}
		row.SharedNativeMembers = targets[portalTargetOwner{descriptor.Key.DriverID, entry.AssetID}].shared(entry.ResourceID)
		out.resources = append(out.resources, row)
	}
	// A cancelled lens read leaves a report without a lens, so the rows of a
	// cancelled read are not served.
	if err := ctx.Err(); err != nil {
		return catalogv1.Capture{}, err
	}
	if input.expired != nil {
		return catalogv1.Capture{}, input.expired
	}
	return catalogv1.Capture{Resources: out.resources, LensMembers: cut.members, Omissions: out.diagnostics}, nil
}

// rowPanels lists the pages that rows are read for, in the order of their
// instances: those of driverPanels and those that have actions and no field.
func (c *gatewayPortalCatalogContributions) rowPanels() []driverPanel {
	panels := c.driverPanels()
	c.pagesMu.RLock()
	defer c.pagesMu.RUnlock()
	if len(c.pages) == 0 {
		return panels
	}
	for _, accepted := range c.snapshot().Accepted {
		if instance, ok := c.pages[accepted.Key.DriverID]; ok && instance.publication == accepted.Generation && len(accepted.Manifest.Fields) == 0 && len(accepted.Manifest.Actions) != 0 {
			panels = append(panels, driverPanel{descriptor: accepted.Manifest, instance: instance})
		}
	}
	slices.SortStableFunc(panels, func(a, b driverPanel) int { return cmp.Compare(a.instance.rank, b.instance.rank) })
	return panels
}

// pageRows gives a row to every resource of the cut on which the instance of
// the page publishes the service and the capability of a group. The row has the
// identity that the graph gives the resource. An instance without a publication
// of the pack has no row and no omission.
func (c *gatewayPortalCut) pageRows(ctx context.Context, panel driverPanel, asset semreg.AssetID, out *portalCapture) []portalPanelRow {
	page := panel.descriptor
	if len(page.Requires.Packs) != 1 {
		out.drop(page, asset, portalResourceContext(page), portalDropDescriptorUnusable)
		return nil
	}
	pack := page.Requires.Packs[0]
	snapshot, included := c.snapshots[asset]
	if !included {
		if slices.Contains(c.ref.NotIncluded, graph.NotIncludedAsset{AssetID: asset, Reason: graph.NotIncludedExcluded}) {
			out.drop(page, asset, portalResourceContext(page), portalDropAssetExcluded)
		}
		return nil
	}
	if !snapshotPublishes(snapshot, pack, panel.instance.epoch) {
		return nil
	}
	evaluated := c.evaluate(snapshot)
	if evaluated.err != nil {
		log.Printf("portal catalog: asset %q not evaluated: %s", asset, evaluated.err)
		out.drop(page, asset, portalResourceContext(page), portalDropEvaluationFailed)
		return nil
	}
	type boundResource struct {
		entry graph.ResourceEntry
		row   catalogv1.Resource
	}
	var bound []boundResource
	// named and targets are complete before a row is refused: a resource without a
	// row still has its readings, and a native method of the instance still acts on
	// it.
	named, targets := map[semreg.ResourceID]bool{}, portalNativeTargets{}
	// offered holds the contexts of the page that have a resource with their
	// service.
	offered := map[string]bool{}
	for _, entry := range c.entries {
		if entry.AssetID != asset {
			continue
		}
		for _, group := range c.askingGroups(panel, snapshot, entry) {
			named[entry.ResourceID] = true
			// The page can name a resource of another instance, which no method of
			// this one acts on.
			if instanceOwns(snapshot, panel.instance.epoch, entry.ResourceID) {
				targets.add(page, group, entry.ResourceID)
			}
		}
		row, contexts, reason := c.pageRow(panel, snapshot, entry)
		if len(contexts) == 0 {
			// A kind asks for each of its resources, so a sibling with the service
			// does not answer for this one.
			if c.pageAsksKind(page, snapshot, entry) && instanceIdentifies(snapshot, panel.instance.epoch, entry.ResourceID) {
				out.drop(page, asset, string(entry.ResourceID), portalDropCapabilityUnbound)
				offered[string(entry.ResourceID)] = true
			}
			continue
		}
		for _, resourceContext := range contexts {
			offered[resourceContext] = true
		}
		if reason != "" {
			out.drop(page, asset, string(entry.ResourceID), reason)
			continue
		}
		bound = append(bound, boundResource{entry, row})
	}
	var rows []portalPanelRow
	for _, resource := range bound {
		source, reason := c.rowSource(ctx, pack, resource.entry, named, snapshot, evaluated.view, resource.row.Source)
		if reason != "" {
			out.drop(page, asset, string(resource.entry.ResourceID), reason)
			continue
		}
		resource.row.Source, resource.row.SharedNativeMembers = source, targets.shared(resource.entry.ResourceID)
		rows = append(rows, portalPanelRow{panel: panel, resource: resource.row})
	}
	// A page can name several resources, such as the packs of one instance. Each
	// one that is not offered is an omission of its own, also beside a sibling
	// that has a row.
	for _, group := range page.Groups {
		if _, _, ok := portalGroupRefs(page, group.ID); ok && !offered[group.ResourceContext] {
			offered[group.ResourceContext] = true
			out.drop(page, asset, group.ResourceContext, portalDropCapabilityUnbound)
		}
	}
	return rows
}

// pageRow binds one resource to the groups of a page. offered holds the contexts
// of the groups whose service the instance of the page publishes on the
// resource. The row has one service and capability: those of the first group
// that binds, and every other group with the same pair.
func (c *gatewayPortalCut) pageRow(panel driverPanel, snapshot semreg.Snapshot, entry graph.ResourceEntry) (row catalogv1.Resource, offered []string, reason string) {
	page := panel.descriptor
	var service, capability contributionv1.DefinitionRef
	for _, group := range page.Groups {
		groupService, groupCapability, ok := portalGroupRefs(page, group.ID)
		if !ok || !portalContextSelects(c.catalog, snapshot, group.ResourceContext, groupService, entry) {
			continue
		}
		scoped := snapshot
		scoped.Services = instanceServices(snapshot, panel.instance.epoch, entry.ResourceID, groupService)
		if len(scoped.Services) == 0 {
			continue
		}
		offered = append(offered, group.ResourceContext)
		if !c.groupInLens(page, group.ID, entry) {
			reason = portalDropOutsideLens
			continue
		}
		if len(row.Groups) != 0 {
			if groupService == service && groupCapability == capability {
				row.Groups = append(row.Groups, group.ID)
			}
			continue
		}
		path, contributor, refusal := c.pagePath(panel, page, group.ResourceContext, scoped, groupService, groupCapability)
		if refusal != "" {
			reason = refusal
			continue
		}
		service, capability = groupService, groupCapability
		row = catalogv1.Resource{
			ID: string(entry.ResourceID), Domain: page.Requires.Packs[0].ID, ServiceID: service.ID, CapabilityID: capability.ID, State: "CURRENT",
			ContributionDriverID: contributor.driver, ContributionManifestID: contributor.manifest, ContributionManifestVersion: contributor.version,
			Source: catalogv1.Source{BindingID: string(path.capability.BindingID), SourceEpoch: string(path.capability.SourceEpochID), DriverGeneration: path.generation},
			Groups: []string{group.ID},
		}
	}
	if len(row.Groups) != 0 {
		reason = ""
	}
	return row, offered, reason
}

// instanceServices are the services of the definition that the instance with the
// source epoch publishes on the resource. An asset can hold the same service on
// other resources and from other instances.
func instanceServices(snapshot semreg.Snapshot, epoch semreg.SourceEpochID, resource semreg.ResourceID, service contributionv1.DefinitionRef) []semreg.ServiceInstance {
	return slices.DeleteFunc(slices.Clone(snapshot.Services), func(candidate semreg.ServiceInstance) bool {
		return candidate.Resource == nil || *candidate.Resource != resource || candidate.Definition != semanticRef(service) ||
			epoch != "" && candidate.SourceEpochID != epoch
	})
}

// askingGroups are the groups of a page that ask for the resource: by its
// identifier, or by a kind or a slot if the instance publishes the resource or the
// service on it, in any state of the service and the capability. A resource that has
// no row for its state is still one of the page. An identifier alone does not make
// the resource one of the instance: instanceOwns decides that.
func (c *gatewayPortalCut) askingGroups(panel driverPanel, snapshot semreg.Snapshot, entry graph.ResourceEntry) []string {
	var asking []string
	for _, group := range panel.descriptor.Groups {
		service, _, ok := portalGroupRefs(panel.descriptor, group.ID)
		if !ok || !portalContextSelects(c.catalog, snapshot, group.ResourceContext, service, entry) {
			continue
		}
		if group.ResourceContext == string(entry.ResourceID) || len(instanceServices(snapshot, panel.instance.epoch, entry.ResourceID, service)) != 0 ||
			group.ResourceContext == string(entry.Kind) && instanceIdentifies(snapshot, panel.instance.epoch, entry.ResourceID) {
			asking = append(asking, group.ID)
		}
	}
	return asking
}

// portalNativeTargets holds, for each native member that the actions of one owner
// call, the resources of the owner that the groups of those actions ask for. The dispatch of a
// native action selects a method of the instance and gives it no argument, so the
// method cannot tell several resources apart.
type portalNativeTargets map[string]map[semreg.ResourceID]bool

func (t portalNativeTargets) add(page contributionv1.Manifest, group string, resource semreg.ResourceID) {
	for _, action := range page.Actions {
		if action.Group != group || action.NativeMemberID == "" {
			continue
		}
		if t[action.NativeMemberID] == nil {
			t[action.NativeMemberID] = map[semreg.ResourceID]bool{}
		}
		t[action.NativeMemberID][resource] = true
	}
}

// shared lists the native members that act on the resource and on another one.
func (t portalNativeTargets) shared(resource semreg.ResourceID) []string {
	var members []string
	for member, resources := range t {
		if resources[resource] && len(resources) > 1 {
			members = append(members, member)
		}
	}
	slices.Sort(members)
	return members
}

// portalTargetOwner is what the dispatch knows of an action whose contributor has
// no page: the driver kind and the asset.
type portalTargetOwner struct {
	driver string
	asset  semreg.AssetID
}

// portalNamedTargets are the native targets of the contributions that are not a
// page in paged. They name their resources by identifier.
func portalNamedTargets(accepted []contributionv1.AcceptedDescriptor, entries []graph.ResourceEntry, paged map[contributionv1.DescriptorKey]bool) map[portalTargetOwner]portalNativeTargets {
	out := map[portalTargetOwner]portalNativeTargets{}
	for _, descriptor := range accepted {
		if paged[descriptor.Key] || len(descriptor.Manifest.Actions) == 0 {
			continue
		}
		for _, entry := range entries {
			owner := portalTargetOwner{descriptor.Key.DriverID, entry.AssetID}
			for _, group := range descriptor.Manifest.Groups {
				if group.ResourceContext != string(entry.ResourceID) {
					continue
				}
				if out[owner] == nil {
					out[owner] = portalNativeTargets{}
				}
				out[owner].add(descriptor.Manifest, group.ID, entry.ResourceID)
			}
		}
	}
	return out
}

// pageAsksKind reports that a group of the page asks for the resource kind of
// the entry.
func (c *gatewayPortalCut) pageAsksKind(page contributionv1.Manifest, snapshot semreg.Snapshot, entry graph.ResourceEntry) bool {
	if _, known := c.catalog.ResourceKindMembership(entry.Kind); !known || portalIdentifiesResource(snapshot, string(entry.Kind)) {
		return false
	}
	return slices.ContainsFunc(page.Groups, func(group contributionv1.Group) bool {
		_, _, ok := portalGroupRefs(page, group.ID)
		return ok && group.ResourceContext == string(entry.Kind)
	})
}

// instanceOwns reports that the instance with the source epoch publishes a service
// on the resource, in any state, or the resource itself. A resource that lost its
// service or its capability is still one of its instance.
func instanceOwns(snapshot semreg.Snapshot, epoch semreg.SourceEpochID, resource semreg.ResourceID) bool {
	return slices.ContainsFunc(snapshot.Services, func(service semreg.ServiceInstance) bool {
		return service.Resource != nil && *service.Resource == resource && (epoch == "" || service.SourceEpochID == epoch)
	}) || instanceIdentifies(snapshot, epoch, resource)
}

// instanceIdentifies reports that the instance with the source epoch publishes
// the resource: a qualified identity link of one of its bindings or the origin
// of the resource names it. An asset can hold resources of other instances.
func instanceIdentifies(snapshot semreg.Snapshot, epoch semreg.SourceEpochID, resource semreg.ResourceID) bool {
	return slices.ContainsFunc(snapshot.Resources, func(held semreg.Resource) bool {
		return held.ResourceID == resource && held.Origin.SourceEpochID != nil && *held.Origin.SourceEpochID == epoch
	}) || slices.ContainsFunc(snapshot.IdentityLinks, func(link semreg.IdentityLink) bool {
		return link.Resource != nil && *link.Resource == resource && link.State == semreg.LinkQualified &&
			slices.ContainsFunc(snapshot.Bindings, func(binding semreg.NativeBinding) bool {
				return binding.BindingID == link.BindingID && binding.SourceEpochID == epoch
			})
	})
}

func (c *gatewayPortalCut) pagePath(panel driverPanel, page contributionv1.Manifest, resourceContext string, scoped semreg.Snapshot, service, capability contributionv1.DefinitionRef) (portalPath, portalContributor, string) {
	paths, reason := portalSnapshotPaths(scoped, service, capability)
	if reason != "" {
		return portalPath{}, portalContributor{}, reason
	}
	path, contributor, reason := c.attribution.publishedIn(panel.instance.epoch).choose(page, resourceContext, scoped, paths)
	if reason == "" && !path.usable() {
		reason = portalDropCapabilityUnavailable
	}
	return path, contributor, reason
}

// groupInLens reports that the views of the group name no lens, or that the
// resource is in a lens that they name. The composer applies the same rule.
func (c *gatewayPortalCut) groupInLens(page contributionv1.Manifest, group string, entry graph.ResourceEntry) bool {
	member := catalogv1.LensMember{ResourceID: string(entry.ResourceID), AssetID: string(entry.AssetID)}
	named := false
	for _, view := range page.Views {
		if view.Group != group || view.Slot != "lens" || view.Lens == "" {
			continue
		}
		if slices.Contains(c.members[view.Lens], member) {
			return true
		}
		named = true
	}
	return !named
}

// evaluate gives the evaluation of the asset. It makes no report: a report of
// the whole asset can exceed the source keys that SemReg allows for one item,
// although the report of each row does not.
func (c *gatewayPortalCut) evaluate(snapshot semreg.Snapshot) portalEvaluation {
	evaluated, ok := c.evaluated[snapshot.AssetID]
	if !ok {
		var at semreg.EvaluationContext
		if at, evaluated.err = hostEvaluationContext(snapshot, c.at); evaluated.err == nil {
			evaluated.view, evaluated.err = semreg.EvaluateSnapshot(snapshot, at)
		}
		c.evaluated[snapshot.AssetID] = evaluated
	}
	return evaluated
}

// rowSource completes the source of a row with the snapshot of its asset, the
// evaluation of that snapshot and the report of the row itself.
func (c *gatewayPortalCut) rowSource(ctx context.Context, pack contributionv1.PackRef, entry graph.ResourceEntry, named map[semreg.ResourceID]bool, snapshot semreg.Snapshot, evaluation semreg.EvaluationView, binding catalogv1.Source) (catalogv1.Source, string) {
	report, err := c.rowReport(ctx, pack, entry, named, snapshot, semreg.NativeBindingID(binding.BindingID))
	if err != nil {
		log.Printf("portal catalog: resource %q of asset %q not reported: %s", entry.ResourceID, entry.AssetID, err)
		return catalogv1.Source{}, portalDropSourceIncomplete
	}
	source := portalSourceEnvelope(snapshot, evaluation, []semreg.Selection{}, report)
	if source.SnapshotID == "" {
		return catalogv1.Source{}, portalDropSourceIncomplete
	}
	// An action claims the cut of its row, and the dispatch compares it with the
	// newest one.
	source.Revision = string(c.ref.CutID)
	source.BindingID, source.SourceEpoch, source.DriverGeneration = binding.BindingID, binding.SourceEpoch, binding.DriverGeneration
	return source, ""
}

// rowReport is the target report of one row, with a lens read from the cut of
// the row. It is the report of a typed current read, unless the asset holds
// other resources of the same kind, other resources that the page asks for, which
// named holds, or resources that only another instance publishes. Then it leaves
// out the facts of those and of what is connected to them alone, and the lens is
// entered at the resource of the row if it holds a fact there. If the lens holds no fact that the
// report accounts for, the service that the row has on its resource enters it.
// binding is the one of the row.
func (c *gatewayPortalCut) rowReport(ctx context.Context, pack contributionv1.PackRef, entry graph.ResourceEntry, named map[semreg.ResourceID]bool, snapshot semreg.Snapshot, binding semreg.NativeBindingID) (projection.ProjectionReport, error) {
	siblings, foreign := map[semreg.ResourceID]bool{}, foreignResources(snapshot, binding)
	for _, other := range c.entries {
		if other.AssetID == entry.AssetID && other.ResourceID != entry.ResourceID && (other.Kind == entry.Kind || named[other.ResourceID] || foreign[other.ResourceID]) {
			siblings[other.ResourceID] = true
		}
	}
	own := snapshot
	if len(siblings) != 0 {
		row := map[semreg.ResourceID]bool{entry.ResourceID: true}
		mine, theirs := portalConnected(snapshot, row, siblings), portalConnected(snapshot, siblings, row)
		own.Facts = slices.DeleteFunc(slices.Clone(own.Facts), func(envelope semreg.FactEnvelope) bool {
			named := c.namedResources(envelope.Key)
			return !slices.ContainsFunc(named, func(id semreg.ResourceID) bool { return mine[id] }) &&
				slices.ContainsFunc(named, func(id semreg.ResourceID) bool { return theirs[id] })
		})
	}
	dispositions, packID := hostPackDispositions(own, pack), semreg.DefinitionID(pack.ID)
	var lens *graph.LensResult
	if len(siblings) != 0 {
		lens = hostTargetLens(ctx, c.input, c.ref, snapshot, packID, c.subjectDispositions(dispositions, entry.ResourceID))
	}
	if lens == nil {
		lens = hostTargetLens(ctx, c.input, c.ref, snapshot, packID, dispositions)
	}
	if lens == nil {
		// A service of a sibling, or of another binding, is not the one of the row.
		lens = retrieveReportLens(ctx, c.input, c.ref, snapshot, []semreg.DefinitionID{packID}, nil,
			slices.DeleteFunc(slices.Clone(snapshot.Services), func(service semreg.ServiceInstance) bool {
				return service.Resource == nil || *service.Resource != entry.ResourceID || service.BindingID != binding
			}))
	}
	requested := make([]projection.RequestedItem, 0, len(dispositions))
	for _, disposition := range dispositions {
		requested = append(requested, projection.RequestedItem{Kind: disposition.Kind, ItemID: disposition.ItemID})
	}
	// The target is the one of hostFactProjection.
	return semanticview.ProjectWithLens(snapshot, projection.ProjectionManifest{
		TargetID: semreg.TargetID("target:gateway-semantic-" + hostPackDomain(pack)), TargetVersion: "1.0.0", KernelVersion: semreg.ContractKernelV1,
		PackVersions: []semreg.PackRef{semanticPack(pack)}, MappingRevision: "1",
	}, requested, dispositions, lens)
}

// foreignResources are the resources of the asset that other sources publish and
// the source of the binding does not. An instance keeps its source over its
// epochs. A resource that no source publishes, such as one that only an operator
// declares, is not among them.
func foreignResources(snapshot semreg.Snapshot, binding semreg.NativeBindingID) map[semreg.ResourceID]bool {
	sources := make(map[semreg.NativeBindingID]semreg.SourceID, len(snapshot.Bindings))
	for _, held := range snapshot.Bindings {
		sources[held.BindingID] = held.SourceID
	}
	own, foreign := map[semreg.ResourceID]bool{}, map[semreg.ResourceID]bool{}
	published := func(resource semreg.ResourceID, source semreg.SourceID) {
		if source == sources[binding] {
			own[resource] = true
		} else {
			foreign[resource] = true
		}
	}
	for _, resource := range snapshot.Resources {
		if resource.Origin.SourceID != nil {
			published(resource.ResourceID, *resource.Origin.SourceID)
		}
	}
	for _, link := range snapshot.IdentityLinks {
		if source, held := sources[link.BindingID]; held && link.Resource != nil && link.State == semreg.LinkQualified {
			published(*link.Resource, source)
		}
	}
	maps.DeleteFunc(foreign, func(resource semreg.ResourceID, _ bool) bool { return own[resource] })
	return foreign
}

// namedResources are the resources that the dimensions of a key hold.
func (c *gatewayPortalCut) namedResources(key semreg.FactKey) []semreg.ResourceID {
	pack := semreg.PackRef{ID: key.PackID, Version: key.PackVersion}
	var named []semreg.ResourceID
	for _, dimension := range key.Dimensions {
		if dimension.Value.Text == nil {
			continue
		}
		element, known := c.catalog.PackEntry(semreg.DefinitionRef{Pack: pack, ID: dimension.ID, Version: pack.Version})
		if known && element.Dimension != nil && element.Dimension.Role == graph.RoleResource {
			named = append(named, semreg.ResourceID(*dimension.Value.Text))
		}
	}
	return named
}

// portalConnected is every resource that the qualified relations and the anchors
// of the asset connect to one of from without a resource of apart between them.
func portalConnected(snapshot semreg.Snapshot, from, apart map[semreg.ResourceID]bool) map[semreg.ResourceID]bool {
	edges := map[semreg.ResourceID][]semreg.ResourceID{}
	connect := func(a, b semreg.ResourceID) { edges[a], edges[b] = append(edges[a], b), append(edges[b], a) }
	for _, relation := range snapshot.Relations {
		if relation.State == semreg.LinkQualified {
			connect(relation.From, relation.To)
		}
	}
	for _, resource := range snapshot.Resources {
		if resource.Anchor.Parent != nil {
			connect(resource.ResourceID, *resource.Anchor.Parent)
		}
	}
	reached := maps.Clone(from)
	for next := slices.Collect(maps.Keys(from)); len(next) != 0; {
		id := next[0]
		next = next[1:]
		for _, other := range edges[id] {
			if !reached[other] && !apart[other] {
				reached[other] = true
				next = append(next, other)
			}
		}
	}
	return reached
}

// subjectDispositions keeps the source keys whose subject is the resource.
func (c *gatewayPortalCut) subjectDispositions(dispositions []projection.ProjectionDisposition, resource semreg.ResourceID) []projection.ProjectionDisposition {
	out := slices.Clone(dispositions)
	for i := range out {
		out[i].SourceKeys = slices.DeleteFunc(slices.Clone(out[i].SourceKeys), func(key semreg.FactKey) bool {
			named, ok := semanticview.FactSubject(c.catalog, key)
			return !ok || named != resource
		})
	}
	return out
}

// portalContextSelects reports that a resource context admits the resource. A
// context is the identifier of one resource, a resource kind of the catalog, or
// the presentation slot of the group. A slot is the subject word of the service
// of the group, such as inverter for pv.service.inverter, and tells nothing about
// the resource. The identifier stands first: a context that a resource of the
// asset has as its identifier is no kind and no slot, so it admits no sibling.
// Any other context is an identifier that this resource does not have, in
// whatever form the owner writes its identifiers.
func portalContextSelects(catalog *graph.Catalog, snapshot semreg.Snapshot, resourceContext string, service contributionv1.DefinitionRef, entry graph.ResourceEntry) bool {
	if resourceContext == string(entry.ResourceID) {
		return true
	}
	if portalIdentifiesResource(snapshot, resourceContext) {
		return false
	}
	if _, kind := catalog.ResourceKindMembership(semreg.DefinitionID(resourceContext)); kind {
		return resourceContext == string(entry.Kind)
	}
	return resourceContext != "" && resourceContext == service.ID[strings.LastIndex(service.ID, ".")+1:]
}

// portalIdentifiesResource reports that a resource of the asset, in any state,
// has the context as its identifier.
func portalIdentifiesResource(snapshot semreg.Snapshot, resourceContext string) bool {
	return slices.ContainsFunc(snapshot.Resources, func(resource semreg.Resource) bool { return string(resource.ResourceID) == resourceContext })
}

// portalGroupRefs selects the service and the capability of a group. Its first
// field wins, then its first action.
func portalGroupRefs(manifest contributionv1.Manifest, group string) (contributionv1.DefinitionRef, contributionv1.DefinitionRef, bool) {
	for _, field := range manifest.Fields {
		if field.Group == group && field.ServiceRef.ID != "" && field.CapabilityRef.ID != "" {
			return field.ServiceRef, field.CapabilityRef, true
		}
	}
	for _, action := range manifest.Actions {
		if action.Group == group && action.ServiceRef.ID != "" && action.CapabilityRef.ID != "" {
			return action.ServiceRef, action.CapabilityRef, true
		}
	}
	return contributionv1.DefinitionRef{}, contributionv1.DefinitionRef{}, false
}

// snapshotPublishes reports that the instance with the source epoch has a fact
// or a service of the pack in the asset. Other instances can share the asset. A
// derived fact belongs to the epochs that it is derived from. Without an epoch,
// every source counts.
func snapshotPublishes(snapshot semreg.Snapshot, pack contributionv1.PackRef, epoch semreg.SourceEpochID) bool {
	return slices.ContainsFunc(snapshot.Facts, func(envelope semreg.FactEnvelope) bool {
		return string(envelope.Key.PackID) == pack.ID && (epoch == "" || slices.ContainsFunc(envelope.Candidates, func(candidate semreg.FactCandidate) bool {
			if candidate.Derivation != nil {
				return slices.ContainsFunc(candidate.Derivation.Inputs, func(input semreg.DerivationInput) bool {
					return slices.ContainsFunc(input.SourcePaths, func(path semreg.SourcePathRef) bool { return path.SourceEpochID == epoch })
				})
			}
			return candidate.SourceEpochID != nil && *candidate.SourceEpochID == epoch
		}))
	}) || slices.ContainsFunc(snapshot.Services, func(service semreg.ServiceInstance) bool {
		return string(service.Definition.Pack.ID) == pack.ID && service.Availability != semreg.AvailabilityWithdrawn && (epoch == "" || service.SourceEpochID == epoch)
	})
}

// usable reports that the service and the capability can be used at the cut.
func (p portalPath) usable() bool {
	return p.service.Qualification == semreg.QualificationQualified && p.service.Availability == semreg.AvailabilityAvailable &&
		p.capability.Qualification == semreg.QualificationQualified && p.capability.Availability == semreg.AvailabilityAvailable
}
