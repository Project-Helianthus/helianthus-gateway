package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

var (
	errGatewayHookSurface  = errors.New("gateway driver hooks: surface is not open")
	errGatewayHookInstance = errors.New("gateway driver hooks: instance does not match the node")
	errGatewayHookLevel    = errors.New("gateway driver hooks: setup procedure is not on an instance or transport node")
)

// bindGatewayDriverHooks resolves the reserved hook names of a registry to
// the opened host. A nil portal leaves the portal hook unbound. The output
// hook is not bound.
func bindGatewayDriverHooks(registry *runtimecontrol.Registry, opened *gatewayHost, portal *gatewayPortalCatalogContributions) error {
	if registry == nil || opened == nil || opened.site == nil {
		return errGatewayHookSurface
	}
	return registry.BindHookSurfaces(gatewayDriverHookSurfaces(opened, portal))
}

func gatewayDriverHookSurfaces(opened *gatewayHost, portal *gatewayPortalCatalogContributions) map[runtimecontrol.HookName]runtimecontrol.Surface {
	graph := opened.site.Tree()
	surfaces := map[runtimecontrol.HookName]runtimecontrol.Surface{
		runtimecontrol.HookSemantic: gatewaySemanticSurface{site: opened.site},
		runtimecontrol.HookMCP:      gatewayMCPSurface{tree: graph},
		runtimecontrol.HookSetup:    gatewaySetupSurface{tree: graph},
		runtimecontrol.HookEvidence: gatewayEvidenceSurface{tree: graph},
	}
	if portal != nil && portal.registry != nil {
		surfaces[runtimecontrol.HookPortal] = gatewayPortalSurface{contributions: portal}
	}
	return surfaces
}

// gatewaySemanticSurface is the host runtime a registered driver publishes
// through. It is not a second publication hub.
type gatewaySemanticSurface struct {
	site *host.Site
}

func (s gatewaySemanticSurface) Hook() runtimecontrol.HookName { return runtimecontrol.HookSemantic }

// Runtime returns the host runtime the site started.
func (s gatewaySemanticSurface) Runtime() *runtime.Runtime {
	if s.site == nil {
		return nil
	}
	return s.site.Runtime()
}

// gatewayMCPSurface is the host tree whose namespace roster the MCP tools and
// the GraphQL namespace engine already read.
type gatewayMCPSurface struct {
	tree *tree.Tree
}

func (s gatewayMCPSurface) Hook() runtimecontrol.HookName { return runtimecontrol.HookMCP }

// Namespaces returns the namespaces captured from the host tree.
func (s gatewayMCPSurface) Namespaces(ctx context.Context) ([]tree.RosterEntry, error) {
	cut, err := captureHookTree(ctx, s.tree)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cut.Close() }()
	return cut.Roster(), nil
}

// gatewayPortalSurface publishes a driver's manifests and actions through the
// portal contribution registry.
type gatewayPortalSurface struct {
	contributions *gatewayPortalCatalogContributions
}

func (s gatewayPortalSurface) Hook() runtimecontrol.HookName { return runtimecontrol.HookPortal }

// Publish admits one generation of manifests for the named owner.
func (s gatewayPortalSurface) Publish(owner contributionv1.DriverGeneration, manifests []contributionv1.Manifest) error {
	if s.contributions == nil {
		return errGatewayHookSurface
	}
	return s.contributions.PublishGeneration(owner, manifests)
}

// Withdraw removes the manifests of one published generation.
func (s gatewayPortalSurface) Withdraw(owner contributionv1.DriverGeneration) bool {
	return s.contributions != nil && s.contributions.WithdrawGeneration(owner)
}

// Snapshot returns the accepted and quarantined manifests.
func (s gatewayPortalSurface) Snapshot() contributionv1.RegistrySnapshot {
	if s.contributions == nil {
		return contributionv1.RegistrySnapshot{}
	}
	return s.contributions.snapshot()
}

// driverPageDescriber is a driver factory that describes the Portal page of one
// of its instances.
type driverPageDescriber interface {
	PortalContribution(driver.InstanceKey) ([]byte, error)
}

// driverPage is the Portal page of one hosted instance. owner is the generation
// last offered to the registry, or nil once that is withdrawn, and accepted
// reports that the registry took it. The registry can hold a refused generation
// too, as a quarantine, so that one is withdrawn like any other. epoch and
// generation name the instance generation that was last handled. rank is the
// place of the instance in the configuration, in which the instances of the
// options come before the declared ones.
// contributor, when set, replaces the contributor the driver names. identities,
// when set, assigns it at every publication. described is the contributor of the
// last admissible description, digest the digest of that description, and
// current the description as published. generated is the last name the host
// generated for the page, and unnamed marks a page for which no name was free.
type driverPage struct {
	describer driverPageDescriber
	kind      driver.DriverKind
	key       driver.InstanceKey
	rank      int
	lens      string
	// option marks an instance of the options.
	option      bool
	contributor string
	identities  *driverPageIdentities
	described   string
	digest      string
	current     contributionv1.Manifest
	generated   string
	unnamed     bool
	// names holds the last publication of every manifest.
	names map[describedManifest]namedManifest
	// used holds every contributor under which the page was published.
	used       map[string]bool
	owner      *contributionv1.DriverGeneration
	accepted   bool
	epoch      life.SourceEpoch
	generation life.DriverGeneration
}

// describedManifest is a manifest as its driver names it.
type describedManifest struct{ contributor, id, version string }

// namedManifest is the contributor of a published manifest and the digest of
// the manifest as its driver describes it.
type namedManifest struct{ contributor, digest string }

func describedManifestOf(manifest contributionv1.Manifest) describedManifest {
	return describedManifest{manifest.Contributor.DriverID, manifest.ManifestID, manifest.ManifestVersion}
}

// followDriverPages publishes the page description of every running instance
// whose factory offers one, and withdraws it when the instance stops. factories
// are the drivers' own factories, without the host's wrappers. The returned
// channel closes after ctx ends and every published page is withdrawn.
func (opened *gatewayHost) followDriverPages(ctx context.Context, contributions *gatewayPortalCatalogContributions, factories []driver.Factory) <-chan struct{} {
	done := make(chan struct{})
	pages := map[life.InstanceID]*driverPage{}
	if contributions != nil {
		for _, instance := range opened.site.Runtime().Plan().Instances {
			for _, factory := range factories {
				describer, ok := factory.(driverPageDescriber)
				if ok && slices.Contains(factory.Descriptor().Kinds, instance.Ref.Driver) {
					pages[instance.Ref.ID()] = &driverPage{describer: describer, kind: instance.Ref.Driver, key: instance.Ref.Instance, rank: slices.Index(opened.configured, instance.Ref), option: opened.optionInstance(instance.Ref), lens: opened.portalLenses[instance.Ref]}
					break
				}
			}
		}
	}
	if len(pages) == 0 {
		close(done)
		return done
	}
	contributions.bindHostTree(opened.site.Tree())
	contributions.bindDrivers(factories)
	surface := gatewayPortalSurface{contributions: contributions}
	// The registry accepts only a later generation of one contributor, and the
	// host's generation starts again with every new source epoch.
	published := map[string]uint64{}
	withdraw := func(page *driverPage) {
		if page.owner != nil {
			if surface.Withdraw(*page.owner) {
				contributions.forgetDriverPage(page.owner.DriverID)
			}
			page.owner, page.accepted = nil, false
		}
	}
	go func() {
		defer close(done)
		defer func() {
			for _, page := range pages {
				withdraw(page)
			}
		}()
		identities := newDriverPageIdentities(pages, contributions.index)
		for _, page := range pages {
			page.identities = identities
		}
		for {
			catalog, changed := opened.site.WatchLifecycleCatalog()
			for _, status := range catalog.Drivers {
				page := pages[status.InstanceID]
				if page == nil {
					continue
				}
				if status.ObservedState != life.ObservedRunning && status.ObservedState != life.ObservedDegraded {
					withdraw(page)
					page.epoch, page.generation = "", 0
					continue
				}
				if status.Epoch == page.epoch && status.Generation == page.generation {
					continue
				}
				withdraw(page)
				page.epoch, page.generation = status.Epoch, status.Generation
				owner, err := publishDriverPage(surface, page, published)
				page.owner, page.accepted = &owner, err == nil
				if err != nil {
					log.Printf("portal page not published driver=%s: %v", status.InstanceID, err)
					identities.refused(page)
				}
				// A published page that inherits a name moves to it.
				for _, next := range identities.moved() {
					withdraw(next)
					next.contributor = next.described
					owner, err := next.publish(surface, next.current, published)
					next.owner, next.accepted = &owner, err == nil
					if err != nil {
						log.Printf("portal page not published driver=%s: %v", next.ref().ID(), err)
					}
				}
			}
			if identities.retry() {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-changed:
			}
		}
	}()
	return done
}

// optionInstance reports that the runtime list names ref by its instance key.
func (opened *gatewayHost) optionInstance(ref life.Ref) bool {
	return opened.declarations != nil && opened.declarations.refs[runtimecontrol.DriverID(ref.Instance)] == ref
}

// publishDriverPage publishes the description of one running instance with the
// generation of that instance.
func publishDriverPage(surface gatewayPortalSurface, page *driverPage, published map[string]uint64) (contributionv1.DriverGeneration, error) {
	page.unnamed = false
	manifest, err := page.manifest()
	if err != nil {
		return contributionv1.DriverGeneration{}, err
	}
	if page.identities != nil {
		// A description that is refused takes no contributor.
		digest, err := contributionv1.CanonicalDigest(manifest, surface.contributions.index)
		if err != nil {
			return contributionv1.DriverGeneration{}, err
		}
		page.described, page.digest = manifest.Contributor.DriverID, digest
		// One version of a manifest stays under one contributor, whatever its
		// size, so the registry finds a changed content. Unchanged content moves
		// to the described name once that has passed to the page.
		before, kept := page.names[describedManifestOf(manifest)]
		if kept && (before.digest != digest || !page.identities.available(page.described, page)) {
			page.contributor = before.contributor
		} else {
			page.contributor = page.identities.contributor(page, page.described, contributorRoom(manifest))
		}
		page.identities.changed(page)
	}
	return page.publish(surface, manifest, published)
}

// publish publishes an admissible description under the contributor of the page.
func (p *driverPage) publish(surface gatewayPortalSurface, described contributionv1.Manifest, published map[string]uint64) (contributionv1.DriverGeneration, error) {
	manifest := described
	if p.contributor != "" {
		manifest.Contributor.DriverID = p.contributor
	}
	id := manifest.Contributor.DriverID
	owner := contributionv1.DriverGeneration{DriverID: id, Generation: max(published[id]+1, uint64(p.generation))}
	published[id] = owner.Generation
	// A catalog read that sees the manifest also sees its instance.
	surface.contributions.rememberDriverPage(id, driverPageInstance{ref: p.ref(), rank: p.rank, option: p.option, epoch: semreg.SourceEpochID(p.epoch), generation: p.generation})
	if err := surface.Publish(owner, []contributionv1.Manifest{manifest}); err != nil {
		return owner, err
	}
	if p.names == nil {
		p.names, p.used = map[describedManifest]namedManifest{}, map[string]bool{}
	}
	p.names[describedManifestOf(described)], p.used[id], p.current = namedManifest{id, p.digest}, true, described
	return owner, nil
}

// gatewaySetupSurface calls a native procedure on an instance or transport
// node through the host tree. A semantic operation is not a setup procedure.
type gatewaySetupSurface struct {
	tree *tree.Tree
}

func (s gatewaySetupSurface) Hook() runtimecontrol.HookName { return runtimecontrol.HookSetup }

// Dispatch prepares, calls and returns the outcome of one native procedure.
// The node must be the instance or transport named by the key. A device node
// is refused before the procedure is prepared.
func (s gatewaySetupSurface) Dispatch(ctx context.Context, key driver.MemberKey, input []byte) (tree.Outcome, error) {
	path, err := hookNode(s.tree, key, true)
	if err != nil {
		return tree.Outcome{}, err
	}
	segment, err := tree.NativeSegment(key.Namespace, key.Local)
	if err != nil {
		return tree.Outcome{}, err
	}
	method := tree.Key{Node: path, Facet: tree.KeywordMethods, Domain: tree.KeywordNative, Segment: segment}
	cut, err := captureHookTree(ctx, s.tree)
	if err != nil {
		return tree.Outcome{}, err
	}
	defer func() { _ = cut.Close() }()
	prepared, err := s.tree.Prepare(ctx, cut.ID(), tree.MethodRef(method.String()), tree.Input{Encoded: append([]byte(nil), input...)})
	if err != nil {
		return tree.Outcome{}, err
	}
	receipt, err := s.tree.Call(ctx, prepared, tree.CallOptions{})
	if err != nil {
		return tree.Outcome{}, err
	}
	return s.tree.Outcome(ctx, receipt.ID)
}

// gatewayEvidenceSurface reads a diagnostic member from the host tree.
type gatewayEvidenceSurface struct {
	tree *tree.Tree
}

func (s gatewayEvidenceSurface) Hook() runtimecontrol.HookName { return runtimecontrol.HookEvidence }

// Read reads one native attribute. The member may sit on any node level.
func (s gatewayEvidenceSurface) Read(ctx context.Context, key driver.MemberKey) (tree.Value, error) {
	path, err := hookNode(s.tree, key, false)
	if err != nil {
		return tree.Value{}, err
	}
	segment, err := tree.NativeSegment(key.Namespace, key.Local)
	if err != nil {
		return tree.Value{}, err
	}
	attr := tree.Key{Node: path, Facet: tree.KeywordAttributes, Domain: tree.KeywordNative, Segment: segment}
	cut, err := captureHookTree(ctx, s.tree)
	if err != nil {
		return tree.Value{}, err
	}
	defer func() { _ = cut.Close() }()
	return cut.Read(ctx, tree.AttrRef(attr.String()), tree.ReadOptions{})
}

func captureHookTree(ctx context.Context, graph *tree.Tree) (*tree.TreeCut, error) {
	if graph == nil {
		return nil, errGatewayHookSurface
	}
	return graph.Capture(ctx, tree.CutOptions{})
}

func hookNode(graph *tree.Tree, key driver.MemberKey, procedure bool) (tree.NodePath, error) {
	if graph == nil {
		return tree.NodePath{}, errGatewayHookSurface
	}
	if err := key.Validate(); err != nil {
		return tree.NodePath{}, err
	}
	path, err := tree.ParseNodePath("/" + string(key.Node))
	if err != nil {
		return tree.NodePath{}, err
	}
	if procedure {
		level, err := path.Level()
		if err != nil {
			return tree.NodePath{}, err
		}
		if level != tree.LevelInstance && level != tree.LevelTransport {
			return tree.NodePath{}, errGatewayHookLevel
		}
	}
	if path.Instance != key.Instance {
		return tree.NodePath{}, fmt.Errorf("%w: %s", errGatewayHookInstance, key.Instance)
	}
	return path, nil
}
