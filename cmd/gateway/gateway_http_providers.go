package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticmetrics"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs"
)

// httpControlPlaneProviders retains the shared semantic provider and the
// handlers that consume it. The caller owns validation, routes and listeners.
type httpControlPlaneProviders struct {
	sharedSemanticProvider *hubSemanticSnapshotProvider
	queryHandler           http.Handler
	snapshotHandler        http.Handler
	subscriptionHandler    http.Handler
	mcpServer              *mcp.Server
	semanticMetrics        *gatewaySemanticMetrics
}

// newHTTPControlPlaneProviders composes registrations in startup order without
// mounting routes or opening listeners. Optional native providers remain optional.
func newHTTPControlPlaneProviders(
	cfg ebusgateway.Config,
	builder *graphql.Builder,
	hub *graphql.BroadcastHub,
	semanticProvider graphql.SemanticProvider,
	modbusProvider mcp.ModbusV1Provider,
	busObservability *ebusgateway.BusObservabilityStore,
	watchSummaryProvider mcp.WatchSummaryProvider,
	ebusSourceProvider func() (byte, bool),
	buildInfo gatewayBuildInfo,
	daemonUpdatesAvailable func() bool,
	runtimeControl *gatewayRuntimeControl,
) (*httpControlPlaneProviders, error) {
	sharedSemanticProvider := newGatewaySemanticSnapshotProvider(runtimeControl)
	serveManagedInstanceAssets(sharedSemanticProvider, gatewayComposedSurfaceState.Load())
	if err := installGatewaySemanticOperationRoute(builder); err != nil {
		return nil, err
	}
	queryHandler, snapshotHandler, subscriptionHandler, mcpServer, err := newHTTPControlPlaneSemanticHandlers(builder, hub, sharedSemanticProvider)
	if err != nil {
		return nil, err
	}
	// The scrape route reads the same provider instance as GraphQL, MCP and
	// Portal; its transport exposition stays owned by the bus store.
	// The directory is the host state directory when the host is open, and
	// empty otherwise so a server that did not open the host does not create
	// a store.
	stateDir := gatewayComposedStateDir()
	semanticMetrics, err := newGatewaySemanticMetrics(sharedSemanticProvider, gatewaySemanticMetricRegistry())
	if err != nil {
		return nil, err
	}
	if graphTree := gatewayComposedTree(); graphTree != nil {
		semanticMetrics.tree = graphTree
	}
	if stateDir != "" {
		if gatewayMetricStoreBeforeHold != nil {
			gatewayMetricStoreBeforeHold(stateDir)
		}
		slots, holdErr := holdGatewayMetricStore(stateDir)
		if holdErr != nil {
			log.Printf("semantic metric store: %s", holdErr.Error())
			semanticMetrics.adopt(semanticmetrics.Registry{StoreError: holdErr.Error(), StoreDirectory: stateDir})
		} else {
			registry := slots.Export()
			registry.StoreDirectory = stateDir
			semanticMetrics.adopt(registry)
			semanticMetrics.slots = slots
			followGatewaySemanticSlots(semanticMetrics)
		}
	}
	if err := mcpServer.SetServerVersion(buildInfo.ReleaseVersion); err != nil {
		return nil, fmt.Errorf("configure MCP build identity: %w", err)
	}
	if err := registerRuntimeControlMCPTools(mcpServer, runtimeControl); err != nil {
		return nil, fmt.Errorf("register runtime control MCP tools: %w", err)
	}
	mcp.RegisterModbusV1Tools(mcpServer, modbusProvider)
	mcpServer.SetAdmittedRPCSourceProvider(ebusSourceProvider)
	status := &adapterInstanceStatus{}
	if surface := gatewayComposedSurfaceState.Load(); surface != nil && surface.adapterStatus != nil {
		status = surface.adapterStatus
	}
	mcpServer.SetStatusProvider(newMCPRuntimeStatusProviderForControl(semanticProvider, ebusSourceProvider, buildInfo, daemonUpdatesAvailable, status.lifecycle, status.condition))
	if busObservability != nil {
		mcpServer.SetBusObservabilityProvider(newMCPBusObservabilityProvider(busObservability))
	}
	if watchSummaryProvider != nil {
		mcpServer.SetWatchSummaryProvider(watchSummaryProvider)
	}
	mcpServer.SetSemanticProvider(newMCPSemanticProvider(semanticProvider))

	return &httpControlPlaneProviders{
		sharedSemanticProvider: sharedSemanticProvider,
		queryHandler:           queryHandler,
		snapshotHandler:        snapshotHandler,
		subscriptionHandler:    subscriptionHandler,
		mcpServer:              mcpServer,
		semanticMetrics:        semanticMetrics,
	}, nil
}

// gatewayComposedSurface is the host tree and state directory the HTTP and
// remote graph surfaces read at request time. M2M is built before the control
// plane starts, so the reads consult this holder instead of a constructor
// argument.
type gatewayComposedSurface struct {
	tree          *tree.Tree
	stateDir      string
	declarations  *declaredInstanceSnapshots
	adapterStatus *adapterInstanceStatus
}

var (
	gatewayComposedSurfaceState atomic.Pointer[gatewayComposedSurface]
	gatewayMetricStoreHold      atomic.Pointer[semanticmetrics.SlotFileStore]
	// gatewayMetricStoreBeforeHold runs after the registry is loaded and
	// before the lock is taken again. A test takes the lock in that interval.
	gatewayMetricStoreBeforeHold func(directory string)
)

func gatewayComposedTree() *tree.Tree {
	surface := gatewayComposedSurfaceState.Load()
	if surface == nil {
		return nil
	}
	return surface.tree
}

func gatewayComposedStateDir() string {
	surface := gatewayComposedSurfaceState.Load()
	if surface == nil {
		return ""
	}
	return surface.stateDir
}

// bindGatewayComposedSurfaces publishes the opened host to the catalog source,
// the semantic index, the action admission and the request-time holder.
func bindGatewayComposedSurfaces(opened *gatewayHost, source catalogv1.SourceCapture, adapter ...*adapterInstanceStatus) {
	surface := &gatewayComposedSurface{}
	if len(adapter) != 0 {
		surface.adapterStatus = adapter[0]
	}
	if opened == nil || opened.site == nil || opened.site.Tree() == nil {
		if opened != nil && opened.site == nil {
			// The host that did not open still declares its instances.
			surface.declarations = opened.declarations
		}
		gatewayComposedSurfaceState.Store(surface)
		return
	}
	graphTree := opened.site.Tree()
	if concrete, ok := source.(*gatewayPortalCatalogSource); ok && concrete != nil {
		if contributions := concrete.PortalCatalogContributions(); contributions != nil {
			var assets instanceAssets
			if opened.declarations != nil {
				assets = opened.declarations.assets
			}
			contributions.bindInstanceAssets(assets)
			contributions.bindHostTree(graphTree)
			admission := newGatewayHostActionAdmission(graphTree, opened.site.Snapshot)
			admission.assets = assets
			contributions.bindActionAdmission(admission, admission)
		}
		concrete.bindServedCut(func(ctx context.Context) (catalogv1.Capture, error) {
			return gatewayServedPortalCapture(ctx, graphTree, concrete.PortalCatalogContributions())
		})
	}
	surface.tree, surface.stateDir, surface.declarations = graphTree, opened.stateDir, opened.declarations
	gatewayComposedSurfaceState.Store(surface)
}

// managedInstanceCapture is the process hub with the assets of the managed
// driver instances beside it. Those instances publish to the host, so their
// assets are read from the host cut. CaptureServed reads the hub alone: the
// scrape reads the host publications through the transport store.
type managedInstanceCapture struct {
	*semhub.Hub
	tree      *tree.Tree
	snapshot  func(life.Ref) (life.Status, error)
	instances map[semreg.AssetID][]life.Ref
}

// serveManagedInstanceAssets adds the assets of the configured managed driver
// instances to the shared provider. Without such an instance the provider keeps
// the process hub.
func serveManagedInstanceAssets(provider *hubSemanticSnapshotProvider, surface *gatewayComposedSurface) {
	hub, ok := provider.hub.(*semhub.Hub)
	if !ok || surface == nil || surface.tree == nil || surface.declarations == nil {
		return
	}
	// Instances that name one configured asset are separate sources of it.
	instances := map[semreg.AssetID][]life.Ref{}
	for _, ref := range surface.declarations.refs {
		if string(ref.Driver) == managedHostKind() {
			asset := surface.declarations.assets.of(ref)
			instances[asset] = append(instances[asset], ref)
		}
	}
	if len(instances) != 0 {
		provider.hub = &managedInstanceCapture{Hub: hub, tree: surface.tree, snapshot: surface.declarations.snapshot, instances: instances}
	}
}

// serves reports that the asset belongs to a managed driver instance.
func (c *managedInstanceCapture) serves(id semreg.AssetID) bool {
	if c == nil {
		return false
	}
	_, managed := c.instances[id]
	return managed
}

// AssetIDs adds the asset of every enabled instance to the hub's selection.
func (c *managedInstanceCapture) AssetIDs() []semreg.AssetID {
	ids := slices.DeleteFunc(c.Hub.AssetIDs(), func(id semreg.AssetID) bool {
		_, managed := c.instances[id]
		return managed
	})
	for id, refs := range c.instances {
		if slices.ContainsFunc(refs, func(ref life.Ref) bool {
			status, err := c.snapshot(ref)
			return err == nil && status.Enabled
		}) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// Capture evaluates the hub assets and the instance assets at one instant. The
// host cut is taken first, so that instant is never before a publication in it.
func (c *managedInstanceCapture) Capture(ctx context.Context, ids []semreg.AssetID, now func() time.Time) (semhub.CoherentCapture, error) {
	var fromHub, fromHost []semreg.AssetID
	for _, id := range ids {
		if _, managed := c.instances[id]; managed {
			fromHost = append(fromHost, id)
		} else {
			fromHub = append(fromHub, id)
		}
	}
	if len(fromHost) == 0 {
		return captureHubAssets(ctx, c.Hub, ids, now)
	}
	if len(ids) > 32 {
		return semhub.CoherentCapture{}, &semreg.Error{ID: semreg.BoundsExceeded}
	}
	filter := driver.Filter{Assets: fromHost}
	cut, err := c.tree.SemanticInput(filter).Capture(ctx, filter)
	if err != nil {
		return semhub.CoherentCapture{}, err
	}
	var at time.Time
	sample := func() time.Time { at = now(); return at }
	var capture semhub.CoherentCapture
	if len(fromHub) != 0 {
		capture, err = captureHubAssets(ctx, c.Hub, fromHub, sample)
	} else {
		sample()
		capture.EvaluatedAt = hostWallPoint(at)
		capture.Metadata, err = packs.NewMetadataRegistry()
	}
	if err != nil {
		return semhub.CoherentCapture{}, err
	}
	published := make(map[semreg.AssetID]semreg.Snapshot, len(cut.Snapshots))
	for _, snapshot := range cut.Snapshots {
		published[snapshot.AssetID] = snapshot
	}
	seen := make(map[semreg.AssetID]bool, len(fromHost))
	for _, id := range fromHost {
		if seen[id] {
			return semhub.CoherentCapture{}, &semreg.Error{ID: semreg.InvalidValue}
		}
		seen[id] = true
		snapshot, ok := published[id]
		capture.Assets = append(capture.Assets, managedInstanceAssetAt(id, snapshot, ok, at))
	}
	return capture, ctx.Err()
}

// CaptureServed is the hub's own read, with captureHubAssets' rule for a
// publication that cannot be evaluated.
func (c *managedInstanceCapture) CaptureServed(ctx context.Context, now func() time.Time) (semhub.CoherentCapture, error) {
	capture, err := c.Hub.CaptureServed(ctx, now)
	if semreg.ErrorIdentifier(err) != semreg.InvalidTime {
		return capture, err
	}
	return captureEachHubAsset(ctx, c.Hub, c.Hub.AssetIDs(), now)
}

// captureHubAssets reads a hub selection in one capture. The hub refuses the
// whole selection when the instant precedes one publication, which happens
// after a backward step of the wall clock. Each asset is then read alone.
func captureHubAssets(ctx context.Context, hub semanticHubCapture, ids []semreg.AssetID, now func() time.Time) (semhub.CoherentCapture, error) {
	capture, err := hub.Capture(ctx, ids, now)
	if semreg.ErrorIdentifier(err) != semreg.InvalidTime {
		return capture, err
	}
	return captureEachHubAsset(ctx, hub, ids, now)
}

// captureEachHubAsset reads every asset at one instant and withholds only those
// whose publication is later than it.
func captureEachHubAsset(ctx context.Context, hub semanticHubCapture, ids []semreg.AssetID, now func() time.Time) (semhub.CoherentCapture, error) {
	at := now()
	metadata, err := packs.NewMetadataRegistry()
	if err != nil {
		return semhub.CoherentCapture{}, err
	}
	out := semhub.CoherentCapture{Metadata: metadata, EvaluatedAt: hostWallPoint(at)}
	for _, id := range ids {
		one, err := hub.Capture(ctx, []semreg.AssetID{id}, func() time.Time { return at })
		switch {
		case semreg.ErrorIdentifier(err) == semreg.InvalidTime:
			out.Assets = append(out.Assets, semhub.CapturedAsset{AssetID: id, UnavailableReason: "semantic.read.reason.publication_withheld"})
		case err != nil:
			return semhub.CoherentCapture{}, err
		default:
			out.Assets = append(out.Assets, one.Assets...)
		}
	}
	return out, nil
}

func hostWallPoint(at time.Time) semreg.TimePoint {
	return semreg.TimePoint{UnixNanoseconds: semreg.Int64(strconv.FormatInt(at.UnixNano(), 10)), ClockID: "clock.utc", UncertaintyNS: "0"}
}

// managedInstanceAssetAt applies the admission rules of the hub to one host
// publication. A stopped instance has no current source and is withdrawn. A
// publication that cannot be evaluated at the instant is withheld alone.
func managedInstanceAssetAt(id semreg.AssetID, snapshot semreg.Snapshot, published bool, at time.Time) semhub.CapturedAsset {
	asset := semhub.CapturedAsset{AssetID: id}
	if !published {
		asset.UnavailableReason = "semantic.read.reason.snapshot_unavailable"
		return asset
	}
	asset.SourceAdmitted = slices.ContainsFunc(snapshot.Sources, func(source semreg.SourceDescriptor) bool {
		return source.State == semreg.SourceCurrent
	})
	if !asset.SourceAdmitted {
		asset.UnavailableReason = "semantic.read.reason.source_unavailable"
		return asset
	}
	asset.ReadAdmitted = true
	if asset.PublicAdmitted = publicEvidenceOnly(reflect.ValueOf(snapshot)); !asset.PublicAdmitted {
		asset.UnavailableReason = "semantic.read.reason.publication_withheld"
		return asset
	}
	evaluationContext, err := hostEvaluationContext(snapshot, at)
	if err != nil {
		asset.UnavailableReason = "semantic.read.reason.publication_withheld"
		return asset
	}
	evaluation, err := semreg.EvaluateSnapshot(snapshot, evaluationContext)
	if err != nil {
		asset.UnavailableReason = "semantic.read.reason.publication_withheld"
		return asset
	}
	asset.Snapshot, asset.Evaluation = &snapshot, &evaluation
	return asset
}

// publicEvidenceOnly reports that every evidence reference in the value is
// public or carries metadata alone, as the hub requires of its own captures.
func publicEvidenceOnly(value reflect.Value) bool {
	if value.Type() == reflect.TypeFor[semreg.EvidenceRef]() {
		evidence := value.Interface().(semreg.EvidenceRef)
		return evidence.Access == semreg.EvidenceAccessPublic || evidence.Redaction == semreg.RedactionMetadataOnly
	}
	switch value.Kind() {
	case reflect.Pointer, reflect.Interface:
		return value.IsNil() || publicEvidenceOnly(value.Elem())
	case reflect.Struct:
		for i := range value.NumField() {
			if !publicEvidenceOnly(value.Field(i)) {
				return false
			}
		}
	case reflect.Slice, reflect.Array:
		for i := range value.Len() {
			if !publicEvidenceOnly(value.Index(i)) {
				return false
			}
		}
	}
	return true
}

// resetGatewayComposedSurfaces drops the holder and releases the metric lock.
func resetGatewayComposedSurfaces() {
	gatewayComposedSurfaceState.Store(nil)
	closeGatewayMetricStore()
}

// holdGatewayMetricStore opens the store of the running gateway and returns it
// read under the lock that stays held until shutdown.
func holdGatewayMetricStore(directory string) (*semanticmetrics.O21SlotStore, error) {
	persistence, err := semanticmetrics.NewSlotFileStore(directory, gatewaySemanticMetricTarget)
	if err != nil {
		return nil, err
	}
	held := false
	defer func() {
		if !held {
			_ = persistence.Close()
		}
	}()
	store, err := semanticmetrics.O21Open(persistence, gatewaySemanticMetricTarget)
	if errors.Is(err, fs.ErrNotExist) {
		store, err = semanticmetrics.O21Create(persistence, gatewaySemanticMetricTarget)
	}
	if err != nil {
		return nil, err
	}
	if err := store.Revalidate(gatewaySemanticMetricTarget, store.Export().Bindings); err != nil {
		return nil, err
	}
	if !gatewayMetricStoreHold.CompareAndSwap(nil, persistence) {
		return nil, errors.New("semantic metric store already held")
	}
	held = true
	return store, nil
}

// closeGatewayMetricStore ends the slot task, then releases the store.
func closeGatewayMetricStore() {
	if task := gatewayMetricSlotFollower.Swap(nil); task != nil {
		task.stop()
	}
	if store := gatewayMetricStoreHold.Swap(nil); store != nil {
		_ = store.Close()
	}
}

// gatewaySemanticGraphQueryHandler puts the host tree on each local GraphQL
// request. An unbound host leaves the request unchanged.
func gatewaySemanticGraphQueryHandler(next http.Handler) http.Handler {
	if next == nil {
		return nil
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if graphTree := gatewayComposedTree(); graphTree != nil {
			r = r.WithContext(graphql.WithSemanticGraph(r.Context(), graphTree))
		}
		next.ServeHTTP(w, r)
	})
}

func gatewayRemoteSemanticHandler(pinned http.Handler, allowed map[string]struct{}, pv, storage, evse func(context.Context, string) (json.RawMessage, bool)) (http.Handler, error) {
	if pinned == nil {
		return nil, errors.New("M2M GraphQL handler configuration is invalid")
	}
	if allowed == nil {
		allowed = map[string]struct{}{}
	}
	published := allowed
	return m2mgraphql.NewHandler(m2mgraphql.Config{
		AllowedAssets:          allowed,
		SemanticPVCurrent:      pv,
		SemanticStorageCurrent: storage,
		SemanticEVSECurrent:    evse,
		SemanticResources: func(ctx context.Context, variables map[string]any) (json.RawMessage, error) {
			return gatewaySemanticResourcesScoped(ctx, variables, published)
		},
		SemanticTraversal: func(ctx context.Context, variables map[string]any) (json.RawMessage, error) {
			return gatewaySemanticTraversalScoped(ctx, variables, published)
		},
		SemanticLens: func(ctx context.Context, variables map[string]any) (json.RawMessage, error) {
			return gatewaySemanticLensScoped(ctx, variables, published)
		},
		SemanticElementCatalog: gatewaySemanticElementCatalogRead,
	})
}

func gatewaySemanticResourcesScoped(ctx context.Context, variables map[string]any, allowed map[string]struct{}) (json.RawMessage, error) {
	graphTree, err := gatewayGraphTree()
	if err != nil {
		return nil, err
	}
	var request graph.ListRequest
	if err := gatewayGraphDecode(variables, &request); err != nil {
		return nil, gatewayGraphCode(err)
	}
	result, err := graphTree.ListResources(ctx, request)
	record := gatewayGraphResourceList{result.Page, result.NotIncluded}
	if err == nil && allowed != nil {
		index, indexErr := gatewayGraphAssetIndex(ctx, graphTree, result.Page.CutID)
		if indexErr != nil {
			return gatewayGraphFinish(gatewayGraphResourceList{}, indexErr)
		}
		record = gatewayScopeResourceList(record, allowed, index)
	}
	return gatewayGraphFinish(record, err)
}

func gatewaySemanticTraversalScoped(ctx context.Context, variables map[string]any, allowed map[string]struct{}) (json.RawMessage, error) {
	graphTree, err := gatewayGraphTree()
	if err != nil {
		return nil, err
	}
	var request graph.TraversalRequest
	if err := gatewayGraphDecode(variables, &request); err != nil {
		return nil, gatewayGraphCode(err)
	}
	result, err := graphTree.Traverse(ctx, request)
	record := gatewayGraphTraversal{result.Page, result.NotIncluded}
	if err == nil && allowed != nil {
		index, indexErr := gatewayGraphAssetIndex(ctx, graphTree, result.Page.CutID)
		if indexErr != nil {
			return gatewayGraphFinish(gatewayGraphTraversal{}, indexErr)
		}
		record = gatewayScopeTraversal(record, allowed, index)
	}
	return gatewayGraphFinish(record, err)
}

func gatewaySemanticLensScoped(ctx context.Context, variables map[string]any, allowed map[string]struct{}) (json.RawMessage, error) {
	graphTree, err := gatewayGraphTree()
	if err != nil {
		return nil, err
	}
	var request graph.LensRequest
	if err := gatewayGraphDecode(variables, &request); err != nil {
		return nil, gatewayGraphCode(err)
	}
	result, err := graphTree.RetrieveLens(ctx, request)
	if err == nil && allowed != nil {
		index, indexErr := gatewayGraphAssetIndex(ctx, graphTree, result.Cut.CutID)
		if indexErr != nil {
			return gatewayGraphFinish(graph.LensResult{}, indexErr)
		}
		result = gatewayScopeLens(result, allowed, index)
	}
	return gatewayGraphFinish(result, err)
}

// gatewayGraphAssetIndex lists every resource of the cut the caller just
// served, so a resource id on another page can still be classified. The host
// retains a cut under its full reference, so a cut id alone is not a lookup
// key. Each page is the newest cut, and a page whose cut id moved fails closed.
// A repeated page token fails closed too.
func gatewayGraphAssetIndex(ctx context.Context, graphTree *tree.Tree, cut semreg.Digest) (map[semreg.ResourceID]semreg.AssetID, error) {
	index := map[semreg.ResourceID]semreg.AssetID{}
	seen := map[string]struct{}{}
	var token string
	for {
		if _, again := seen[token]; again {
			return nil, errors.New("semantic graph asset index repeated its page")
		}
		seen[token] = struct{}{}
		result, err := graphTree.ListResources(ctx, graph.ListRequest{PageSize: graph.MaxPageSize, PageToken: token})
		if err != nil {
			return nil, err
		}
		if cut != "" && result.Page.CutID != cut {
			return nil, &semreg.Error{ID: semreg.RevisionConflict, Detail: "semantic graph asset index cut moved"}
		}
		for _, entry := range result.Page.Resources {
			index[entry.ResourceID] = entry.AssetID
		}
		if result.Page.NextPage == "" {
			return index, nil
		}
		token = result.Page.NextPage
	}
}

func gatewayAssetAllowed(allowed map[string]struct{}, asset semreg.AssetID) bool {
	_, ok := allowed[string(asset)]
	return ok
}

func gatewayEndpointHidden(allowed map[string]struct{}, index map[semreg.ResourceID]semreg.AssetID, id semreg.ResourceID) bool {
	asset, ok := index[id]
	return id != "" && ok && !gatewayAssetAllowed(allowed, asset)
}

func gatewayRelationHidden(allowed map[string]struct{}, index map[semreg.ResourceID]semreg.AssetID, asset semreg.AssetID, from, to semreg.ResourceID) bool {
	if !gatewayAssetAllowed(allowed, asset) {
		return true
	}
	return gatewayEndpointHidden(allowed, index, from) || gatewayEndpointHidden(allowed, index, to)
}

func gatewayKeep[T any](rows []T, required bool, keep func(T) bool) ([]T, bool) {
	if rows == nil {
		return nil, false
	}
	kept := make([]T, 0, len(rows))
	dropped := false
	for _, row := range rows {
		if keep(row) {
			kept = append(kept, row)
			continue
		}
		dropped = true
	}
	if !dropped {
		return rows, false
	}
	if len(kept) == 0 {
		if required {
			return []T{}, true
		}
		return nil, true
	}
	return kept, true
}

func gatewayScopeResourceList(page gatewayGraphResourceList, allowed map[string]struct{}, index map[semreg.ResourceID]semreg.AssetID) gatewayGraphResourceList {
	if allowed == nil {
		return page
	}
	resources, resourcesDropped := gatewayKeep(page.Resources, true, func(row graph.ResourceEntry) bool {
		return gatewayAssetAllowed(allowed, row.AssetID) && !gatewayEndpointHidden(allowed, index, row.ResourceID)
	})
	members, membersDropped := gatewayKeep(page.Members, true, func(row graph.CutMember) bool {
		return gatewayAssetAllowed(allowed, row.AssetID)
	})
	excluded, excludedDropped := gatewayKeep(page.Excluded, false, func(asset semreg.AssetID) bool {
		return gatewayAssetAllowed(allowed, asset)
	})
	omitted, omittedDropped := gatewayKeep(page.NotIncluded, false, func(row graph.NotIncludedAsset) bool {
		return gatewayAssetAllowed(allowed, row.AssetID)
	})
	if !resourcesDropped && !membersDropped && !excludedDropped && !omittedDropped {
		return page
	}
	page.Resources = resources
	page.Members = members
	page.Excluded = excluded
	page.NotIncluded = omitted
	if membersDropped || excludedDropped || omittedDropped {
		page.Completeness = graph.CutPartial
	}
	return page
}

func gatewayScopeEntry(entry graph.EntryPoint, allowed map[string]struct{}, index map[semreg.ResourceID]semreg.AssetID) (graph.EntryPoint, bool) {
	if !gatewayEndpointHidden(allowed, index, entry.Resource) {
		return entry, false
	}
	entry.Resource = ""
	return entry, true
}

func gatewayScopeTraversal(page gatewayGraphTraversal, allowed map[string]struct{}, index map[semreg.ResourceID]semreg.AssetID) gatewayGraphTraversal {
	if allowed == nil {
		return page
	}
	resources, resourcesDropped := gatewayKeep(page.Resources, true, func(row graph.ReachedResource) bool {
		return gatewayAssetAllowed(allowed, row.AssetID) && !gatewayEndpointHidden(allowed, index, row.ResourceID)
	})
	members, membersDropped := gatewayKeep(page.Members, true, func(row graph.CutMember) bool {
		return gatewayAssetAllowed(allowed, row.AssetID)
	})
	excluded, excludedDropped := gatewayKeep(page.Excluded, false, func(asset semreg.AssetID) bool {
		return gatewayAssetAllowed(allowed, asset)
	})
	omitted, omittedDropped := gatewayKeep(page.NotIncluded, false, func(row graph.NotIncludedAsset) bool {
		return gatewayAssetAllowed(allowed, row.AssetID)
	})
	relations, relationsDropped := gatewayKeep(page.Relations, false, func(row graph.CutRelation) bool {
		return !gatewayRelationHidden(allowed, index, row.AssetID, row.From, row.To)
	})
	frontier, frontierDropped := gatewayKeep(page.Frontier, false, func(row graph.FrontierEntry) bool {
		return !gatewayEndpointHidden(allowed, index, row.ResourceID)
	})
	entry, entryDropped := gatewayScopeEntry(page.Entry, allowed, index)
	if !resourcesDropped && !membersDropped && !excludedDropped && !omittedDropped && !relationsDropped && !frontierDropped && !entryDropped {
		return page
	}
	page.Resources = resources
	page.Members = members
	page.Excluded = excluded
	page.NotIncluded = omitted
	page.Relations = relations
	page.Frontier = frontier
	page.Entry = entry
	if membersDropped || excludedDropped || omittedDropped {
		page.Completeness = graph.CutPartial
	}
	return page
}

func gatewayFindingHidden(finding graph.CutFinding, allowed map[string]struct{}, index map[semreg.ResourceID]semreg.AssetID) bool {
	for _, asset := range finding.Assets {
		if !gatewayAssetAllowed(allowed, asset) {
			return true
		}
	}
	for _, ref := range finding.Resources {
		if !gatewayAssetAllowed(allowed, ref.AssetID) || gatewayEndpointHidden(allowed, index, ref.ResourceID) {
			return true
		}
	}
	if finding.Relation != nil && gatewayRelationHidden(allowed, index, finding.Relation.AssetID, finding.Relation.From, finding.Relation.To) {
		return true
	}
	if finding.Absence != nil && (!gatewayAssetAllowed(allowed, finding.Absence.AssetID) || gatewayEndpointHidden(allowed, index, finding.Absence.Resource)) {
		return true
	}
	return false
}

func gatewayScopeLens(result graph.LensResult, allowed map[string]struct{}, index map[semreg.ResourceID]semreg.AssetID) graph.LensResult {
	if allowed == nil {
		return result
	}
	resources, resourcesDropped := gatewayKeep(result.Resources, true, func(row graph.LensResource) bool {
		return gatewayAssetAllowed(allowed, row.AssetID) && !gatewayEndpointHidden(allowed, index, row.Resource.ResourceID)
	})
	relations, relationsDropped := gatewayKeep(result.Relations, false, func(row graph.LensRelation) bool {
		return !gatewayRelationHidden(allowed, index, row.AssetID, row.From, row.To)
	})
	absences, absencesDropped := gatewayKeep(result.Absences, false, func(row semreg.RelationAbsence) bool {
		return !gatewayEndpointHidden(allowed, index, row.Resource)
	})
	facts, factsDropped := gatewayKeep(result.Facts, false, func(row graph.LensFact) bool {
		return gatewayAssetAllowed(allowed, row.AssetID) && !gatewayEndpointHidden(allowed, index, row.Subject)
	})
	services, servicesDropped := gatewayKeep(result.Services, false, func(row semreg.ServiceInstance) bool {
		if !gatewayAssetAllowed(allowed, row.AssetID) {
			return false
		}
		return row.Resource == nil || !gatewayEndpointHidden(allowed, index, *row.Resource)
	})
	capabilities, capabilitiesDropped := gatewayKeep(result.Capabilities, false, func(row semreg.CapabilityInstance) bool {
		return gatewayAssetAllowed(allowed, row.AssetID)
	})
	findings, findingsDropped := gatewayKeep(result.Findings, false, func(row graph.CutFinding) bool {
		return !gatewayFindingHidden(row, allowed, index)
	})
	frontier, frontierDropped := gatewayKeep(result.Frontier, false, func(row graph.FrontierEntry) bool {
		return !gatewayEndpointHidden(allowed, index, row.ResourceID)
	})
	members, membersDropped := gatewayKeep(result.Cut.Members, true, func(row graph.CutMember) bool {
		return gatewayAssetAllowed(allowed, row.AssetID)
	})
	omitted, omittedDropped := gatewayKeep(result.Cut.NotIncluded, false, func(row graph.NotIncludedAsset) bool {
		return gatewayAssetAllowed(allowed, row.AssetID)
	})
	entry, entryDropped := gatewayScopeEntry(result.Entry, allowed, index)
	dropped := resourcesDropped || relationsDropped || absencesDropped || factsDropped || servicesDropped || capabilitiesDropped || findingsDropped || frontierDropped || membersDropped || omittedDropped || entryDropped
	if !dropped {
		return result
	}
	result.Resources = resources
	result.Relations = relations
	result.Absences = absences
	result.Facts = facts
	result.Services = services
	result.Capabilities = capabilities
	result.Findings = findings
	result.Frontier = frontier
	result.Cut.Members = members
	result.Cut.NotIncluded = omitted
	result.Entry = entry
	if membersDropped || omittedDropped {
		result.Cut.Completeness = graph.CutPartial
	}
	return result
}
