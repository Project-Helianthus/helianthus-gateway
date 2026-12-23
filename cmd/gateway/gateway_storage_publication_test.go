package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticmetrics"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

const surfaceDriverKind driver.DriverKind = "family.surface"

// The remote listener accepts only these documents. They are the same text the
// handler serves; the constants there are not exported.
const (
	surfaceResourcesQuery = `query SemanticResources($cut_id: String, $page_size: Int!, $page_token: String, $kind: String, $plane: String) {
  semantic_resources(cut_id: $cut_id, page_size: $page_size, page_token: $page_token, kind: $kind, plane: $plane)
}`
	surfaceTraversalQuery = `query SemanticTraversal($entry: semantic_graph_entry_input!, $direction: String!, $depth: Int!, $cut_id: String, $page_size: Int!, $page_token: String, $lens: String, $planes: [String!], $definitions: [semantic_graph_element_ref_input!]) {
  semantic_traversal(entry: $entry, direction: $direction, depth: $depth, cut_id: $cut_id, page_size: $page_size, page_token: $page_token, lens: $lens, planes: $planes, definitions: $definitions)
}`
	surfaceLensQuery = `query SemanticLens($entry: semantic_graph_entry_input!, $direction: String!, $depth: Int!, $cut_id: String, $page_size: Int!, $page_token: String, $lens: String!) {
  semantic_lens(entry: $entry, direction: $direction, depth: $depth, cut_id: $cut_id, page_size: $page_size, page_token: $page_token, lens: $lens)
}`
	surfaceCatalogQuery = `query SemanticElementCatalog {
  semantic_element_catalog
}`
)

func surfaceTime(at time.Time) semreg.TimePoint {
	return semreg.TimePoint{UnixNanoseconds: semreg.Int64(strconv.FormatInt(at.UnixNano(), 10)), ClockID: "clock.utc", UncertaintyNS: "0"}
}

func surfaceEvidence(label string) semreg.EvidenceRef {
	sum := sha256.Sum256([]byte("surface publication " + label))
	return semreg.EvidenceRef{
		Owner: "owner.test", Kind: "evidence.test", Digest: semreg.Digest("sha256:" + hex.EncodeToString(sum[:])),
		Contract: "test.contract/v1", Access: semreg.EvidenceAccessPublic, Redaction: semreg.RedactionNone,
	}
}

func surfaceResourceKind() (semreg.DefinitionID, semreg.AnchorClass, error) {
	catalog, err := graph.Embedded()
	if err != nil {
		return "", "", err
	}
	for _, kind := range []semreg.DefinitionID{"resource.equipment", "resource.pv_system"} {
		if class, ok := catalog.ResourceKindClass(kind); ok {
			return kind, class, nil
		}
	}
	return "", "", errors.New("synthetic resource kind is not in the element catalog")
}

func surfaceHostInstances() []gatewayHostInstance {
	return []gatewayHostInstance{
		{Kind: string(surfaceDriverKind), Instance: "surface.one", Enabled: true},
		{Kind: string(surfaceDriverKind), Instance: "surface.two", Enabled: true},
	}
}

func surfacePointValue(key driver.InstanceKey) string {
	if key == "surface.two" {
		return "2"
	}
	return "1"
}

type surfaceDriverFactory struct {
	hold           chan struct{}
	resourceOnly   bool
	distinctGroups bool
	mu             sync.Mutex
	states         map[driver.InstanceKey]*surfaceInstanceState
	ready          chan struct{}
	readyOK        bool
	err            error
}

func newSurfaceDriverFactory(block bool) *surfaceDriverFactory {
	factory := &surfaceDriverFactory{ready: make(chan struct{})}
	if block {
		factory.hold = make(chan struct{})
	}
	return factory
}

func (f *surfaceDriverFactory) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{surfaceDriverKind}}
}

func (f *surfaceDriverFactory) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	if !config.Enabled {
		return nil, nil
	}
	return []driver.InstancePlan{{Driver: surfaceDriverKind, Instance: driver.InstanceKey(config.Instance)}}, nil
}

func (f *surfaceDriverFactory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return &surfaceInstance{factory: f}, nil
}

func (f *surfaceDriverFactory) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.err = err
	}
}

func (f *surfaceDriverFactory) failure() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

func (f *surfaceDriverFactory) remember(state *surfaceInstanceState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.states == nil {
		f.states = map[driver.InstanceKey]*surfaceInstanceState{}
	}
	f.states[state.key] = state
	if !f.readyOK {
		f.readyOK = true
		close(f.ready)
	}
}

func (f *surfaceDriverFactory) state(key driver.InstanceKey) *surfaceInstanceState {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.states == nil {
		return nil
	}
	return f.states[key]
}

func (f *surfaceDriverFactory) readyState() *surfaceInstanceState {
	f.mu.Lock()
	defer f.mu.Unlock()
	if state := f.states["surface.one"]; state != nil {
		return state
	}
	for _, state := range f.states {
		return state
	}
	return nil
}

func (f *surfaceDriverFactory) pairingSum() int64 {
	f.mu.Lock()
	states := make([]*surfaceInstanceState, 0, len(f.states))
	for _, state := range f.states {
		states = append(states, state)
	}
	f.mu.Unlock()
	var sum int64
	for _, state := range states {
		sum += state.pairing.Load() + state.deviceCalls.Load()
	}
	return sum
}

func (f *surfaceDriverFactory) release() {
	if f.hold == nil {
		return
	}
	select {
	case <-f.hold:
	default:
		close(f.hold)
	}
}

func (f *surfaceDriverFactory) waitReady(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if err := f.failure(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-f.ready:
			return
		default:
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("surface driver did not register: %v", f.failure())
}

func (f *surfaceDriverFactory) waitRunning(t *testing.T, opened *gatewayHost) {
	t.Helper()
	for _, key := range []driver.InstanceKey{"surface.one", "surface.two"} {
		deadline := time.Now().Add(8 * time.Second)
		for {
			if err := f.failure(); err != nil {
				t.Fatal(err)
			}
			if hookObserved(opened, surfaceDriverKind, key) == string(life.ObservedRunning) && f.state(key) != nil && f.state(key).device.ID != "" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("instance %s did not start (%s): %v", key, hookObserved(opened, surfaceDriverKind, key), f.failure())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

type surfaceInstance struct {
	factory *surfaceDriverFactory
}

type surfaceInstanceState struct {
	key         driver.InstanceKey
	root        driver.NodeRef
	transport   driver.NodeRef
	device      driver.NodeRef
	resourceID  string
	pairing     atomic.Int64
	deviceCalls atomic.Int64
}

func (i *surfaceInstance) Start(ctx context.Context, session driver.Session) error {
	if err := i.register(ctx, session); err != nil {
		i.factory.fail(err)
		return err
	}
	return nil
}

func (i *surfaceInstance) register(ctx context.Context, session driver.Session) error {
	rooted, ok := session.Native().(interface{ Root() driver.NodeRef })
	if !ok {
		return errors.New("native registry has no instance root")
	}
	root := rooted.Root()
	path, err := tree.ParseNodePath("/" + string(root.ID))
	if err != nil {
		return err
	}
	state := &surfaceInstanceState{key: path.Instance, root: root, resourceID: "resource:surface:" + string(path.Instance)}
	if err := i.factory.publish(ctx, session, state); err != nil {
		return err
	}
	native := session.Native()
	if err := native.Method(root, hookMethodSpec("pairing"), func(_ context.Context, input []byte) ([]byte, error) {
		state.pairing.Add(1)
		return []byte(string(state.key) + ":" + string(input)), nil
	}); err != nil {
		return err
	}
	transportSpec := hookNodeSpec("transport.one", nil)
	transportSpec.Kind = "native.device.meter"
	transportSpec.Contract = "ebusreg.retained_point"
	transport, err := native.Node(transportSpec)
	if err != nil {
		return err
	}
	state.transport = transport
	countSpec := hookMemberSpec("count", "unit.count")
	countSpec.Schema, countSpec.Mode = "ebusreg.retained_point.number", "retained"
	observed, ok := native.(driver.ObservedNativeRegistry)
	if !ok {
		return errors.New("native registry has no retained observation port")
	}
	if err := observed.ObserveMember(transport, countSpec, func(context.Context) (driver.NativeObservation, error) {
		return driver.NativeObservation{Encoded: []byte(surfacePointValue(state.key)), Freshness: semreg.FreshnessFresh}, nil
	}); err != nil {
		return err
	}
	i.factory.remember(state)
	if i.factory.hold != nil {
		<-i.factory.hold
	}
	device, err := native.Node(hookNodeSpec("device.one", &transport))
	if err != nil {
		return err
	}
	state.device = device
	if err := native.Method(device, hookMethodSpec("pairing"), func(context.Context, []byte) ([]byte, error) {
		state.deviceCalls.Add(1)
		return []byte("device:" + string(state.key)), nil
	}); err != nil {
		return err
	}
	return nil
}

func (f *surfaceDriverFactory) publish(ctx context.Context, session driver.Session, state *surfaceInstanceState) error {
	kind, class := semreg.DefinitionID("resource.evse"), semreg.AnchorComponent
	field := gatewayPortalEVSEDescriptor().Fields[0]
	if f.distinctGroups && state.key == "surface.two" {
		kind = "resource.connector"
		field = portalAllocationDescriptor("family.surface", "portal.surface", "1.0.0").Fields[0]
	}
	slot := string(state.key)
	resourceID := semreg.ResourceID(state.resourceID)
	anchor := surfaceEvidence("anchor " + slot)
	originEvidence := surfaceEvidence("origin " + slot)
	linkEvidence := surfaceEvidence("link " + slot)
	nativeEvidence := surfaceEvidence("native " + slot)
	binding := semreg.NativeBindingID("binding:surface")
	resource := semreg.Resource{
		ResourceID: resourceID, Kind: kind, State: semreg.ResourceCurrent, Revision: "1",
		Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: []semreg.EvidenceRef{anchor}},
		Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:operator:" + slot), Evidence: []semreg.EvidenceRef{originEvidence}},
	}
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	batch := semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{
			ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1",
			RegistryEvidence: surfaceEvidence("registry " + slot),
			StartedAt:        surfaceTime(time.Now().Add(-time.Second)),
			State:            semreg.SourceCurrent, Revision: "1",
		}},
		BindingUpserts:      []semreg.NativeBinding{{BindingID: binding, NativeResource: nativeEvidence, State: semreg.BindingCurrent, Revision: "1"}},
		IdentityLinkUpserts: []semreg.IdentityLink{{BindingID: binding, Resource: &resourceID, State: semreg.LinkQualified, Basis: []semreg.EvidenceRef{linkEvidence}, Revision: "1"}},
		ResourceUpserts:     []semreg.Resource{resource},
	}
	surfaceAttachComponent(&batch, resource, slot)
	if !f.resourceOnly {
		surfacePublishCapability(&batch, resourceID, binding, field, nativeEvidence)
	}
	if err := tx.Stage(batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func surfaceAttachComponent(batch *semreg.PublicationBatch, component semreg.Resource, slot string) {
	stationID := semreg.ResourceID("resource:surface:station:" + slot)
	station := semreg.Resource{
		ResourceID: stationID, Kind: "resource.charging_station", State: semreg.ResourceCurrent, Revision: "1",
		Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: component.Anchor.Evidence},
		Origin: component.Origin,
	}
	parent := stationID
	if component.Kind == "resource.connector" {
		evse := component
		evse.ResourceID = semreg.ResourceID("resource:surface:evse:" + slot)
		evse.Kind = "resource.evse"
		evse.Anchor.Parent = &stationID
		batch.ResourceUpserts = append(batch.ResourceUpserts, evse)
		parent = evse.ResourceID
	} else {
		batch.RelationUpserts = []semreg.RelationInstance{{
			Definition: semreg.PackElement(semreg.DefinitionRef{Pack: semanticPack(catalogv1.FivePacks[3]), ID: "evse.relation.asset_evse", Version: "1.0.0"}),
			From:       stationID, To: component.ResourceID, State: semreg.LinkQualified, BasisClass: semreg.RelationConfiguration,
			Basis: component.Anchor.Evidence, Origin: component.Origin, Revision: "1",
		}}
	}
	batch.ResourceUpserts[0].Anchor.Parent = &parent
	batch.ResourceUpserts = append(batch.ResourceUpserts, station)
	slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int {
		return cmp.Compare(a.ResourceID, b.ResourceID)
	})
}

func surfacePublishCapability(batch *semreg.PublicationBatch, resource semreg.ResourceID, binding semreg.NativeBindingID, field contributionv1.Field, evidence semreg.EvidenceRef) {
	service := semreg.ServiceInstanceID("service:" + string(resource))
	batch.ServiceUpserts = append(batch.ServiceUpserts, semreg.ServiceInstance{
		InstanceID: service, Definition: semanticRef(field.ServiceRef), Resource: &resource, BindingID: binding,
		Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Revision: "1",
	})
	constraints := []semreg.TypedField{}
	if field.CapabilityRef.ID == "evse.capability.set_allocated_current" {
		constraints = append(constraints, semreg.TypedField{
			ID: "evse.limit.allocated_current",
			Value: semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{
				Number: semreg.Decimal{Coefficient: "16"}, Unit: "unit.ampere",
			}},
		})
	}
	batch.CapabilityUpserts = append(batch.CapabilityUpserts, semreg.CapabilityInstance{
		InstanceID: semreg.CapabilityInstanceID("capability:" + string(resource)), ServiceInstance: service,
		Definition: semanticRef(field.CapabilityRef), BindingID: binding, Qualification: semreg.QualificationQualified,
		Availability: semreg.AvailabilityAvailable, Constraints: constraints, ActivationEvidence: []semreg.EvidenceRef{evidence}, Revision: "1",
	})
}

func (surfaceInstance) FenceWithdrawal() {}

func (surfaceInstance) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

func surfacePortalManifest(manifestID, resourceID string) contributionv1.Manifest {
	manifest := gatewayPortalEVSEDescriptor()
	manifest.ManifestID = manifestID
	manifest.Contributor.DriverID = string(surfaceDriverKind)
	manifest.Contributor.NativeContract = contributionv1.NativeContractRef{Owner: string(surfaceDriverKind), Contract: "schema.test", Version: "1.0.0"}
	manifest.Groups[0].ID = "surface"
	manifest.Groups[0].ResourceContext = resourceID
	manifest.Groups[0].Label = contributionv1.Label{Key: manifestID + ".group", Default: "Surface"}
	field := manifest.Fields[0]
	field.Group = "surface"
	manifest.Fields[0] = field
	view := manifest.Views[0]
	view.ID = manifestID + ".summary"
	view.Group = "surface"
	view.Lens = ""
	view.FieldIDs = []string{field.ID}
	view.DiagnosticIDs = []string{}
	view.Label = contributionv1.Label{Key: manifestID + ".summary", Default: "Summary"}
	manifest.Views[0] = view
	manifest.Actions = []contributionv1.Action{{
		ID: "pairing", Group: "surface", Label: contributionv1.Label{Key: manifestID + ".pairing", Default: "Pairing"},
		NativeMemberID: "pairing", ServiceRef: field.ServiceRef, CapabilityRef: field.CapabilityRef, Order: 1,
	}}
	return manifest
}

func publishSurfaceManifests(t *testing.T, contributions *gatewayPortalCatalogContributions) {
	t.Helper()
	manifests := []contributionv1.Manifest{
		surfacePortalManifest("portal.surface.one", "resource:surface:surface.one"),
		surfacePortalManifest("portal.surface.two", "resource:surface:surface.two"),
	}
	if err := contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: string(surfaceDriverKind), Generation: 1}, manifests); err != nil {
		t.Fatal(err)
	}
}

type surfaceStable struct {
	catalog   []byte
	roster    string
	identity  []byte
	points    string
	resources string
	links     string
}

func surfaceCaptureStable(t *testing.T, opened *gatewayHost, dir string) surfaceStable {
	t.Helper()
	ctx := context.Background()
	graphTree := opened.site.Tree()
	catalog, err := graphTree.Catalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := semreg.CanonicalJSON(catalog)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := graphTree.ListResources(ctx, graph.ListRequest{PageSize: graph.MaxPageSize})
	if err != nil {
		t.Fatal(err)
	}
	if listed.Page.NextPage != "" {
		t.Fatalf("resource page truncated at %d", len(listed.Page.Resources))
	}
	resources := make([]string, 0, len(listed.Page.Resources))
	for _, entry := range listed.Page.Resources {
		resources = append(resources, string(entry.ResourceID)+" "+string(entry.Kind)+" "+string(entry.AssetID))
	}
	sort.Strings(resources)
	cut, err := graphTree.Capture(ctx, tree.CutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	roster := make([]string, 0, len(cut.Roster()))
	for _, entry := range cut.Roster() {
		instances := make([]string, len(entry.Instances))
		for i, instance := range entry.Instances {
			instances[i] = string(instance)
		}
		roster = append(roster, string(entry.Owner)+" "+string(entry.Key)+" "+strings.Join(instances, ","))
	}
	_ = cut.Close()
	sort.Strings(roster)
	hostCut, err := opened.site.Cut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	links := make([]string, 0, len(hostCut.Links()))
	for _, link := range hostCut.Links() {
		links = append(links, string(link.Key.Type.ID)+" "+string(link.Key.From.ID)+" "+string(link.Key.To.ID))
	}
	_ = hostCut.Close()
	sort.Strings(links)
	points := make([]string, 0, 2)
	for _, key := range []driver.InstanceKey{"surface.one", "surface.two"} {
		points = append(points, surfaceReadPoint(t, graphTree, key))
	}
	sort.Strings(points)
	identity, err := os.ReadFile(filepath.Join(dir, "local-identity.json"))
	if err != nil {
		t.Fatal(err)
	}
	return surfaceStable{catalog: canonical, roster: strings.Join(roster, "\n"), identity: identity, points: strings.Join(points, "\n"), resources: strings.Join(resources, "\n"), links: strings.Join(links, "\n")}
}

func surfaceReadPoint(t *testing.T, graphTree *tree.Tree, key driver.InstanceKey) string {
	t.Helper()
	ctx := context.Background()
	cut, err := graphTree.Capture(ctx, tree.CutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cut.Close() }()
	var node driver.NodeID
	for _, change := range mustRegistry(t, graphTree) {
		if change.Kind != tree.ChangeMember {
			continue
		}
		descriptor, err := cut.Describe(ctx, change.Ref)
		if err != nil || descriptor.Withdrawn || descriptor.Local != "count" || descriptor.Instance.Instance != key {
			continue
		}
		parsed, err := tree.ParseKey(string(change.Ref))
		if err != nil {
			continue
		}
		node = driver.NodeID(parsed.Node.NodeID())
		value, err := (gatewayEvidenceSurface{tree: graphTree}).Read(ctx, driver.MemberKey{
			Namespace: descriptor.Namespace, Instance: key, Node: node, Local: "count",
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(key) + "=" + string(value.Encoded)
	}
	t.Fatalf("count point of %s is not registered", key)
	return ""
}

func mustRegistry(t *testing.T, graphTree *tree.Tree) []tree.Change {
	t.Helper()
	changes, ok := graphTree.Registry.Since(0)
	if !ok {
		t.Fatal("namespace registry history unavailable")
	}
	return changes
}

func surfaceSame(t *testing.T, got, want surfaceStable) {
	t.Helper()
	if !bytes.Equal(got.catalog, want.catalog) {
		t.Fatal("element catalog changed across lifecycles")
	}
	if got.roster != want.roster {
		t.Fatalf("roster changed: %s", got.roster)
	}
	if !bytes.Equal(got.identity, want.identity) {
		t.Fatal("installation key changed")
	}
	if got.points != want.points {
		t.Fatalf("point bytes changed: %s", got.points)
	}
	if got.resources != want.resources {
		t.Fatalf("published resources changed:\n%s", got.resources)
	}
	if got.links != want.links {
		t.Fatalf("retained links changed: %s", got.links)
	}
}

func surfaceRequireResources(t *testing.T, record surfaceStable) {
	t.Helper()
	for _, id := range []string{"resource:surface:surface.one", "resource:surface:surface.two"} {
		if !strings.Contains(record.resources, id+" ") {
			t.Fatalf("published resources missing %s: %s", id, record.resources)
		}
	}
	if !strings.Contains(record.points, "surface.one=1") || !strings.Contains(record.points, "surface.two=2") {
		t.Fatalf("point bytes = %s", record.points)
	}
	if !strings.Contains(record.roster, string(surfaceDriverKind)+" "+string(surfaceDriverKind)+" ") {
		t.Fatalf("roster = %s", record.roster)
	}
}

func openSurfaceHost(t *testing.T, dir string, block bool) (*gatewayHost, *surfaceDriverFactory, <-chan error) {
	t.Helper()
	return openSurfaceHostWithFactory(t, dir, newSurfaceDriverFactory(block))
}

func openSurfaceHostWithFactory(t *testing.T, dir string, factory *surfaceDriverFactory) (*gatewayHost, *surfaceDriverFactory, <-chan error) {
	t.Helper()
	opened, err := openGatewayHost(context.Background(), filepath.Join(dir, "runtime_state.json"), surfaceHostInstances(), factory)
	if err != nil {
		t.Fatal(err)
	}
	if factory.hold == nil {
		if err := opened.Start(context.Background()); err != nil {
			_ = opened.Close(context.Background())
			t.Fatal(err)
		}
		factory.waitRunning(t, opened)
		return opened, factory, nil
	}
	errCh := make(chan error, 1)
	go func() { errCh <- opened.Start(context.Background()) }()
	factory.waitReady(t)
	return opened, factory, errCh
}

func TestComposedStoragePublicationParity(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(resetGatewayComposedSurfaces)
	opened, factory, _ := openSurfaceHost(t, dir, false)
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	first := surfaceCaptureStable(t, opened, dir)
	surfaceRequireResources(t, first)
	for _, key := range []driver.InstanceKey{"surface.one", "surface.two"} {
		state := factory.state(key)
		if state == nil {
			t.Fatalf("missing %s", key)
		}
		outcome, err := (gatewaySetupSurface{tree: opened.site.Tree()}).Dispatch(context.Background(), hookMemberKey(string(surfaceDriverKind), key, state.root, "pairing"), []byte("stored"))
		if err != nil {
			t.Fatal(err)
		}
		if string(outcome.Native) != string(key)+":stored" {
			t.Fatalf("native read of %s = %s", key, outcome.Native)
		}
	}
	if err := opened.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	reopened, _, _ := openSurfaceHost(t, dir, false)
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })
	second := surfaceCaptureStable(t, reopened, dir)
	surfaceSame(t, second, first)
}

func TestSemanticGraphComposedHostParity(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(resetGatewayComposedSurfaces)
	opened, factory, _ := openSurfaceHost(t, dir, false)
	defer func() { _ = opened.Close(context.Background()) }()
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	for _, lease := range startPortalTestBaseline(t, contributions) {
		defer lease.Stop()
	}
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(opened, source)
	publishSurfaceManifests(t, contributions)
	first := surfaceCaptureStable(t, opened, dir)
	surfaceRequireResources(t, first)

	_, builder, hub := composedSurfaceHTTPParts()
	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	cfg.MDNSAdvertise = false
	cfg.PortalPath = ""
	cfg.PortalConfigRoot = dir
	cfg.RuntimeStatePath = filepath.Join(dir, "runtime_state.json")
	cfg.GraphQLPath = "/graphql"
	cfg.MCPPath = "/mcp"
	cfg.MetricsPath = "/metrics"
	server, advertiser, err := startHTTPServer(context.Background(), cfg, builder, hub,
		nil, nil, source, nil, nil, ebusgateway.NewBusObservabilityStore(cfg), nil, nil, nil, nil, nil, gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if advertiser != nil {
			_ = advertiser.Close()
		}
		_ = shutdownHTTPControlPlane(server)
	}()
	base := "http://" + server.Addr
	surfaceAssertSlotHeld(t, dir)
	surfaceAssertDriverVisible(t, base, contributions)
	graphTree := opened.site.Tree()
	surfaceAssertSemanticParity(t, base, surfaceRemoteHandler(t, graphTree, source), graphTree)
	surfaceAssertNativeMCP(t, base, factory)

	if err := shutdownHTTPControlPlane(server); err != nil {
		t.Fatal(err)
	}
	resetGatewayComposedSurfaces()
	surfaceAssertSlotReleased(t, dir)
	if err := opened.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	reopened, _, _ := openSurfaceHost(t, dir, false)
	defer func() { _ = reopened.Close(context.Background()) }()
	second := surfaceCaptureStable(t, reopened, dir)
	surfaceSame(t, second, first)
}

type surfaceRetentionClock struct {
	start   time.Time
	advance atomic.Int64
}

func (c *surfaceRetentionClock) Now() time.Time {
	return c.start.Add(time.Duration(c.advance.Load()))
}

func (c *surfaceRetentionClock) Sample() (uint64, error) {
	return uint64(time.Since(c.start)), nil
}

func (*surfaceRetentionClock) Anchor(sample uint64) ([]byte, error) {
	return strconv.AppendUint(nil, sample, 10), nil
}

func (*surfaceRetentionClock) Elapsed(anchor []byte, sample uint64) (uint64, error) {
	previous, err := strconv.ParseUint(string(anchor), 10, 64)
	if err != nil || previous > sample {
		return 0, errors.New("invalid synthetic clock anchor")
	}
	return sample - previous, nil
}

func TestSemanticGraphReturnedPinAcrossSurfaces(t *testing.T) {
	ctx := context.Background()
	clock := &surfaceRetentionClock{start: time.Now()}
	hostConfig := gatewayHostConfig(filepath.Join(t.TempDir(), "runtime_state.json"), surfaceHostInstances())
	hostConfig.Clock = clock
	factory := newSurfaceDriverFactory(false)
	site, err := host.Open(ctx, hostConfig, factory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = site.Close(ctx) })
	if err := site.Start(ctx); err != nil {
		t.Fatal(err)
	}
	opened := &gatewayHost{site: site, stateDir: hostConfig.StateDir}
	factory.waitRunning(t, opened)
	bindGatewayComposedSurfaces(opened, nil)
	t.Cleanup(resetGatewayComposedSurfaces)

	_, builder, hub := composedSurfaceHTTPParts()
	query, snapshot, subscription, server, err := newHTTPControlPlaneSemanticHandlers(builder, hub, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	cfg := ebusgateway.DefaultConfig()
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), cfg.DumpOutputDir,
		nil, query, snapshot, subscription, server)
	allowed := map[string]struct{}{"asset:installation": {}}
	for _, instance := range surfaceHostInstances() {
		allowed[string(gatewayInstanceAsset(surfaceDriverKind, driver.InstanceKey(instance.Instance)))] = struct{}{}
	}
	remote, err := gatewayRemoteSemanticHandler(http.NotFoundHandler(), allowed, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	post := func(t *testing.T, path string, payload map[string]any) []byte {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, req)
		if res.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", path, res.Code, res.Body.String())
		}
		return res.Body.Bytes()
	}
	read := surfaceGraphReads()[0]
	surfaces := []struct {
		name string
		read func(*testing.T, surfaceGraphRead) ([]byte, string)
	}{
		{"local", func(t *testing.T, read surfaceGraphRead) ([]byte, string) {
			body := post(t, cfg.GraphQLPath, map[string]any{"query": read.query, "operationName": read.operation, "variables": read.variables})
			return surfaceGraphPayload(t, body, "semantic_resources")
		}},
		{"remote", func(t *testing.T, read surfaceGraphRead) ([]byte, string) {
			return surfaceRemoteGraph(t, remote, read)
		}},
		{"mcp", func(t *testing.T, read surfaceGraphRead) ([]byte, string) {
			args := map[string]any{"name": read.tool, "arguments": read.variables}
			body := post(t, cfg.MCPPath, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": args})
			return surfaceMCPGraphPayload(t, surfaceToolContent(t, read.tool, body))
		}},
	}

	var canonical []byte
	var oldCut semreg.Digest
	for _, surface := range surfaces {
		first, code := surface.read(t, read)
		if code != "" {
			t.Fatalf("%s unpinned read: %s %s", surface.name, code, first)
		}
		var result gatewayGraphResourceList
		if err := json.Unmarshal(first, &result); err != nil {
			t.Fatal(err)
		}
		if result.CutID == "" || len(result.Resources) == 0 {
			t.Fatalf("%s empty unpinned view: %s", surface.name, first)
		}
		pinned := read
		pinned.variables = map[string]any{"page_size": read.variables["page_size"], "cut_id": result.CutID}
		again, code := surface.read(t, pinned)
		if code != "" || !bytes.Equal(first, again) {
			t.Fatalf("%s pinned read changed the view: code=%q\nfirst: %s\nsecond: %s", surface.name, code, first, again)
		}
		if canonical == nil {
			canonical, oldCut = first, result.CutID
		} else if !bytes.Equal(canonical, first) {
			t.Fatalf("view differs across surfaces:\nlocal: %s\n%s: %s", canonical, surface.name, first)
		}
	}

	// Withdrawal gives the next unpinned read a different cut and demotes the
	// returned pin. Advance the host clock only after the new cut is retained.
	ref := life.Ref{Driver: surfaceDriverKind, Instance: "surface.one"}
	status, err := site.Snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := site.SetDesired(ctx, ref, life.MethodStop, status.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	for {
		status, changed, err := site.Watch(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == life.ObservedStopped {
			break
		}
		select {
		case <-changed:
		case <-wait.Done():
			t.Fatalf("fixture instance did not stop: %s", status.ObservedState)
		}
	}
	next, err := site.Tree().ListResources(ctx, graph.ListRequest{PageSize: graph.MaxPageSize})
	if err != nil || next.Page.CutID == oldCut {
		t.Fatalf("withdrawal did not produce a distinct cut: %s %v", next.Page.CutID, err)
	}
	retained, err := site.Tree().ListResources(ctx, graph.ListRequest{CutID: &oldCut, PageSize: graph.MaxPageSize})
	if err != nil || retained.Page.CutID != oldCut {
		t.Fatalf("superseded cut was not retained before expiry: %s %v", retained.Page.CutID, err)
	}

	clock.advance.Store(int64(graph.CutRetention))
	read.variables["cut_id"] = oldCut
	for _, surface := range surfaces {
		if body, code := surface.read(t, read); code != "revision_conflict" {
			t.Errorf("%s expired pin: code=%q body=%s", surface.name, code, body)
		}
	}
	read.variables["cut_id"] = next.Page.CutID
	t.Run("current-cut", func(t *testing.T) {
		for _, surface := range surfaces {
			body, code := surface.read(t, read)
			var result gatewayGraphResourceList
			if err := json.Unmarshal(body, &result); code != "" || err != nil || result.CutID != next.Page.CutID {
				t.Errorf("%s current pin: code=%q body=%s", surface.name, code, body)
			}
		}
	})
}

func surfaceAssertSlotHeld(t *testing.T, dir string) {
	t.Helper()
	sum := sha256.Sum256([]byte(gatewaySemanticMetricTarget))
	name := fmt.Sprintf("slot-%x", sum)
	lock := filepath.Join(dir, name+".lock")
	if _, err := os.Stat(lock); err != nil {
		t.Fatalf("metric slot lock: %v", err)
	}
	if _, err := semanticmetrics.NewSlotFileStore(dir, gatewaySemanticMetricTarget); err == nil {
		t.Fatal("metric slot lock was not held")
	}
}

func surfaceAssertSlotReleased(t *testing.T, dir string) {
	t.Helper()
	store, err := semanticmetrics.NewSlotFileStore(dir, gatewaySemanticMetricTarget)
	if err != nil {
		t.Fatalf("metric slot lock was not released: %v", err)
	}
	_ = store.Close()
}

func surfaceAssertDriverVisible(t *testing.T, base string, contributions *gatewayPortalCatalogContributions) {
	t.Helper()
	catalog := surfacePost(t, base+"/graphql/portal/v1", map[string]any{"operationName": "PortalCatalogV1", "variables": map[string]any{}})
	for _, want := range []string{`"portal.pv"`, `"portal.storage"`, `"portal.evse"`, `"portal.surface.one"`, `"portal.surface.two"`, `"resource:surface:surface.one"`, `"resource:surface:surface.two"`, `"pairing"`} {
		if !bytes.Contains(catalog, []byte(want)) {
			t.Fatalf("portal catalog omitted %s: %s", want, catalog)
		}
	}
	metrics := surfaceGet(t, base+"/metrics")
	for _, want := range []string{"helianthus_native_count", `driver_instance="surface.one"`, `driver_instance="surface.two"`, `point="count"`} {
		if !bytes.Contains(metrics, []byte(want)) {
			t.Fatalf("metrics omitted %s: %s", want, metrics)
		}
	}
	names := surfaceToolNames(t, base+"/mcp")
	for _, want := range []string{mcp.SemanticResourcesListTool, mcp.SemanticTraverseTool, mcp.SemanticLensGetTool, mcp.SemanticCatalogGetTool, "driver_namespaces_list", "driver_members_list", "driver_member_get", "driver_method_call"} {
		if !names[want] {
			t.Fatalf("tools/list missing %s", want)
		}
	}
	roster := surfaceCallTool(t, base+"/mcp", "driver_namespaces_list", map[string]any{})
	if !bytes.Contains(roster, []byte(surfaceDriverKind)) || !bytes.Contains(roster, []byte("surface.one")) || !bytes.Contains(roster, []byte("surface.two")) {
		t.Fatalf("namespace roster = %s", roster)
	}
	_ = contributions
}

func surfaceAssertNativeMCP(t *testing.T, base string, factory *surfaceDriverFactory) {
	t.Helper()
	for _, key := range []driver.InstanceKey{"surface.one", "surface.two"} {
		state := factory.state(key)
		member := map[string]any{"namespace": string(surfaceDriverKind), "instance": string(key), "node": string(state.transport.ID), "local": "count"}
		body := surfaceCallTool(t, base+"/mcp", "driver_member_get", map[string]any{"key": member})
		if got := string(surfaceMemberEncoded(t, body)); got != surfacePointValue(key) {
			t.Fatalf("member %s = %q", key, got)
		}
		before := state.pairing.Load()
		input := base64.StdEncoding.EncodeToString([]byte("mcp-call"))
		called := surfaceCallTool(t, base+"/mcp", "driver_method_call", map[string]any{"key": map[string]any{
			"namespace": string(surfaceDriverKind), "instance": string(key), "node": string(state.root.ID), "local": "pairing",
		}, "input": input})
		if got := string(surfaceOutcomeNative(t, called)); got != string(key)+":mcp-call" || state.pairing.Load() != before+1 {
			t.Fatalf("method %s native = %q calls %d", key, got, state.pairing.Load())
		}
	}
}

func surfaceEnvelopeData(t *testing.T, body []byte) json.RawMessage {
	t.Helper()
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("tool envelope: %v", err)
	}
	return envelope.Data
}

func surfaceMemberEncoded(t *testing.T, body []byte) []byte {
	t.Helper()
	var member struct {
		Value struct {
			Encoded []byte `json:"Encoded"`
		} `json:"value"`
	}
	if err := json.Unmarshal(surfaceEnvelopeData(t, body), &member); err != nil {
		t.Fatalf("member value: %v", err)
	}
	return member.Value.Encoded
}

func surfaceOutcomeNative(t *testing.T, body []byte) []byte {
	t.Helper()
	var outcome struct {
		Native []byte `json:"native"`
	}
	if err := json.Unmarshal(surfaceEnvelopeData(t, body), &outcome); err != nil {
		t.Fatalf("method outcome: %v", err)
	}
	return outcome.Native
}

type surfaceGraphRead struct {
	name      string
	operation string
	query     string
	tool      string
	variables map[string]any
}

func surfaceGraphReads() []surfaceGraphRead {
	return []surfaceGraphRead{
		{name: "resources", operation: "SemanticResources", query: surfaceResourcesQuery, tool: mcp.SemanticResourcesListTool, variables: map[string]any{"page_size": 32}},
		// A traversal names planes or a lens. A lens page token binds the capture clock, so the page holds the walk.
		{name: "traversal", operation: "SemanticTraversal", query: surfaceTraversalQuery, tool: mcp.SemanticTraverseTool, variables: map[string]any{"entry": map[string]any{"kind": "sites"}, "planes": []any{"physical", "energy"}, "direction": "outgoing", "depth": 1, "page_size": 1}},
		{name: "lens", operation: "SemanticLens", query: surfaceLensQuery, tool: mcp.SemanticLensGetTool, variables: map[string]any{"entry": map[string]any{"kind": "lens_roots", "lens": "lens.energy_flow"}, "lens": "lens.energy_flow", "direction": "outgoing", "depth": 1, "page_size": 32}},
		{name: "catalog", operation: "SemanticElementCatalog", query: surfaceCatalogQuery, tool: mcp.SemanticCatalogGetTool, variables: map[string]any{}},
	}
}

func surfaceAssertSemanticParity(t *testing.T, base string, remote http.Handler, graphTree *tree.Tree) {
	t.Helper()
	for _, read := range surfaceGraphReads() {
		localBody, localCode := surfaceLocalGraph(t, base+"/graphql", read)
		remoteBody, remoteCode := surfaceRemoteGraph(t, remote, read)
		mcpBody, mcpCode := surfaceMCPGraph(t, base+"/mcp", read)
		if localCode != "" || remoteCode != "" || mcpCode != "" {
			t.Fatalf("%s codes local=%s remote=%s mcp=%s", read.name, localCode, remoteCode, mcpCode)
		}
		if !bytes.Equal(localBody, remoteBody) || !bytes.Equal(localBody, mcpBody) {
			t.Fatalf("%s canonical bytes differ local=%d remote=%d mcp=%d", read.name, len(localBody), len(remoteBody), len(mcpBody))
		}
		if read.tool == mcp.SemanticCatalogGetTool {
			assertCatalogMatchesRuntime(t, graphTree, localBody)
		}
	}
	rejected := surfaceGraphRead{name: "rejected", operation: "SemanticResources", query: "query Other { semantic_resources(page_size: 1) }", variables: map[string]any{"page_size": 1}}
	if _, code := surfaceRemoteGraph(t, remote, rejected); code != "QUERY_REJECTED" {
		t.Fatalf("remote non-fixed document code = %s", code)
	}
	bad := surfaceGraphRead{name: "token", operation: "SemanticResources", query: surfaceResourcesQuery, tool: mcp.SemanticResourcesListTool, variables: map[string]any{"page_size": 1, "page_token": "malformed"}}
	localBody, localCode := surfaceLocalGraph(t, base+"/graphql", bad)
	remoteBody, remoteCode := surfaceRemoteGraph(t, remote, bad)
	mcpBody, mcpCode := surfaceMCPGraph(t, base+"/mcp", bad)
	if localCode != "invalid_value" || remoteCode != "invalid_value" || mcpCode != "invalid_value" {
		t.Fatalf("malformed token codes local=%s remote=%s mcp=%s bodies %s %s %s", localCode, remoteCode, mcpCode, localBody, remoteBody, mcpBody)
	}
}

func assertCatalogMatchesRuntime(t *testing.T, graphTree *tree.Tree, body []byte) {
	t.Helper()
	want, err := graphTree.Catalog(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(want.Entries) == 0 {
		t.Fatal("runtime catalog fixture has no entries")
	}
	canonical, err := semreg.CanonicalJSON(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(body, canonical) {
		t.Fatalf("served catalog differs from the canonical runtime result: served=%d runtime=%d bytes", len(body), len(canonical))
	}
	if want.Digest != graph.PinnedDigest {
		t.Fatalf("served digest %q differs from the accepted catalog digest %q", want.Digest, graph.PinnedDigest)
	}
	assertCatalogFieldEndpoints(t, want.FieldMetadata)
	t.Logf("local GraphQL, remote M2M and MCP matched the runtime catalog: %d bytes, %d entries, %d field declarations, accepted digest preserved",
		len(body), len(want.Entries), len(want.FieldMetadata))
}

func assertCatalogFieldEndpoints(t *testing.T, fields []graph.CatalogFieldMetadata) {
	t.Helper()
	unknownUnit := semreg.DefinitionRef{
		Pack: semreg.PackRef{ID: "helianthus.pack.evse", Version: "1.0.0"},
		ID:   "evse.vehicle.approximate_efficiency", Version: "1.0.0",
	}
	index := slices.IndexFunc(fields, func(field graph.CatalogFieldMetadata) bool { return field.Definition == unknownUnit })
	if index < 0 || fields[index].Unit != (graph.CatalogFieldUnit{State: graph.FieldMetadataUnknown}) {
		t.Fatalf("field %s must have an unknown unit with no reference", unknownUnit.ID)
	}

	for _, expected := range []struct {
		pack, definition, unit semreg.DefinitionID
		bound                  semreg.Decimal
		inclusive              bool
	}{
		{"helianthus.pack.evse", "evse.coordination.curve.duration", "unit.second", semreg.Decimal{Coefficient: "0"}, false},
		{"helianthus.pack.pv", "pv.energy.generated", "unit.joule", semreg.Decimal{Coefficient: "36", Exponent10: 17}, true},
	} {
		pack := semreg.PackRef{ID: expected.pack, Version: "1.0.0"}
		ref := semreg.DefinitionRef{Pack: pack, ID: expected.definition, Version: "1.0.0"}
		index := slices.IndexFunc(fields, func(field graph.CatalogFieldMetadata) bool { return field.Definition == ref })
		if index < 0 {
			t.Fatalf("served catalog lacks field declaration %s", expected.definition)
		}
		field := fields[index]
		unit := semreg.DefinitionRef{Pack: pack, ID: expected.unit, Version: "1.0.0"}
		if field.ValueKind != semreg.ValueQuantity || field.Unit.State != graph.FieldMetadataDeclared ||
			field.Unit.Ref == nil || *field.Unit.Ref != unit {
			t.Fatalf("field %s canonical unit differs from %v", expected.definition, unit)
		}
		bound := field.Maximum
		if expected.definition == "evse.coordination.curve.duration" {
			bound = field.Minimum
			if field.Maximum != (graph.CatalogFieldBound{State: graph.FieldMetadataUnbounded}) {
				t.Fatalf("curve duration has a spurious maximum: %+v", field.Maximum)
			}
		}
		if bound.State != graph.FieldMetadataDeclared || bound.Value == nil || *bound.Value != expected.bound ||
			bound.Inclusive == nil || *bound.Inclusive != expected.inclusive {
			t.Fatalf("field %s bound differs from %+v with inclusive=%t", expected.definition, expected.bound, expected.inclusive)
		}
	}
}

func surfaceRemoteHandler(t *testing.T, graphTree *tree.Tree, source catalogv1.SourceCapture) http.Handler {
	t.Helper()
	listed, err := graphTree.ListResources(context.Background(), graph.ListRequest{PageSize: graph.MaxPageSize})
	if err != nil {
		t.Fatal(err)
	}
	assets := map[string]struct{}{}
	for _, member := range listed.Page.Members {
		assets[string(member.AssetID)] = struct{}{}
	}
	for _, asset := range listed.Page.Excluded {
		assets[string(asset)] = struct{}{}
	}
	for _, omitted := range listed.NotIncluded {
		assets[string(omitted.AssetID)] = struct{}{}
	}
	// Both fixture assets must actually be published through the runtime allowlist.
	for _, instance := range surfaceHostInstances() {
		asset := gatewayInstanceAsset(surfaceDriverKind, driver.InstanceKey(instance.Instance))
		if _, ok := assets[string(asset)]; !ok {
			t.Fatalf("M2M fixture asset %s is absent from the cut", asset)
		}
	}
	allowed := make([]string, 0, len(assets))
	for asset := range assets {
		allowed = append(allowed, asset)
	}
	sort.Strings(allowed)
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.DefaultConfig()
	cfg.M2MGraphQL = ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: allowed,
	}
	runtime, err := newProfileM2MRuntime(cfg, source, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	return runtime.server.Handler
}

func surfaceLocalGraph(t *testing.T, url string, read surfaceGraphRead) ([]byte, string) {
	t.Helper()
	body := surfacePost(t, url, map[string]any{"query": read.query, "variables": read.variables, "operationName": read.operation})
	return surfaceGraphPayload(t, body, surfaceGraphRoot(read))
}

func surfaceRemoteGraph(t *testing.T, handler http.Handler, read surfaceGraphRead) ([]byte, string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"operationName": read.operation, "query": read.query, "variables": read.variables})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/graphql/m2m/v1", bytes.NewReader(raw))
	req = req.WithContext(m2mgraphql.WithRateLimitKey(req.Context(), t.Name()+"-"+read.name+"-"+read.query))
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("remote %s status %d %s", read.name, res.Code, res.Body.String())
	}
	if read.operation == "SemanticElementCatalog" {
		t.Logf("serialized outer M2M catalog response body: %d bytes", res.Body.Len())
	}
	return surfaceGraphPayload(t, res.Body.Bytes(), surfaceGraphRoot(read))
}

func surfaceGraphRoot(read surfaceGraphRead) string {
	switch read.operation {
	case "SemanticTraversal":
		return "semantic_traversal"
	case "SemanticLens":
		return "semantic_lens"
	case "SemanticElementCatalog":
		return "semantic_element_catalog"
	default:
		return "semantic_resources"
	}
}

func surfaceGraphPayload(t *testing.T, body []byte, root string) ([]byte, string) {
	t.Helper()
	var decoded struct {
		Data   map[string]json.RawMessage `json:"data"`
		Errors []struct {
			Extensions map[string]string `json:"extensions"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("graph response: %v %s", err, body)
	}
	if len(decoded.Errors) > 0 {
		return body, decoded.Errors[0].Extensions["code"]
	}
	raw := decoded.Data[root]
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		t.Fatalf("graph %s payload: %v %s", root, err, body)
	}
	return []byte(text), ""
}

func surfaceMCPGraph(t *testing.T, url string, read surfaceGraphRead) ([]byte, string) {
	t.Helper()
	return surfaceMCPGraphPayload(t, surfaceCallTool(t, url, read.tool, read.variables))
}

func surfaceMCPGraphPayload(t *testing.T, body []byte) ([]byte, string) {
	t.Helper()
	var envelope struct {
		Data  json.RawMessage `json:"data"`
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("mcp envelope: %v %s", err, body)
	}
	if len(envelope.Data) == 0 || string(envelope.Data) == "null" {
		return body, envelope.Error.Code
	}
	return envelope.Data, ""
}

func surfaceToolNames(t *testing.T, url string) map[string]bool {
	t.Helper()
	body := surfacePost(t, url, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": map[string]any{}})
	var decoded struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, tool := range decoded.Result.Tools {
		names[tool.Name] = true
	}
	return names
}

func surfaceCallTool(t *testing.T, url, name string, args map[string]any) []byte {
	t.Helper()
	body := surfacePost(t, url, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": name, "arguments": args}})
	return surfaceToolContent(t, name, body)
}

func surfaceToolContent(t *testing.T, name string, body []byte) []byte {
	t.Helper()
	var decoded struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("tools/call %s: %v %s", name, err, body)
	}
	if decoded.Error != nil {
		t.Fatalf("tools/call %s rpc error: %s", name, decoded.Error.Message)
	}
	if len(decoded.Result.Content) == 0 {
		t.Fatalf("tools/call %s has no content: %s", name, body)
	}
	return []byte(decoded.Result.Content[0].Text)
}

func surfacePost(t *testing.T, url string, payload any) []byte {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status %d %s", url, res.StatusCode, body)
	}
	return body
}

func surfaceGet(t *testing.T, url string) []byte {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status %d %s", url, res.StatusCode, body)
	}
	return body
}

func TestRemoteGraphReadsStayInsideThePublicationSet(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(resetGatewayComposedSurfaces)
	opened, _, _ := openSurfaceHost(t, dir, false)
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	bindGatewayComposedSurfaces(opened, nil)
	listed, err := opened.site.Tree().ListResources(context.Background(), graph.ListRequest{PageSize: graph.MaxPageSize})
	if err != nil {
		t.Fatal(err)
	}
	var keptAsset, hiddenAsset string
	for _, entry := range listed.Page.Resources {
		switch string(entry.ResourceID) {
		case "resource:surface:surface.one":
			keptAsset = string(entry.AssetID)
		case "resource:surface:surface.two":
			hiddenAsset = string(entry.AssetID)
		}
	}
	if keptAsset == "" || hiddenAsset == "" || keptAsset == hiddenAsset {
		t.Fatalf("assets kept=%s hidden=%s", keptAsset, hiddenAsset)
	}
	one, err := gatewayRemoteSemanticHandler(http.NotFoundHandler(), map[string]struct{}{keptAsset: {}}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := gatewayRemoteSemanticHandler(http.NotFoundHandler(), map[string]struct{}{}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	reads := []surfaceGraphRead{
		{name: "resources", operation: "SemanticResources", query: surfaceResourcesQuery, variables: map[string]any{"page_size": 32}},
		{name: "traversal", operation: "SemanticTraversal", query: surfaceTraversalQuery, variables: map[string]any{"entry": map[string]any{"kind": "sites"}, "planes": []any{"physical", "energy"}, "direction": "outgoing", "depth": 4, "page_size": 32}},
		{name: "lens", operation: "SemanticLens", query: surfaceLensQuery, variables: map[string]any{"entry": map[string]any{"kind": "lens_roots", "lens": "lens.energy_flow"}, "lens": "lens.energy_flow", "direction": "outgoing", "depth": 4, "page_size": 32}},
	}
	published := map[string]struct{}{}
	for _, read := range reads {
		raw, readErr := surfaceUnfilteredGraph(t, read)
		if readErr == nil {
			surfaceCollectAssets(raw, published)
		}
		body, code := surfaceRemoteGraph(t, one, read)
		if bytes.Contains(body, []byte(hiddenAsset)) || bytes.Contains(body, []byte("resource:surface:surface.two")) {
			t.Fatalf("%s code=%s names the unpublished asset: %s", read.name, code, body)
		}
		if read.name == "resources" && (code != "" || !bytes.Contains(body, []byte("resource:surface:surface.one")) || !bytes.Contains(body, []byte(keptAsset))) {
			t.Fatalf("resources code=%s body=%s", code, body)
		}
		hiddenBody, _ := surfaceRemoteGraph(t, empty, read)
		if bytes.Contains(hiddenBody, []byte(hiddenAsset)) || bytes.Contains(hiddenBody, []byte(keptAsset)) || bytes.Contains(hiddenBody, []byte("resource:surface:surface.one")) || bytes.Contains(hiddenBody, []byte("resource:surface:surface.two")) {
			t.Fatalf("%s empty publication set leaked a resource: %s", read.name, hiddenBody)
		}
	}
	for _, entry := range listed.Page.Resources {
		published[string(entry.AssetID)] = struct{}{}
	}
	for _, member := range listed.Page.Members {
		published[string(member.AssetID)] = struct{}{}
	}
	for _, asset := range listed.Page.Excluded {
		published[string(asset)] = struct{}{}
	}
	for _, row := range listed.NotIncluded {
		published[string(row.AssetID)] = struct{}{}
	}
	for _, read := range reads {
		left, leftErr := surfaceUnfilteredGraph(t, read)
		right, rightErr := surfaceScopedGraph(t, read, published)
		if (leftErr == nil) != (rightErr == nil) || (leftErr != nil && leftErr.Error() != rightErr.Error()) || !bytes.Equal(left, right) {
			t.Fatalf("%s publication of every asset changed the read: %v %v\n%s\n%s", read.name, leftErr, rightErr, left, right)
		}
	}
	catalog, err := gatewaySemanticElementCatalogRead(context.Background(), map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	body, code := surfaceRemoteGraph(t, one, surfaceGraphRead{name: "catalog", operation: "SemanticElementCatalog", query: surfaceCatalogQuery, variables: map[string]any{}})
	if code != "" || !bytes.Equal(body, catalog) {
		t.Fatalf("element catalog code=%s equal=%t", code, bytes.Equal(body, catalog))
	}
}

func surfaceUnfilteredGraph(t *testing.T, read surfaceGraphRead) ([]byte, error) {
	t.Helper()
	switch read.operation {
	case "SemanticTraversal":
		return gatewaySemanticTraversalRead(context.Background(), read.variables)
	case "SemanticLens":
		return gatewaySemanticLensRead(context.Background(), read.variables)
	default:
		return gatewaySemanticResourcesRead(context.Background(), read.variables)
	}
}

func surfaceScopedGraph(t *testing.T, read surfaceGraphRead, allowed map[string]struct{}) ([]byte, error) {
	t.Helper()
	switch read.operation {
	case "SemanticTraversal":
		return gatewaySemanticTraversalScoped(context.Background(), read.variables, allowed)
	case "SemanticLens":
		return gatewaySemanticLensScoped(context.Background(), read.variables, allowed)
	default:
		return gatewaySemanticResourcesScoped(context.Background(), read.variables, allowed)
	}
}

func surfaceCollectAssets(raw []byte, into map[string]struct{}) {
	var node any
	if json.Unmarshal(raw, &node) != nil {
		return
	}
	var walk func(any)
	walk = func(value any) {
		switch typed := value.(type) {
		case map[string]any:
			for _, child := range typed {
				walk(child)
			}
		case []any:
			for _, child := range typed {
				walk(child)
			}
		case string:
			if strings.HasPrefix(typed, "asset:") {
				into[typed] = struct{}{}
			}
		}
	}
	walk(node)
}

func TestGatewayGraphScopeDropsUnpublishedAssetsAndOmissions(t *testing.T) {
	kept := semreg.AssetID("asset:kept")
	hidden := semreg.AssetID("asset:hidden")
	keptID := semreg.ResourceID("resource:kept")
	hiddenID := semreg.ResourceID("resource:hidden")
	otherID := semreg.ResourceID("resource:other")
	index := map[semreg.ResourceID]semreg.AssetID{keptID: kept, hiddenID: hidden}
	allowed := map[string]struct{}{string(kept): {}}
	page := gatewayGraphResourceList{
		ResourcePage: graph.ResourcePage{
			Completeness: graph.CutComplete,
			Resources: []graph.ResourceEntry{
				{ResourceID: keptID, AssetID: kept},
				{ResourceID: hiddenID, AssetID: hidden},
			},
			Members: []graph.CutMember{
				{AssetID: kept, SnapshotID: "snap:kept"},
				{AssetID: hidden, SnapshotID: "snap:hidden"},
			},
			Excluded: []semreg.AssetID{kept, hidden},
		},
		NotIncluded: []graph.NotIncludedAsset{
			{AssetID: kept, Reason: graph.NotIncludedSourceUnavailable},
			{AssetID: hidden, Reason: graph.NotIncludedPublicationWithheld},
		},
	}
	if scoped := gatewayScopeResourceList(page, nil, index); scoped.Completeness != graph.CutComplete || len(scoped.Resources) != 2 || len(scoped.NotIncluded) != 2 {
		t.Fatalf("nil publication set changed the page: %+v", scoped)
	}
	both := map[string]struct{}{string(kept): {}, string(hidden): {}}
	if scoped := gatewayScopeResourceList(page, both, index); scoped.Completeness != graph.CutComplete || len(scoped.Excluded) != 2 || scoped.NotIncluded[1].AssetID != hidden {
		t.Fatalf("allowing every asset changed the page: %+v", scoped)
	}
	scoped := gatewayScopeResourceList(page, allowed, index)
	raw, err := json.Marshal(scoped)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"asset:hidden", "resource:hidden", "snap:hidden"} {
		if bytes.Contains(raw, []byte(forbidden)) {
			t.Fatalf("filtered list still has %s: %s", forbidden, raw)
		}
	}
	for _, want := range []string{"asset:kept", "resource:kept", "snap:kept", string(graph.NotIncludedSourceUnavailable)} {
		if !bytes.Contains(raw, []byte(want)) {
			t.Fatalf("filtered list dropped %s: %s", want, raw)
		}
	}
	if scoped.Completeness != graph.CutPartial || scoped.Resources == nil || scoped.Members == nil || scoped.Excluded == nil || len(scoped.Excluded) != 1 {
		t.Fatalf("filtered list shape: %+v", scoped)
	}
	empty := gatewayScopeResourceList(page, map[string]struct{}{}, index)
	if empty.Resources == nil || len(empty.Resources) != 0 || empty.Members == nil || len(empty.Members) != 0 || empty.Excluded != nil || empty.NotIncluded != nil || empty.Completeness != graph.CutPartial {
		t.Fatalf("empty publication set shape: %+v", empty)
	}
	hiddenResource := semreg.ResourceID("resource:hidden")
	traversal := gatewayGraphTraversal{
		TraversalPage: graph.TraversalPage{
			Completeness: graph.CutComplete,
			Resources: []graph.ReachedResource{
				{ResourceID: keptID, AssetID: kept},
				{ResourceID: hiddenID, AssetID: hidden},
			},
			Members:  []graph.CutMember{{AssetID: kept, SnapshotID: "snap:kept"}, {AssetID: hidden, SnapshotID: "snap:hidden"}},
			Excluded: []semreg.AssetID{hidden},
			Relations: []graph.CutRelation{
				{AssetID: kept, From: keptID, To: otherID},
				{AssetID: kept, From: keptID, To: hiddenID},
				{AssetID: hidden, From: hiddenID, To: keptID},
			},
			Frontier: []graph.FrontierEntry{{ResourceID: hiddenID, Reason: graph.FrontierDepthLimit}, {ResourceID: keptID, Reason: graph.FrontierDepthLimit}},
			Entry:    graph.EntryPoint{Kind: graph.EntryResource, Resource: hiddenID},
		},
		NotIncluded: []graph.NotIncludedAsset{{AssetID: hidden, Reason: graph.NotIncludedPublicationWithheld}},
	}
	filteredTraversal := gatewayScopeTraversal(traversal, allowed, index)
	traversalRaw, err := json.Marshal(filteredTraversal)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(traversalRaw, []byte("resource:hidden")) || bytes.Contains(traversalRaw, []byte("asset:hidden")) || bytes.Contains(traversalRaw, []byte("snap:hidden")) {
		t.Fatalf("filtered traversal leaked: %s", traversalRaw)
	}
	if !bytes.Contains(traversalRaw, []byte("resource:kept")) || !bytes.Contains(traversalRaw, []byte("resource:other")) {
		t.Fatalf("filtered traversal dropped a kept endpoint: %s", traversalRaw)
	}
	subject := hiddenResource
	lens := graph.LensResult{
		Resources: []graph.LensResource{
			{AssetID: kept, Resource: semreg.Resource{ResourceID: keptID}},
			{AssetID: hidden, Resource: semreg.Resource{ResourceID: hiddenID}},
		},
		Relations:    []graph.LensRelation{{AssetID: hidden, From: hiddenID, To: keptID}, {AssetID: kept, From: keptID, To: otherID}},
		Absences:     []semreg.RelationAbsence{{Resource: hiddenID}, {Resource: keptID}},
		Facts:        []graph.LensFact{{AssetID: hidden, Subject: hiddenID}, {AssetID: kept, Subject: keptID}},
		Services:     []semreg.ServiceInstance{{AssetID: hidden}, {AssetID: kept, Resource: &subject}, {AssetID: kept}},
		Capabilities: []semreg.CapabilityInstance{{AssetID: hidden}, {AssetID: kept}},
		Findings:     []graph.CutFinding{{Assets: []semreg.AssetID{hidden}}, {Assets: []semreg.AssetID{kept}}},
		Frontier:     []graph.FrontierEntry{{ResourceID: hiddenID}, {ResourceID: keptID}},
		Cut: graph.CutRef{
			Completeness: graph.CutComplete,
			Members:      []graph.CutMember{{AssetID: kept}, {AssetID: hidden}},
			NotIncluded:  []graph.NotIncludedAsset{{AssetID: hidden, Reason: graph.NotIncludedExcluded}, {AssetID: kept, Reason: graph.NotIncludedSourceUnavailable}},
		},
		Entry: graph.EntryPoint{Kind: graph.EntryResource, Resource: hiddenID},
	}
	filteredLens := gatewayScopeLens(lens, allowed, index)
	lensRaw, err := json.Marshal(filteredLens)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(lensRaw, []byte("asset:hidden")) || bytes.Contains(lensRaw, []byte("resource:hidden")) {
		t.Fatalf("filtered lens leaked: %s", lensRaw)
	}
	if !bytes.Contains(lensRaw, []byte("resource:kept")) || !bytes.Contains(lensRaw, []byte("resource:other")) || !bytes.Contains(lensRaw, []byte(string(graph.NotIncludedSourceUnavailable))) {
		t.Fatalf("filtered lens dropped a kept row: %s", lensRaw)
	}
	if filteredLens.Cut.Completeness != graph.CutPartial || filteredLens.Resources == nil || filteredLens.Cut.Members == nil {
		t.Fatalf("filtered lens shape: %+v", filteredLens.Cut)
	}
}

// manyFactsDriver publishes one asset with more observed facts than the default
// reservation of the kernel holds: every fact of manyFacts for each pack.
type manyFactsDriver struct {
	*surfaceDriverFactory
	packs int
}

var manyFacts = []struct{ id, unit string }{
	{"storage.state.soc", "unit.ratio"}, {"storage.pack.voltage", "unit.volt"}, {"storage.pack.current", "unit.ampere"}, {"storage.temperature.pack", "unit.kelvin"},
}

// manyFactValue is a different canonical coefficient for every fact.
func manyFactValue(pack, fact int) int { return 100*pack + 10*fact + 1 }

func (d *manyFactsDriver) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return &manyFactsInstance{drivers: d}, nil
}

type manyFactsInstance struct {
	surfaceInstance
	drivers *manyFactsDriver
}

func (i *manyFactsInstance) Start(ctx context.Context, session driver.Session) error {
	err := i.drivers.publishFacts(ctx, session)
	if err != nil {
		i.drivers.fail(err)
	}
	return err
}

func (d *manyFactsDriver) publishFacts(ctx context.Context, session driver.Session) error {
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	basis := []semreg.EvidenceRef{surfaceEvidence("many")}
	now := time.Now()
	batch := semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: basis[0],
			StartedAt: surfaceTime(now.Add(-time.Second)), State: semreg.SourceCurrent, Revision: "1"}},
	}
	epoch, generation, source := semreg.SourceEpochID("placeholder"), semreg.Uint64("1"), semreg.SourceID("placeholder")
	wall, mono := surfaceTime(now), semreg.MonotonicPoint{ClockEpochID: "clock:many", Nanoseconds: "1"}
	for n := range d.packs {
		slot := fmt.Sprintf("pack-%03d", n)
		pack := semreg.ResourceID("resource:many:" + slot)
		text, binding := string(pack), semreg.NativeBindingID("binding:many:"+slot)
		batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{BindingID: binding, NativeResource: surfaceEvidence(slot), State: semreg.BindingCurrent, Revision: "1"})
		batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{BindingID: binding, Resource: &pack, State: semreg.LinkQualified, Basis: basis, Revision: "1"})
		batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{ResourceID: pack, Kind: "resource.battery_pack", State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: basis},
			Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:operator:" + slot), Evidence: basis}})
		for index, fact := range manyFacts {
			name := slot + ":" + fact.id
			batch.FactUpserts = append(batch.FactUpserts, semreg.FactCandidate{
				CandidateID: semreg.CandidateID("candidate:many:" + name), Revision: "1",
				Value: &semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: strconv.Itoa(manyFactValue(n, index)), Exponent10: -4}, Unit: semreg.DefinitionID(fact.unit)}},
				Key: semreg.FactKey{PackID: "helianthus.pack.storage", PackVersion: semreg.SemanticVersion(hostStoragePack.Version), FactID: semreg.DefinitionID(fact.id),
					Dimensions: []semreg.Dimension{{ID: "storage.dimension.pack", Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}}},
				Quality: semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted,
					Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
				Times:           semreg.Times{ReceivedAt: wall, ReceiptMonotonic: mono, EvaluatedAt: wall, EvaluateMonotonic: mono},
				FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy:many", Version: "1.0.0", FreshForNS: "60000000000", RetainForNS: "120000000000", MaxWallUncertaintyNS: "0"},
				BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation, Evidence: basis,
				Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:many:" + name), Kind: semreg.OriginNativeObservation, SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: basis},
			})
		}
	}
	slices.SortFunc(batch.FactUpserts, func(a, b semreg.FactCandidate) int { return cmp.Compare(a.CandidateID, b.CandidateID) })
	if err := tx.Stage(batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// TestGatewayHostHoldsAnAssetWithManyFacts opens the gateway's own host
// configuration. The kernel's default reservation is 40 observations for an
// asset; an installation with a larger asset must keep every fact.
func TestGatewayHostHoldsAnAssetWithManyFacts(t *testing.T) {
	const packs = 30
	drivers := &manyFactsDriver{newSurfaceDriverFactory(false), packs}
	opened := openPlannedHostForTest(t, []gatewayHostInstance{{Kind: string(surfaceDriverKind), Instance: "many", Enabled: true}}, drivers)
	if err := opened.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	var readErr error
	read := func() map[string]string {
		var currents []hostSemanticCurrent
		currents, readErr = hostSemanticCurrents(context.Background(), opened.site.Tree(), hostStoragePack, time.Now)
		if len(currents) == 0 {
			return nil
		}
		values := map[string]string{}
		for _, envelope := range currents[0].Snapshot.Facts {
			values[*envelope.Key.Dimensions[0].Value.Text+" "+string(envelope.Key.FactID)] = string(envelope.Candidates[0].Value.Quantity.Number.Coefficient)
		}
		return values
	}
	deadline := time.Now().Add(8 * time.Second)
	for len(read()) == 0 && drivers.failure() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if err := drivers.failure(); err != nil {
		t.Fatalf("the publication of %d facts is refused: %v", packs*len(manyFacts), err)
	}
	held := read()
	for n := range packs {
		for index, fact := range manyFacts {
			name := fmt.Sprintf("resource:many:pack-%03d %s", n, fact.id)
			if got := held[name]; got != strconv.Itoa(manyFactValue(n, index)) {
				t.Fatalf("%s = %q; %d facts are held: %v", name, got, len(held), readErr)
			}
		}
	}
	if len(held) != 120 {
		t.Fatalf("%d facts are held", len(held))
	}
}
