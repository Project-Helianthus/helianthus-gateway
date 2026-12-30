package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-gateway/portalgraphql"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

type portalCatalogBarrierSource struct {
	contributions *gatewayPortalCatalogContributions
	entered       chan struct{}
	release       chan struct{}
	once          sync.Once
}

func (s *portalCatalogBarrierSource) Capture(time.Time) (catalogv1.Capture, error) {
	s.once.Do(func() { close(s.entered) })
	<-s.release
	return catalogv1.Capture{}, nil
}
func (s *portalCatalogBarrierSource) PortalCatalogContributions() *gatewayPortalCatalogContributions {
	return s.contributions
}

func (c *portalCapture) add(attribution portalAttribution, descriptor contributionv1.Manifest, snapshot semreg.Snapshot, evaluation any, selections any, projection any) {
	resource, reason := portalSnapshotResource(attribution, descriptor, snapshot, evaluation, selections, projection)
	if reason != "" {
		c.drop(descriptor, snapshot.AssetID, portalResourceContext(descriptor), reason)
		return
	}
	c.resources = append(c.resources, resource)
}

// portalSnapshotCapture captures one asset snapshot for one descriptor.
func portalSnapshotCapture(attribution portalAttribution, descriptor contributionv1.Manifest, snapshot semreg.Snapshot, evaluation any, selections any, projection any) ([]catalogv1.Resource, []catalogv1.Field, []gatewayPortalCatalogDiagnostic) {
	out := portalCapture{resources: []catalogv1.Resource{}, fields: []catalogv1.Field{}, diagnostics: []gatewayPortalCatalogDiagnostic{}}
	out.add(attribution, descriptor, snapshot, evaluation, selections, projection)
	return out.resources, out.fields, out.diagnostics
}

func appendPortalSnapshot(resources []catalogv1.Resource, fields []catalogv1.Field, descriptor contributionv1.Manifest, snapshot semreg.Snapshot, evaluation any, selections any, projection any) ([]catalogv1.Resource, []catalogv1.Field) {
	r, f, _ := portalSnapshotCapture(portalAttribution{}, descriptor, snapshot, evaluation, selections, projection)
	return append(resources, r...), append(fields, f...)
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

func startPortalTestLease(t *testing.T, contributions *gatewayPortalCatalogContributions, manifest contributionv1.Manifest) *gatewayPortalContributionLifecycle {
	t.Helper()
	lease, err := startGatewayPortalContributionLifecycle(contributions, contributionv1.DriverGeneration{DriverID: manifest.Contributor.DriverID, Generation: 1}, []contributionv1.Manifest{manifest})
	if err != nil {
		t.Fatal(err)
	}
	return lease
}

func startPortalTestBaseline(t *testing.T, contributions *gatewayPortalCatalogContributions) []*gatewayPortalContributionLifecycle {
	t.Helper()
	return []*gatewayPortalContributionLifecycle{
		startPortalTestLease(t, contributions, driverPVPage(t)),
		startPortalTestLease(t, contributions, driverStoragePage(t)),
		startPortalTestLease(t, contributions, driverEVSEPage(t)),
	}
}

func TestPortalCatalogDescriptorsUseAcceptedSemRegMetadata(t *testing.T) {
	index, err := newGatewayPortalSemanticIndex()
	if err != nil {
		t.Fatal(err)
	}
	manifests := []contributionv1.Manifest{driverPVPage(t), driverStoragePage(t), driverEVSEPage(t)}
	if len(manifests) != 3 {
		t.Fatalf("descriptor count = %d; want PV, Storage and EVSE", len(manifests))
	}
	want := map[string]struct{}{"pv.ac.frequency": {}, "storage.state.soc": {}, "evse.limit.configured_current": {}}
	for _, manifest := range manifests {
		if _, err := contributionv1.CanonicalDigest(manifest, index); err != nil {
			t.Fatalf("descriptor %s does not validate against SemReg metadata: %v", manifest.ManifestID, err)
		}
		for _, field := range manifest.Fields {
			delete(want, field.Ref.ID)
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing production descriptor fields: %v", want)
	}
}

func TestPortalCatalogProductionResourcesBindExactSemanticContext(t *testing.T) {
	for _, descriptor := range []contributionv1.Manifest{driverPVPage(t), driverStoragePage(t), driverEVSEPage(t)} {
		t.Run(descriptor.ManifestID, func(t *testing.T) {
			serviceRef := semanticRef(descriptor.Fields[0].ServiceRef)
			capabilityRef := semanticRef(descriptor.Fields[0].CapabilityRef)
			snapshot := semreg.Snapshot{
				AssetID:    "asset",
				SnapshotID: "snapshot",
				Services: []semreg.ServiceInstance{{
					InstanceID: "service-instance", AssetID: "asset", Definition: serviceRef,
					BindingID: "binding", SourceEpochID: "epoch", DriverGeneration: "7",
				}},
				Capabilities: []semreg.CapabilityInstance{{
					InstanceID: "capability-instance", AssetID: "asset", Definition: capabilityRef,
					ServiceInstance: "service-instance", BindingID: "binding", SourceEpochID: "epoch", DriverGeneration: "7",
				}},
				Sources:  []semreg.SourceDescriptor{{SourceID: "source", SourceEpochID: "epoch", State: semreg.SourceCurrent}},
				Bindings: []semreg.NativeBinding{{BindingID: "binding", AssetID: "asset", SourceID: "source", SourceEpochID: "epoch", DriverGeneration: "7", State: semreg.BindingCurrent}},
			}
			resources, _ := appendPortalSnapshot(nil, nil, descriptor, snapshot, semreg.EvaluationView{}, []semreg.Selection{}, map[string]any{})
			if len(resources) != 1 || resources[0].ID != descriptor.Groups[0].ResourceContext || resources[0].Source.AssetID != "asset" || resources[0].ServiceID != descriptor.Fields[0].ServiceRef.ID || resources[0].CapabilityID != descriptor.Fields[0].CapabilityRef.ID || resources[0].Source.DriverGeneration != 7 {
				t.Fatalf("resource context=%+v", resources)
			}
			snapshot.Capabilities = nil
			resources, _ = appendPortalSnapshot(nil, nil, descriptor, snapshot, semreg.EvaluationView{}, []semreg.Selection{}, map[string]any{})
			if len(resources) != 0 {
				t.Fatalf("resource emitted without exact capability context: %+v", resources)
			}
		})
	}
}

// Each production descriptor is published under a runtime driver that differs
// from its contribution driver; with the hub's resolution the one source of
// the asset is still the owner's and the resource keeps the descriptor's
// attribution.
func TestPortalCatalogAttributesProductionRuntimeDriversToTheirDescriptors(t *testing.T) {
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	for _, lease := range startPortalTestBaseline(t, contributions) {
		defer lease.Stop()
	}
	for _, family := range []struct {
		descriptor contributionv1.Manifest
		runtime    string
	}{{driverPVPage(t), "pv_sunspec"}, {driverStoragePage(t), "growatt_storage"}, {driverEVSEPage(t), "tesla_evse"}} {
		t.Run(family.descriptor.ManifestID, func(t *testing.T) {
			if family.runtime == family.descriptor.Contributor.DriverID {
				t.Fatalf("runtime driver %q equals the contribution driver", family.runtime)
			}
			service := semanticRef(family.descriptor.Fields[0].ServiceRef)
			capability := semanticRef(family.descriptor.Fields[0].CapabilityRef)
			snapshot := portalContributorSnapshot(service, capability, []string{"owner"}, "owner")
			attribution := portalAttribution{drivers: portalTestDrivers{"source:owner": family.runtime}, accepted: contributions.snapshot().Accepted}.ownedBy("source:owner")
			resources, _, diagnostics := portalSnapshotCapture(attribution, family.descriptor, snapshot, semreg.EvaluationView{}, []semreg.Selection{}, map[string]any{})
			if len(diagnostics) != 0 || len(resources) != 1 {
				t.Fatalf("resources=%d diagnostics=%+v", len(resources), diagnostics)
			}
			if got := resources[0]; got.ContributionDriverID != family.descriptor.Contributor.DriverID || got.ContributionManifestID != family.descriptor.ManifestID || got.Source.BindingID != "binding:owner" {
				t.Fatalf("resource attributed to %s %s on %s", got.ContributionDriverID, got.ContributionManifestID, got.Source.BindingID)
			}
		})
	}
}

func TestAppendPortalSnapshotUsesMatchedCurrentBindingAndEpochScalars(t *testing.T) {
	descriptor := driverPVPage(t)
	serviceRef := semanticRef(descriptor.Fields[0].ServiceRef)
	capabilityRef := semanticRef(descriptor.Fields[0].CapabilityRef)
	const binding = semreg.NativeBindingID("binding:current")
	const epoch = semreg.SourceEpochID("epoch:current")
	snapshot := semreg.Snapshot{
		AssetID: "asset", SnapshotID: "snapshot",
		Services:     []semreg.ServiceInstance{{InstanceID: "service:current", AssetID: "asset", Definition: serviceRef, BindingID: binding, SourceEpochID: epoch, DriverGeneration: "7"}},
		Capabilities: []semreg.CapabilityInstance{{InstanceID: "capability:current", AssetID: "asset", Definition: capabilityRef, ServiceInstance: "service:current", BindingID: binding, SourceEpochID: epoch, DriverGeneration: "7"}},
	}
	for i := 0; i < 8; i++ {
		historicalBinding := semreg.NativeBindingID(fmt.Sprintf("binding:historical:%d", i))
		historicalEpoch := semreg.SourceEpochID(fmt.Sprintf("epoch:historical:%d", i))
		snapshot.Sources = append(snapshot.Sources, semreg.SourceDescriptor{SourceID: semreg.SourceID(fmt.Sprintf("source:historical:%d", i)), SourceEpochID: historicalEpoch, State: semreg.SourceRetired})
		snapshot.Bindings = append(snapshot.Bindings, semreg.NativeBinding{BindingID: historicalBinding, AssetID: "asset", SourceEpochID: historicalEpoch, DriverGeneration: "6", State: semreg.BindingRetired})
	}
	snapshot.Sources = append(snapshot.Sources, semreg.SourceDescriptor{SourceID: "source:current", SourceEpochID: epoch, State: semreg.SourceCurrent})
	snapshot.Bindings = append(snapshot.Bindings, semreg.NativeBinding{BindingID: binding, AssetID: "asset", SourceID: "source:current", SourceEpochID: epoch, DriverGeneration: "7", State: semreg.BindingCurrent})
	resources, _ := appendPortalSnapshot(nil, nil, descriptor, snapshot, semreg.EvaluationView{}, []semreg.Selection{}, map[string]any{})
	if len(resources) != 1 {
		t.Fatalf("resources=%+v", resources)
	}
	if got := resources[0].Source; got.BindingID != string(binding) || got.SourceEpoch != string(epoch) {
		t.Fatalf("capture scalars binding=%q epoch=%q", got.BindingID, got.SourceEpoch)
	}
	if !bytes.Contains(resources[0].Source.Snapshot, []byte("binding:historical:7")) || !bytes.Contains(resources[0].Source.Snapshot, []byte("binding:current")) {
		t.Fatalf("snapshot lost nested binding evidence: %s", resources[0].Source.Snapshot)
	}
	withoutResource := func(name string, mutate func(*semreg.Snapshot)) {
		t.Helper()
		candidate := snapshot
		candidate.Sources = append([]semreg.SourceDescriptor(nil), snapshot.Sources...)
		candidate.Bindings = append([]semreg.NativeBinding(nil), snapshot.Bindings...)
		candidate.Services = append([]semreg.ServiceInstance(nil), snapshot.Services...)
		candidate.Capabilities = append([]semreg.CapabilityInstance(nil), snapshot.Capabilities...)
		mutate(&candidate)
		got, _ := appendPortalSnapshot(nil, nil, descriptor, candidate, semreg.EvaluationView{}, []semreg.Selection{}, map[string]any{})
		if len(got) != 0 {
			t.Fatalf("%s emitted resource: %+v", name, got)
		}
	}
	withoutResource("inconsistent capability epoch", func(candidate *semreg.Snapshot) { candidate.Capabilities[0].SourceEpochID = "epoch:inconsistent" })
	withoutResource("inconsistent capability generation", func(candidate *semreg.Snapshot) { candidate.Capabilities[0].DriverGeneration = "8" })
	withoutResource("missing bindings", func(candidate *semreg.Snapshot) { candidate.Bindings = nil })
	withoutResource("retired binding", func(candidate *semreg.Snapshot) {
		candidate.Bindings[len(candidate.Bindings)-1].State = semreg.BindingRetired
	})
	withoutResource("binding generation mismatch", func(candidate *semreg.Snapshot) { candidate.Bindings[len(candidate.Bindings)-1].DriverGeneration = "8" })
	withoutResource("missing sources", func(candidate *semreg.Snapshot) { candidate.Sources = nil })
	withoutResource("retired source", func(candidate *semreg.Snapshot) {
		candidate.Sources[len(candidate.Sources)-1].State = semreg.SourceRetired
	})
	withoutResource("source epoch mismatch", func(candidate *semreg.Snapshot) {
		candidate.Sources[len(candidate.Sources)-1].SourceEpochID = "epoch:inconsistent"
	})
}

// TestPortalCatalogRuntimeHandlerInstallsProductionDescriptors mounts the
// production portal mux. Both catalog composers receive the host invoker and
// revalidator. The claim cases vary every claim field:
//
//   - CatalogRevision: Composer.Invoke compares the served revision and returns ErrStale.
//   - Digest: a non-empty wrong digest fails matchesDigest and Invoke returns ErrStale.
//   - DriverID, ManifestID, ManifestVersion, ActionID, ResourceID, CapabilityID,
//     SnapshotID, Revision, BindingID, SourceEpoch and DriverGeneration: matchesClaim
//     returns ErrUnauthorized before the revalidator runs.
//   - IdempotencyKey empty, Deadline zero and Deadline in the past: Invoke returns
//     ErrStale before it looks the action up.
//
// The accepted call is the one that reaches gatewayHostActionAdmission.Revalidate
// and then Invoke. The idempotency key selects one native execution and is not
// the procedure input. Two different keys each execute once.
func TestPortalCatalogRuntimeHandlerInstallsProductionDescriptors(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(resetGatewayComposedSurfaces)
	opened, factory, _ := openSurfaceHost(t, dir, false)
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	leases := startPortalTestBaseline(t, contributions)
	defer func() {
		for _, lease := range leases {
			lease.Stop()
		}
	}()
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(opened, source)
	publishSurfaceManifests(t, contributions)
	mux := http.NewServeMux()
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{SharedSemanticView: func(context.Context) (semanticview.View, error) {
		return semanticview.View{}, nil
	}}, source)
	for _, instance := range surfaceHostInstances() {
		if got := hookObserved(opened, surfaceDriverKind, driver.InstanceKey(instance.Instance)); got != string(life.ObservedRunning) {
			t.Fatalf("instance %s is %s before the Portal request matrix, want RUNNING", instance.Instance, got)
		}
	}
	paths := []string{"/graphql/portal/v1", "/portal/graphql/portal/v1"}
	for _, path := range paths {
		body := portalMuxPost(t, mux, path, `{"operationName":"PortalCatalogV1","variables":{}}`)
		for _, want := range []string{`"portal.pv"`, `"portal.storage"`, `"portal.evse"`, `"pairing"`, `"resource:surface:`} {
			if !bytes.Contains(body, []byte(want)) {
				t.Fatalf("%s omitted %s: %s", path, want, body)
			}
		}
		portalAssertTargetReport(t, mux, path, contributions)
	}
	catalog := portalDecodeCatalog(t, portalMuxPost(t, mux, paths[0], `{"operationName":"PortalCatalogV1","variables":{}}`))
	again := portalDecodeCatalog(t, portalMuxPost(t, mux, paths[0], `{"operationName":"PortalCatalogV1","variables":{}}`))
	if again.CatalogRevision != catalog.CatalogRevision {
		t.Fatalf("catalog revision moved %q -> %q resources %d -> %d", catalog.CatalogRevision, again.CatalogRevision, len(catalog.Resources), len(again.Resources))
	}
	before := factory.pairingSum()
	keys := []string{"marker-gateway", "marker-contribution"}
	for i, path := range paths {
		// Each composer seals its own catalog revision. The claim is the catalog that path just served.
		served := catalog
		if path != paths[0] {
			served = portalDecodeCatalog(t, portalMuxPost(t, mux, path, `{"operationName":"PortalCatalogV1","variables":{}}`))
		}
		action, digest := portalSurfaceAction(t, served)
		claim := portalSurfaceClaim(served, action, digest, keys[i])
		native := portalInvokeNative(t, mux, path, claim)
		if strings.Contains(native, keys[i]) || native == "" || !strings.HasPrefix(native, "surface.") || !strings.HasSuffix(native, ":") {
			t.Fatalf("%s native = %s", path, native)
		}
	}
	if factory.pairingSum() != before+2 {
		t.Fatalf("pairing calls = %d, want %d", factory.pairingSum(), before+2)
	}
	rejectAction, rejectDigest := portalSurfaceAction(t, catalog)
	portalRejectClaimFields(t, mux, paths[0], portalSurfaceClaim(catalog, rejectAction, rejectDigest, "marker-reject"), factory)

	body := portalMuxPost(t, mux, paths[0], `{"operationName":"PortalCatalogV1","variables":{}}`)
	for _, want := range []string{`"resource:surface:surface.one"`, `"resource:surface:surface.two"`} {
		if !bytes.Contains(body, []byte(want)) {
			t.Fatalf("catalog omitted %s after both instances started: %s", want, body)
		}
	}
	entries, err := contributions.index.catalogElements(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	portalAssertPresentationExcluded(t, entries, body)
}

// Hold startup only while exercising instance setup and its member key.
// Release it before checking that setup rejects the registered device node.
func TestPortalSetupDispatchBeforeDeviceRegistration(t *testing.T) {
	opened, factory, started := openSurfaceHost(t, t.TempDir(), true)
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	t.Cleanup(func() {
		factory.release()
		select {
		case err := <-started:
			if err != nil {
				t.Errorf("surface start: %v", err)
			}
		case <-time.After(8 * time.Second):
			t.Errorf("surface start did not return")
		}
	})
	state := factory.readyState()
	if state == nil || state.device.ID != "" {
		t.Fatalf("setup ran after the device existed: %+v", state)
	}
	marker := []byte("before-device")
	calls := state.pairing.Load()
	setup := gatewaySetupSurface{tree: opened.site.Tree()}
	outcome, err := setup.Dispatch(context.Background(), hookMemberKey(string(surfaceDriverKind), state.key, state.root, "pairing"), marker)
	if err != nil || !bytes.Contains(outcome.Native, marker) || state.pairing.Load() != calls+1 || state.deviceCalls.Load() != 0 {
		t.Fatalf("instance setup before the device: %v %s calls %d", err, outcome.Native, state.pairing.Load())
	}
	if err := dispatchDangles(setup.Dispatch(context.Background(), hookMemberKey("family.other", state.key, state.root, "pairing"), marker)); err != nil || state.pairing.Load() != calls+1 {
		t.Fatalf("wrong namespace called pairing: %v calls %d", err, state.pairing.Load())
	}
	if _, err := setup.Dispatch(context.Background(), hookMemberKey(string(surfaceDriverKind), "surface.other", state.root, "pairing"), marker); err == nil || state.pairing.Load() != calls+1 {
		t.Fatalf("wrong instance = %v calls %d", err, state.pairing.Load())
	}
	if err := dispatchDangles(setup.Dispatch(context.Background(), hookMemberKey(string(surfaceDriverKind), state.key, state.root, "other"), marker)); err != nil || state.pairing.Load() != calls+1 {
		t.Fatalf("wrong local called pairing: %v calls %d", err, state.pairing.Load())
	}
	factory.release()
	factory.waitRunning(t, opened)
	if state.device.ID == "" {
		t.Fatal("device node was not registered")
	}
	if _, err := setup.Dispatch(context.Background(), hookMemberKey(string(surfaceDriverKind), state.key, state.device, "pairing"), marker); !errors.Is(err, errGatewayHookLevel) || state.deviceCalls.Load() != 0 {
		t.Fatalf("device setup = %v device calls %d", err, state.deviceCalls.Load())
	}
}

func portalMuxPost(t *testing.T, mux *http.ServeMux, path, payload string) []byte {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload))
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("%s status=%d body=%s", path, res.Code, res.Body.String())
	}
	return res.Body.Bytes()
}

func portalDecodeCatalog(t *testing.T, body []byte) catalogv1.Catalog {
	t.Helper()
	var decoded struct {
		Data struct {
			PortalCatalogV1 catalogv1.Catalog `json:"portalCatalogV1"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Errors) != 0 {
		t.Fatalf("catalog errors: %+v", decoded.Errors)
	}
	return decoded.Data.PortalCatalogV1
}

func portalSurfaceAction(t *testing.T, catalog catalogv1.Catalog) (catalogv1.Action, string) {
	t.Helper()
	for _, action := range catalog.Actions {
		if action.NativeMemberID != "pairing" || action.ResourceID == "" {
			continue
		}
		return portalSurfaceActionDigest(t, catalog, action)
	}
	t.Fatalf("pairing action was not discovered: %+v", catalog.Actions)
	return catalogv1.Action{}, ""
}

func portalSurfaceActionFor(t *testing.T, catalog catalogv1.Catalog, resourceID string) (catalogv1.Action, string) {
	t.Helper()
	for _, action := range catalog.Actions {
		if action.NativeMemberID == "pairing" && action.ResourceID == resourceID {
			return portalSurfaceActionDigest(t, catalog, action)
		}
	}
	t.Fatalf("pairing action for %s was not discovered: %+v", resourceID, catalog.Actions)
	return catalogv1.Action{}, ""
}

func portalSurfaceActionDigest(t *testing.T, catalog catalogv1.Catalog, action catalogv1.Action) (catalogv1.Action, string) {
	t.Helper()
	for _, item := range catalog.Contributions {
		if item.DriverID == action.ContributionDriverID && item.ManifestID == action.ContributionManifestID && item.ManifestVersion == action.ContributionManifestVersion && item.Digest != "" {
			return action, item.Digest
		}
	}
	t.Fatalf("pairing action %s has no digest", action.ResourceID)
	return catalogv1.Action{}, ""
}

func TestGatewayNativeActionDispatchFollowsTheSelectedResource(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(resetGatewayComposedSurfaces)
	opened, factory, _ := openSurfaceHost(t, dir, false)
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	leases := startPortalTestBaseline(t, contributions)
	defer func() {
		for _, lease := range leases {
			lease.Stop()
		}
	}()
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(opened, source)
	publishSurfaceManifests(t, contributions)
	mux := http.NewServeMux()
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{SharedSemanticView: func(context.Context) (semanticview.View, error) {
		return semanticview.View{}, nil
	}}, source)
	catalog := portalDecodeCatalog(t, portalMuxPost(t, mux, "/graphql/portal/v1", `{"operationName":"PortalCatalogV1","variables":{}}`))
	one := factory.state(driver.InstanceKey("surface.one"))
	two := factory.state(driver.InstanceKey("surface.two"))
	if one == nil || two == nil {
		t.Fatal("both instances are required")
	}
	// The second resource is invoked first. A lookup that ignores the resource
	// executes pairing on whichever instance was registered first.
	portalInvokeSurfacePairing(t, mux, catalog, "resource:surface:surface.two", "marker-two", two, one)
	portalInvokeSurfacePairing(t, mux, catalog, "resource:surface:surface.one", "marker-one", one, two)
}

func portalInvokeSurfacePairing(t *testing.T, mux *http.ServeMux, catalog catalogv1.Catalog, resourceID, marker string, selected, other *surfaceInstanceState) {
	t.Helper()
	action, digest := portalSurfaceActionFor(t, catalog, resourceID)
	beforeSelected := selected.pairing.Load()
	beforeOther := other.pairing.Load()
	beforeDevices := selected.deviceCalls.Load() + other.deviceCalls.Load()
	native := portalInvokeNative(t, mux, "/graphql/portal/v1", portalSurfaceClaim(catalog, action, digest, marker))
	if native != string(selected.key)+":" || strings.Contains(native, marker) {
		t.Fatalf("%s native = %s", resourceID, native)
	}
	if selected.pairing.Load() != beforeSelected+1 || other.pairing.Load() != beforeOther || selected.deviceCalls.Load()+other.deviceCalls.Load() != beforeDevices {
		t.Fatalf("%s pairing selected=%d other=%d devices=%d", resourceID, selected.pairing.Load(), other.pairing.Load(), selected.deviceCalls.Load()+other.deviceCalls.Load())
	}
}

func portalSurfaceClaim(catalog catalogv1.Catalog, action catalogv1.Action, digest, key string) catalogv1.Claims {
	return catalogv1.Claims{
		CatalogRevision: catalog.CatalogRevision, Digest: digest, DriverID: action.ContributionDriverID,
		ManifestID: action.ContributionManifestID, ManifestVersion: action.ContributionManifestVersion,
		ActionID: action.ID, ResourceID: action.ResourceID, CapabilityID: action.CapabilityID,
		SnapshotID: action.Source.SnapshotID, Revision: action.Source.Revision, BindingID: action.Source.BindingID,
		SourceEpoch: action.Source.SourceEpoch, IdempotencyKey: key, DriverGeneration: action.Source.DriverGeneration,
		Deadline: time.Now().Add(2 * time.Minute),
	}
}

func portalInvokeNative(t *testing.T, mux *http.ServeMux, path string, claim catalogv1.Claims) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}})
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Data struct {
			PortalActionInvokeV1 map[string]string `json:"portalActionInvokeV1"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(portalMuxPost(t, mux, path, string(raw)), &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Errors) != 0 || decoded.Data.PortalActionInvokeV1["native"] == "" {
		t.Fatalf("invoke errors=%+v result=%+v revision=%q deadline=%s key=%q digest=%q snap=%q", decoded.Errors, decoded.Data.PortalActionInvokeV1, claim.CatalogRevision, claim.Deadline.Format(time.RFC3339Nano), claim.IdempotencyKey, claim.Digest, claim.SnapshotID)
	}
	return decoded.Data.PortalActionInvokeV1["native"]
}

func portalRejectClaimFields(t *testing.T, mux *http.ServeMux, path string, claim catalogv1.Claims, factory *surfaceDriverFactory) {
	t.Helper()
	// CatalogRevision is the composer's revision, not the source snapshot.
	catalog := portalDecodeCatalog(t, portalMuxPost(t, mux, path, `{"operationName":"PortalCatalogV1","variables":{}}`))
	claim.CatalogRevision = catalog.CatalogRevision
	cases := []struct {
		name   string
		mutate func(*catalogv1.Claims)
		want   string
	}{
		{"catalog revision", func(c *catalogv1.Claims) { c.CatalogRevision += "-mutated" }, catalogv1.ErrStale.Error()},
		{"digest", func(c *catalogv1.Claims) { c.Digest += "-mutated" }, catalogv1.ErrStale.Error()},
		{"driver", func(c *catalogv1.Claims) { c.DriverID += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"manifest", func(c *catalogv1.Claims) { c.ManifestID += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"manifest version", func(c *catalogv1.Claims) { c.ManifestVersion = "9.9.9" }, catalogv1.ErrUnauthorized.Error()},
		{"action", func(c *catalogv1.Claims) { c.ActionID += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"resource", func(c *catalogv1.Claims) { c.ResourceID += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"capability", func(c *catalogv1.Claims) { c.CapabilityID += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"snapshot", func(c *catalogv1.Claims) { c.SnapshotID += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"revision", func(c *catalogv1.Claims) { c.Revision += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"binding", func(c *catalogv1.Claims) { c.BindingID += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"source epoch", func(c *catalogv1.Claims) { c.SourceEpoch += "-mutated" }, catalogv1.ErrUnauthorized.Error()},
		{"driver generation", func(c *catalogv1.Claims) { c.DriverGeneration++ }, catalogv1.ErrUnauthorized.Error()},
		{"idempotency key", func(c *catalogv1.Claims) { c.IdempotencyKey = "" }, catalogv1.ErrStale.Error()},
		{"deadline zero", func(c *catalogv1.Claims) { c.Deadline = time.Time{} }, catalogv1.ErrStale.Error()},
		{"deadline past", func(c *catalogv1.Claims) { c.Deadline = time.Now().Add(-time.Minute) }, catalogv1.ErrStale.Error()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mutated := claim
			tc.mutate(&mutated)
			before := factory.pairingSum()
			raw, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": mutated}})
			if err != nil {
				t.Fatal(err)
			}
			body := portalMuxPost(t, mux, path, string(raw))
			var decoded struct {
				Errors []struct {
					Message string `json:"message"`
				} `json:"errors"`
			}
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatal(err)
			}
			if len(decoded.Errors) != 1 || decoded.Errors[0].Message != tc.want || factory.pairingSum() != before {
				t.Fatalf("mutation %s body=%s calls %d", tc.name, body, factory.pairingSum())
			}
		})
	}
}

func portalAssertTargetReport(t *testing.T, mux *http.ServeMux, path string, contributions *gatewayPortalCatalogContributions) {
	t.Helper()
	body := portalMuxPost(t, mux, path, `{"operationName":"PortalTargetReportV1","variables":{}}`)
	var decoded struct {
		Data struct {
			PortalTargetReportV1 catalogv1.TargetReport `json:"portalTargetReportV1"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	report := decoded.Data.PortalTargetReportV1
	if len(report.Descriptors) < 32 || report.TargetID != catalogv1.PortalTarget {
		t.Fatalf("%s target report has %d descriptors", path, len(report.Descriptors))
	}
	for _, descriptor := range report.Descriptors {
		if descriptor.Disposition != graph.DispositionUnsupported || descriptor.Reason != "catalog.reason.target_presentation" {
			t.Fatalf("descriptor %+v is graph content", descriptor)
		}
	}
	entries, err := contributions.index.catalogElements(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	portalAssertPresentationExcluded(t, entries, body)
}

func portalAssertPresentationExcluded(t *testing.T, entries []graph.Element, catalogBody []byte) {
	t.Helper()
	seen := 0
	for _, entry := range entries {
		if entry.ElementKind != graph.KindPresentation || entry.Presentation == nil || entry.Presentation.Target != graph.TargetPortal {
			continue
		}
		seen++
		if entry.Disposition != graph.DispositionUnsupported || string(entry.Reason) != "catalog.reason.target_presentation" || len(entry.Planes) != 0 {
			t.Fatalf("presentation %+v is in graph content", entry.Ref)
		}
		ref, ok := entry.Ref.DefinitionRef()
		if ok && bytes.Contains(catalogBody, []byte(`"`+string(ref.ID)+`"`)) && bytes.Contains(catalogBody, []byte(`"resource_id":"`+string(ref.ID)+`"`)) {
			t.Fatalf("presentation %s is a catalog resource", ref.ID)
		}
	}
	if seen < 32 {
		t.Fatalf("portal presentation descriptors = %d", seen)
	}
}

func TestPortalCatalogSourceLifecycleWithdrawsOwnedGenerations(t *testing.T) {
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	leases := startPortalTestBaseline(t, contributions)
	source := newGatewayPortalCatalogSource(contributions)
	h := newPortalCatalogV1Handler(source)
	request := func() []byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", bytes.NewBufferString(`{"operationName":"PortalCatalogV1","variables":{}}`))
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		if res.Code != http.StatusOK {
			t.Fatalf("handler status=%d body=%s", res.Code, res.Body.String())
		}
		return res.Body.Bytes()
	}
	if body := request(); !bytes.Contains(body, []byte(`"portal.pv"`)) || !bytes.Contains(body, []byte(`"portal.storage"`)) || !bytes.Contains(body, []byte(`"portal.evse"`)) {
		t.Fatalf("source lifecycle did not publish all owned descriptors: %s", body)
	}
	for _, lease := range leases {
		lease.Stop()
	}
	if body := request(); bytes.Contains(body, []byte(`"portal.pv"`)) || bytes.Contains(body, []byte(`"portal.storage"`)) || bytes.Contains(body, []byte(`"portal.evse"`)) {
		t.Fatalf("source lifecycle did not withdraw its exact owned generations: %s", body)
	}
}

func TestPortalCatalogHandlerAdmitsAndWithdrawsDriverGeneration(t *testing.T) {
	contributions := newPortalFixtureContributions(t)
	leases := []*gatewayPortalContributionLifecycle{
		startPortalTestLease(t, contributions, portalFixtureManifest(driverPVPage(t))),
		startPortalTestLease(t, contributions, portalFixtureManifest(driverStoragePage(t))),
		startPortalTestLease(t, contributions, portalFixtureManifest(driverEVSEPage(t))),
	}
	defer func() {
		for _, lease := range leases {
			lease.Stop()
		}
	}()
	source := newGatewayPortalCatalogSource(contributions)
	h := newPortalCatalogV1Handler(source)
	request := func() []byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", bytes.NewBufferString(`{"operationName":"PortalCatalogV1","variables":{}}`))
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		if res.Code != http.StatusOK {
			t.Fatalf("handler status=%d body=%s", res.Code, res.Body.String())
		}
		return res.Body.Bytes()
	}

	extra := portalFixtureManifest(driverPVPage(t))
	extra.ManifestID = "portal.pv.secondary"
	extra.Contributor.DriverID = "pv.secondary"
	extra.Groups[0].Label.Key = "portal.pv.secondary.group"
	extra.Views[0].ID = "portal.pv.secondary.summary"
	extra.Views[0].Label.Key = "portal.pv.secondary.summary"
	owner := contributionv1.DriverGeneration{DriverID: extra.Contributor.DriverID, Generation: 1}
	if err := contributions.PublishGeneration(owner, []contributionv1.Manifest{extra}); err != nil {
		t.Fatalf("publish a valid new driver contribution: %v", err)
	}
	if body := request(); !bytes.Contains(body, []byte(`"portal.pv.secondary"`)) || !bytes.Contains(body, []byte(`"portal.storage"`)) {
		t.Fatalf("published contribution or unrelated row missing: %s", body)
	}
	if !contributions.WithdrawGeneration(owner) {
		t.Fatal("withdraw current contribution generation = false")
	}
	if body := request(); bytes.Contains(body, []byte(`"portal.pv.secondary"`)) || !bytes.Contains(body, []byte(`"portal.storage"`)) {
		t.Fatalf("withdrawal did not atomically remove only the owned row: %s", body)
	}
}

func TestPortalCatalogHandlerSnapshotsCompleteGenerationDuringReplaceAndWithdraw(t *testing.T) {
	contributions := newPortalFixtureContributions(t)
	leases := []*gatewayPortalContributionLifecycle{
		startPortalTestLease(t, contributions, portalFixtureManifest(driverPVPage(t))),
		startPortalTestLease(t, contributions, portalFixtureManifest(driverStoragePage(t))),
		startPortalTestLease(t, contributions, portalFixtureManifest(driverEVSEPage(t))),
	}
	defer func() {
		for _, lease := range leases {
			lease.Stop()
		}
	}()
	source := newGatewayPortalCatalogSource(contributions)
	h := newPortalCatalogV1Handler(source)
	first := portalFixtureManifest(driverPVPage(t))
	first.Contributor.DriverID, first.ManifestID = "fixture.driver", "portal.fixture.pv"
	first.Groups[0].Label.Key, first.Views[0].ID, first.Views[0].Label.Key = "portal.fixture.pv.group", "portal.fixture.pv.summary", "portal.fixture.pv.summary"
	second := portalFixtureManifest(driverStoragePage(t))
	second.Contributor.DriverID, second.ManifestID = "fixture.driver", "portal.fixture.storage"
	second.Groups[0].Label.Key, second.Views[0].ID, second.Views[0].Label.Key = "portal.fixture.storage.group", "portal.fixture.storage.summary", "portal.fixture.storage.summary"
	request := func() []byte {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", bytes.NewBufferString(`{"operationName":"PortalCatalogV1","variables":{}}`))
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		if res.Code != http.StatusOK {
			t.Fatalf("handler status=%d body=%s", res.Code, res.Body.String())
		}
		return res.Body.Bytes()
	}

	start := make(chan struct{})
	published := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	var writerErr error
	var writerMu sync.Mutex
	go func() {
		defer close(done)
		<-start
		for generation := uint64(1); generation <= 64; generation++ {
			owner := contributionv1.DriverGeneration{DriverID: first.Contributor.DriverID, Generation: generation}
			if err := contributions.PublishGeneration(owner, []contributionv1.Manifest{first, second}); err != nil {
				writerMu.Lock()
				writerErr = err
				writerMu.Unlock()
				return
			}
			if generation == 1 {
				close(published)
				<-release
			}
			contributions.WithdrawGeneration(owner)
		}
	}()
	close(start)
	<-published
	for i := 0; i < 16; i++ {
		body := request()
		if !bytes.Contains(body, []byte(`"portal.fixture.pv"`)) || !bytes.Contains(body, []byte(`"portal.fixture.storage"`)) {
			t.Fatalf("complete published generation was partially visible: %s", body)
		}
	}
	close(release)
	for i := 0; i < 128; i++ {
		body := request()
		if bytes.Contains(body, []byte(`"portal catalog changed during detached capture"`)) {
			continue
		}
		gotFirst := bytes.Contains(body, []byte(`"portal.fixture.pv"`))
		gotSecond := bytes.Contains(body, []byte(`"portal.fixture.storage"`))
		if gotFirst != gotSecond {
			t.Fatalf("mixed complete-generation snapshot: %s", body)
		}
		if !bytes.Contains(body, []byte(`"portal.storage"`)) {
			t.Fatalf("unrelated source-owner contribution disappeared: %s", body)
		}
	}
	<-done
	writerMu.Lock()
	err := writerErr
	writerMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if body := request(); bytes.Contains(body, []byte(`"portal.fixture.pv"`)) || bytes.Contains(body, []byte(`"portal.fixture.storage"`)) {
		t.Fatalf("withdrawn complete generation remains visible: %s", body)
	}
}

func TestPortalCatalogHandlerRejectsRegistryChangeDuringCapture(t *testing.T) {
	contributions := newPortalFixtureContributions(t)
	manifest := portalFixtureManifest(driverPVPage(t))
	owner := contributionv1.DriverGeneration{DriverID: manifest.Contributor.DriverID, Generation: 1}
	if err := contributions.PublishGeneration(owner, []contributionv1.Manifest{manifest}); err != nil {
		t.Fatal(err)
	}
	source := &portalCatalogBarrierSource{contributions: contributions, entered: make(chan struct{}), release: make(chan struct{})}
	h := newPortalCatalogV1Handler(source)
	serve := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", bytes.NewBufferString(`{"operationName":"PortalCatalogV1","variables":{}}`))
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		return res
	}
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- serve() }()
	<-source.entered
	if err := contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: owner.DriverID, Generation: 2}, []contributionv1.Manifest{manifest}); err != nil {
		t.Fatal(err)
	}
	close(source.release)
	res := <-result
	if res.Code != http.StatusOK || !bytes.Contains(res.Body.Bytes(), []byte(`"portal catalog changed during detached capture"`)) {
		t.Fatalf("capture race response=%d body=%s", res.Code, res.Body.String())
	}
	next := serve()
	if next.Code != http.StatusOK || !bytes.Contains(next.Body.Bytes(), []byte(`"portal.pv"`)) || bytes.Contains(next.Body.Bytes(), []byte(`"portal catalog changed during detached capture"`)) {
		t.Fatalf("successor request did not capture the new complete generation: %d %s", next.Code, next.Body.String())
	}
}

// hostMCPServer registers the graph tools the way the gateway does.
func hostMCPServer(t *testing.T, bindings *managedSidecarBindings) http.Handler {
	t.Helper()
	bindGatewayComposedSurfaces(bindings.host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	return server.Handler()
}

// hostMCPValues reads the values of one asset as an MCP client does: it lists
// the resources of one kind and retrieves the named lenses of each resource.
// Every candidate is returned as value, unit, published validity and
// availability.
func hostMCPValues(t *testing.T, handler http.Handler, asset, kind string, lenses ...string) map[string][]string {
	t.Helper()
	read := func(tool string, arguments, out any) {
		t.Helper()
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": tool, "arguments": arguments}})
		if err != nil {
			t.Fatal(err)
		}
		response := mcpRPC(t, handler, string(body))
		if response.Error != nil || response.Result["isError"] != false {
			t.Fatalf("MCP %s = %+v", tool, response)
		}
		text := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
		envelope := struct {
			Data any `json:"data"`
		}{Data: out}
		if err := json.Unmarshal([]byte(text), &envelope); err != nil {
			t.Fatal(err)
		}
	}
	var list graph.ResourcePage
	read(mcp.SemanticResourcesListTool, map[string]any{"kind": kind, "page_size": graph.MaxPageSize}, &list)
	if list.NextPage != "" {
		t.Fatal("the resources do not fit one page")
	}
	values := map[string][]string{}
	for _, resource := range list.Resources {
		if string(resource.AssetID) != asset {
			continue
		}
		seen := map[semreg.CandidateID]bool{}
		for _, lens := range lenses {
			var result graph.LensResult
			read(mcp.SemanticLensGetTool, map[string]any{
				"entry": map[string]any{"kind": graph.EntryResource, "resource": resource.ResourceID},
				"lens":  lens, "direction": graph.DirectionOutgoing, "depth": 0, "page_size": graph.MaxPageSize,
			}, &result)
			for _, fact := range result.Facts {
				id := string(fact.Key.FactID)
				for index, candidate := range fact.Candidates {
					if seen[candidate.CandidateID] {
						continue
					}
					seen[candidate.CandidateID] = true
					value := "none"
					if candidate.Value != nil && candidate.Value.Quantity != nil {
						number := candidate.Value.Quantity.Number
						value = fmt.Sprintf("%se%d %s", number.Coefficient, number.Exponent10, candidate.Value.Quantity.Unit)
					} else if candidate.Value != nil && candidate.Value.Symbol != nil {
						value = candidate.Value.Symbol.Token
					}
					if fact.Evaluation[index].CandidateID != candidate.CandidateID {
						t.Fatalf("%s has no evaluation of its candidate", id)
					}
					values[id] = append(values[id], fmt.Sprintf("%s %s %s", value, candidate.Quality.Validity, candidate.Quality.Availability))
				}
			}
		}
	}
	return values
}

// publishHostFact publishes one quantity with its resources from a driver
// session of the host.
func publishHostFact(ctx context.Context, session driver.Session, field contributionv1.Field, dimension semreg.DefinitionID, quantity semreg.Quantity) error {
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	slot, id, binding := "part", semreg.ResourceID("resource:part"), semreg.NativeBindingID("binding:part")
	basis, now := []semreg.EvidenceRef{surfaceEvidence("part")}, surfaceTime(time.Now())
	resource := semreg.Resource{
		ResourceID: id, Kind: "resource.battery_pack", State: semreg.ResourceCurrent, Revision: "1",
		Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: basis},
		Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: "origin:operator:part", Evidence: basis},
	}
	charger := field.Ref.Pack == hostEVSEPack
	if charger {
		resource.Kind, resource.Anchor.Class = "resource.evse", semreg.AnchorComponent
	}
	subject, source, epoch, generation := string(id), semreg.SourceID("source:part"), semreg.SourceEpochID("epoch:part"), semreg.Uint64("1")
	ref := semanticRef(field.Ref)
	batch := semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: basis[0],
			StartedAt: surfaceTime(time.Now().Add(-time.Second)), State: semreg.SourceCurrent, Revision: "1"}},
		BindingUpserts:      []semreg.NativeBinding{{BindingID: binding, NativeResource: basis[0], State: semreg.BindingCurrent, Revision: "1"}},
		IdentityLinkUpserts: []semreg.IdentityLink{{BindingID: binding, Resource: &id, State: semreg.LinkQualified, Basis: basis, Revision: "1"}},
		ResourceUpserts:     []semreg.Resource{resource},
		FactUpserts: []semreg.FactCandidate{{
			CandidateID: "candidate:part", Revision: "1", Evidence: basis,
			Key: semreg.FactKey{PackID: ref.Pack.ID, PackVersion: ref.Pack.Version, FactID: ref.ID,
				Dimensions: []semreg.Dimension{{ID: dimension, Value: semreg.Value{Kind: semreg.ValueText, Text: &subject}}}},
			Value: &semreg.Value{Kind: semreg.ValueQuantity, Quantity: &quantity},
			Quality: semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted,
				Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
			Times:           semreg.Times{ReceivedAt: now, EvaluatedAt: now},
			FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy.test", Version: "1.0.0", FreshForNS: "3600000000000", RetainForNS: "7200000000000", MaxWallUncertaintyNS: "0"},
			BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
			Origin: semreg.OriginRef{OriginID: "origin:native:part", Kind: semreg.OriginNativeObservation, SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: basis},
		}},
	}
	if charger {
		surfaceAttachComponent(&batch, resource, slot)
	}
	surfacePublishCapability(&batch, id, binding, field, basis[0])
	if err := tx.Stage(batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// TestHostStorageAndChargerValuesReachMCP: a value that a storage or a
// charger instance publishes into the host is read over MCP with its unit
// and quality, under the asset of that instance.
func TestHostStorageAndChargerValuesReachMCP(t *testing.T) {
	for name, tc := range map[string]struct {
		id        runtimecontrol.DriverID
		field     contributionv1.Field
		dimension semreg.DefinitionID
		quantity  semreg.Quantity
		kind      string
		want      string
	}{
		"storage": {"storage.primary", driverStoragePage(t).Fields[0], "storage.dimension.pack",
			semreg.Quantity{Number: semreg.Decimal{Coefficient: "75", Exponent10: -2}, Unit: "unit.ratio"}, "resource.battery_pack", "75e-2 unit.ratio good available"},
		"charger": {managedChargerID, driverEVSEPage(t).Fields[0], "evse.dimension.evse",
			semreg.Quantity{Number: semreg.Decimal{Coefficient: "16"}, Unit: "unit.ampere"}, "resource.evse", "16e0 unit.ampere good available"},
	} {
		t.Run(name, func(t *testing.T) {
			drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{tc.id: true}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{tc.id: {
				"publish": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
					return []byte(`{}`), publishHostFact(ctx, session, tc.field, tc.dimension, tc.quantity)
				},
			}}}
			bindings := scriptedBindings(t, drivers, tc.id)
			if err := bindings.nativeRead(context.Background(), tc.id, "publish", struct{}{}, &struct{}{}); err != nil {
				t.Fatal(err)
			}
			values := hostMCPValues(t, hostMCPServer(t, bindings), string(managedInstanceAsset(tc.id)), tc.kind, "lens.energy_flow")
			if got := values[tc.field.ID]; len(got) != 1 || got[0] != tc.want {
				t.Fatalf("MCP %s = %v; want %s", tc.field.ID, got, tc.want)
			}
		})
	}
}

// The photovoltaic publication of the host reaches the MCP lens read, the Portal
// source and the metrics scrape under the asset the host stamped.
func TestHostPhotovoltaicReachesEveryConsumer(t *testing.T) {
	bindings, contributions, _, asset := h08OpenPV(t)
	if want := string(gatewayInstanceAsset(driver.DriverKind(managedHostKind()), driver.InstanceKey(managedSunSpecID))); asset != want {
		t.Fatalf("asset = %s; want the host asset %s", asset, want)
	}
	server := hostMCPServer(t, bindings)
	values := hostMCPValues(t, server, asset, "resource.inverter", "lens.energy_flow", "lens.equipment_composition")
	for fact, want := range map[string]string{
		"pv.ac.aggregate_active_power": "12345e-1 unit.watt good available",
		"pv.ac.frequency":              "5e1 unit.hertz good available",
		"pv.status.operating":          "generating good available",
	} {
		if got := values[fact]; len(got) != 1 || got[0] != want {
			t.Errorf("MCP %s = %v; want %s", fact, got, want)
		}
	}

	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	// The page of the instance follows its start.
	m06Wait(t, func() bool { return len(contributions.driverPanels()) == 1 })
	resources, _, diagnostics, err := source.CaptureDiagnostics(time.Now)
	if err != nil || len(resources) != 1 || len(diagnostics) != 0 || resources[0].Source.AssetID != asset || resources[0].ContributionDriverID != string(managedSunSpecID) {
		t.Fatalf("resources=%d diagnostics=%+v err=%v", len(resources), diagnostics, err)
	}

	rendered := ebusgateway.RenderSemanticPrometheus(hostDomainsForTest(t, bindings.hostTree()), time.Now())
	if !strings.Contains(rendered, `domain="pv"`) || !strings.Contains(rendered, "pv.ac.power") || strings.Contains(rendered, "storage.dc") {
		t.Fatalf("metrics scrape = %s", rendered)
	}

	// A stopped instance publishes nothing, so no consumer serves its last value.
	ref := bindings.declarations().refs[managedSunSpecID]
	status := bindings.declarations().status(managedSunSpecID, ref, 0)
	if _, err := bindings.declarations().setDesired(context.Background(), ref, life.MethodStop, life.DesiredRevision(status.DesiredRevision)); err != nil {
		t.Fatal(err)
	}
	m06Wait(t, func() bool {
		return bindings.declarations().status(managedSunSpecID, ref, 0).ObservedState == drivermanager.ObservedStopped
	})
	if currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now); err != nil || len(currents) != 0 {
		t.Fatalf("a stopped instance keeps %d current assets: %v", len(currents), err)
	}
	if values := hostMCPValues(t, server, asset, "resource.inverter", "lens.energy_flow", "lens.equipment_composition"); len(values) != 0 {
		t.Fatalf("a stopped instance keeps MCP values: %v", values)
	}
}

// portalSurfaceSource opens the given instances, which publish the charging
// service and its read capability, behind the admitted charging descriptor.
func portalSurfaceSource(t *testing.T, ids ...runtimecontrol.DriverID) *gatewayPortalCatalogSource {
	t.Helper()
	return portalChargingSource(t, scriptedBindings(t, &scriptedDrivers{}, ids...))
}

// portalChargingSource reads one opened host behind the admitted charging
// descriptor.
func portalChargingSource(t *testing.T, bindings *managedSidecarBindings) *gatewayPortalCatalogSource {
	t.Helper()
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	contributions.bindHostTree(bindings.hostTree())
	publishRecordedPage(t, contributions, managedChargerID)
	return newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
}

// The row of a panel comes from the instance of that panel. Another instance
// that publishes the same service neither replaces the row nor removes it.
func TestHostPortalRowComesFromItsOwnInstance(t *testing.T) {
	const other = managedChargerID + ".second"
	for name, tc := range map[string]struct {
		ids  []runtimecontrol.DriverID
		want int
	}{
		"alone": {[]runtimecontrol.DriverID{managedChargerID}, 1}, "beside another": {[]runtimecontrol.DriverID{managedChargerID, other}, 1}, "another alone": {[]runtimecontrol.DriverID{other}, 0},
	} {
		resources, _, diagnostics, err := portalSurfaceSource(t, tc.ids...).CaptureDiagnostics(time.Now)
		if err != nil || len(resources) != tc.want || len(diagnostics) != 0 {
			t.Fatalf("%s: resources=%d diagnostics=%+v err=%v", name, len(resources), diagnostics, err)
		}
		if tc.want == 0 {
			continue
		}
		if got := resources[0]; got.Source.AssetID != string(managedInstanceAsset(managedChargerID)) || got.ContributionDriverID != string(managedChargerID) || got.Source.BindingID == "" || got.Source.DriverGeneration == 0 {
			t.Fatalf("%s: resource = %+v driver=%s", name, got.Source, got.ContributionDriverID)
		}
	}
}

// portalTestDrivers resolves a source to its driver the way the publication
// hub does.
type portalTestDrivers map[semreg.SourceID]string

func (d portalTestDrivers) Source(id semreg.SourceID) (semhub.SourceInfo, bool) {
	driver, ok := d[id]
	return semhub.SourceInfo{Source: id, Driver: driver}, ok
}

// portalContributorGeneration varies the driver generation per source so a
// test can tell which binding a resource or an action names.
var portalContributorGeneration = map[string]semreg.Uint64{"owner": "3", "contributor": "5", "contributor-b": "9"}

// portalContributorSnapshot builds one asset whose sources each hold a
// current binding; carriers publish the service and capability instance.
func portalContributorSnapshot(service, capability semreg.DefinitionRef, sources []string, carriers ...string) semreg.Snapshot {
	snapshot := semreg.Snapshot{AssetID: "asset:shared", SnapshotID: "snapshot:shared"}
	for _, tag := range sources {
		snapshot.Sources = append(snapshot.Sources, semreg.SourceDescriptor{SourceID: semreg.SourceID("source:" + tag), SourceEpochID: semreg.SourceEpochID("epoch:" + tag), State: semreg.SourceCurrent})
		snapshot.Bindings = append(snapshot.Bindings, semreg.NativeBinding{BindingID: semreg.NativeBindingID("binding:" + tag), AssetID: "asset:shared", SourceID: semreg.SourceID("source:" + tag), SourceEpochID: semreg.SourceEpochID("epoch:" + tag), DriverGeneration: portalContributorGeneration[tag], State: semreg.BindingCurrent})
	}
	for _, tag := range carriers {
		snapshot.Services = append(snapshot.Services, semreg.ServiceInstance{InstanceID: semreg.ServiceInstanceID("service:" + tag), AssetID: "asset:shared", Definition: service, BindingID: semreg.NativeBindingID("binding:" + tag), SourceEpochID: semreg.SourceEpochID("epoch:" + tag), DriverGeneration: portalContributorGeneration[tag]})
		snapshot.Capabilities = append(snapshot.Capabilities, semreg.CapabilityInstance{InstanceID: semreg.CapabilityInstanceID("capability:" + tag), AssetID: "asset:shared", Definition: capability, ServiceInstance: semreg.ServiceInstanceID("service:" + tag), BindingID: semreg.NativeBindingID("binding:" + tag), SourceEpochID: semreg.SourceEpochID("epoch:" + tag), DriverGeneration: portalContributorGeneration[tag]})
	}
	return snapshot
}

// portalAllocationDescriptor declares the EVSE allocation action on the
// connector resource for one driver.
func portalAllocationDescriptor(driver, manifest, version string) contributionv1.Manifest {
	pack := hostEVSEPack
	ref := func(id string) contributionv1.DefinitionRef {
		return contributionv1.DefinitionRef{Pack: pack, ID: id, Version: pack.Version}
	}
	descriptor := portalValueDescriptor(driver, manifest, "connector", "evse.limit.allocated_current", "evse.service.connector", "evse.capability.set_allocated_current", "unit.ampere", pack)
	descriptor.ManifestVersion = version
	operation, argument, effect := ref("evse.operation.set_allocated_current"), ref("evse.limit.allocated_current"), ref("evse.effect.set_allocated_current")
	descriptor.Actions = []contributionv1.Action{{ID: "allocate", Group: "connector", Label: contributionv1.Label{Key: manifest + ".allocate", Default: "Allocate"}, OperationRef: &operation, CapabilityRef: ref("evse.capability.set_allocated_current"), ServiceRef: ref("evse.service.connector"), ArgumentRef: &argument, EffectRef: &effect}}
	return descriptor
}

// portalValueDescriptor is a page with one value of a published service, for a
// test that needs a page of its own.
func portalValueDescriptor(driver, id, group, field, service, capability, unit string, pack contributionv1.PackRef) contributionv1.Manifest {
	ref := func(id string) contributionv1.DefinitionRef {
		return contributionv1.DefinitionRef{Pack: pack, ID: id, Version: pack.Version}
	}
	return contributionv1.Manifest{Contract: contributionv1.Contract, ManifestID: id, ManifestVersion: "1.0.0", Contributor: contributionv1.Contributor{DriverID: driver, NativeContract: contributionv1.NativeContractRef{Owner: "helianthus", Contract: "portal-catalog", Version: "1.0.0"}}, Requires: contributionv1.Requirements{SemanticKernel: contributionv1.SemanticKernel, Packs: []contributionv1.PackRef{pack}}, Groups: []contributionv1.Group{{ID: group, Label: contributionv1.Label{Key: id + ".group", Default: group}, ResourceContext: group}}, Fields: []contributionv1.Field{{ID: field, Group: group, Label: contributionv1.Label{Key: id + ".field", Default: field}, Ref: ref(field), ServiceRef: ref(service), CapabilityRef: ref(capability), UnitRef: ref(unit)}}, Views: []contributionv1.View{{ID: id + ".summary", Group: group, Label: contributionv1.Label{Key: id + ".summary", Default: "Summary"}, Renderer: "summary", Slot: "lens", FieldIDs: []string{field}, DiagnosticIDs: []string{}}}, Actions: []contributionv1.Action{}, Diagnostics: []contributionv1.Diagnostic{}}
}

// portalChargerDescriptor is a page with the configured current of one charger.
func portalChargerDescriptor() contributionv1.Manifest {
	return portalValueDescriptor("fixture.charger", "portal.fixture.charger", "evse", "evse.limit.configured_current", "evse.service.evse", "evse.capability.read.evse", "unit.ampere", hostEVSEPack)
}

// portalBatteryDescriptor is a page with the state of charge of one pack.
func portalBatteryDescriptor() contributionv1.Manifest {
	return portalValueDescriptor("fixture.battery", "portal.fixture.battery", "pack", "storage.state.soc", "storage.service.pack", "storage.capability.read.pack", "unit.ratio", hostStoragePack)
}

// portalStaticCapture replays fixed resources to the catalog composer.
type portalStaticCapture struct{ captured catalogv1.Capture }

func (s portalStaticCapture) Capture(time.Time) (catalogv1.Capture, error) {
	return s.captured, nil
}

type portalTestInvoker struct{}

func (portalTestInvoker) Invoke(catalogv1.Action, catalogv1.Claims) (json.RawMessage, error) {
	return json.RawMessage(`{}`), nil
}

type portalTestRevalidator struct{}

func (portalTestRevalidator) Revalidate(catalogv1.Action, catalogv1.Claims) error { return nil }

// TestGatewayHostSemanticActionInvokeIsUnavailable admits a non-native
// operation action and invokes it through the portal endpoint. The host
// invoker does not dispatch that operation, so the call is an unavailable
// error and not a success body naming the operation.
func TestGatewayHostSemanticActionInvokeIsUnavailable(t *testing.T) {
	contributions := newPortalFixtureContributions(t)
	owner := portalAllocationDescriptor("evse.primary", "portal.evse.allocation", "1.0.0")
	lease := startPortalTestLease(t, contributions, portalFixtureManifest(owner))
	defer lease.Stop()
	admission := newGatewayHostActionAdmission(nil, nil)
	contributions.bindActionAdmission(admission, admission)

	attribution := portalAttribution{drivers: portalTestDrivers{"source:owner": "evse.runtime"}, accepted: contributions.snapshot().Accepted}.ownedBy("source:owner")
	service := semanticRef(owner.Fields[0].ServiceRef)
	capability := semanticRef(owner.Fields[0].CapabilityRef)
	resources, _, diagnostics := portalSnapshotCapture(attribution, owner, portalContributorSnapshot(service, capability, []string{"owner"}, "owner"), semreg.EvaluationView{}, []semreg.Selection{}, map[string]any{})
	if len(diagnostics) != 0 || len(resources) != 1 {
		t.Fatalf("resources=%d diagnostics=%+v", len(resources), diagnostics)
	}
	resources[0].ID = "resource:shared"
	composer, err := contributions.composer(portalStaticCapture{captured: catalogv1.Capture{
		Domains: owner.Requires.Packs,
		LensMembers: map[string][]catalogv1.LensMember{portalFixtureLensID: {
			{ResourceID: "resource:shared", AssetID: "asset:shared"},
		}},
		Resources: resources,
	}})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := composer.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.Actions) != 1 {
		t.Fatalf("actions=%+v", catalog.Actions)
	}
	action := catalog.Actions[0]
	if action.ID != "allocate" || action.NativeMemberID != "" || action.OperationID != "evse.operation.set_allocated_current" {
		t.Fatalf("action=%+v", action)
	}
	var digest string
	for _, item := range catalog.Contributions {
		if item.DriverID == action.ContributionDriverID && item.ManifestID == action.ContributionManifestID && item.ManifestVersion == action.ContributionManifestVersion {
			digest = item.Digest
		}
	}
	if digest == "" {
		t.Fatal("admitted semantic action has no digest")
	}
	claim := portalSurfaceClaim(catalog, action, digest, "marker-semantic")
	raw, err := admission.Invoke(action, claim)
	if raw != nil || !errors.Is(err, errGatewaySemanticActionUnavailable) {
		t.Fatalf("invoke raw=%s err=%v", raw, err)
	}

	body, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}})
	if err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	portalgraphql.Handler{Catalog: composer}.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", bytes.NewReader(body)))
	if response.Code != http.StatusOK || bytes.Contains(response.Body.Bytes(), []byte(`"portalActionInvokeV1"`)) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var decoded struct {
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Errors) != 1 || decoded.Errors[0].Message != errGatewaySemanticActionUnavailable.Error() {
		t.Fatalf("body=%s", response.Body.String())
	}
}

func TestPortalCatalogKeepsResourceWithSeveralContributors(t *testing.T) {
	contributions := newPortalFixtureContributions(t)
	// The owner and the contributor publish the same action under different
	// drivers, manifest identifiers and manifest versions.
	owner := portalAllocationDescriptor("evse.primary", "portal.evse.allocation", "1.0.0")
	contributor := portalAllocationDescriptor("evse.contributor", "portal.evse.contributed", "1.1.0")
	for _, descriptor := range []contributionv1.Manifest{owner, contributor} {
		lease := startPortalTestLease(t, contributions, portalFixtureManifest(descriptor))
		defer lease.Stop()
	}
	// The hub names the owner's source by the runtime driver of the EVSE
	// publication, not by the descriptor's contribution driver; the owner is
	// the publication's declared source.
	attribution := portalAttribution{drivers: portalTestDrivers{"source:owner": "tesla_evse", "source:contributor": "evse.contributor", "source:contributor-b": "evse.contributor-b"}, accepted: contributions.snapshot().Accepted}.ownedBy("source:owner")
	service := semanticRef(owner.Fields[0].ServiceRef)
	capability := semanticRef(owner.Fields[0].CapabilityRef)
	twoSources := []string{"owner", "contributor"}

	catalog := func(t *testing.T, resources []catalogv1.Resource) catalogv1.Catalog {
		t.Helper()
		// The legacy row is presentation data. The synthetic served cut
		// names the shared graph resource independently of that row’s group.
		resources[0].ID = "resource:shared"
		captured := portalStaticCapture{captured: catalogv1.Capture{
			Domains: owner.Requires.Packs,
			LensMembers: map[string][]catalogv1.LensMember{portalFixtureLensID: {
				{ResourceID: "resource:shared", AssetID: "asset:shared"},
			}},
			Resources: resources,
		}}
		composer := catalogv1.New(contributions.index, captured, portalTestInvoker{})
		registry := contributions.snapshot()
		if err := composer.InstallDetachedRegistrySnapshot(registry.Accepted, registry.Quarantined); err != nil {
			t.Fatal(err)
		}
		composer.SetRevalidator(portalTestRevalidator{})
		out, err := composer.Catalog()
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	kept := func(t *testing.T, snapshot semreg.Snapshot, attribution portalAttribution, tag, driver string, manifest contributionv1.Manifest) {
		t.Helper()
		resources, _, diagnostics := portalSnapshotCapture(attribution, owner, snapshot, semreg.EvaluationView{}, []semreg.Selection{}, map[string]any{})
		if len(diagnostics) != 0 || len(resources) != 1 {
			t.Fatalf("resources=%d diagnostics=%+v", len(resources), diagnostics)
		}
		got := resources[0]
		generation := map[string]uint64{"owner": 3, "contributor": 5}[tag]
		if got.ID != "connector" || got.Source.AssetID != "asset:shared" || got.Source.BindingID != "binding:"+tag || got.Source.SourceEpoch != "epoch:"+tag || got.Source.DriverGeneration != generation {
			t.Fatalf("resource source=%+v; want the %s binding", got.Source, tag)
		}
		if got.ContributionDriverID != driver || got.ContributionManifestID != manifest.ManifestID || got.ContributionManifestVersion != manifest.ManifestVersion {
			t.Fatalf("resource attributed to %s %s %s; want %s %s %s", got.ContributionDriverID, got.ContributionManifestID, got.ContributionManifestVersion, driver, manifest.ManifestID, manifest.ManifestVersion)
		}
		out := catalog(t, resources)
		if len(out.Resources) != 1 || len(out.Actions) != 1 {
			t.Fatalf("catalog resources=%+v actions=%+v", out.Resources, out.Actions)
		}
		action := out.Actions[0]
		if action.ResourceID != "resource:shared" || action.ContributionDriverID != driver || action.ContributionManifestID != manifest.ManifestID || action.ContributionManifestVersion != manifest.ManifestVersion || action.Source.BindingID != "binding:"+tag || action.Source.SourceEpoch != "epoch:"+tag || action.Source.DriverGeneration != generation || !action.Enabled {
			t.Fatalf("action=%+v; want it attributed to %s on the %s binding", action, driver, tag)
		}
	}
	dropped := func(t *testing.T, snapshot semreg.Snapshot, attribution portalAttribution, reason string) {
		t.Helper()
		resources, _, diagnostics := portalSnapshotCapture(attribution, owner, snapshot, semreg.EvaluationView{}, []semreg.Selection{}, map[string]any{})
		if len(resources) != 0 {
			t.Fatalf("resource kept on binding %s attributed to %s", resources[0].Source.BindingID, resources[0].ContributionDriverID)
		}
		want := []gatewayPortalCatalogDiagnostic{{Domain: "helianthus.pack.evse", AssetID: "asset:shared", ResourceID: "connector", DriverID: "evse.primary", ManifestID: "portal.evse.allocation", Reason: reason}}
		if fmt.Sprint(diagnostics) != fmt.Sprint(want) {
			t.Fatalf("diagnostics=%+v; want %+v", diagnostics, want)
		}
	}

	t.Run("owner and contributor carry the capability: the owner's instance", func(t *testing.T) {
		kept(t, portalContributorSnapshot(service, capability, twoSources, "owner", "contributor"), attribution, "owner", "evse.primary", owner)
	})
	t.Run("only the contributor's binding carries the capability", func(t *testing.T) {
		kept(t, portalContributorSnapshot(service, capability, twoSources, "contributor"), attribution, "contributor", "evse.contributor", contributor)
	})
	t.Run("a contributor without an admitted descriptor", func(t *testing.T) {
		withoutContributor := attribution
		withoutContributor.accepted = nil
		for _, accepted := range attribution.accepted {
			if accepted.Key.DriverID != "evse.contributor" {
				withoutContributor.accepted = append(withoutContributor.accepted, accepted)
			}
		}
		dropped(t, portalContributorSnapshot(service, capability, twoSources, "contributor"), withoutContributor, portalDropContributorUnadmitted)
	})
	t.Run("several sources and no driver resolution", func(t *testing.T) {
		dropped(t, portalContributorSnapshot(service, capability, twoSources, "owner", "contributor"), portalAttribution{}, portalDropDriverUnresolved)
	})
	t.Run("a source the hub does not know", func(t *testing.T) {
		unknown := attribution
		unknown.drivers = portalTestDrivers{"source:owner": "tesla_evse"}
		dropped(t, portalContributorSnapshot(service, capability, twoSources, "contributor"), unknown, portalDropDriverUnresolved)
	})
	t.Run("two contributors and no owner carry the capability", func(t *testing.T) {
		dropped(t, portalContributorSnapshot(service, capability, []string{"owner", "contributor", "contributor-b"}, "contributor", "contributor-b"), attribution, portalDropCapabilityAmbiguous)
	})
	t.Run("no source carries the capability", func(t *testing.T) {
		dropped(t, portalContributorSnapshot(service, capability, twoSources), attribution, portalDropCapabilityUnbound)
	})
	t.Run("a service instance whose binding is unknown", func(t *testing.T) {
		snapshot := portalContributorSnapshot(service, capability, twoSources, "owner")
		snapshot.Services = append(snapshot.Services, semreg.ServiceInstance{InstanceID: "service:orphan", AssetID: "asset:shared", Definition: service, BindingID: "binding:orphan", SourceEpochID: "epoch:orphan", DriverGeneration: "1"})
		dropped(t, snapshot, attribution, portalDropBindingUnresolved)
	})
	t.Run("a contributor with two service instances does not suppress the owner", func(t *testing.T) {
		snapshot := portalContributorSnapshot(service, capability, twoSources, "owner", "contributor")
		snapshot.Services = append(snapshot.Services, semreg.ServiceInstance{InstanceID: "service:contributor-2", AssetID: "asset:shared", Definition: service, BindingID: "binding:contributor", SourceEpochID: "epoch:contributor", DriverGeneration: portalContributorGeneration["contributor"]})
		kept(t, snapshot, attribution, "owner", "evse.primary", owner)
	})
	t.Run("a contributor with two capability instances does not suppress the owner", func(t *testing.T) {
		snapshot := portalContributorSnapshot(service, capability, twoSources, "owner", "contributor")
		snapshot.Capabilities = append(snapshot.Capabilities, semreg.CapabilityInstance{InstanceID: "capability:contributor-2", AssetID: "asset:shared", Definition: capability, ServiceInstance: "service:contributor", BindingID: "binding:contributor", SourceEpochID: "epoch:contributor", DriverGeneration: portalContributorGeneration["contributor"]})
		kept(t, snapshot, attribution, "owner", "evse.primary", owner)
	})
	t.Run("an ambiguous owner leaves the contributor's path", func(t *testing.T) {
		snapshot := portalContributorSnapshot(service, capability, twoSources, "owner", "contributor")
		snapshot.Services = append(snapshot.Services, semreg.ServiceInstance{InstanceID: "service:owner-2", AssetID: "asset:shared", Definition: service, BindingID: "binding:owner", SourceEpochID: "epoch:owner", DriverGeneration: portalContributorGeneration["owner"]})
		kept(t, snapshot, attribution, "contributor", "evse.contributor", contributor)
	})
	t.Run("only ambiguous sources drop the resource as ambiguous", func(t *testing.T) {
		snapshot := portalContributorSnapshot(service, capability, twoSources, "contributor")
		snapshot.Services = append(snapshot.Services, semreg.ServiceInstance{InstanceID: "service:contributor-2", AssetID: "asset:shared", Definition: service, BindingID: "binding:contributor", SourceEpochID: "epoch:contributor", DriverGeneration: portalContributorGeneration["contributor"]})
		dropped(t, snapshot, attribution, portalDropCapabilityAmbiguous)
	})
	t.Run("the composed catalog source has no driver resolver", func(t *testing.T) {
		hub, err := semhub.New(semhub.Options{})
		if err != nil {
			t.Fatal(err)
		}
		fresh, err := newGatewayPortalCatalogContributions()
		if err != nil {
			t.Fatal(err)
		}
		source := newGatewayPortalCatalogSource(fresh).(*gatewayPortalCatalogSource)
		if source.attribution().drivers != nil {
			t.Fatal("a composed source must keep the single-source rule")
		}
		source.drivers = hub
		if source.attribution().drivers == nil {
			t.Fatal("the source does not use its driver resolver")
		}
	})
	// A contributor may be admitted under the owner's own runtime driver; the
	// owner is still only the publication's declared source.
	sameDriver := attribution
	sameDriver.drivers = portalTestDrivers{"source:owner": "evse.contributor", "source:contributor": "evse.contributor"}
	t.Run("a contributor under the owner's driver does not take the owner's attribution", func(t *testing.T) {
		kept(t, portalContributorSnapshot(service, capability, twoSources, "contributor"), sameDriver, "contributor", "evse.contributor", contributor)
	})
	t.Run("a contributor under the owner's driver does not make the owner ambiguous", func(t *testing.T) {
		kept(t, portalContributorSnapshot(service, capability, twoSources, "owner", "contributor"), sameDriver, "owner", "evse.primary", owner)
	})
	t.Run("several sources and no owner's source", func(t *testing.T) {
		withoutOwner := attribution.ownedBy("")
		dropped(t, portalContributorSnapshot(service, capability, twoSources, "owner", "contributor"), withoutOwner, portalDropDriverUnresolved)
	})
	t.Run("one source keeps the manifest's driver without resolution", func(t *testing.T) {
		kept(t, portalContributorSnapshot(service, capability, []string{"owner"}, "owner"), portalAttribution{}, "owner", "evse.primary", owner)
	})
}

func TestPortalCatalogLogsDroppedResourceOnceWhileItsReasonIsUnchanged(t *testing.T) {
	var buffer bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&buffer)
	defer log.SetOutput(previous)
	source := &gatewayPortalCatalogSource{}
	diagnostics := []gatewayPortalCatalogDiagnostic{{AssetID: "asset:shared", ResourceID: "connector", DriverID: "evse.primary", ManifestID: "portal.evse.allocation", Reason: portalDropCapabilityAmbiguous}}
	source.logDropped(diagnostics)
	source.logDropped(diagnostics)
	if got := buffer.String(); strings.Count(got, "not kept: "+portalDropCapabilityAmbiguous) != 1 || !strings.Contains(got, "asset:shared") {
		t.Fatalf("log=%q; want the reason logged once", got)
	}
	source.logDropped(nil)
	source.logDropped(diagnostics)
	if got := buffer.String(); strings.Count(got, "not kept: "+portalDropCapabilityAmbiguous) != 2 {
		t.Fatalf("log=%q; want the reason logged again after it cleared", got)
	}
}

func TestPortalClaimRetryDoesNotRepeatTheNativeCall(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(resetGatewayComposedSurfaces)
	opened, factory, _ := openSurfaceHost(t, dir, false)
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(opened, source)
	publishSurfaceManifests(t, contributions)
	mux := http.NewServeMux()
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{SharedSemanticView: func(context.Context) (semanticview.View, error) {
		return semanticview.View{}, nil
	}}, source)
	catalog := portalDecodeCatalog(t, portalMuxPost(t, mux, "/graphql/portal/v1", `{"operationName":"PortalCatalogV1","variables":{}}`))
	selected := factory.state(driver.InstanceKey("surface.one"))
	if selected == nil {
		t.Fatal("surface.one is required")
	}
	action, digest := portalSurfaceActionFor(t, catalog, "resource:surface:surface.one")
	claim := portalSurfaceClaim(catalog, action, digest, "marker-retry")
	before := selected.pairing.Load()
	first := portalInvokeNative(t, mux, "/graphql/portal/v1", claim)
	second := portalInvokeNative(t, mux, "/graphql/portal/v1", claim)
	if first != second || first != string(selected.key)+":" || strings.Contains(first, claim.IdempotencyKey) {
		t.Fatalf("native = %q then %q", first, second)
	}
	if selected.pairing.Load() != before+1 {
		t.Fatalf("pairing calls = %d, want %d", selected.pairing.Load(), before+1)
	}
}

func TestPortalClaimDoesNotCallAReplacedDriverGeneration(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(func() {
		gatewayNativeDispatchBarrier = nil
		resetGatewayComposedSurfaces()
	})
	opened, factory, _ := openSurfaceHost(t, dir, false)
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(opened, source)
	publishSurfaceManifests(t, contributions)
	mux := http.NewServeMux()
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{SharedSemanticView: func(context.Context) (semanticview.View, error) {
		return semanticview.View{}, nil
	}}, source)
	catalog := portalDecodeCatalog(t, portalMuxPost(t, mux, "/graphql/portal/v1", `{"operationName":"PortalCatalogV1","variables":{}}`))
	const resourceID = "resource:surface:surface.one"
	old := factory.state(driver.InstanceKey("surface.one"))
	other := factory.state(driver.InstanceKey("surface.two"))
	if old == nil || other == nil {
		t.Fatal("both instances are required")
	}
	action, digest := portalSurfaceActionFor(t, catalog, resourceID)
	claim := portalSurfaceClaim(catalog, action, digest, "marker-replaced")
	invoker, _ := contributions.actionAdmission()
	for _, tc := range []struct {
		name   string
		change func(*life.Status)
	}{
		{"epoch", func(status *life.Status) { status.Epoch += "-changed" }},
		{"generation", func(status *life.Status) { status.Generation++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admission := invoker.(gatewayHostActionAdmission)
			admission.status = func(ref life.Ref) (life.Status, error) {
				status, err := opened.site.Snapshot(ref)
				tc.change(&status)
				return status, err
			}
			mismatched := claim
			mismatched.IdempotencyKey += tc.name
			if _, err := admission.Invoke(action, mismatched); !errors.Is(err, catalogv1.ErrStale) || factory.pairingSum() != 0 {
				t.Fatalf("changed %s: error=%v native calls=%d", tc.name, err, factory.pairingSum())
			}
		})
	}
	var replaced *surfaceInstanceState
	gatewayNativeDispatchBarrier = func() {
		gatewayNativeDispatchBarrier = nil
		ref := life.Ref{Driver: surfaceDriverKind, Instance: old.key}
		status, err := opened.site.Snapshot(ref)
		if err != nil {
			t.Errorf("snapshot: %v", err)
			return
		}
		before := status.Generation
		beforeEpoch := status.Epoch
		if _, err := opened.site.SetDesired(context.Background(), ref, life.MethodRestart, status.DesiredRevision); err != nil {
			t.Errorf("restart: %v", err)
			return
		}
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			next, err := opened.site.Snapshot(ref)
			current := factory.state(old.key)
			// A restart opens a new epoch at generation 1. The replacement is
			// the new instance, not a higher generation number.
			if err == nil && next.ObservedState == life.ObservedRunning && next.Epoch != beforeEpoch && current != nil && current != old {
				replaced = current
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Errorf("generation %d epoch %s was not replaced", before, beforeEpoch)
	}
	raw, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}})
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Data struct {
			PortalActionInvokeV1 map[string]string `json:"portalActionInvokeV1"`
		} `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(portalMuxPost(t, mux, "/graphql/portal/v1", string(raw)), &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Errors) == 0 || decoded.Data.PortalActionInvokeV1["native"] != "" {
		t.Fatalf("replaced generation returned %+v errors %+v", decoded.Data.PortalActionInvokeV1, decoded.Errors)
	}
	if replaced == nil || replaced == old || old.pairing.Load() != 0 || replaced.pairing.Load() != 0 || other.pairing.Load() != 0 {
		t.Fatalf("pairing old=%d replaced=%d other=%d replaced=%v", old.pairing.Load(), pairingOf(replaced), other.pairing.Load(), replaced != nil)
	}
}

func pairingOf(state *surfaceInstanceState) int64 {
	if state == nil {
		return -1
	}
	return state.pairing.Load()
}

func TestPortalCatalogResourceUsesItsGroupCapability(t *testing.T) {
	factory := newSurfaceDriverFactory(false)
	factory.distinctGroups = true
	mux, contributions := portalServedFixture(t, factory)
	manifest := surfacePortalManifest("portal.surface.groups", "resource:surface:surface.one")
	connector := portalAllocationDescriptor(manifest.Contributor.DriverID, manifest.ManifestID, manifest.ManifestVersion)
	connector.Groups[0].ResourceContext = "resource:surface:surface.two"
	connector.Groups[0].Order = 1
	connector.Fields[0].Order = 1
	connector.Views[0].Order = 1
	connector.Views[0].ID = manifest.ManifestID + ".connector"
	manifest.Groups = append(manifest.Groups, connector.Groups...)
	manifest.Fields = append(manifest.Fields, connector.Fields...)
	manifest.Views = append(manifest.Views, connector.Views...)
	manifest.Actions = append(manifest.Actions, connector.Actions...)
	if err := contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: manifest.Contributor.DriverID, Generation: 1}, []contributionv1.Manifest{manifest}); err != nil {
		t.Fatal(err)
	}
	catalog := portalReadServedFixture(t, mux)
	want := map[string][3]string{
		"resource:surface:surface.one": {"evse.service.evse", "evse.capability.read.evse", "pairing"},
		"resource:surface:surface.two": {"evse.service.connector", "evse.capability.set_allocated_current", "allocate"},
	}
	if len(catalog.Resources) != len(want) || len(catalog.Actions) != len(want) {
		t.Fatalf("got %d resources and %d actions, want %d each", len(catalog.Resources), len(catalog.Actions), len(want))
	}
	for _, row := range catalog.Resources {
		if refs := want[row.ID]; row.ServiceID != refs[0] || row.CapabilityID != refs[1] || row.Source.BindingID == "" || row.Source.SourceEpoch == "" || row.Source.SnapshotID == row.Source.Revision {
			t.Fatalf("resource %s has service %s, capability %s, binding %q, epoch %q and snapshot equal to cut %t", row.ID, row.ServiceID, row.CapabilityID, row.Source.BindingID, row.Source.SourceEpoch, row.Source.SnapshotID == row.Source.Revision)
		}
	}
	for _, action := range catalog.Actions {
		refs, ok := want[action.ResourceID]
		if !ok || [3]string{action.ServiceID, action.CapabilityID, action.ID} != refs {
			t.Fatalf("wrong action for %s: %+v", action.ResourceID, action)
		}
		delete(want, action.ResourceID)
	}
}

func TestPortalCatalogWithholdsResourceWithoutPublishedCapability(t *testing.T) {
	factory := newSurfaceDriverFactory(false)
	factory.resourceOnly = true
	mux, contributions := portalServedFixture(t, factory)
	publishSurfaceManifests(t, contributions)
	catalog := portalReadServedFixture(t, mux)
	if len(catalog.Contributions) != 2 || len(catalog.Resources) != 0 || len(catalog.Actions) != 0 {
		t.Fatalf("resource-only publication: contributions=%d resources=%d actions=%d", len(catalog.Contributions), len(catalog.Resources), len(catalog.Actions))
	}
}

func TestPortalCatalogShowsBothInvertersOfTheDefaultSlot(t *testing.T) {
	testPortalCatalogShowsBothInverters(t, "default", managedSunSpecID)
}

func TestPortalCatalogShowsBothInvertersOfALabelledEndpoint(t *testing.T) {
	testPortalCatalogShowsBothInverters(t, "roof", managedSunSpecID+".roof")
}

// portalInverterLens is the lens that the views of the inverter fixtures name.
const portalInverterLens = "lens.equipment_composition"

const portalFirstInverter, portalSecondInverter = "resource:inverter:first", "resource:inverter:second"

// portalInvertersFixture serves the Portal catalog of one started instance that
// published two inverters. methods are the native methods of that instance.
func portalInvertersFixture(t *testing.T, label string, instanceID runtimecontrol.DriverID, methods map[string]scriptedMethod) (*managedSidecarBindings, *gatewayPortalCatalogSource, *http.ServeMux) {
	t.Helper()
	const first, second = portalFirstInverter, portalSecondInverter
	evidence := surfaceEvidence("inverters")
	field := driverPVPage(t).Fields[0]
	const binding = semreg.NativeBindingID("binding:inverters")
	drivers := &scriptedDrivers{methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{instanceID: methods}, starts: map[runtimecontrol.DriverID]func(context.Context, driver.Session) error{
		instanceID: func(ctx context.Context, session driver.Session) error {
			tx, err := session.Publisher().Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Abort(ctx) }()
			batch := semreg.PublicationBatch{
				SourceUpserts: []semreg.SourceDescriptor{{
					ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1",
					RegistryEvidence: evidence, StartedAt: surfaceTime(time.Now().Add(-time.Second)),
					State: semreg.SourceCurrent, Revision: "1",
				}},
				BindingUpserts: []semreg.NativeBinding{{BindingID: binding, NativeResource: evidence, State: semreg.BindingCurrent, Revision: "1"}},
			}
			for _, id := range []semreg.ResourceID{first, second} {
				slot := string(id)
				batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{
					ResourceID: id, Kind: "resource.inverter", State: semreg.ResourceCurrent, Revision: "1",
					Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: []semreg.EvidenceRef{evidence}},
					Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:" + slot), Evidence: []semreg.EvidenceRef{evidence}},
				})
				surfacePublishCapability(&batch, id, binding, field, evidence)
			}
			if err := tx.Stage(batch); err != nil {
				return err
			}
			return tx.Commit(ctx)
		},
	}}
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	entry := h08Entry(label, h08SunFamily, h08EndpointA)
	entry["units"] = []int{1, 2}
	cfg := h08Accept(t, h08Encode(t, h08Document(entry)))
	sidecars := prepareManagedSidecars(context.Background(), *cfg, newTestSemanticHub(t), rctlGUID, nil)
	bindings := scriptedRecordBindings(t, drivers, h08HostRecords(sidecars))
	ref := bindings.declarations().refs[instanceID]
	status, err := bindings.host.site.Snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	page := &driverPage{
		describer: describedPage{document: recordedDriverPageDocument(t, managedSunSpecID)},
		kind:      ref.Driver, key: ref.Instance, lens: portalInverterLens,
		epoch: status.Epoch, generation: status.Generation,
	}
	if instanceID != managedSunSpecID {
		page.contributor = string(instanceID)
	}
	if _, err := publishDriverPage(gatewayPortalSurface{contributions: contributions}, page, map[string]uint64{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(resetGatewayComposedSurfaces)
	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	bindGatewayComposedSurfaces(bindings.host, source)
	mux := http.NewServeMux()
	mux.Handle("/graphql/portal/v1", newPortalCatalogV1Handler(source))
	return bindings, source, mux
}

func testPortalCatalogShowsBothInverters(t *testing.T, label string, instanceID runtimecontrol.DriverID) {
	t.Helper()
	const first, second = portalFirstInverter, portalSecondInverter
	bindings, source, mux := portalInvertersFixture(t, label, instanceID, nil)
	catalog := portalReadServedFixture(t, mux)
	if len(catalog.Resources) != 2 || catalog.Resources[0].ID != first || catalog.Resources[1].ID != second {
		t.Fatalf("Portal PV resources = %+v, want %s and %s", catalog.Resources, first, second)
	}
	shared := newSharedInstanceReads(t, bindings).read(t, false)
	for _, row := range catalog.Resources {
		source := row.Source
		asset := shared[semreg.AssetID(source.AssetID)]
		var snapshot semreg.Snapshot
		if err := json.Unmarshal(source.Snapshot, &snapshot); err != nil {
			t.Fatalf("%s source snapshot: %v", row.ID, err)
		}
		// The Portal matches the catalog source against the shared semantic read
		// by asset, snapshot, revision vector and current binding.
		if asset.Snapshot == nil || snapshot.AssetID != asset.AssetID ||
			source.SnapshotID != string(asset.Snapshot.SnapshotID) ||
			snapshot.Revisions != asset.Snapshot.Revisions {
			t.Fatalf("%s source does not match the shared snapshot: catalog revisions %+v, shared snapshot available %t", row.ID, snapshot.Revisions, asset.Snapshot != nil)
		}
		if !slices.ContainsFunc(asset.Snapshot.Bindings, func(binding semreg.NativeBinding) bool {
			return binding.AssetID == asset.AssetID && binding.State == semreg.BindingCurrent &&
				source.BindingID == string(binding.BindingID) && source.SourceEpoch == string(binding.SourceEpochID) &&
				fmt.Sprint(source.DriverGeneration) == string(binding.DriverGeneration)
		}) {
			t.Fatalf("%s source binding does not match the shared snapshot", row.ID)
		}
		var current hostSemanticCurrent
		for _, record := range []struct {
			raw    json.RawMessage
			target any
		}{
			{source.Evaluation, &current.Evaluation},
			{source.Selections, &current.Selections},
			{source.Projection, &current.Projection},
		} {
			if err := json.Unmarshal(record.raw, record.target); err != nil {
				t.Fatalf("%s source envelope: %v", row.ID, err)
			}
		}
		if snapshot.SnapshotID != asset.Snapshot.SnapshotID ||
			current.Evaluation.SnapshotID != snapshot.SnapshotID || current.Evaluation.Revisions != snapshot.Revisions ||
			current.Projection.SnapshotID != snapshot.SnapshotID || current.Projection.Revisions != snapshot.Revisions ||
			current.Selections == nil {
			t.Fatalf("%s source envelope does not describe the shared snapshot", row.ID)
		}
	}
	captured, err := source.servedCapture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(captured.Resources) != len(catalog.Resources) {
		t.Fatalf("captured %d resources, served %d", len(captured.Resources), len(catalog.Resources))
	}
	for _, row := range captured.Resources {
		// The catalog revision view strips volatile evaluation digests.
		// Verify the full evaluation at the capture boundary.
		var evaluation semreg.EvaluationView
		if err := json.Unmarshal(row.Source.Evaluation, &evaluation); err != nil {
			t.Fatalf("%s captured evaluation: %v", row.ID, err)
		}
		if evaluation.EvaluationDigest == "" || row.Source.EvaluationDigest != portalDigest(evaluation) {
			t.Fatalf("%s captured evaluation has no matching digest", row.ID)
		}
	}
}

func TestPortalCatalogAdmitsNamedLensMember(t *testing.T) {
	mux, contributions := portalServedFixture(t, newSurfaceDriverFactory(false))
	const member = "resource:surface:surface.one"
	manifest := surfacePortalManifest("portal.surface.lens", member)
	manifest.Views[0].Lens = "lens.installation_hierarchy"
	if err := contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: manifest.Contributor.DriverID, Generation: 1}, []contributionv1.Manifest{manifest}); err != nil {
		t.Fatal(err)
	}
	catalog := portalReadServedFixture(t, mux)
	if len(catalog.Resources) != 1 || catalog.Resources[0].ID != member {
		t.Fatalf("named lens resources: %+v", catalog.Resources)
	}
	portalSurfaceActionFor(t, catalog, member)
}

func TestPortalClaimExpiresAtNativeDispatch(t *testing.T) {
	factory := newSurfaceDriverFactory(false)
	mux, source := portalServedFixtureSource(t, factory)
	publishSurfaceManifests(t, source.PortalCatalogContributions())
	// Retain the published catalog rows for this fixed generation. The
	// native dispatch still resolves the method and checks its live status.
	captured, err := source.servedCapture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	source.bindServedCut(func(context.Context) (catalogv1.Capture, error) { return captured, nil })
	catalog := portalReadServedFixture(t, mux)
	action, digest := portalSurfaceAction(t, catalog)
	claim := portalSurfaceClaim(catalog, action, digest, "expires-at-dispatch")
	claim.Deadline = time.Now().Add(2 * time.Second)
	expiry, cancel := context.WithDeadline(context.Background(), claim.Deadline)
	defer cancel()
	reached := false
	gatewayNativeDispatchBarrier = func() {
		reached = true
		if !time.Now().Before(claim.Deadline) {
			t.Fatal("claim had already expired on entry to the native dispatch barrier")
		}
		<-expiry.Done()
	}
	t.Cleanup(func() { gatewayNativeDispatchBarrier = nil })
	raw, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}})
	if err != nil {
		t.Fatal(err)
	}
	body := portalMuxPost(t, mux, "/graphql/portal/v1", string(raw))
	if !reached || factory.pairingSum() != 0 || string(body) != `{"errors":[{"message":"context deadline exceeded"}]}`+"\n" {
		t.Fatalf("reached=%t native calls=%d response=%s", reached, factory.pairingSum(), body)
	}
}

func portalServedFixture(t *testing.T, factory *surfaceDriverFactory) (*http.ServeMux, *gatewayPortalCatalogContributions) {
	t.Helper()
	mux, source := portalServedFixtureSource(t, factory)
	return mux, source.PortalCatalogContributions()
}

func portalServedFixtureSource(t *testing.T, factory *surfaceDriverFactory) (*http.ServeMux, *gatewayPortalCatalogSource) {
	t.Helper()
	t.Cleanup(resetGatewayComposedSurfaces)
	opened, _, _ := openSurfaceHostWithFactory(t, t.TempDir(), factory)
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	bindGatewayComposedSurfaces(opened, source)
	mux := http.NewServeMux()
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{SharedSemanticView: func(context.Context) (semanticview.View, error) {
		return semanticview.View{}, nil
	}}, source)
	return mux, source
}

func portalReadServedFixture(t *testing.T, mux *http.ServeMux) catalogv1.Catalog {
	t.Helper()
	return portalDecodeCatalog(t, portalMuxPost(t, mux, "/graphql/portal/v1", `{"operationName":"PortalCatalogV1","variables":{}}`))
}

const pageDriverKind driver.DriverKind = "family.page"

func TestPortalCatalogKeepsAResourcePastTheFirstPage(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(resetGatewayComposedSurfaces)
	factory := &pageDriverFactory{}
	instances := pageHostInstances()
	opened, err := openGatewayHost(context.Background(), filepath.Join(dir, "runtime_state.json"), instances, factory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	if err := opened.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(45 * time.Second)
	for _, instance := range instances {
		for hookObserved(opened, pageDriverKind, driver.InstanceKey(instance.Instance)) != string(life.ObservedRunning) {
			if time.Now().After(deadline) {
				t.Fatalf("page driver %s did not start (%s): %v", instance.Instance, pageLifecycle(opened, driver.InstanceKey(instance.Instance)), factory.failure())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	if err := pagePublishFill(context.Background(), factory.fillSession()); err != nil {
		t.Fatalf("publish paging resources: %v", err)
	}
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	manifest := surfacePortalManifest("portal.page", "resource:page:target")
	manifest.Contributor.DriverID = string(pageDriverKind)
	manifest.Contributor.NativeContract.Owner = string(pageDriverKind)
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(opened, source)
	if err := contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: string(pageDriverKind), Generation: 1}, []contributionv1.Manifest{manifest}); err != nil {
		t.Fatal(err)
	}
	first, err := opened.site.Tree().ListResources(context.Background(), graph.ListRequest{PageSize: graph.MaxPageSize})
	if err != nil {
		t.Fatal(err)
	}
	if first.Page.NextPage == "" {
		t.Fatalf("cut fit in one page (%d resources)", len(first.Page.Resources))
	}
	for _, entry := range first.Page.Resources {
		if string(entry.ResourceID) == "resource:page:target" {
			t.Fatal("target was on the first page")
		}
	}
	mux := http.NewServeMux()
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{SharedSemanticView: func(context.Context) (semanticview.View, error) {
		return semanticview.View{}, nil
	}}, source)
	catalog := portalDecodeCatalog(t, portalMuxPost(t, mux, "/graphql/portal/v1", `{"operationName":"PortalCatalogV1","variables":{}}`))
	var resource catalogv1.Resource
	for _, row := range catalog.Resources {
		if row.ID == "resource:page:target" {
			resource = row
		}
	}
	if resource.ID == "" || resource.ServiceID == "" || resource.CapabilityID == "" {
		t.Fatalf("target missing from catalog: %+v", catalog.Resources)
	}
	var actions []string
	for _, action := range catalog.Actions {
		if action.ResourceID == resource.ID {
			actions = append(actions, action.ID)
			if action.ServiceID != resource.ServiceID || action.CapabilityID != resource.CapabilityID {
				t.Fatalf("action %+v does not follow its resource", action)
			}
		}
	}
	if len(actions) != 1 || actions[0] != "pairing" {
		t.Fatalf("target actions %+v", actions)
	}
}

func pageLifecycle(opened *gatewayHost, key driver.InstanceKey) string {
	status, err := opened.site.Snapshot(life.Ref{Driver: pageDriverKind, Instance: key})
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("state=%s reason=%s failure_class=%s failure_cause=%q quarantined=%t", status.ObservedState, status.Reason, status.LastFailureClass, status.LastFailureCause, status.SafetyQuarantined)
}

func pageHostInstances() []gatewayHostInstance {
	return []gatewayHostInstance{
		{Kind: string(pageDriverKind), Instance: "page.fill", Enabled: true},
		{Kind: string(pageDriverKind), Instance: "page.target", Enabled: true},
	}
}

type pageDriverFactory struct {
	mu   sync.Mutex
	err  error
	fill driver.Session
	// pairings counts the native calls of the pairing method.
	pairings atomic.Int64
}

func (f *pageDriverFactory) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{pageDriverKind}}
}

func (f *pageDriverFactory) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	if !config.Enabled {
		return nil, nil
	}
	return []driver.InstancePlan{{Driver: pageDriverKind, Instance: driver.InstanceKey(config.Instance)}}, nil
}

func (f *pageDriverFactory) Construct(_ context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	return &pageInstance{factory: f, key: plan.Instance}, nil
}

func (f *pageDriverFactory) note(err error) {
	if f == nil || err == nil {
		return
	}
	f.mu.Lock()
	if f.err == nil {
		f.err = err
	}
	f.mu.Unlock()
}

func (f *pageDriverFactory) failure() error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

func (f *pageDriverFactory) fillSession() driver.Session {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fill
}

type pageInstance struct {
	factory *pageDriverFactory
	key     driver.InstanceKey
}

func (i *pageInstance) Start(ctx context.Context, session driver.Session) error {
	if err := i.start(ctx, session); err != nil {
		i.factory.note(err)
		return err
	}
	return nil
}

func (i *pageInstance) start(ctx context.Context, session driver.Session) error {
	switch i.key {
	case "page.fill":
		i.factory.mu.Lock()
		i.factory.fill = session
		i.factory.mu.Unlock()
		return nil
	case "page.target":
	default:
		return fmt.Errorf("unknown page instance %s", i.key)
	}
	if err := pagePublishChunk(ctx, session, "resource.evse", semreg.AnchorComponent, []string{"resource:page:target"}, true); err != nil {
		return err
	}
	rooted, ok := session.Native().(interface{ Root() driver.NodeRef })
	if !ok {
		return errors.New("native registry has no instance root")
	}
	return session.Native().Method(rooted.Root(), hookMethodSpec("pairing"), func(context.Context, []byte) ([]byte, error) {
		i.factory.pairings.Add(1)
		return []byte("page:"), nil
	})
}

func (pageInstance) FenceWithdrawal() {}

func (pageInstance) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

func pagePublishFill(ctx context.Context, session driver.Session) error {
	kind, class, err := surfaceResourceKind()
	if err != nil {
		return err
	}
	shared := surfaceEvidence("page fill")
	// The fill resources sort before the target, putting it on the next page.
	resources := make([]semreg.Resource, 0, graph.MaxPageSize)
	for n := 0; n < graph.MaxPageSize; n++ {
		slot := new(string)
		*slot = fmt.Sprintf("%05d", n)
		resources = append(resources, semreg.Resource{
			ResourceID: semreg.ResourceID("resource:page:" + *slot), Kind: kind, State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: slot, Evidence: []semreg.EvidenceRef{shared}},
			Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:operator:" + *slot), Evidence: []semreg.EvidenceRef{shared}},
		})
	}
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	if err := tx.Stage(semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{
			ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1",
			RegistryEvidence: shared,
			StartedAt:        surfaceTime(time.Unix(1_700_000_000, 0)),
			State:            semreg.SourceCurrent, Revision: "1",
		}},
		ResourceUpserts: resources,
	}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func pagePublishChunk(ctx context.Context, session driver.Session, kind semreg.DefinitionID, class semreg.AnchorClass, ids []string, withSource bool) error {
	resources := make([]semreg.Resource, 0, len(ids))
	bindings := make([]semreg.NativeBinding, 0, len(ids))
	links := make([]semreg.IdentityLink, 0, len(ids))
	for _, id := range ids {
		resourceID := new(semreg.ResourceID)
		*resourceID = semreg.ResourceID(id)
		slot := new(string)
		*slot = strings.TrimPrefix(id, "resource:page:")
		anchor := surfaceEvidence("anchor " + id)
		originEvidence := surfaceEvidence("origin " + id)
		linkEvidence := surfaceEvidence("link " + id)
		nativeEvidence := surfaceEvidence("native " + id)
		binding := semreg.NativeBindingID("binding:" + *slot)
		resources = append(resources, semreg.Resource{
			ResourceID: *resourceID, Kind: kind, State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: slot, Evidence: []semreg.EvidenceRef{anchor}},
			Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:operator:" + *slot), Evidence: []semreg.EvidenceRef{originEvidence}},
		})
		bindings = append(bindings, semreg.NativeBinding{BindingID: binding, NativeResource: nativeEvidence, State: semreg.BindingCurrent, Revision: "1"})
		links = append(links, semreg.IdentityLink{BindingID: binding, Resource: resourceID, State: semreg.LinkQualified, Basis: []semreg.EvidenceRef{linkEvidence}, Revision: "1"})
	}
	batch := semreg.PublicationBatch{BindingUpserts: bindings, IdentityLinkUpserts: links, ResourceUpserts: resources}
	surfaceAttachComponent(&batch, resources[0], "page-target")
	surfacePublishCapability(&batch, resources[0].ResourceID, bindings[0].BindingID, portalChargerDescriptor().Fields[0], bindings[0].NativeResource)
	if withSource {
		batch.SourceUpserts = []semreg.SourceDescriptor{{
			ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1",
			RegistryEvidence: surfaceEvidence("registry page"),
			StartedAt:        surfaceTime(time.Now().Add(-time.Second)),
			State:            semreg.SourceCurrent, Revision: "1",
		}}
	}
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	if err := tx.Stage(batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// overlapHost opens instances that publish only when the test asks. Its clock
// stands one nanosecond after the newest publication and moves with no time of
// its own, so the test alone decides what a read finds before its instant.
type overlapHost struct {
	t        *testing.T
	bindings *managedSidecarBindings
	held     time.Time
}

func newOverlapHost(t *testing.T, ids ...runtimecontrol.DriverID) *overlapHost {
	t.Helper()
	drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{}}
	for _, id := range ids {
		published := 0
		drivers.silent[id] = true
		drivers.methods[id] = map[string]scriptedMethod{"publish": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
			published++
			state := &surfaceInstanceState{key: driver.InstanceKey(id), resourceID: "resource:surface:" + string(id)}
			if published == 1 {
				return []byte(`{}`), drivers.publish(ctx, session, state)
			}
			tx, err := session.Publisher().Begin(ctx)
			if err != nil {
				return nil, err
			}
			defer func() { _ = tx.Abort(ctx) }()
			var batch semreg.PublicationBatch
			surfacePublishCapability(&batch, semreg.ResourceID(state.resourceID), "binding:surface", driverEVSEPage(t).Fields[0], surfaceEvidence(fmt.Sprintf("activation %d %s", published, id)))
			batch.ServiceUpserts, batch.CapabilityUpserts[0].Revision = nil, semreg.Uint64(fmt.Sprint(published))
			if err := tx.Stage(batch); err != nil {
				return nil, err
			}
			return []byte(`{}`), tx.Commit(ctx)
		}}
	}
	h := &overlapHost{t: t, bindings: scriptedBindings(t, drivers, ids...)}
	h.bindings.clock = h.now
	return h
}

func (h *overlapHost) now() time.Time { return h.held }

// publish makes one instance publish and returns the instant of that publication.
func (h *overlapHost) publish(id runtimecontrol.DriverID) time.Time {
	h.t.Helper()
	if err := h.bindings.nativeRead(context.Background(), id, "publish", struct{}{}, &struct{}{}); err != nil {
		h.t.Fatal(err)
	}
	filter := driver.Filter{Assets: []semreg.AssetID{managedInstanceAsset(id)}}
	cut, err := h.bindings.hostTree().SemanticInput(filter).Capture(context.Background(), filter)
	if err != nil || len(cut.Snapshots) != 1 {
		h.t.Fatalf("%d publications: %v", len(cut.Snapshots), err)
	}
	var nanoseconds int64
	if _, err := fmt.Sscan(string(cut.Snapshots[0].EvaluatedAt.UnixNanoseconds), &nanoseconds); err != nil {
		h.t.Fatal(err)
	}
	at := time.Unix(0, nanoseconds)
	if !at.After(h.held) {
		h.t.Fatalf("the publication at %s does not follow %s", at, h.held)
	}
	h.held = at.Add(time.Nanosecond)
	return at
}

func (h *overlapHost) portal() *gatewayPortalCatalogSource {
	h.t.Helper()
	source := portalChargingSource(h.t, h.bindings)
	source.now = h.now
	return source
}

// scrape serves the production scrape route. before runs after the store took
// its instant and before the semantic capture.
func (h *overlapHost) scrape(before func()) string {
	h.t.Helper()
	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
	if err != nil {
		h.t.Fatal(err)
	}
	metrics.tree, metrics.now = h.bindings.hostTree(), h.now
	store := newSyntheticHostStore(ebusgateway.DefaultConfig())
	store.SetEnergyFreshnessMetricsRefresher(func(time.Time, string) { before() })
	return m38Scrape(h.t, newGatewayMetricsHandler(store, metrics))
}

func (h *overlapHost) catalog(source catalogv1.SourceCapture, contributions *gatewayPortalCatalogContributions) catalogv1.Catalog {
	h.t.Helper()
	composer, err := contributions.composer(source)
	if err != nil {
		h.t.Fatal(err)
	}
	catalog, err := composer.Catalog()
	if err != nil {
		h.t.Fatal(err)
	}
	return catalog
}

// overlapPortalSource publishes after the composer took the instant of the
// catalog and before the source reads the host.
type overlapPortalSource struct {
	*gatewayPortalCatalogSource
	before func(requested time.Time)
}

func (s overlapPortalSource) Capture(at time.Time) (catalogv1.Capture, error) {
	s.before(at)
	return s.gatewayPortalCatalogSource.Capture(at)
}

// A publication that arrives between a request and its cut is served, or the
// publication before it is; the read never fails for it.
func TestHostReadsServeAPublicationThatOverlapsTheRequest(t *testing.T) {
	t.Run("typed read", func(t *testing.T) {
		h := newOverlapHost(t, managedChargerID)
		h.publish(managedChargerID)
		asset, reads := string(managedInstanceAsset(managedChargerID)), 0
		// The clock is the only step between the request and the cut that a
		// read could take too early.
		h.bindings.clock = func() time.Time {
			at := h.held
			reads++
			h.publish(managedChargerID)
			return at
		}
		if raw, ok := h.bindings.chargerCurrentRead(context.Background(), asset); !ok || !strings.Contains(string(raw), asset) {
			t.Fatalf("machine read = %s, %t", raw, ok)
		}
		if reads != 1 {
			t.Fatalf("the clock was read %d times; want one instant", reads)
		}
	})
	t.Run("metrics scrape", func(t *testing.T) {
		h := newOverlapHost(t, managedChargerID)
		text := h.scrape(func() { h.publish(managedChargerID) })
		if !strings.Contains(text, "helianthus_semantic_projection_available{domain=\"evse\"} 1\n") {
			t.Fatalf("scrape = %s", text)
		}
	})
	t.Run("portal catalog", func(t *testing.T) {
		h := newOverlapHost(t, managedChargerID)
		source := h.portal()
		catalog := h.catalog(overlapPortalSource{source, func(requested time.Time) {
			if at := h.publish(managedChargerID); !at.After(requested) {
				t.Errorf("the publication at %s does not follow the request at %s", at, requested)
			}
		}}, source.contributions)
		if len(catalog.Resources) != 1 || catalog.Resources[0].Source.AssetID != string(managedInstanceAsset(managedChargerID)) {
			t.Fatalf("resources = %+v", catalog.Resources)
		}
	})
}

// An asset whose publication is later than the instant of the read is reported
// alone. A caller that names an earlier instant gets that answer on purpose.
func TestHostReadsReportOneFailedAssetAlone(t *testing.T) {
	const second = managedChargerID + ".second"
	h := newOverlapHost(t, managedChargerID, second)
	first := h.publish(managedChargerID)
	named := h.held
	h.publish(second)
	h.held = named
	charger, other := managedInstanceAsset(managedChargerID), managedInstanceAsset(second)

	currents, err := hostSemanticCurrents(context.Background(), h.bindings.hostTree(), hostEVSEPack, h.now)
	var failed *hostAssetFailure
	if len(currents) != 1 || currents[0].Snapshot.AssetID != charger || !errors.As(err, &failed) || failed.asset != other || semreg.ErrorIdentifier(failed.err) != semreg.InvalidTime {
		t.Fatalf("%d assets, %v", len(currents), err)
	}
	for asset, want := range map[semreg.AssetID]bool{charger: true, other: false} {
		if _, ok := h.bindings.chargerCurrentRead(context.Background(), string(asset)); ok != want {
			t.Errorf("machine read of %s = %t", asset, ok)
		}
	}

	// The scrape keeps the domain while one of its assets can be evaluated. The
	// catalog of a failed row has no row, and no error.
	source := h.portal()
	for _, tc := range []struct {
		at     time.Time
		domain string
		rows   int
	}{{named, "1", 1}, {first.Add(-time.Nanosecond), "0", 0}} {
		h.held = tc.at
		if text := h.scrape(func() {}); !strings.Contains(text, `helianthus_semantic_projection_available{domain="evse"} `+tc.domain+"\n") {
			t.Errorf("the scrape with %d rows lacks availability %s", tc.rows, tc.domain)
		}
		if catalog := h.catalog(source, source.contributions); len(catalog.Resources) != tc.rows || len(catalog.Domains) != len(registryPacks()) {
			t.Errorf("%d resources in %d domains; want %d", len(catalog.Resources), len(catalog.Domains), tc.rows)
		}
		_, _, diagnostics, err := source.CaptureDiagnostics(h.now)
		if err != nil || len(diagnostics) != 1-tc.rows || tc.rows == 0 && (diagnostics[0].AssetID != string(charger) || diagnostics[0].Reason != portalDropEvaluationFailed) {
			t.Errorf("diagnostics = %+v, %v", diagnostics, err)
		}
	}
	h.held = named

	// The process hub publishes later still, so its asset fails as well.
	reads := newSharedInstanceReads(t, h.bindings)
	provider := reads.providers.sharedSemanticProvider
	// The slot task reads the clock of this provider. It ends before the clock
	// changes, and the reads below need no slot store.
	closeGatewayMetricStore()
	provider.now = h.now
	assets := reads.read(t, true)
	if assets[charger].Snapshot == nil {
		t.Errorf("the charger is %q beside failed assets", assets[charger].UnavailableReason)
	}
	for _, id := range []semreg.AssetID{other, reads.hubAsset} {
		if got := assets[id]; got.Snapshot != nil || got.UnavailableReason != "semantic.read.reason.publication_withheld" {
			t.Errorf("%s = %q", id, got.UnavailableReason)
		}
	}
	// The same holds for the asset of any other hosted driver.
	_, inputs, err := (&hostSemanticSnapshotProvider{hub: newTestSemanticHub(t), now: h.now}).Capture(context.Background(), []semreg.AssetID{charger, other})
	if err != nil || len(inputs) != 2 || inputs[0].Snapshot == nil || inputs[1].Snapshot != nil || inputs[1].UnavailableReason != "semantic.read.reason.publication_withheld" {
		t.Errorf("hosted read = %+v, %v", inputs, err)
	}
	// The scrape capture reports the asset that fails at this instant and
	// keeps the other.
	cut, err := captureGatewayHostCut(context.Background(), h.bindings.hostTree(), h.now)
	if err != nil || cut.whole() == nil {
		t.Errorf("scrape capture = %+v, %v", cut.assets, err)
	}
	served := map[semreg.AssetID]bool{}
	for _, asset := range cut.assets {
		served[asset.AssetID] = asset.Snapshot != nil
	}
	if !served[charger] || served[other] {
		t.Errorf("scrape capture serves charger=%t other=%t", served[charger], served[other])
	}
}
