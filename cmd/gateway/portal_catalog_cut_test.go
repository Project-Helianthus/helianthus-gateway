package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// portalCutFixture is an instance with two inverters that publishes again only
// when the test asks. Each publication renews both capabilities and adds one
// inverter without a capability: it has no row, but the listing and the lens of
// the new cut hold it.
type portalCutFixture struct {
	t        *testing.T
	bindings *managedSidecarBindings
	source   *gatewayPortalCatalogSource
	mux      *http.ServeMux
	refresh  int
}

func newPortalCutFixture(t *testing.T) *portalCutFixture {
	t.Helper()
	f := &portalCutFixture{t: t}
	publish := func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
		tx, err := session.Publisher().Begin(ctx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Abort(ctx) }()
		var batch semreg.PublicationBatch
		for _, id := range []semreg.ResourceID{portalFirstInverter, portalSecondInverter} {
			surfacePublishCapability(&batch, id, "binding:inverters", driverPVPage(t).Fields[0], surfaceEvidence(fmt.Sprintf("activation %d", f.refresh)))
		}
		batch.ServiceUpserts = nil
		for i := range batch.CapabilityUpserts {
			batch.CapabilityUpserts[i].Revision = semreg.Uint64(fmt.Sprint(f.refresh + 1))
		}
		slot, evidence := fmt.Sprintf("added %d", f.refresh), []semreg.EvidenceRef{surfaceEvidence("added")}
		batch.ResourceUpserts = []semreg.Resource{{
			ResourceID: semreg.ResourceID(fmt.Sprintf("resource:inverter:added-%d", f.refresh)), Kind: "resource.inverter", State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: evidence},
			Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID(fmt.Sprintf("origin:added-%d", f.refresh)), Evidence: evidence},
		}}
		if err := tx.Stage(batch); err != nil {
			return nil, err
		}
		return []byte(`{}`), tx.Commit(ctx)
	}
	f.bindings, f.source, f.mux = portalInvertersFixture(t, "default", managedSunSpecID, map[string]scriptedMethod{"publish": publish})
	return f
}

// publish commits one publication of both inverters and captures its cut, as
// any other reader of the host does.
func (f *portalCutFixture) publish() graph.CutRef {
	f.t.Helper()
	f.refresh++
	if err := f.bindings.nativeRead(context.Background(), managedSunSpecID, "publish", struct{}{}, &struct{}{}); err != nil {
		f.t.Fatal(err)
	}
	return f.newest()
}

func (f *portalCutFixture) newest() graph.CutRef {
	f.t.Helper()
	cut, err := f.bindings.hostTree().SemanticInput(driver.Filter{}).Capture(context.Background(), driver.Filter{})
	if err != nil {
		f.t.Fatal(err)
	}
	return cut.Ref
}

// afterCapture runs do once in the next served read, after its capture and
// before its resource listing: the read takes its instant between the two.
func (f *portalCutFixture) afterCapture(do func()) (ran *bool) {
	ran = new(bool)
	f.source.now = func() time.Time {
		if !*ran {
			*ran = true
			do()
		}
		return time.Now()
	}
	return ran
}

// requireBoth fails unless the rows are the two inverters of the one cut, with
// the values of that cut.
func (f *portalCutFixture) requireBoth(rows []catalogv1.Resource, cut graph.CutRef) {
	f.t.Helper()
	if len(rows) != 2 || rows[0].ID != portalFirstInverter || rows[1].ID != portalSecondInverter {
		f.t.Fatalf("Portal resources = %+v, want both inverters", rows)
	}
	if rows[0].Source.Revision == "" || rows[0].Source.Revision != rows[1].Source.Revision {
		f.t.Fatalf("revisions %s and %s", rows[0].Source.Revision, rows[1].Source.Revision)
	}
	for _, row := range rows {
		var snapshot semreg.Snapshot
		var evaluation semreg.EvaluationView
		if err := errors.Join(json.Unmarshal(row.Source.Snapshot, &snapshot), json.Unmarshal(row.Source.Evaluation, &evaluation)); err != nil {
			f.t.Fatal(err)
		}
		if !slices.Contains(cut.Members, graph.CutMember{AssetID: semreg.AssetID(row.Source.AssetID), SnapshotID: semreg.SnapshotID(row.Source.SnapshotID)}) ||
			string(snapshot.SnapshotID) != row.Source.SnapshotID || evaluation.SnapshotID != snapshot.SnapshotID || evaluation.Revisions != snapshot.Revisions {
			f.t.Fatalf("%s is at snapshot %s, not at the captured cut %+v", row.ID, row.Source.SnapshotID, cut.Members)
		}
	}
}

// A publication between the capture and the resource listing leaves the read on
// its captured cut. The next read serves the publication.
func TestPortalCatalogKeepsItsCutWhenAPublicationFollowsTheCapture(t *testing.T) {
	f := newPortalCutFixture(t)
	captured := f.newest()
	var published graph.CutRef
	ran := f.afterCapture(func() { published = f.publish() })
	catalog := portalReadServedFixture(t, f.mux)
	if !*ran || published.CutID == captured.CutID {
		t.Fatalf("no publication followed the capture: ran=%t", *ran)
	}
	f.requireBoth(catalog.Resources, captured)
	f.requireBoth(portalReadServedFixture(t, f.mux).Resources, published)

	captured = published
	quiet, err := f.source.servedCapture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ran = f.afterCapture(func() { published = f.publish() })
	served, err := f.source.servedCapture(context.Background())
	if err != nil || !*ran || published.CutID == captured.CutID {
		t.Fatalf("served read: ran=%t err=%v", *ran, err)
	}
	f.requireBoth(served.Resources, captured)
	members, want := served.LensMembers[portalInverterLens], quiet.LensMembers[portalInverterLens]
	if len(want) == 0 || !slices.Equal(members, want) {
		t.Fatalf("lens members = %+v, want those of the captured cut %+v", members, want)
	}
}

// A cut that the host no longer retains returns a revision conflict and no
// catalog. A fresh request can read the newest cut.
func TestPortalCatalogRefusesACutThatIsNoLongerRetained(t *testing.T) {
	f := newPortalCutFixture(t)
	supersede := func() {
		for range graph.MaxRetainedCuts {
			f.publish()
		}
	}
	ran := f.afterCapture(supersede)
	served, err := f.source.servedCapture(context.Background())
	if !*ran || semreg.ErrorIdentifier(err) != semreg.RevisionConflict || len(served.Resources) != 0 || len(served.LensMembers) != 0 {
		t.Fatalf("ran=%t capture=%+v err=%v", *ran, served, err)
	}
	lost := f.newest()
	ran = f.afterCapture(supersede)
	body := portalMuxPost(t, f.mux, "/graphql/portal/v1", portalCatalogRequest)
	var response struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatal(err)
	}
	if want := string(semreg.RevisionConflict) + ": tree: pinned revision " + string(lost.CutID); !*ran ||
		response.Data != nil || len(response.Errors) != 1 || !strings.HasPrefix(response.Errors[0].Message, want) {
		t.Fatalf("ran=%t, want the lost revision error with no catalog data, got %s", *ran, body)
	}
	f.requireBoth(portalReadServedFixture(t, f.mux).Resources, f.newest())
}

// Every page of a listing comes from the captured cut, also when a publication
// arrives between two pages.
func TestPortalCatalogListsEveryPageOfTheCapturedCut(t *testing.T) {
	f := newPortalCutFixture(t)
	graphTree := f.bindings.hostTree()
	quiet, err := graphTree.ListResources(context.Background(), graph.ListRequest{PageSize: graph.MaxPageSize})
	if err != nil || len(quiet.Page.Resources) < 2 {
		t.Fatalf("captured cut lists %d resources: %v", len(quiet.Page.Resources), err)
	}
	captured, pages := quiet.Page.CutID, 0
	entries, err := gatewayListCapturedPortalCut(context.Background(), func(ctx context.Context, request graph.ListRequest) (tree.ListResult, error) {
		request.PageSize = 1
		result, err := graphTree.ListResources(ctx, request)
		if pages++; pages == 1 && f.publish().CutID == captured {
			t.Fatal("the publication did not replace the cut")
		}
		return result, err
	}, captured)
	if err != nil {
		t.Fatal(err)
	}
	if pages != len(quiet.Page.Resources) || !reflect.DeepEqual(entries, quiet.Page.Resources) {
		t.Fatalf("%d pages list %+v, want %+v", pages, entries, quiet.Page.Resources)
	}

	// A listing that answers from another cut is refused.
	entries, err = gatewayListCapturedPortalCut(context.Background(), func(ctx context.Context, request graph.ListRequest) (tree.ListResult, error) {
		request.CutID = nil
		return graphTree.ListResources(ctx, request)
	}, captured)
	if !errors.Is(err, catalogv1.ErrStale) || len(entries) != 0 {
		t.Fatalf("another cut lists %d resources: %v", len(entries), err)
	}
}

func TestPortalCatalogStopsACancelledRead(t *testing.T) {
	f := newPortalCutFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran := f.afterCapture(cancel)
	served, err := f.source.servedCapture(ctx)
	if !*ran || !errors.Is(err, context.Canceled) || len(served.Resources) != 0 {
		t.Fatalf("ran=%t resources=%+v err=%v", *ran, served.Resources, err)
	}

	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	pages := 0
	entries, err := gatewayListCapturedPortalCut(ctx, func(ctx context.Context, request graph.ListRequest) (tree.ListResult, error) {
		pages++
		request.PageSize = 1
		result, err := f.bindings.hostTree().ListResources(ctx, request)
		cancel()
		return result, err
	}, f.newest().CutID)
	if pages != 2 || !errors.Is(err, context.Canceled) || len(entries) != 0 {
		t.Fatalf("%d pages, %d resources, err=%v", pages, len(entries), err)
	}

	// The last page can arrive complete after the cancellation.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	var last tree.ListResult
	pages = 0
	entries, err = gatewayListCapturedPortalCut(ctx, func(ctx context.Context, request graph.ListRequest) (tree.ListResult, error) {
		pages++
		var err error
		last, err = f.bindings.hostTree().ListResources(ctx, request)
		cancel()
		return last, err
	}, f.newest().CutID)
	if pages != 1 || len(last.Page.Resources) < 2 || last.Page.NextPage != "" {
		t.Fatalf("%d pages, last page %+v", pages, last.Page)
	}
	if !errors.Is(err, context.Canceled) || len(entries) != 0 {
		t.Fatalf("cancelled last page lists %d resources: %v", len(entries), err)
	}
}

// The cancellation of a PortalCatalogV1 request reaches the read of the served
// cut: the request gets no row of it and the log has the reason.
func TestPortalCatalogRequestCancellationReachesTheServedCut(t *testing.T) {
	f := newPortalCutFixture(t)
	logged := capturePageLog(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ran := f.afterCapture(cancel)
	catalog := portalDecodeCatalog(t, portalPostUnder(ctx, f.mux, `{"operationName":"PortalCatalogV1","variables":{}}`))
	if !*ran || len(catalog.Resources) != 0 || len(catalog.Actions) != 0 {
		t.Fatalf("ran=%t resources=%+v actions=%+v", *ran, catalog.Resources, catalog.Actions)
	}
	if want := "portal catalog: served cut not read: " + context.Canceled.Error(); !strings.Contains(logged.String(), want) {
		t.Fatalf("log = %q, want %q", logged.String(), want)
	}
	f.requireBoth(portalReadServedFixture(t, f.mux).Resources, f.newest())
}

func portalPostUnder(ctx context.Context, mux *http.ServeMux, payload string) []byte {
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", strings.NewReader(payload)).WithContext(ctx))
	return res.Body.Bytes()
}

// portalPageFixture serves the Portal catalog of the page driver, whose target
// resource has the native pairing action.
func portalPageFixture(t *testing.T) (*gatewayHost, *pageDriverFactory, *gatewayPortalCatalogContributions, *gatewayPortalCatalogSource, *http.ServeMux) {
	t.Helper()
	t.Cleanup(resetGatewayComposedSurfaces)
	factory := &pageDriverFactory{}
	opened, err := openGatewayHost(context.Background(), filepath.Join(t.TempDir(), "runtime_state.json"), pageHostInstances(), factory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	if err := opened.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	m06Wait(t, func() bool {
		return !slices.ContainsFunc(pageHostInstances(), func(instance gatewayHostInstance) bool {
			return hookObserved(opened, pageDriverKind, driver.InstanceKey(instance.Instance)) != string(life.ObservedRunning)
		})
	})
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	manifest := surfacePortalManifest("portal.page", "resource:page:target")
	manifest.Contributor.DriverID, manifest.Contributor.NativeContract.Owner = string(pageDriverKind), string(pageDriverKind)
	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	bindGatewayComposedSurfaces(opened, source)
	if err := contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: string(pageDriverKind), Generation: 1}, []contributionv1.Manifest{manifest}); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/graphql/portal/v1", newPortalCatalogV1Handler(source))
	return opened, factory, contributions, source, mux
}

func TestPortalClaimCancelledDuringAnUnrelatedLensReadDoesNotRun(t *testing.T) {
	const resourceID = "resource:page:target"
	const unrelatedLens = "lens.hydraulic"
	opened, factory, contributions, source, mux := portalPageFixture(t)
	actionManifest := surfacePortalManifest("portal.page", resourceID)
	lensManifest := surfacePortalManifest("portal.page.lens", "resource:page:unrelated")
	lensManifest.Views[0].Lens = unrelatedLens
	lensManifest.Actions = []contributionv1.Action{}
	for _, manifest := range []*contributionv1.Manifest{&actionManifest, &lensManifest} {
		manifest.Contributor.DriverID, manifest.Contributor.NativeContract.Owner = string(pageDriverKind), string(pageDriverKind)
	}
	if err := contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: string(pageDriverKind), Generation: 2}, []contributionv1.Manifest{actionManifest, lensManifest}); err != nil {
		t.Fatal(err)
	}

	cuts := &portalNewestCut{newest: portalHostCut(t, opened)}
	cuts.newest.Evaluation = semreg.EvaluationContext{
		EvaluatedAt:       surfaceTime(time.Now()),
		EvaluateMonotonic: semreg.MonotonicPoint{ClockEpochID: "clock:portal-lens-test", Nanoseconds: "1"},
	}
	graphTree := portalAdmissionOverCuts(t, opened, contributions, cuts).tree
	ctx := t.Context()
	input := graphTree.SemanticInput(driver.Filter{})
	cut, err := input.Capture(ctx, driver.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	lens, err := input.RetrieveLens(ctx, cut.Ref, graph.LensRequest{
		Lens: unrelatedLens, Entry: graph.EntryPoint{Kind: graph.EntryLensRoots, Lens: unrelatedLens},
		Direction: graph.DirectionOutgoing, PageSize: graph.MaxPageSize,
	})
	if err != nil || len(lens.Resources) != 0 || lens.NextPage != nil {
		t.Fatalf("unrelated lens: %d resources, next page %v, error %v", len(lens.Resources), lens.NextPage, err)
	}
	var captureErr error
	source.bindServedCut(func(ctx context.Context) (catalogv1.Capture, error) {
		capture, err := gatewayServedPortalCapture(ctx, graphTree, contributions, source.now)
		captureErr = err
		return capture, err
	})
	catalog := portalReadServedFixture(t, mux)
	action, digest := portalSurfaceActionFor(t, catalog, resourceID)
	claim := portalSurfaceClaim(catalog, action, digest, "cancelled lens read")
	raw, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	lensReads := 0
	// The scoped lens read checks retention on the captured view. The resource
	// listing uses the cut source's lookup and has already finished here.
	cuts.newest.CheckRetention = func() error {
		lensReads++
		cancel()
		return nil
	}
	body := string(portalPostUnder(ctx, mux, string(raw)))
	if want := `{"errors":[{"message":"` + catalogv1.ErrStale.Error() + `"}]}` + "\n"; lensReads != 1 || !errors.Is(captureErr, context.Canceled) || body != want || factory.pairings.Load() != 0 {
		t.Fatalf("lens reads=%d capture error=%v invocation=%s native calls=%d", lensReads, captureErr, body, factory.pairings.Load())
	}

	cuts.newest.CheckRetention = nil
	if native := portalInvokeNative(t, mux, "/graphql/portal/v1", claim); native != "page:" || factory.pairings.Load() != 1 {
		t.Fatalf("uncancelled invocation=%s native calls=%d", native, factory.pairings.Load())
	}
}

// A claim of a superseded cut stays stale while the host still retains that
// cut. A catalog read can finish on such a cut; an action cannot start from it.
func TestPortalClaimOfASupersededCutIsStale(t *testing.T) {
	const resourceID = "resource:page:target"
	opened, factory, contributions, source, mux := portalPageFixture(t)
	graphTree := opened.site.Tree()
	newest := func() semreg.Digest {
		listed, err := graphTree.ListResources(context.Background(), graph.ListRequest{PageSize: 1})
		if err != nil {
			t.Fatal(err)
		}
		return listed.Page.CutID
	}

	// The publication arrives in the read, so the catalog itself shows the
	// superseded cut and its action claims it.
	captured, published := newest(), false
	source.now = func() time.Time {
		if !published {
			published = true
			portalPublishNeighbour(t, factory.fillSession(), "neighbour")
			newest()
		}
		return time.Now()
	}
	catalog := portalReadServedFixture(t, mux)
	action, digest := portalSurfaceActionFor(t, catalog, resourceID)
	claim := portalSurfaceClaim(catalog, action, digest, "superseded")
	if !published || claim.Revision != string(captured) || newest() == captured {
		t.Fatalf("published=%t claim revision %s, captured %s", published, claim.Revision, captured)
	}
	if _, err := graphTree.ListResources(context.Background(), graph.ListRequest{PageSize: 1, CutID: &captured}); err != nil {
		t.Fatalf("the superseded cut is not retained: %v", err)
	}
	raw, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}})
	if err != nil {
		t.Fatal(err)
	}
	if body := string(portalMuxPost(t, mux, "/graphql/portal/v1", string(raw))); body != `{"errors":[{"message":"`+catalogv1.ErrStale.Error()+`"}]}`+"\n" {
		t.Fatalf("invocation = %s", body)
	}
	// The host admission refuses it as well when the publication follows the
	// check of the catalog.
	invoker, _ := contributions.actionAdmission()
	if body, err := invoker.Invoke(action, claim); !errors.Is(err, catalogv1.ErrStale) || body != nil {
		t.Fatalf("host admission = %s, %v", body, err)
	}

	catalog = portalReadServedFixture(t, mux)
	action, digest = portalSurfaceActionFor(t, catalog, resourceID)
	claim = portalSurfaceClaim(catalog, action, digest, "current")
	// A cancelled invocation reads no served row, so its claim matches nothing
	// and the action does not run.
	if raw, err = json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}}); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if body := string(portalPostUnder(cancelled, mux, string(raw))); body != `{"errors":[{"message":"`+catalogv1.ErrStale.Error()+`"}]}`+"\n" {
		t.Fatalf("cancelled invocation = %s", body)
	}
	if native := portalInvokeNative(t, mux, "/graphql/portal/v1", claim); native != "page:" {
		t.Fatalf("current claim = %s", native)
	}

	// A replay of the claim that ran repeats its result while its cut is the
	// newest. It is stale when a publication arrives in the read of the replay.
	if native := portalInvokeNative(t, mux, "/graphql/portal/v1", claim); native != "page:" {
		t.Fatalf("replayed claim = %s", native)
	}
	captured, published = newest(), false
	source.now = func() time.Time {
		if !published {
			published = true
			portalPublishNeighbour(t, factory.fillSession(), "later")
		}
		return time.Now()
	}
	body := string(portalMuxPost(t, mux, "/graphql/portal/v1", string(raw)))
	if !published || claim.Revision != string(captured) || newest() == captured {
		t.Fatalf("published=%t claim revision %s, captured %s", published, claim.Revision, captured)
	}
	if body != `{"errors":[{"message":"`+catalogv1.ErrStale.Error()+`"}]}`+"\n" {
		t.Fatalf("replay of a superseded claim = %s", body)
	}
}

// A publication that arrives after native dispatch resolved the method on its
// frozen cut makes the claim stale. The native method does not run.
func TestPortalClaimIsStaleWhenAPublicationFollowsTheMethodLookup(t *testing.T) {
	opened, factory, contributions, _, mux := portalPageFixture(t)
	t.Cleanup(func() { gatewayNativeDispatchBarrier = nil })
	newest := func() semreg.Digest {
		listed, err := opened.site.Tree().ListResources(context.Background(), graph.ListRequest{PageSize: 1})
		if err != nil {
			t.Fatal(err)
		}
		return listed.Page.CutID
	}
	catalog := portalReadServedFixture(t, mux)
	action, digest := portalSurfaceActionFor(t, catalog, "resource:page:target")
	claim := portalSurfaceClaim(catalog, action, digest, "superseded at dispatch")
	reached := false
	gatewayNativeDispatchBarrier = func() {
		gatewayNativeDispatchBarrier = nil
		reached = true
		if claim.Revision != string(newest()) {
			t.Fatal("the claim was superseded before the method lookup")
		}
		portalPublishNeighbour(t, factory.fillSession(), "neighbour")
		if claim.Revision == string(newest()) {
			t.Fatal("the publication did not replace the cut")
		}
	}
	invoker, _ := contributions.actionAdmission()
	if body, err := invoker.Invoke(action, claim); !reached || !errors.Is(err, catalogv1.ErrStale) || body != nil || factory.pairings.Load() != 0 {
		t.Fatalf("reached=%t body=%s err=%v native calls=%d", reached, body, err, factory.pairings.Load())
	}

	// The refusal left no execution behind, so the renewed claim runs under the
	// same idempotency key. Its replay repeats that one execution.
	catalog = portalReadServedFixture(t, mux)
	action, digest = portalSurfaceActionFor(t, catalog, "resource:page:target")
	renewed := portalSurfaceClaim(catalog, action, digest, claim.IdempotencyKey)
	if renewed.Revision == claim.Revision || gatewayNativeClaimKey(renewed) != gatewayNativeClaimKey(claim) {
		t.Fatalf("renewed claim %+v does not reuse the key of %+v on a newer cut", renewed, claim)
	}
	for _, name := range []string{"renewed", "replayed"} {
		if native := portalInvokeNative(t, mux, "/graphql/portal/v1", renewed); native != "page:" || factory.pairings.Load() != 1 {
			t.Fatalf("%s claim = %s, native calls=%d", name, native, factory.pairings.Load())
		}
	}
}

// A claim that waits on another one with its key runs itself when that one is
// refused before the native call. An execution that failed is not repeated.
func TestPortalClaimMemoryKeepsOnlyExecutions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		memory, refuse, waited := &gatewayNativeCallMemory{}, make(chan struct{}), make(chan error)
		failed, current := errors.New("native call failed"), func() error { return nil }
		refused, executed := make(chan error), 0
		go func() {
			_, err := memory.once("key", current, func(func()) (json.RawMessage, error) {
				<-refuse
				return nil, catalogv1.ErrStale
			})
			refused <- err
		}()
		synctest.Wait()
		execute := func(dispatch func()) (json.RawMessage, error) {
			dispatch()
			executed++
			return nil, failed
		}
		go func() {
			_, err := memory.once("key", current, execute)
			waited <- err
		}()
		synctest.Wait()
		close(refuse)
		if err := <-refused; !errors.Is(err, catalogv1.ErrStale) {
			t.Errorf("refused claim: %v", err)
		}
		if err := <-waited; !errors.Is(err, failed) || executed != 1 {
			t.Errorf("waiting claim: %v, executions=%d", err, executed)
		}
		if _, err := memory.once("key", current, execute); !errors.Is(err, failed) || executed != 1 {
			t.Errorf("replayed claim: %v, executions=%d", err, executed)
		}
	})
}

// A claim that waits on a refused one with its key is stale when a renewed claim
// on a newer cut takes the freed key first. It does not get the result of that
// claim, and the renewed claim is the only execution.
func TestPortalClaimWaiterDoesNotTakeTheResultOfARenewedClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		newest, executed := "A", 0
		on := func(cut string) func() error {
			return func() error {
				if newest != cut {
					return catalogv1.ErrStale
				}
				return nil
			}
		}
		execute := func(dispatch func()) (json.RawMessage, error) {
			dispatch()
			executed++
			return json.RawMessage(`"done"`), nil
		}
		// The test holds the first claim itself, so that the renewed claim runs
		// after the key is free and before the waiter resumes.
		first := &gatewayNativeCall{wait: make(chan struct{})}
		memory := &gatewayNativeCallMemory{calls: map[string]*gatewayNativeCall{"key": first}}
		type result struct {
			body json.RawMessage
			err  error
		}
		waited := make(chan result)
		go func() {
			body, err := memory.once("key", on("A"), execute)
			waited <- result{body, err}
		}()
		synctest.Wait()
		newest = "B"
		memory.mu.Lock()
		delete(memory.calls, "key")
		memory.mu.Unlock()
		if body, err := memory.once("key", on("B"), execute); err != nil || string(body) != `"done"` {
			t.Errorf("renewed claim = %s, %v", body, err)
		}
		close(first.wait)
		if got := <-waited; !errors.Is(got.err, catalogv1.ErrStale) || got.body != nil || executed != 1 {
			t.Errorf("waiting claim = %s, %v; executions=%d", got.body, got.err, executed)
		}
		// The renewed claim still finds its own execution.
		if body, err := memory.once("key", on("B"), execute); err != nil || string(body) != `"done"` || executed != 1 {
			t.Errorf("replayed claim = %s, %v; executions=%d", body, err, executed)
		}
	})
}

// A publication can supersede a replay while it waits on the call in flight. The
// replay is then stale, and the claim that started the call still gets its
// outcome. A replay whose cut is still the newest gets that outcome as well.
func TestPortalClaimReplayIsStaleWhenAPublicationArrivesDuringItsWait(t *testing.T) {
	for _, test := range []struct {
		name      string
		published bool
	}{{"current", false}, {"superseded", true}} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				newest, executed, checks := "A", 0, 0
				current := func() error {
					checks++
					if newest != "A" {
						return catalogv1.ErrStale
					}
					return nil
				}
				type result struct {
					body json.RawMessage
					err  error
				}
				memory, release := &gatewayNativeCallMemory{}, make(chan struct{})
				original, replayed := make(chan result, 1), make(chan result, 1)
				claim := func(got chan<- result) {
					body, err := memory.once("key", current, func(dispatch func()) (json.RawMessage, error) {
						dispatch()
						executed++
						<-release
						return json.RawMessage(`"done"`), nil
					})
					got <- result{body, err}
				}
				go claim(original)
				synctest.Wait()
				go claim(replayed)
				synctest.Wait()
				// The replay passed its check and waits on the call in flight.
				if checks != 1 || len(original) != 0 || len(replayed) != 0 {
					t.Errorf("before the publication: checks=%d original=%d replayed=%d", checks, len(original), len(replayed))
				}
				if test.published {
					newest = "B"
				}
				close(release)
				if got := <-original; got.err != nil || string(got.body) != `"done"` {
					t.Errorf("original claim = %s, %v", got.body, got.err)
				}
				got := <-replayed
				if test.published && (!errors.Is(got.err, catalogv1.ErrStale) || got.body != nil) {
					t.Errorf("superseded replay = %s, %v", got.body, got.err)
				}
				if !test.published && (got.err != nil || string(got.body) != `"done"`) {
					t.Errorf("current replay = %s, %v", got.body, got.err)
				}
				if executed != 1 {
					t.Errorf("executions=%d", executed)
				}
			})
		})
	}
}

// portalNewestCut is a cut source whose newest cut the test selects. A test can
// replace that cut before one chosen capture, act after a capture has its cut,
// drop the cut from retention, and act while a native call waits for its
// admission. holds are the conditions of the native calls.
type portalNewestCut struct {
	newest        tree.CutView
	captures      int
	beforeCapture func(capture int)
	afterCapture  func(capture int)
	dropped       bool
	duringHold    func()
	holds         []tree.CutCondition
}

func (c *portalNewestCut) HoldCut(expected tree.CutCondition) (func(), error) {
	c.holds = append(c.holds, expected)
	if c.duringHold != nil {
		c.duringHold()
	}
	if expected.CutID != c.newest.Ref.CutID {
		return nil, fmt.Errorf("cut %s is not the newest", expected.CutID)
	}
	return func() {}, nil
}

func (c *portalNewestCut) Capture(context.Context, driver.Filter) (tree.CutView, error) {
	c.captures++
	if c.beforeCapture != nil {
		c.beforeCapture(c.captures)
	}
	captured := c.newest
	if c.afterCapture != nil {
		c.afterCapture(c.captures)
	}
	return captured, nil
}

func (c *portalNewestCut) Lookup(_ context.Context, ref graph.CutRef) (tree.CutView, error) {
	if c.dropped {
		return tree.CutView{}, &tree.ExpiredError{CutID: ref.CutID, ExpiredAt: time.Now()}
	}
	return c.newest, nil
}

func (*portalNewestCut) Resume(context.Context, driver.Cursor, driver.Filter) (driver.Changes, error) {
	return driver.Changes{}, nil
}

// portalHostCut is the newest cut that the host published.
func portalHostCut(t *testing.T, opened *gatewayHost) tree.CutView {
	t.Helper()
	embedded, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	captured, err := opened.site.Tree().SemanticInput(driver.Filter{}).Capture(context.Background(), driver.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	cut, err := graph.AssembleCut(captured.Snapshots, embedded, captured.Ref.Completeness)
	if err != nil || cut.ID() != captured.Ref.CutID {
		t.Fatalf("host cut %s not assembled: %v", captured.Ref.CutID, err)
	}
	return tree.CutView{Ref: captured.Ref, Cut: cut, Members: captured.Snapshots, Catalog: embedded}
}

// portalAdmissionOverCuts is the action admission of the host over the given
// cuts. The native methods are those that the host registered.
func portalAdmissionOverCuts(t *testing.T, opened *gatewayHost, contributions *gatewayPortalCatalogContributions, cuts tree.CutSource) gatewayHostActionAdmission {
	t.Helper()
	over, err := tree.New(tree.Config{
		Registry: tree.RegistryConfig{Installation: "synthetic", Bridge: "bridge.synthetic", Incarnation: "synthetic", Lifecycle: setterCallLifecycle{}},
		Cuts:     cuts, Operations: struct{ tree.OperationPort }{},
	})
	if err != nil {
		t.Fatal(err)
	}
	over.Registry.Close()
	over.Registry = opened.site.Tree().Registry
	invoker, _ := contributions.actionAdmission()
	admission := invoker.(gatewayHostActionAdmission)
	admission.tree = over
	return admission
}

// A newer cut between two pages of the claim check, or a cut that the host drops
// before native dispatch lists it, makes the claim stale. The native method does
// not run.
func TestPortalClaimIsStaleWhenItsCutIsSupersededBetweenPages(t *testing.T) {
	opened, factory, contributions, _, mux := portalPageFixture(t)
	onePage := portalHostCut(t, opened)
	catalog := portalReadServedFixture(t, mux)
	action, digest := portalSurfaceActionFor(t, catalog, "resource:page:target")
	if err := pagePublishFill(context.Background(), factory.fillSession()); err != nil {
		t.Fatal(err)
	}
	twoPages := portalHostCut(t, opened)

	cuts := &portalNewestCut{}
	admission := portalAdmissionOverCuts(t, opened, contributions, cuts)
	invoke := func(key string) (json.RawMessage, error) {
		cuts.newest, cuts.captures = twoPages, 0
		claim := portalSurfaceClaim(catalog, action, digest, key)
		claim.Revision = string(twoPages.Ref.CutID)
		return admission.Invoke(action, claim)
	}

	cuts.beforeCapture = func(capture int) {
		if capture == 2 {
			cuts.newest = onePage
		}
	}
	if body, err := invoke("between pages"); !errors.Is(err, catalogv1.ErrStale) || body != nil || cuts.captures != 2 || factory.pairings.Load() != 0 {
		t.Fatalf("superseded between pages = %s, %v; captures=%d native calls=%d", body, err, cuts.captures, factory.pairings.Load())
	}
	cuts.beforeCapture, cuts.dropped = nil, true
	if body, err := invoke("dropped"); !errors.Is(err, catalogv1.ErrStale) || body != nil || cuts.captures != 3 || factory.pairings.Load() != 0 {
		t.Fatalf("dropped cut = %s, %v; captures=%d native calls=%d", body, err, cuts.captures, factory.pairings.Load())
	}
	// The claim check reads two pages, native dispatch captures its cut, and the
	// check before the call reads two pages again.
	cuts.dropped = false
	if body, err := invoke("current"); err != nil || string(body) != `{"native":"page:"}` || cuts.captures != 5 || factory.pairings.Load() != 1 {
		t.Fatalf("current claim = %s, %v; captures=%d native calls=%d", body, err, cuts.captures, factory.pairings.Load())
	}

	// A newer cut follows the claim check, and a renewed claim with the same key
	// runs before the first claim looks the key up. The first claim is stale and
	// does not get the result of the renewed one.
	older := portalSurfaceClaim(catalog, action, digest, "renewed")
	renewed := older
	renewed.Revision = string(twoPages.Ref.CutID)
	if older.Revision != string(onePage.Ref.CutID) || gatewayNativeClaimKey(older) != gatewayNativeClaimKey(renewed) {
		t.Fatalf("claims %+v and %+v do not share a key on two cuts", older, renewed)
	}
	ran := false
	cuts.newest = onePage
	cuts.afterCapture = func(int) {
		cuts.newest, cuts.afterCapture, ran = twoPages, nil, true
		if body, err := admission.Invoke(action, renewed); err != nil || string(body) != `{"native":"page:"}` {
			t.Fatalf("renewed claim = %s, %v", body, err)
		}
	}
	if body, err := admission.Invoke(action, older); !ran || !errors.Is(err, catalogv1.ErrStale) || body != nil || factory.pairings.Load() != 2 {
		t.Fatalf("ran=%t superseded claim = %s, %v; native calls=%d", ran, body, err, factory.pairings.Load())
	}
}

// A publication can follow the last page of the last claim check, with no capture
// between it and the native call. The call itself is conditional on the claimed
// cut, so the claim is stale, the native method does not run and the key stays
// free.
func TestPortalClaimIsStaleWhenAPublicationFollowsTheLastPageOfItsLastCheck(t *testing.T) {
	opened, factory, contributions, _, mux := portalPageFixture(t)
	onePage := portalHostCut(t, opened)
	catalog := portalReadServedFixture(t, mux)
	action, digest := portalSurfaceActionFor(t, catalog, "resource:page:target")
	if err := pagePublishFill(context.Background(), factory.fillSession()); err != nil {
		t.Fatal(err)
	}
	twoPages := portalHostCut(t, opened)

	cuts := &portalNewestCut{newest: twoPages}
	admission := portalAdmissionOverCuts(t, opened, contributions, cuts)
	claim := portalSurfaceClaim(catalog, action, digest, "after the last page")
	claim.Revision = string(twoPages.Ref.CutID)
	// The claim check reads two pages, native dispatch captures its cut, and the
	// fifth capture is the last page of the check before the call.
	cuts.afterCapture = func(capture int) {
		if capture == 5 {
			cuts.newest = onePage
		}
	}
	body, err := admission.Invoke(action, claim)
	if !errors.Is(err, catalogv1.ErrStale) || body != nil || factory.pairings.Load() != 0 {
		t.Fatalf("superseded claim = %s, %v; native calls=%d", body, err, factory.pairings.Load())
	}
	want := []tree.CutCondition{{CutID: twoPages.Ref.CutID}}
	if cuts.captures != 5 || cuts.newest.Ref.CutID != onePage.Ref.CutID || !reflect.DeepEqual(cuts.holds, want) {
		t.Fatalf("captures=%d newest=%s conditions=%+v, want %+v", cuts.captures, cuts.newest.Ref.CutID, cuts.holds, want)
	}
	if len(admission.calls.calls) != 0 {
		t.Fatalf("the refused claim left %d executions", len(admission.calls.calls))
	}

	// A renewed claim runs once under the same idempotency key.
	cuts.afterCapture = nil
	renewed := claim
	renewed.Revision = string(onePage.Ref.CutID)
	if gatewayNativeClaimKey(renewed) != gatewayNativeClaimKey(claim) {
		t.Fatalf("claims %+v and %+v do not share a key", claim, renewed)
	}
	for _, name := range []string{"renewed", "replayed"} {
		if body, err := admission.Invoke(action, renewed); err != nil || string(body) != `{"native":"page:"}` || factory.pairings.Load() != 1 {
			t.Fatalf("%s claim = %s, %v; native calls=%d", name, body, err, factory.pairings.Load())
		}
	}
}

// SemReg refuses a prepared call when its registration is fenced before the
// native method runs. That refusal is not an execution, so the same claim can
// run once on the next registration. A replay during or after that execution
// repeats its result, also when the method failed.
func TestPortalClaimKeyIsFreeWhenTheRegistrationIsFencedAfterPreparation(t *testing.T) {
	opened, factory, contributions, _, mux := portalPageFixture(t)
	catalog := portalReadServedFixture(t, mux)
	action, digest := portalSurfaceActionFor(t, catalog, "resource:page:target")
	cuts := &portalNewestCut{newest: portalHostCut(t, opened)}
	admission := portalAdmissionOverCuts(t, opened, contributions, cuts)
	claim := portalSurfaceClaim(catalog, action, digest, "fenced")
	unchanged := cuts.newest.Ref.CutID
	if claim.Revision != string(unchanged) {
		t.Fatalf("claim revision = %s, want %s", claim.Revision, unchanged)
	}

	// The host numbers its registrations by start attempt, which is lower.
	const generation = 1000
	// Fence inside conditional admission, after preparation and the final cut
	// comparison. The cut remains the one named by the claim.
	registry, fenced := opened.site.Tree().Registry, false
	cuts.duringHold = func() {
		fenced = true
		registry.Fence(tree.Fence{Instance: tree.InstanceRef{Driver: pageDriverKind, Instance: "page.target"}, Generation: generation})
	}
	body, err := admission.Invoke(action, claim)
	if want := []tree.CutCondition{{CutID: unchanged}}; cuts.newest.Ref.CutID != unchanged || !reflect.DeepEqual(cuts.holds, want) {
		t.Fatalf("newest=%s conditions=%+v, want %+v; err=%v", cuts.newest.Ref.CutID, cuts.holds, want, err)
	}
	if !fenced || cuts.captures != 3 || !errors.Is(err, tree.ErrUnavailable) || body != nil || factory.pairings.Load() != 0 {
		t.Fatalf("fenced=%t captures=%d body=%s err=%v native calls=%d", fenced, cuts.captures, body, err, factory.pairings.Load())
	}
	if len(admission.calls.calls) != 0 {
		t.Fatalf("the refused claim left %d executions", len(admission.calls.calls))
	}

	// The next registration of the method blocks until the replay found the call.
	next, err := registry.Bind(driver.NamespaceID(pageDriverKind), "page.target", generation+1)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	var fails atomic.Bool
	started, release := make(chan struct{}, 2), make(chan struct{})
	if err := next.Method(next.Root(), hookMethodSpec("pairing"), func(context.Context, []byte) ([]byte, error) {
		calls.Add(1)
		if fails.Load() {
			return nil, fmt.Errorf("device: %w", tree.ErrUnavailable)
		}
		started <- struct{}{}
		<-release
		return []byte("next:"), nil
	}); err != nil {
		t.Fatal(err)
	}
	cuts.captures, cuts.duringHold = 0, nil
	type result struct {
		body json.RawMessage
		err  error
	}
	original := make(chan result, 1)
	go func() {
		body, err := admission.Invoke(action, claim)
		original <- result{body, err}
	}()
	select {
	case <-started:
	case got := <-original:
		t.Fatalf("fresh claim ended before its native call: %s, %v", got.body, got.err)
	}
	// The replay checks its claim, finds the call in flight and checks again.
	// Then it waits, and checks once more after the wait.
	cuts.captures = 0
	cuts.afterCapture = func(capture int) {
		if capture == 2 {
			close(release)
		}
	}
	const want = `{"native":"next:"}`
	if body, err := admission.Invoke(action, claim); err != nil || string(body) != want || cuts.captures != 3 {
		t.Fatalf("concurrent replay = %s, %v; captures=%d", body, err, cuts.captures)
	}
	if got := <-original; got.err != nil || string(got.body) != want || calls.Load() != 1 {
		t.Fatalf("fresh claim = %s, %v; native calls=%d", got.body, got.err, calls.Load())
	}

	// The method itself can fail with the same error. It ran, so its failure is
	// the result of the key.
	cuts.afterCapture = nil
	fails.Store(true)
	failing := portalSurfaceClaim(catalog, action, digest, "failing")
	for _, name := range []string{"failed", "replayed"} {
		body, err := admission.Invoke(action, failing)
		if err == nil || !strings.Contains(err.Error(), "device: "+tree.ErrUnavailable.Error()) || body != nil || calls.Load() != 2 {
			t.Fatalf("%s claim = %s, %v; native calls=%d", name, body, err, calls.Load())
		}
	}
}

// A claim can expire while its native call waits for the admission of SemReg. The
// cut does not change, but the native method does not run and the key stays free.
// A method that started and then fails with the same error keeps the key.
func TestPortalClaimThatExpiresDuringTheAdmissionDoesNotRun(t *testing.T) {
	opened, factory, contributions, _, mux := portalPageFixture(t)
	catalog := portalReadServedFixture(t, mux)
	action, digest := portalSurfaceActionFor(t, catalog, "resource:page:target")
	cuts := &portalNewestCut{newest: portalHostCut(t, opened)}
	admission := portalAdmissionOverCuts(t, opened, contributions, cuts)
	unchanged := cuts.newest.Ref.CutID
	expiring := func(key string) catalogv1.Claims {
		claim := portalSurfaceClaim(catalog, action, digest, key)
		claim.Deadline = time.Now().Add(2 * time.Second)
		return claim
	}
	renew := func(claim catalogv1.Claims) catalogv1.Claims {
		renewed := claim
		renewed.Deadline = time.Now().Add(time.Minute)
		if gatewayNativeClaimKey(renewed) != gatewayNativeClaimKey(claim) || renewed.Revision != claim.Revision {
			t.Fatalf("claims %+v and %+v do not share a key on one cut", claim, renewed)
		}
		return renewed
	}

	claim := expiring("expires during the admission")
	held, release := make(chan struct{}), make(chan struct{})
	cuts.duringHold = func() {
		close(held)
		<-release
	}
	type result struct {
		body json.RawMessage
		err  error
	}
	invoked := make(chan result, 1)
	go func() {
		body, err := admission.Invoke(action, claim)
		invoked <- result{body, err}
	}()
	select {
	case <-held:
	case got := <-invoked:
		t.Fatalf("the claim ended before its admission: %s, %v", got.body, got.err)
	}
	if !time.Now().Before(claim.Deadline) {
		t.Fatal("the claim expired before its admission was held")
	}
	expired, cancel := context.WithDeadline(context.Background(), claim.Deadline)
	defer cancel()
	<-expired.Done()
	close(release)
	got := <-invoked
	if !errors.Is(got.err, context.DeadlineExceeded) || got.body != nil || factory.pairings.Load() != 0 {
		t.Fatalf("expired claim = %s, %v; native calls=%d", got.body, got.err, factory.pairings.Load())
	}
	if want := []tree.CutCondition{{CutID: unchanged}}; cuts.newest.Ref.CutID != unchanged || !reflect.DeepEqual(cuts.holds, want) {
		t.Fatalf("newest=%s conditions=%+v, want %+v", cuts.newest.Ref.CutID, cuts.holds, want)
	}
	if len(admission.calls.calls) != 0 {
		t.Fatalf("the expired claim left %d executions", len(admission.calls.calls))
	}
	cuts.duringHold = nil
	renewed := renew(claim)
	for _, name := range []string{"renewed", "replayed"} {
		if body, err := admission.Invoke(action, renewed); err != nil || string(body) != `{"native":"page:"}` || factory.pairings.Load() != 1 {
			t.Fatalf("%s claim = %s, %v; native calls=%d", name, body, err, factory.pairings.Load())
		}
	}

	// The next registration of the method runs until the claim expires. The host
	// numbers its registrations by start attempt, which is lower.
	const generation = 1000
	registry := opened.site.Tree().Registry
	registry.Fence(tree.Fence{Instance: tree.InstanceRef{Driver: pageDriverKind, Instance: "page.target"}, Generation: generation})
	next, err := registry.Bind(driver.NamespaceID(pageDriverKind), "page.target", generation+1)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	if err := next.Method(next.Root(), hookMethodSpec("pairing"), func(ctx context.Context, _ []byte) ([]byte, error) {
		calls.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	claim = expiring("expires during the method")
	for _, attempt := range []catalogv1.Claims{claim, renew(claim)} {
		body, err := admission.Invoke(action, attempt)
		if err == nil || !strings.Contains(err.Error(), context.DeadlineExceeded.Error()) || body != nil || calls.Load() != 1 || len(admission.calls.calls) != 2 {
			t.Fatalf("claim until %s = %s, %v; native calls=%d executions=%d", attempt.Deadline, body, err, calls.Load(), len(admission.calls.calls))
		}
	}
}

// portalPublishNeighbour commits one resource with the given name on the other instance of the
// host. The asset of the action keeps its snapshot; only the cut changes.
func portalPublishNeighbour(t *testing.T, session driver.Session, name string) {
	t.Helper()
	kind, class, err := surfaceResourceKind()
	if err != nil {
		t.Fatal(err)
	}
	evidence, slot := surfaceEvidence("neighbour"), name
	ctx := context.Background()
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Abort(ctx) }()
	if err := errors.Join(tx.Stage(semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{
			ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: evidence,
			StartedAt: surfaceTime(time.Unix(1_700_000_000, 0)), State: semreg.SourceCurrent, Revision: "1",
		}},
		ResourceUpserts: []semreg.Resource{{
			ResourceID: semreg.ResourceID("resource:page:" + name), Kind: kind, State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: []semreg.EvidenceRef{evidence}},
			Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:operator:" + name), Evidence: []semreg.EvidenceRef{evidence}},
		}},
	}), tx.Commit(ctx)); err != nil {
		t.Fatal(err)
	}
}
