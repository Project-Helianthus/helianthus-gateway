package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticmetrics"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// syntheticCuts is a host cut source whose members are whatever read returns:
// an asset with a snapshot is a member and every other asset is not included.
type syntheticCuts struct {
	catalog *graph.Catalog
	read    func(context.Context) ([]semhub.CapturedAsset, error)
}

func (c syntheticCuts) Capture(ctx context.Context, _ driver.Filter) (tree.CutView, error) {
	assets, err := c.read(ctx)
	if err != nil {
		return tree.CutView{}, err
	}
	var members []semreg.Snapshot
	var omitted []graph.NotIncludedAsset
	for _, asset := range assets {
		if asset.Snapshot == nil {
			omitted = append(omitted, graph.NotIncludedAsset{AssetID: asset.AssetID, Reason: graph.NotIncludedSourceUnavailable})
			continue
		}
		members = append(members, *asset.Snapshot)
	}
	completeness := graph.CutComplete
	if len(omitted) != 0 {
		completeness = graph.CutPartial
	}
	cut, err := graph.AssembleCut(members, c.catalog, completeness)
	if err != nil {
		return tree.CutView{}, err
	}
	ref := graph.CutRef{CutID: cut.ID(), Completeness: cut.Completeness(), Members: cut.Members(), NotIncluded: omitted}
	return tree.CutView{Ref: ref, Cut: cut, Members: members, Catalog: c.catalog}, nil
}

func (syntheticCuts) Lookup(context.Context, graph.CutRef) (tree.CutView, error) {
	return tree.CutView{}, &semreg.Error{ID: semreg.RevisionConflict, Detail: "not retained"}
}

func (syntheticCuts) Resume(context.Context, driver.Cursor, driver.Filter) (driver.Changes, error) {
	return driver.Changes{}, nil
}

// hostTreeOf is a runtime tree without native members whose semantic cut is
// the synthetic publications of read.
func hostTreeOf(t *testing.T, read func(context.Context) ([]semhub.CapturedAsset, error)) *tree.Tree {
	t.Helper()
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	runtimeTree, err := tree.New(tree.Config{
		Registry:   tree.RegistryConfig{Installation: "installation.test", Bridge: "bridge.test", Incarnation: "incarnation.test", Lifecycle: namespaceLife{}},
		Cuts:       syntheticCuts{catalog: catalog, read: read},
		Operations: namespaceOperations{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return runtimeTree
}

// servedHostTree carries every publication of the hub as a host cut. It is the
// fixture of the synthetic publications the hub can validate; production reads
// the driver host.
func servedHostTree(t *testing.T, hub interface {
	CaptureServed(context.Context, func() time.Time) (semhub.CoherentCapture, error)
}, now func() time.Time) *tree.Tree {
	t.Helper()
	return hostTreeOf(t, func(ctx context.Context) ([]semhub.CapturedAsset, error) {
		capture, err := hub.CaptureServed(ctx, now)
		return capture.Assets, err
	})
}

// hostDomainsForTest is the per-fact domains of one capture of the tree.
func hostDomainsForTest(t *testing.T, graphTree *tree.Tree) []ebusgateway.SemanticMetricsDomain {
	t.Helper()
	cut, err := captureGatewayHostCut(context.Background(), graphTree, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	return hostSemanticDomains(cut)
}

// hostCutPacks are the value groups in the order that hostCutDriver.pack
// indexes them.
var hostCutPacks = []contributionv1.PackRef{
	registryPack("helianthus.pack.thermal"),
	registryPack("helianthus.pack.pv"),
	registryPack("helianthus.pack.storage"),
	registryPack("helianthus.pack.evse"),
	registryPack("helianthus.pack.infrastructure"),
}

// hostCutDriver is one hosted asset of one family.
type hostCutDriver struct {
	id         runtimecontrol.DriverID
	pack       int
	resource   semreg.ResourceID
	definition hostCutFact
}

type hostCutFact struct {
	field, service, capability, dimension semreg.DefinitionID
	kind                                  semreg.DefinitionID
	class                                 semreg.AnchorClass
	value                                 semreg.Value
	sample                                string
}

var (
	hostCutPV = hostCutFact{"pv.ac.aggregate_active_power", "pv.service.inverter", "pv.capability.read.inverter", "pv.dimension.inverter",
		"resource.inverter", semreg.AnchorEquipment, hostCutQuantity("12", 2, "unit.watt"), "1200"}
	hostCutStorage = hostCutFact{"storage.state.soc", "storage.service.pack", "storage.capability.read.pack", "storage.dimension.pack",
		"resource.battery_pack", semreg.AnchorEquipment, hostCutQuantity("75", -2, "unit.ratio"), "0.75"}
	hostCutCharger = hostCutFact{"evse.limit.configured_current", "evse.service.evse", "evse.capability.read.evse", "evse.dimension.evse",
		"resource.evse", semreg.AnchorComponent, hostCutQuantity("16", 0, "unit.ampere"), "16"}
)

func hostCutQuantity(coefficient string, exponent int32, unit semreg.DefinitionID) semreg.Value {
	return m38Quantity(coefficient, exponent, unit)
}

// publishHostCutFact publishes one current resource with one fact from the
// driver's session of the host.
func publishHostCutFact(ctx context.Context, session driver.Session, item hostCutDriver) error {
	return publishHostCutBatch(ctx, session, hostCutBatch(item))
}

func publishHostCutBatch(ctx context.Context, session driver.Session, batch semreg.PublicationBatch) error {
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

// hostCutBatch is the publication of one resource with one fact.
func hostCutBatch(item hostCutDriver) semreg.PublicationBatch {
	pack, fact := hostCutPacks[item.pack], item.definition
	ref := func(id semreg.DefinitionID) semreg.DefinitionRef {
		return semreg.DefinitionRef{Pack: semreg.PackRef{ID: semreg.DefinitionID(pack.ID), Version: semreg.SemanticVersion(pack.Version)}, ID: id, Version: semreg.SemanticVersion(pack.Version)}
	}
	name := string(item.id)
	slot, resource, binding := name, item.resource, semreg.NativeBindingID("binding:"+name)
	basis, now := []semreg.EvidenceRef{surfaceEvidence(name)}, surfaceTime(time.Now())
	published := semreg.Resource{ResourceID: resource, Kind: fact.kind, State: semreg.ResourceCurrent, Revision: "1",
		Anchor: semreg.ResourceAnchor{Class: fact.class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: basis},
		Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:operator:" + name), Evidence: basis}}
	text := string(resource)
	source, epoch, generation := semreg.SourceID("source:"+name), semreg.SourceEpochID("epoch:"+name), semreg.Uint64("1")
	value := fact.value
	batch := semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: basis[0],
			StartedAt: surfaceTime(time.Now().Add(-time.Second)), State: semreg.SourceCurrent, Revision: "1"}},
		BindingUpserts:      []semreg.NativeBinding{{BindingID: binding, NativeResource: basis[0], State: semreg.BindingCurrent, Revision: "1"}},
		IdentityLinkUpserts: []semreg.IdentityLink{{BindingID: binding, Resource: &resource, State: semreg.LinkQualified, Basis: basis, Revision: "1"}},
		ResourceUpserts:     []semreg.Resource{published},
		ServiceUpserts: []semreg.ServiceInstance{{InstanceID: semreg.ServiceInstanceID("service:" + name), Definition: ref(fact.service), BindingID: binding,
			Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Resource: &resource, Revision: "1"}},
		CapabilityUpserts: []semreg.CapabilityInstance{{InstanceID: semreg.CapabilityInstanceID("capability:" + name), ServiceInstance: semreg.ServiceInstanceID("service:" + name),
			Definition: ref(fact.capability), BindingID: binding, Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable,
			Constraints: []semreg.TypedField{}, ActivationEvidence: basis, Revision: "1"}},
		FactUpserts: []semreg.FactCandidate{{CandidateID: semreg.CandidateID("candidate:" + name), Revision: "1", Evidence: basis,
			Key:   semreg.FactKey{PackID: ref(fact.field).Pack.ID, PackVersion: ref(fact.field).Pack.Version, FactID: fact.field, Dimensions: []semreg.Dimension{{ID: fact.dimension, Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}}},
			Value: &value,
			Quality: semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted,
				Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
			Times:           semreg.Times{ReceivedAt: now, EvaluatedAt: now},
			FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy.test", Version: "1.0.0", FreshForNS: "3600000000000", RetainForNS: "7200000000000", MaxWallUncertaintyNS: "0"},
			BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
			Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:native:" + name), Kind: semreg.OriginNativeObservation, SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: basis},
		}},
	}
	if fact.class == semreg.AnchorComponent {
		surfaceAttachComponent(&batch, published, slot)
	}
	return batch
}

// openHostCutDrivers hosts one asset for each item, publishes at once for the
// items of publish and returns the driver reads counter.
func openHostCutDrivers(t *testing.T, items []hostCutDriver, publish []hostCutDriver) (*managedSidecarBindings, *atomic.Int64) {
	t.Helper()
	reads := &atomic.Int64{}
	drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{}}
	var ids []runtimecontrol.DriverID
	for _, item := range items {
		ids = append(ids, item.id)
		drivers.silent[item.id] = true
		drivers.methods[item.id] = map[string]scriptedMethod{
			"publish": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
				reads.Add(1)
				return []byte(`{}`), publishHostCutFact(ctx, session, item)
			},
		}
	}
	bindings := scriptedBindings(t, drivers, ids...)
	for _, item := range publish {
		hostCutPublish(t, bindings, item.id)
	}
	return bindings, reads
}

func hostCutPublish(t *testing.T, bindings *managedSidecarBindings, id runtimecontrol.DriverID) {
	t.Helper()
	if err := bindings.nativeRead(context.Background(), id, "publish", struct{}{}, &struct{}{}); err != nil {
		t.Fatal(err)
	}
}

// startHostCutScrape composes the control plane the way the gateway start-up
// does, with the default options, which set no family switch.
func startHostCutScrape(t *testing.T, bindings *managedSidecarBindings) (func() string, *httpControlPlaneProviders) {
	t.Helper()
	return startHostedMetrics(t, bindings.host, newTestSemanticHub(t))
}

func startHostedMetrics(t *testing.T, hosted *gatewayHost, hub *semhub.Hub) (func() string, *httpControlPlaneProviders) {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(hosted, nil)
	builder, broadcast := composedSurfaceHTTPParts()
	store := newSyntheticHostStore(cfg)
	providers, err := newHTTPControlPlaneProviders(cfg, builder, broadcast, nil, nil, nil,
		gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, &gatewayRuntimeControl{hub: hub})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, true), newGatewayMetricsHandler(store, providers.semanticMetrics),
		providers.queryHandler, providers.snapshotHandler, providers.subscriptionHandler, providers.mcpServer)
	return func() string { return m38Scrape(t, mux) }, providers
}

func hostCutSample(item hostCutDriver) string {
	return fmt.Sprintf(`fact="%s",pack="%s",resource="%s"`, item.definition.field, hostCutPacks[item.pack].ID, item.resource)
}

// hostCutValue is the exported value line of the item, or "".
func hostCutValue(body string, item hostCutDriver) string {
	return lineWith(body, "helianthus_semantic_fact_value{", hostCutSample(item))
}

var (
	hostCutInverter = hostCutDriver{"pv.primary", 1, "resource:inverter.first", hostCutPV}
	hostCutBattery  = hostCutDriver{"storage.primary", 2, "resource:pack.first", hostCutStorage}
	hostCutEVSE     = hostCutDriver{"evse.primary", 3, "resource:evse.first", hostCutCharger}
)

// With one hosted asset each for photovoltaics, storage and charger and no
// family switch, the gateway start-up serves series of all three.
//
// Production mutations caught: a pack set chosen by options (no series with
// the default options); a scrape that reads the process hub (the hub holds
// none of these assets); a domain without its availability.
func TestScrapeServesEveryHostedFamilyWithoutASwitch(t *testing.T) {
	items := []hostCutDriver{hostCutInverter, hostCutBattery, hostCutEVSE}
	bindings, _ := openHostCutDrivers(t, items, items)
	scrape, _ := startHostCutScrape(t, bindings)
	body := scrape()
	for _, item := range items {
		if line := hostCutValue(body, item); !strings.HasSuffix(line, "} "+item.definition.sample) {
			t.Errorf("%s value line = %q\n%s", item.id, line, body)
		}
		domain := hostPackDomain(hostCutPacks[item.pack])
		if !strings.Contains(body, `helianthus_semantic_projection_available{domain="`+domain+`"} 1`+"\n") {
			t.Errorf("%s is not available", domain)
		}
	}
	for _, domain := range []string{"thermal", "infrastructure"} {
		if !strings.Contains(body, `helianthus_semantic_projection_available{domain="`+domain+`"} 0`+"\n") {
			t.Errorf("%s with no asset is not reported unavailable", domain)
		}
	}
	if strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
		t.Fatalf("the scrape dropped input:\n%s", body)
	}
}

// A second asset of one family that the host starts to publish appears on the
// next scrape of the same runtime, with the same options and handler.
//
// Production mutations caught: an asset list taken at composition; only the
// first asset of a pack rendered; series keyed by family instead of resource
// (the second asset is a duplicate and counts as overflow).
func TestScrapeAddsASecondAssetWithoutAChangeOfOptions(t *testing.T) {
	second := hostCutDriver{"pv.second", 1, "resource:inverter.second", hostCutPV}
	second.definition.value, second.definition.sample = hostCutQuantity("34", 2, "unit.watt"), "3400"
	items := []hostCutDriver{hostCutInverter, second}
	bindings, _ := openHostCutDrivers(t, items, []hostCutDriver{hostCutInverter})
	scrape, _ := startHostCutScrape(t, bindings)
	if body := scrape(); hostCutValue(body, hostCutInverter) == "" || hostCutValue(body, second) != "" {
		t.Fatalf("before the second publication:\n%s", body)
	}
	hostCutPublish(t, bindings, second.id)
	body := scrape()
	for _, item := range items {
		if line := hostCutValue(body, item); !strings.HasSuffix(line, "} "+item.definition.sample) {
			t.Errorf("%s value line = %q", item.id, line)
		}
	}
	if strings.Count(body, `helianthus_semantic_projection_available{domain="pv"}`) != 1 || strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
		t.Fatalf("two assets of one pack:\n%s", body)
	}
}

// A driver states more storage and charger facts than the target has a
// projection item for. Each keeps its per-fact series and counts as no omitted
// input. TestScrapeKeepsTheRecordedSeries holds the items that the target
// names.
//
// Production mutations caught: an item list for one of the two packs only (the
// other counts an omission); a fact without an item left out of the per-fact
// series.
func TestScrapeCountsNoOmissionForAFactWithoutAnItem(t *testing.T) {
	capacity := hostCutBattery
	capacity.definition.field, capacity.definition.value = "storage.energy.nominal_capacity", hostCutQuantity("36", 5, "unit.joule")
	capacity.definition.sample = "3600000"
	power := hostCutEVSE
	power.definition.field, power.definition.value = "evse.ac.total_active_power", hostCutQuantity("72", 2, "unit.watt")
	power.definition.sample = "7200"
	items := []hostCutDriver{capacity, power}
	bindings, _ := openHostCutDrivers(t, items, items)
	scrape, _ := startHostCutScrape(t, bindings)
	body := scrape()
	for _, item := range items {
		if line := hostCutValue(body, item); !strings.HasSuffix(line, "} "+item.definition.sample) {
			t.Errorf("%s value line = %q", item.id, line)
		}
		if strings.Contains(body, `item="`+string(item.definition.field)+`"`) {
			t.Errorf("%s has a projection item", item.definition.field)
		}
	}
	if strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
		t.Fatalf("a fact without an item counts as omitted:\n%s", body)
	}
}

// One asset states a fact under more keys than one disposition of a SemReg
// report may cite. Every key keeps its series and the domain stays available.
//
// Production mutations caught: a publication left out because its report is
// refused; source keys cut to the report bound (a schema item then loses the
// series of the other keys).
func TestScrapeKeepsEveryKeyOfAFactAboveTheReportBound(t *testing.T) {
	const keys = 33
	capacity := hostCutBattery
	capacity.definition.field, capacity.definition.value = "storage.energy.nominal_capacity", hostCutQuantity("36", 5, "unit.joule")
	capacity.definition.sample = "3600000"
	for _, test := range []struct {
		name string
		item hostCutDriver
	}{
		{"storage item", hostCutBattery},
		{"storage fact without an item", capacity},
		{"photovoltaic item", hostCutInverter},
	} {
		t.Run(test.name, func(t *testing.T) {
			id := test.item.id
			var items []hostCutDriver
			var batch semreg.PublicationBatch
			for index := range keys {
				item := test.item
				item.id = runtimecontrol.DriverID(fmt.Sprintf("%s.%02d", id, index))
				item.resource = semreg.ResourceID(fmt.Sprintf("%s.%02d", test.item.resource, index))
				items = append(items, item)
				one := hostCutBatch(item)
				// The keys are of one asset: one source states them all.
				if index == 0 {
					batch.SourceUpserts = one.SourceUpserts
				}
				sourceID, epoch := semreg.SourceID("source:"+string(items[0].id)), semreg.SourceEpochID("epoch:"+string(items[0].id))
				one.FactUpserts[0].SourceEpochID = &epoch
				one.FactUpserts[0].Origin.SourceID, one.FactUpserts[0].Origin.SourceEpochID = &sourceID, &epoch
				batch.BindingUpserts = append(batch.BindingUpserts, one.BindingUpserts...)
				batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, one.IdentityLinkUpserts...)
				batch.ResourceUpserts = append(batch.ResourceUpserts, one.ResourceUpserts...)
				batch.ServiceUpserts = append(batch.ServiceUpserts, one.ServiceUpserts...)
				batch.CapabilityUpserts = append(batch.CapabilityUpserts, one.CapabilityUpserts...)
				batch.FactUpserts = append(batch.FactUpserts, one.FactUpserts...)
			}
			drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{id: true}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{id: {
				"publish": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
					return []byte(`{}`), publishHostCutBatch(ctx, session, batch)
				},
			}}}
			bindings := scriptedBindings(t, drivers, id)
			hostCutPublish(t, bindings, id)
			scrape, _ := startHostCutScrape(t, bindings)
			body := scrape()
			for _, item := range items {
				if line := hostCutValue(body, item); !strings.HasSuffix(line, "} "+item.definition.sample) {
					t.Errorf("%s value line = %q", item.resource, line)
				}
			}
			domain := hostPackDomain(hostCutPacks[test.item.pack])
			if !strings.Contains(body, `helianthus_semantic_projection_available{domain="`+domain+`"} 1`+"\n") {
				t.Errorf("%s is not available", domain)
			}
			if strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
				t.Errorf("the scrape dropped input:\n%s", body)
			}
		})
	}
}

// A scrape reads the publications the drivers already made and starts no read
// of theirs.
//
// Production mutations caught: a scrape or capture that calls a driver method
// to refresh a value before it renders.
func TestScrapeStartsNoDriverRead(t *testing.T) {
	items := []hostCutDriver{hostCutInverter, hostCutBattery, hostCutEVSE}
	bindings, reads := openHostCutDrivers(t, items, items)
	scrape, _ := startHostCutScrape(t, bindings)
	before := reads.Load()
	if before != int64(len(items)) {
		t.Fatalf("publications made %d driver reads; want %d", before, len(items))
	}
	for range 3 {
		if body := scrape(); hostCutValue(body, hostCutInverter) == "" {
			t.Fatalf("scrape lost the value:\n%s", body)
		}
	}
	if after := reads.Load(); after != before {
		t.Fatalf("scrapes started %d driver reads", after-before)
	}
}

// hostCutSlots is the m38 thermal and infrastructure publications with a
// runtime that has a metric store and reads the instant of that fixture.
func hostCutSlots(t *testing.T) (*m38Fixture, *gatewaySemanticMetrics, string) {
	t.Helper()
	f := m38Setup(t)
	directory := gatewayMetricStoreDir(t)
	metrics, err := newGatewaySemanticMetrics(f.provider, gatewaySemanticMetricRegistry(directory))
	if err != nil {
		t.Fatal(err)
	}
	metrics.logf = func(string, ...any) {}
	metrics.now = func() time.Time { return f.provider.now() }
	return f, metrics, directory
}

// The capture that the scrape and the slot assignment share holds the hosted
// assets of all five packs, and both read it: the slots of thermal and
// infrastructure are assigned from it, and every pack has per-fact series.
//
// Production mutations caught: a capture narrowed to packs with a typed read
// (thermal and infrastructure missing); Reconcile reading another source than
// the scrape (no assignment from the host cut).
func TestOneHostCutServesAllFivePacksAndTheSlots(t *testing.T) {
	items := []hostCutDriver{hostCutInverter, hostCutBattery, hostCutEVSE}
	bindings, _ := openHostCutDrivers(t, items, items)
	hosted, err := captureGatewayHostCut(context.Background(), bindings.hostTree(), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if err := hosted.whole(); err != nil {
		t.Fatalf("hosted cut: %v", err)
	}
	published := map[semreg.AssetID]bool{}
	for _, publication := range hosted.published {
		published[publication.snapshot.AssetID] = true
	}
	for _, item := range items {
		if !published[managedInstanceAsset(item.id)] {
			t.Errorf("the capture lacks the asset of %s", item.id)
		}
	}

	f, metrics, _ := hostCutSlots(t)
	read := func(ctx context.Context) ([]semhub.CapturedAsset, error) {
		served, err := f.hub.CaptureServed(ctx, f.provider.now)
		if err != nil {
			return nil, err
		}
		assets := served.Assets
		for _, publication := range hosted.published {
			snapshot := publication.snapshot
			assets = append(assets, semhub.CapturedAsset{AssetID: snapshot.AssetID, Snapshot: &snapshot})
		}
		slices.SortFunc(assets, func(a, b semhub.CapturedAsset) int { return strings.Compare(string(a.AssetID), string(b.AssetID)) })
		return assets, nil
	}
	// The hosted publications were stamped by the wall clock and the synthetic
	// ones at a fixed instant; the read is at an instant after both.
	at := f.provider.now()
	if wall := time.Now().Add(time.Second); wall.After(at) {
		at = wall
	}
	metrics.tree = hostTreeOf(t, read)
	metrics.now = func() time.Time { return at }
	cut, err := captureGatewayHostCut(context.Background(), metrics.tree, metrics.clock())
	if err != nil {
		t.Fatal(err)
	}
	packs := map[string]bool{}
	for _, publication := range cut.published {
		for _, fact := range publication.snapshot.Facts {
			packs[string(fact.Key.PackID)] = true
		}
	}
	for _, pack := range hostCutPacks {
		if !packs[pack.ID] {
			t.Errorf("the capture holds no asset of %s", pack.ID)
		}
	}
	if err := reconcileHeld(t, context.Background(), metrics); err != nil {
		t.Fatal(err)
	}
	registry, assigned := metrics.configured()
	if len(registry.Bindings) != len(m38Inventory) || fmt.Sprint(assigned) != "[asset:m38-infrastructure asset:m38-thermal]" {
		t.Fatalf("%d bindings of %v", len(registry.Bindings), assigned)
	}
	body := m38Scrape(t, newGatewayMetricsHandler(newSyntheticHostStore(ebusgateway.DefaultConfig()), metrics))
	for _, pack := range hostCutPacks {
		if lineWith(body, "helianthus_semantic_fact_state{", `pack="`+pack.ID+`"`) == "" {
			t.Errorf("no per-fact series of %s", pack.ID)
		}
	}
}

// With one hosted asset of each of the five packs, one capture of the driver
// host holds all of them, the scrape serves each value and the slot assignment
// binds the thermal and the infrastructure resource from the same host.
//
// Production mutations caught: a capture that drops thermal or infrastructure
// assets of the host; Reconcile reading anything but the host cut (no binding).
func TestHostedAssetsOfAllFivePacksAreServedAndAssigned(t *testing.T) {
	zone := hostCutDriver{"thermal.primary", 0, "resource:zone.first", hostCutFact{"thermal.measurement.air_temperature", "thermal.service.zone",
		"thermal.capability.read.zone", "thermal.dimension.zone", "resource.zone", semreg.AnchorFunction, hostCutQuantity("29325", -2, "unit.kelvin"), "293.25"}}
	meter := hostCutDriver{"infrastructure.primary", 4, "resource:meter.first", hostCutFact{"infrastructure.energy.import", "infrastructure.service.meter",
		"infrastructure.capability.read.meter", "infrastructure.dimension.meter", "resource.meter", semreg.AnchorEquipment, hostCutQuantity("12345", -1, "unit.joule"), "1234.5"}}
	items := []hostCutDriver{zone, hostCutInverter, hostCutBattery, hostCutEVSE, meter}
	bindings, _ := openHostCutDrivers(t, items, items)
	scrape, _ := startHostCutScrape(t, bindings)
	body := scrape()
	for _, item := range items {
		if line := hostCutValue(body, item); !strings.HasSuffix(line, "} "+item.definition.sample) {
			t.Errorf("%s value line = %q\n%s", item.id, line, body)
		}
	}

	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry(gatewayMetricStoreDir(t)))
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree = bindings.hostTree()
	// The composed process holds its own store; release it for this one.
	closeGatewayMetricStore()
	if err := reconcileHeld(t, context.Background(), metrics); err != nil {
		t.Fatal(err)
	}
	registry, _ := metrics.configured()
	bound := map[semreg.ResourceID]semreg.AssetID{}
	for _, binding := range registry.Bindings {
		bound[binding.ResourceID] = binding.AssetID
	}
	for _, item := range []hostCutDriver{zone, meter} {
		if bound[item.resource] != managedInstanceAsset(item.id) {
			t.Errorf("no slot for the hosted %s: %+v", item.id, registry.Bindings)
		}
	}
}

// A cut that cannot be read completely changes no slot: neither the store nor
// the registry the scrape reads. Each case breaks one way of being incomplete.
//
// Production mutations caught, one per case: a capture error taken as an empty
// cut; an omitted asset dropped before the check; evidence that is not public
// assigned or retired.
func TestIncompleteHostCutChangesNoSlot(t *testing.T) {
	thermalAsset := m38Domains()[0].asset
	edit := func(assets []semhub.CapturedAsset, change func(*semhub.CapturedAsset)) []semhub.CapturedAsset {
		for i := range assets {
			if assets[i].AssetID == thermalAsset {
				change(&assets[i])
			}
		}
		return assets
	}
	for name, broken := range map[string]func(*testing.T, []semhub.CapturedAsset) ([]semhub.CapturedAsset, error){
		"capture error": func(*testing.T, []semhub.CapturedAsset) ([]semhub.CapturedAsset, error) {
			return nil, semhub.ErrCaptureUnavailable
		},
		"asset not included": func(_ *testing.T, assets []semhub.CapturedAsset) ([]semhub.CapturedAsset, error) {
			return edit(assets, func(asset *semhub.CapturedAsset) { asset.Snapshot, asset.Evaluation = nil, nil }), nil
		},
		"private evidence": func(t *testing.T, assets []semhub.CapturedAsset) ([]semhub.CapturedAsset, error) {
			return edit(assets, func(asset *semhub.CapturedAsset) {
				asset.Snapshot = resealed(t, *asset.Snapshot, func(snapshot *semreg.Snapshot) {
					snapshot.Sources[0].RegistryEvidence.Redaction = semreg.RedactionRedacted
				})
			}), nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			f, metrics, directory := hostCutSlots(t)
			fail := false
			metrics.tree = hostTreeOf(t, func(ctx context.Context) ([]semhub.CapturedAsset, error) {
				capture, err := f.hub.CaptureServed(ctx, f.provider.now)
				if err != nil || !fail {
					return capture.Assets, err
				}
				return broken(t, capture.Assets)
			})
			if err := reconcileHeld(t, context.Background(), metrics); err != nil {
				t.Fatal(err)
			}
			stored := gatewayMetricStoreBytes(t, directory)
			held, _ := metrics.configured()
			fail = true
			if err := reconcileHeld(t, context.Background(), metrics); err == nil {
				t.Fatal("an incomplete cut was reconciled")
			}
			after, _ := metrics.configured()
			if gatewayMetricStoreBytes(t, directory) != stored || !reflect.DeepEqual(after.Bindings, held.Bindings) || !after.Validated {
				t.Fatalf("the incomplete cut changed slots: %+v", after)
			}
		})
	}
}

// A stopped instance of the driver host leaves its asset unavailable. The
// slots held before are not retired by the cut that no longer carries their
// resources.
//
// Production mutation caught: an asset whose source is not current dropped from
// the cut, or read as complete, which retires every slot.
func TestStoppedHostInstanceChangesNoSlot(t *testing.T) {
	bindings, _ := openHostCutDrivers(t, []hostCutDriver{hostCutInverter}, []hostCutDriver{hostCutInverter})
	f, metrics, directory := hostCutSlots(t)
	metrics.tree = servedHostTree(t, f.hub, f.provider.now)
	if err := reconcileHeld(t, context.Background(), metrics); err != nil {
		t.Fatal(err)
	}
	stored := gatewayMetricStoreBytes(t, directory)

	ref := bindings.declarations().refs[hostCutInverter.id]
	status := bindings.declarations().status(hostCutInverter.id, ref, 0)
	if _, err := bindings.declarations().setDesired(context.Background(), ref, life.MethodStop, life.DesiredRevision(status.DesiredRevision)); err != nil {
		t.Fatal(err)
	}
	m06Wait(t, func() bool {
		return bindings.declarations().status(hostCutInverter.id, ref, 0).ObservedState == drivermanager.ObservedStopped
	})
	metrics.tree, metrics.now = bindings.hostTree(), time.Now
	if err := reconcileHeld(t, context.Background(), metrics); err == nil || !strings.Contains(err.Error(), "cut is not whole") {
		t.Fatalf("reconcile over a stopped instance = %v", err)
	}
	if registry, ids := metrics.configured(); len(ids) != 2 || len(registry.Bindings) != len(m38Inventory) || gatewayMetricStoreBytes(t, directory) != stored {
		t.Fatalf("slots changed: %v", ids)
	}
}

// resealed returns the snapshot after change, with the identifier of its new
// content.
func resealed(t *testing.T, snapshot semreg.Snapshot, change func(*semreg.Snapshot)) *semreg.Snapshot {
	t.Helper()
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	var copied semreg.Snapshot
	if err = json.Unmarshal(raw, &copied); err != nil {
		t.Fatal(err)
	}
	change(&copied)
	raw, err = json.Marshal(copied)
	if err != nil {
		t.Fatal(err)
	}
	var body reconcileSnapshotBody
	if err = json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	delete(body, "snapshot_id")
	digest, err := semreg.DigestRecord(body)
	if err != nil {
		t.Fatal(err)
	}
	copied.SnapshotID = semreg.SnapshotID(digest)
	if err = copied.Validate(); err != nil {
		t.Fatalf("synthetic snapshot: %v", err)
	}
	return &copied
}

// A partial cut with no omitted asset still changes no slot.
func TestPartialHostCutIsNotWhole(t *testing.T) {
	if err := (gatewayHostCut{partial: true}).whole(); err == nil {
		t.Fatal("a partial cut is whole")
	}
	if err := (gatewayHostCut{}).whole(); err != nil {
		t.Fatalf("an empty complete cut is not whole: %v", err)
	}
}

// The running assignment, which keeps a record of what it has read, passes over
// an omitted asset only when it has never read it and it holds no slot.
//
// Production mutations caught: the holder matched without the asset (another
// asset's slot blocks or frees it); a retired binding counted as held; a read
// asset not recorded; a partial cut with no omitted asset accepted.
func TestRunningAssignmentPassesOverOnlyAnUnreadSlotlessAsset(t *testing.T) {
	const omitted, other = semreg.AssetID("asset:omitted"), semreg.AssetID("asset:other")
	cut := gatewayHostCut{partial: true, assets: []semhub.CapturedAsset{{AssetID: omitted}}}
	for name, tc := range map[string]struct {
		stored []semanticmetrics.Binding
		blocks bool
	}{
		"no slot":              {nil, false},
		"another asset's slot": {[]semanticmetrics.Binding{{AssetID: other}}, false},
		"retired slot":         {[]semanticmetrics.Binding{{AssetID: omitted, Retired: true}}, false},
		"held slot":            {[]semanticmetrics.Binding{{AssetID: omitted}}, true},
	} {
		if err := cut.unreadable(map[string]bool{}, tc.stored); (err != nil) != tc.blocks {
			t.Errorf("%s: %v", name, err)
		}
	}
	seen := map[string]bool{}
	read := gatewayHostCut{assets: []semhub.CapturedAsset{{AssetID: omitted, Snapshot: &semreg.Snapshot{}}}}
	if err := read.unreadable(seen, nil); err != nil {
		t.Fatalf("a whole cut: %v", err)
	}
	if err := cut.unreadable(seen, nil); err == nil {
		t.Error("an asset that was read and is now omitted was passed over")
	}
	if err := (gatewayHostCut{partial: true}).unreadable(map[string]bool{}, nil); err == nil {
		t.Error("a partial cut with no omitted asset was passed over")
	}
}

// A clock step withholds only the host publication dated after the scrape.
func TestCaptureWithholdsOnlyTheHostAssetLaterThanTheInstant(t *testing.T) {
	hub := newTestSemanticHub(t)
	publish := func(a *slotStartAsset) {
		handle, err := hub.AdmitSource(semhub.Admission{Source: semreg.SourceID("source:" + a.name), Driver: a.driver})
		if err != nil {
			t.Fatal(err)
		}
		a.declare(t, hub, handle)
		a.publish(t, hub, []string{"a"}, nil)
	}
	earlier, later := slotStartHeating(), slotStartInfrastructure()
	publish(earlier)
	instant := time.Now()
	time.Sleep(time.Millisecond)
	publish(later)
	metrics, err := newGatewaySemanticMetrics(nil, semanticmetrics.Registry{})
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree = servedHostTree(t, hub, time.Now)
	metrics.now = func() time.Time { return instant }
	cut, err := metrics.capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	served := map[semreg.AssetID]bool{}
	for _, asset := range cut.assets {
		served[asset.AssetID] = asset.Snapshot != nil
	}
	if !reflect.DeepEqual(served, map[semreg.AssetID]bool{earlier.asset(): true, later.asset(): false}) {
		t.Fatalf("assets of the capture = %v", served)
	}
	body := metrics.text(context.Background())
	if !strings.HasSuffix(lineWith(body, "helianthus_semantic_fact_value{", string(earlier.field)), "} 294.15") ||
		lineWith(body, "helianthus_semantic_fact_value{", string(later.field)) != "" {
		t.Fatalf("clock step changed the wrong samples:\n%s", body)
	}
}

// Without a host there is no cut: a reconcile retires nothing.
func TestReconcileWithoutAHostKeepsTheSlots(t *testing.T) {
	f, metrics, directory := hostCutSlots(t)
	metrics.tree = servedHostTree(t, f.hub, f.provider.now)
	if err := reconcileHeld(t, context.Background(), metrics); err != nil {
		t.Fatal(err)
	}
	stored := gatewayMetricStoreBytes(t, directory)
	metrics.tree = nil
	if err := reconcileHeld(t, context.Background(), metrics); err != nil {
		t.Fatal(err)
	}
	if registry, ids := metrics.configured(); len(ids) != 2 || len(registry.Bindings) != len(m38Inventory) || gatewayMetricStoreBytes(t, directory) != stored {
		t.Fatalf("slots changed without a host: %v", ids)
	}
}

// The slot view has no limit on the number of bound assets: a capture larger
// than one shared view still exports every slot.
//
// Production mutation caught: one shared view over every bound asset, which
// refuses more than 32 and withholds all values.
func TestScrapeExportsSlotsOfMoreAssetsThanOneView(t *testing.T) {
	provider, bindings, _ := servedZones(t)
	metrics, err := newGatewaySemanticMetrics(provider, semanticmetrics.Registry{Validated: true, Bindings: bindings})
	if err != nil {
		t.Fatal(err)
	}
	metrics.now = provider.now
	metrics.tree = servedHostTree(t, provider.hub.(*semhub.Hub), provider.now)
	body := metrics.text(context.Background())
	if got := strings.Count(body, "\nhelianthus_thermal_air_temperature{"); got != len(bindings) || got <= 32 {
		t.Fatalf("%d slot values of %d bound assets", got, len(bindings))
	}
}

// Two hosted assets that claim one resource identity are both published and
// readable: the capture holds both, and the resources that only one of them
// states keep their series.
//
// Production mutations caught: a capture that takes the whole cut alone, which
// leaves both assets out; a recovered cut that stays partial.
func TestAssetsSharingAResourceIdentityKeepTheirSeries(t *testing.T) {
	for name, twin := range map[string]driver.InstanceKey{"hosted asset": feederTwin, "managed instance": feederManagedTwin} {
		t.Run(name, func(t *testing.T) {
			_, stations, _ := openFeederHost(t, feederStations, feederSupply, twin)
			first := leftOutOfWholeCut(t, gatewayComposedTree())
			if !slices.Contains(first, stations) {
				t.Fatalf("the whole host cut keeps %s: %v", stations, first)
			}
			cut, err := captureGatewayHostCut(t.Context(), gatewayComposedTree(), time.Now)
			if err != nil {
				t.Fatal(err)
			}
			if err := cut.whole(); err != nil {
				t.Fatalf("the cut with a shared identity: %v", err)
			}
			for _, asset := range first {
				if !slices.ContainsFunc(cut.published, func(publication metricPublication) bool { return publication.snapshot.AssetID == asset }) {
					t.Errorf("the capture lacks %s", asset)
				}
			}
			metrics, err := newGatewaySemanticMetrics(nil, semanticmetrics.Registry{})
			if err != nil {
				t.Fatal(err)
			}
			metrics.tree = gatewayComposedTree()
			body := metrics.text(t.Context())
			for _, resource := range []semreg.ResourceID{feederStationOne, feederStationTwo} {
				if lineWith(body, "helianthus_semantic_fact_state{", `resource="`+string(resource)+`"`) == "" {
					t.Errorf("no series of %s:\n%s", resource, body)
				}
			}
		})
	}
}

// A shared resource identity does not stop the slot assignment: the cut that
// holds every asset is complete.
//
// Production mutation caught: assets left out over a shared identity, which
// makes every reconcile refuse the cut.
func TestSharedResourceIdentityDoesNotStopSlotAssignment(t *testing.T) {
	zone := hostCutFact{"thermal.measurement.air_temperature", "thermal.service.zone", "thermal.capability.read.zone",
		"thermal.dimension.zone", "resource.zone", semreg.AnchorFunction, hostCutQuantity("29325", -2, "unit.kelvin"), "293.25"}
	meter := hostCutDriver{"infrastructure.primary", 4, "resource:meter.first", hostCutFact{"infrastructure.energy.import", "infrastructure.service.meter",
		"infrastructure.capability.read.meter", "infrastructure.dimension.meter", "resource.meter", semreg.AnchorEquipment, hostCutQuantity("12345", -1, "unit.joule"), "1234.5"}}
	items := []hostCutDriver{{"thermal.primary", 0, "resource:zone.first", zone}, {"thermal.twin", 0, "resource:zone.first", zone}, meter}
	bindings, _ := openHostCutDrivers(t, items, items)
	if omitted := leftOutOfWholeCut(t, bindings.hostTree()); len(omitted) != 2 {
		t.Fatalf("the whole host cut leaves out %v, want both zones", omitted)
	}
	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry(gatewayMetricStoreDir(t)))
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree = bindings.hostTree()
	if err := reconcileHeld(t, context.Background(), metrics); err != nil {
		t.Fatal(err)
	}
	registry, _ := metrics.configured()
	if !slices.ContainsFunc(registry.Bindings, func(binding semanticmetrics.Binding) bool { return binding.ResourceID == meter.resource }) {
		t.Fatalf("no slot for the meter: %+v", registry.Bindings)
	}
}

// leftOutOfWholeCut is the assets that the cut of the whole host does not hold.
func leftOutOfWholeCut(t *testing.T, graphTree *tree.Tree) []semreg.AssetID {
	t.Helper()
	cut, err := graphTree.SemanticInput(driver.Filter{}).Capture(t.Context(), driver.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	var omitted []semreg.AssetID
	for _, row := range cut.Ref.NotIncluded {
		omitted = append(omitted, row.AssetID)
	}
	return omitted
}
