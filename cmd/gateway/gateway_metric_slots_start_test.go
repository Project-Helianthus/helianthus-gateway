package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticmetrics"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// slotStartAsset is one synthetic hosted asset on the process hub. Every
// resource of it carries one value of one field.
type slotStartAsset struct {
	name   string
	domain m38Domain
	field  semreg.DefinitionID
	value  semreg.Value
	driver string
	class  semreg.AnchorClass // anchor class of the domain's resource kind
	handle *semhub.Handle
	start  time.Time
	// commit replaces the plain hub commit of a staged publication.
	commit      func(*semhub.Tx) error
	withdraw    func() error
	incarnation string
}

func slotStartHeating() *slotStartAsset {
	return &slotStartAsset{name: "slots-heating", domain: m38Domains()[0], field: "thermal.measurement.air_temperature",
		value: m38Quantity("29415", -2, "unit.kelvin"), driver: "slots.heating", class: semreg.AnchorFunction, start: time.Now()}
}

func slotStartInfrastructure() *slotStartAsset {
	return &slotStartAsset{name: "slots-infrastructure", domain: m38Domains()[1], field: "infrastructure.status.connection",
		value: m38Symbol("infrastructure.status.connection", "connected"), driver: "slots.infrastructure", class: semreg.AnchorFunction, start: time.Now()}
}

func (a *slotStartAsset) asset() semreg.AssetID { return semreg.AssetID("asset:" + a.name) }

func (a *slotStartAsset) resource(name string) semreg.ResourceID {
	return semreg.ResourceID("resource:" + a.name + "-" + name)
}

func (a *slotStartAsset) declare(t *testing.T, hub *semhub.Hub, handle *semhub.Handle) {
	t.Helper()
	a.handle = handle
	if _, err := hub.Declare(semhub.AssetSpec{AssetID: a.asset(), SourceID: handle.Source(), Driver: a.driver, Validators: []semreg.PackValidator{a.domain.validator}, Graph: true}); err != nil {
		t.Fatal(err)
	}
}

// publish commits one accepted publication that adds the named resources and
// withdraws the other named ones.
func (a *slotStartAsset) publish(t *testing.T, hub *semhub.Hub, add, withdraw []string) {
	t.Helper()
	tx, err := hub.Begin(a.handle, a.asset())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Abort()
	current, exists := tx.Current()
	now := time.Now()
	wall := hostWallPoint(now)
	mono := semreg.MonotonicPoint{ClockEpochID: semreg.ClockEpochID("clock:" + a.name), Nanoseconds: semreg.Uint64(strconv.FormatInt(now.Sub(a.start).Nanoseconds()+1, 10))}
	source, epoch, generation := a.handle.Source(), a.handle.Epoch(), a.handle.GenerationID()
	evidence := m38Evidence()
	expected := semreg.Uint64("0")
	if exists {
		expected = current.Revisions.Semantic
	}
	sequence := tx.NextSequence()
	batch := semreg.PublicationBatch{Contract: semreg.ContractKernelV1, BatchID: semreg.BatchID("batch:" + a.name + "-" + string(sequence)), AssetID: a.asset(),
		SourceID: source, SourceEpochID: epoch, DriverGeneration: generation, Sequence: sequence, ExpectedSemanticRevision: expected, ObservedAt: wall,
		SourceUpserts: []semreg.SourceDescriptor{}, SourceRetirements: tx.SourceRetirements(), BindingUpserts: []semreg.NativeBinding{}, IdentityLinkUpserts: []semreg.IdentityLink{},
		FactUpserts: []semreg.FactCandidate{}, FactWithdrawals: []semreg.CandidateID{}, ServiceUpserts: []semreg.ServiceInstance{}, ServiceWithdrawals: []semreg.ServiceInstanceID{},
		CapabilityUpserts: []semreg.CapabilityInstance{}, CapabilityWithdrawals: []semreg.CapabilityInstanceID{}, GenerationFences: []semreg.GenerationFence{}}
	if !exists {
		batch.SourceUpserts = []semreg.SourceDescriptor{{SourceID: source, SourceEpochID: epoch, ProtocolID: "slots.synthetic", ProfileID: "slots.profile", ProfileVersion: "1", RegistryEvidence: evidence, StartedAt: wall, State: semreg.SourceCurrent, Revision: "1"}}
	}
	dimension := a.domain.dimension(t, a.field)
	kind := a.domain.serviceKind(dimension)
	for _, name := range add {
		id := a.name + "-" + name + a.incarnation
		resource := a.resource(name)
		binding := semreg.NativeBindingID("binding:" + id)
		service := semreg.ServiceInstanceID("service:" + id)
		slot, text := a.name+"-"+name, string(resource)
		key := semreg.FactKey{PackID: a.domain.metadata.Pack.ID, PackVersion: a.domain.metadata.Pack.Version, FactID: a.field,
			Dimensions: []semreg.Dimension{{ID: dimension, Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}}}
		value := a.value
		batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{BindingID: binding, AssetID: a.asset(), SourceID: source, SourceEpochID: epoch, DriverGeneration: generation, NativeResource: evidence, State: semreg.BindingCurrent, Revision: "1"})
		batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{AssetID: a.asset(), BindingID: binding, State: semreg.LinkQualified, Basis: []semreg.EvidenceRef{evidence}, Resource: &resource, Revision: "1"})
		batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{ResourceID: resource, Kind: semreg.DefinitionID("resource." + kind), State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: a.class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: []semreg.EvidenceRef{evidence}},
			Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:resource-" + slot), Kind: semreg.OriginOperator, Evidence: []semreg.EvidenceRef{evidence}}})
		batch.ServiceUpserts = append(batch.ServiceUpserts, semreg.ServiceInstance{InstanceID: service, AssetID: a.asset(), Definition: a.domain.ref(a.domain.name + ".service." + kind), BindingID: binding, SourceEpochID: epoch, DriverGeneration: generation, Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Resource: &resource, Revision: "1"})
		batch.CapabilityUpserts = append(batch.CapabilityUpserts, semreg.CapabilityInstance{InstanceID: semreg.CapabilityInstanceID("capability:" + id), AssetID: a.asset(), ServiceInstance: service, Definition: a.domain.ref(a.domain.name + ".capability.read." + kind), BindingID: binding, SourceEpochID: epoch, DriverGeneration: generation, Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Constraints: []semreg.TypedField{}, ActivationEvidence: []semreg.EvidenceRef{evidence}, Revision: "1"})
		batch.FactUpserts = append(batch.FactUpserts, semreg.FactCandidate{CandidateID: semreg.CandidateID("candidate:" + id), Key: key, Value: &value,
			Quality:         semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted, Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
			Times:           semreg.Times{ReceivedAt: wall, ReceiptMonotonic: mono, EvaluatedAt: wall, EvaluateMonotonic: mono},
			FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy:slots-synthetic", Version: "1.0.0", FreshForNS: semreg.Uint64(strconv.FormatInt(int64(time.Hour), 10)), RetainForNS: semreg.Uint64(strconv.FormatInt(int64(2*time.Hour), 10)), MaxWallUncertaintyNS: "0"},
			BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
			Origin:   semreg.OriginRef{OriginID: semreg.OriginID("origin:observation-" + id), Kind: semreg.OriginNativeObservation, SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: []semreg.EvidenceRef{evidence}},
			Evidence: []semreg.EvidenceRef{evidence}, Revision: "1"})
	}
	for _, name := range withdraw {
		id := a.name + "-" + name + a.incarnation
		for _, resource := range current.Resources {
			if resource.ResourceID != a.resource(name) {
				continue
			}
			revision, err := strconv.ParseUint(string(resource.Revision), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			resource.State, resource.Revision = semreg.ResourceWithdrawn, semreg.Uint64(strconv.FormatUint(revision+1, 10))
			batch.ResourceUpserts = append(batch.ResourceUpserts, resource)
		}
		batch.FactWithdrawals = append(batch.FactWithdrawals, semreg.CandidateID("candidate:"+id))
		batch.CapabilityWithdrawals = append(batch.CapabilityWithdrawals, semreg.CapabilityInstanceID("capability:"+id))
		batch.ServiceWithdrawals = append(batch.ServiceWithdrawals, semreg.ServiceInstanceID("service:"+id))
	}
	sort.Slice(batch.ResourceUpserts, func(i, j int) bool { return batch.ResourceUpserts[i].ResourceID < batch.ResourceUpserts[j].ResourceID })
	if batch.BatchDigest, err = batch.ComputedDigest(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Apply(batch, mono); err != nil {
		t.Fatalf("apply %s: %v", a.name, err)
	}
	if a.commit != nil {
		if err := a.commit(tx); err != nil {
			t.Fatalf("commit %s: %v", a.name, err)
		}
		return
	}
	if outcome, err := tx.Commit(nil); err != nil || outcome != semhub.Accepted {
		t.Fatalf("commit %s: %v/%v", a.name, outcome, err)
	}
}

// slotStartStore reads the one stored slot document of a state directory.
func slotStartStore(t *testing.T, directory string) (string, map[semreg.ResourceID]semanticmetrics.Binding) {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(directory, "slot-*"))
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, name := range names {
		if !strings.HasSuffix(name, ".lock") {
			found = append(found, name)
		}
	}
	if len(found) != 1 {
		t.Fatalf("slot documents: %v", found)
	}
	raw, err := os.ReadFile(found[0])
	if err != nil {
		t.Fatal(err)
	}
	var document struct{ Bindings []semanticmetrics.Binding }
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	bindings := map[semreg.ResourceID]semanticmetrics.Binding{}
	for _, binding := range document.Bindings {
		if _, again := bindings[binding.ResourceID]; again {
			t.Fatalf("resource %s holds two slots:\n%s", binding.ResourceID, raw)
		}
		bindings[binding.ResourceID] = binding
	}
	return string(raw), bindings
}

// slotStartScrape scrapes /metrics until every wanted line is there.
func slotStartScrape(t *testing.T, scrape func() string, wanted ...string) string {
	t.Helper()
	deadline := time.Now().Add(rctlBound)
	for {
		body := scrape()
		missing := ""
		for _, line := range wanted {
			if !strings.Contains(body, "\n"+line+"\n") {
				missing = line
				break
			}
		}
		if missing == "" {
			return body
		}
		if time.Now().After(deadline) {
			t.Fatalf("/metrics has no sample %s:\n%s", missing, body)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// startSlotHost starts the host and the ordinary HTTP providers with a held
// metric store. Its two fixtures use the host's granted publication path.
func startSlotHost(t *testing.T, statePath string, assets ...*slotStartAsset) (func() string, *semhub.Hub, func()) {
	t.Helper()
	ctx := context.Background()
	hub := newTestSemanticHub(t)
	grants := make([]host.HostPublicationGrant, 0, len(assets))
	for _, asset := range assets {
		grants = append(grants, host.HostPublicationGrant{Source: semreg.SourceID("source:" + asset.name), Assets: []semreg.AssetID{asset.asset()}})
	}
	opened, err := openGatewayHostWithRestore(ctx, statePath, nil, grants, nil)
	if err != nil {
		t.Fatal(err)
	}
	stop := sync.OnceFunc(func() {
		closeGatewayMetricStore()
		if err := opened.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for i, asset := range assets {
		source := grants[i].Source
		handle, err := hub.AdmitSource(semhub.Admission{Source: source, Driver: asset.driver})
		if err != nil {
			t.Fatal(err)
		}
		asset.declare(t, hub, handle)
		publication := &hostPublication{site: opened.site, hub: hub, source: source, homes: grants[i].Assets, declarer: m38Evidence().Owner}
		owned, err := publication.renew()
		if err != nil {
			t.Fatal(err)
		}
		asset.commit = func(tx *semhub.Tx) error { return publication.commit(owned, tx) }
		asset.withdraw = func() error { return owned.Withdraw(ctx) }
	}
	scrape, _ := startHostedMetrics(t, opened, hub)
	return scrape, hub, stop
}

func slotStartValue(family string, slot int, labels, value string) string {
	return family + `{slot="` + strconv.Itoa(slot) + `"` + labels + `} ` + value
}

func slotStartAvailable(domain string, field semreg.DefinitionID, slot int, value string) string {
	return `helianthus_semantic_field_available{domain="` + domain + `",field="` + string(field) + `",slot="` + strconv.Itoa(slot) + `"} ` + value
}

func TestGatewayMetricSlotsAreAssignedByTheRunningProcessAndKeptOnRestart(t *testing.T) {
	const air, link = "thermal.measurement.air_temperature", "infrastructure.status.connection"
	const airFamily, linkFamily = "helianthus_thermal_air_temperature", "helianthus_infrastructure_connection_connected"
	const kelvin = `,unit="kelvin"`

	directory := t.TempDir()
	statePath := filepath.Join(directory, "runtime_state.json")
	heating, infrastructure := slotStartHeating(), slotStartInfrastructure()
	first, hub, stopFirst := startSlotHost(t, statePath, heating, infrastructure)
	heating.publish(t, hub, []string{"a"}, nil)
	slotStartScrape(t, first, slotStartValue(airFamily, 0, kelvin, "294.15"))
	infrastructure.publish(t, hub, []string{"a"}, nil)
	zone, grid := heating.resource("a"), infrastructure.resource("a")
	slotStartScrape(t, first,
		slotStartValue(airFamily, 0, kelvin, "294.15"), slotStartAvailable("thermal", air, 0, "1"),
		slotStartValue(linkFamily, 0, "", "1"), slotStartAvailable("infrastructure", link, 0, "1"))
	stored, before := slotStartStore(t, directory)
	if len(before) != 2 || before[zone].Retired || before[grid].Retired {
		t.Fatalf("stored assignments:\n%s", stored)
	}
	slotStartScrape(t, first)
	slotStartScrape(t, first)
	if after, _ := slotStartStore(t, directory); after != stored {
		t.Fatalf("a scrape wrote the store:\n%s", after)
	}
	stopFirst()

	// The recovered infrastructure owner is unavailable until it publishes.
	// Keep the previous assignments while that owner's cut is incomplete.
	heating, infrastructure = slotStartHeating(), slotStartInfrastructure()
	heating.incarnation, infrastructure.incarnation = "-successor", "-successor"
	second, hub, stopSecond := startSlotHost(t, statePath, heating, infrastructure)
	heating.publish(t, hub, []string{"a", "b"}, nil)
	slotStartScrape(t, second, slotStartAvailable("infrastructure", link, 0, "0"))
	if holding, _ := slotStartStore(t, directory); holding != stored {
		t.Fatalf("the incomplete cut changed assignments:\n%s", holding)
	}

	infrastructure.publish(t, hub, []string{"a", "b"}, nil)
	slotStartScrape(t, second,
		slotStartValue(airFamily, 0, kelvin, "294.15"), slotStartValue(airFamily, 1, kelvin, "294.15"),
		slotStartValue(linkFamily, 0, "", "1"), slotStartValue(linkFamily, 1, "", "1"))
	stored, held := slotStartStore(t, directory)
	if held[zone].Slot != before[zone].Slot || held[zone].Retired || held[grid].Slot != before[grid].Slot || held[grid].Retired {
		t.Fatalf("restart moved or retired a slot:\n%s", stored)
	}

	// A withdrawn resource retires its slot and the next one does not take it.
	// The shared view withholds the values of a field for the whole asset that
	// carries a withdrawn one, so the new slot shows by its availability series.
	infrastructure.publish(t, hub, nil, []string{"a"})
	slotStartScrape(t, second, slotStartAvailable("infrastructure", link, 0, "0"))
	infrastructure.publish(t, hub, []string{"c"}, nil)
	body := slotStartScrape(t, second, slotStartAvailable("infrastructure", link, 2, "0"),
		slotStartValue(airFamily, 0, kelvin, "294.15"), slotStartValue(airFamily, 1, kelvin, "294.15"))
	if strings.Contains(body, "\n"+linkFamily+`{slot="0"`) {
		t.Fatalf("a retired slot exported a value:\n%s", body)
	}
	stored, withdrawn := slotStartStore(t, directory)
	if !withdrawn[grid].Retired || withdrawn[grid].Slot != 0 || withdrawn[infrastructure.resource("b")].Slot != 1 || withdrawn[infrastructure.resource("c")].Slot != 2 {
		t.Fatalf("withdrawal:\n%s", stored)
	}

	// An asset that is only unavailable keeps its slots.
	if err := heating.withdraw(); err != nil {
		t.Fatal(err)
	}
	slotStartScrape(t, second, slotStartAvailable("thermal", air, 0, "0"), slotStartAvailable("thermal", air, 1, "0"))
	stopSecond()
	after, unavailable := slotStartStore(t, directory)
	if after != stored || unavailable[heating.resource("a")].Retired || unavailable[heating.resource("b")].Retired {
		t.Fatalf("an unavailable asset changed the store:\n%s", after)
	}
}
