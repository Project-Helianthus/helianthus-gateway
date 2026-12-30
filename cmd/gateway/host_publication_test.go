package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	hostTestInfrastructureSource semreg.SourceID   = "source:synthetic-infrastructure"
	hostTestLaterSource          semreg.SourceID   = "source:synthetic-later-owner"
	hostTestOperatorHome         semreg.AssetID    = "asset:synthetic-operator"
	hostTestOperatorMeter        semreg.ResourceID = "resource:synthetic-operator-meter"
)

// hostHomeSnapshot reads one home from the host cut alone.
func hostHomeSnapshot(t *testing.T, ctx context.Context, site *host.Site, home semreg.AssetID) semreg.Snapshot {
	t.Helper()
	filter := driver.Filter{}
	cut, err := site.Tree().SemanticInput(filter).Capture(ctx, filter)
	if err != nil {
		t.Fatal(err)
	}
	var found []semreg.Snapshot
	for _, snapshot := range cut.Snapshots {
		if snapshot.AssetID == home {
			found = append(found, snapshot)
		}
	}
	if len(found) > 1 {
		t.Fatalf("home %s has %d snapshots in one cut", home, len(found))
	}
	if len(found) == 0 {
		return semreg.Snapshot{}
	}
	return found[0]
}

func hostFactCandidates(snapshot semreg.Snapshot, field semreg.DefinitionID) []semreg.FactCandidate {
	var out []semreg.FactCandidate
	for _, envelope := range snapshot.Facts {
		if envelope.Key.FactID == field {
			out = append(out, envelope.Candidates...)
		}
	}
	return out
}

func hostResourceState(snapshot semreg.Snapshot, id semreg.ResourceID) semreg.ResourceState {
	resource, _ := oprResourceIn(snapshot, id)
	return resource.State
}

func hostSourceIsCurrent(snapshot semreg.Snapshot, source semreg.SourceID) bool {
	for _, held := range snapshot.Sources {
		if held.SourceID == source && held.State == semreg.SourceCurrent {
			return true
		}
	}
	return false
}

// hostPublicationFixture is a host with one simulated heating instance and
// the three publishers, each with its own source and home.
type hostPublicationFixture struct {
	ctx            context.Context
	site           *host.Site
	owner          *ownedHeatingPublication
	handle         *semhub.Handle
	heating        *m57Publication
	infrastructure *slotStartAsset
	operators      *operatorRecordPublisher
	source         semreg.SourceID
}

func (f *hostPublicationFixture) admit(t *testing.T, instance *ownedHeatingTestInstance) {
	t.Helper()
	start := receiveOwnedHeatingStart(t, f.ctx, instance)
	waitRecoveryFixtureState(t, f.ctx, f.site, heatingRef, life.ObservedRunning)
	f.owner.admit(start)
	f.useAuthority(t, start)
}

// useAuthority takes the handle and the host authority that the start has now.
func (f *hostPublicationFixture) useAuthority(t *testing.T, start life.NativeStart) {
	t.Helper()
	f.handle = ownedHeatingHandle(t, f.owner, start)
	if f.handle == nil {
		t.Fatal("the running start has no publication authority")
	}
	f.owner.mu.Lock()
	publication, owned := f.owner.host, f.owner.owned
	f.owner.mu.Unlock()
	f.heating.commit = func(tx *semhub.Tx) error {
		return heatingTransaction{Tx: tx, host: publication, owned: owned}.Commit()
	}
	if err := f.owner.declarer(f.handle)(f.heating.asset, f.handle.Source(), []semreg.PackValidator{f.heating.validator}, func(semreg.Snapshot) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func (f *hostPublicationFixture) publishHeating(token string) error {
	return f.heating.publish(f.owner.hub, f.handle, m57Mode(token))
}

func newHostPublicationFixture(t *testing.T, instances ...*ownedHeatingTestInstance) *hostPublicationFixture {
	t.Helper()
	return newHostPublicationFixtureOnHub(t, semhub.Options{}, instances...)
}

func newHostPublicationFixtureOnHub(t *testing.T, options semhub.Options, instances ...*ownedHeatingTestInstance) *hostPublicationFixture {
	t.Helper()
	source, err := primaryHeatingSourceID(rctlGUID)
	if err != nil {
		t.Fatal(err)
	}
	f := &hostPublicationFixture{source: semreg.SourceID(source), heating: m57ThermalPublication(), infrastructure: slotStartInfrastructure()}
	homes := map[semreg.SourceID]semreg.AssetID{f.source: f.heating.asset, heatingSubjectSource: f.heating.asset, hostTestInfrastructureSource: f.infrastructure.asset(), operatorRecordSource: hostTestOperatorHome, hostTestLaterSource: f.heating.asset}
	var grants []host.HostPublicationGrant
	for source, home := range homes {
		grants = append(grants, host.HostPublicationGrant{Source: source, Assets: []semreg.AssetID{home}})
	}
	f.ctx, f.site, f.owner = startOwnedHeatingTestOnHub(t, options, grants, instances...)
	f.admit(t, instances[0])

	handle, err := f.owner.hub.AdmitSource(semhub.Admission{Source: hostTestInfrastructureSource, Driver: f.infrastructure.driver})
	if err != nil {
		t.Fatal(err)
	}
	f.infrastructure.declare(t, f.owner.hub, handle)
	infrastructure := &hostPublication{site: f.site, hub: f.owner.hub, source: hostTestInfrastructureSource, homes: []semreg.AssetID{f.infrastructure.asset()}, declarer: m38Evidence().Owner}
	owned, err := infrastructure.renew()
	if err != nil {
		t.Fatal(err)
	}
	f.infrastructure.commit = func(tx *semhub.Tx) error { return infrastructure.commit(owned, tx) }

	if f.operators, err = operatorPublisherFor(f.owner.hub); err != nil {
		t.Fatal(err)
	}
	if err := f.operators.DeclareHome(hostTestOperatorHome, f.infrastructure.domain.validator); err != nil {
		t.Fatal(err)
	}
	if err := f.operators.bindHost(&hostPublication{site: f.site, hub: f.owner.hub, source: operatorRecordSource, homes: f.operators.hostHomes(), declarer: operatorRecordOwner}); err != nil {
		t.Fatal(err)
	}
	return f
}

func hostTestMeters(names ...semreg.ResourceID) operatorRecords {
	records := operatorRecords{}
	for _, name := range names {
		records.Resources = append(records.Resources, operatorResource{ID: name, Kind: "resource.meter", Class: semreg.AnchorEquipment, Slot: strings.TrimPrefix(string(name), "resource:")})
	}
	return records
}

func (f *hostPublicationFixture) setOperators(names ...semreg.ResourceID) error {
	return f.operators.Set(hostTestOperatorHome, hostTestMeters(names...), operatorAudit{Declaration: m38Evidence().Digest})
}

func (f *hostPublicationFixture) publishAll(t *testing.T) {
	t.Helper()
	if err := f.publishHeating("heat"); err != nil {
		t.Fatal(err)
	}
	f.infrastructure.publish(t, f.owner.hub, []string{"connection"}, nil)
	if err := f.setOperators(hostTestOperatorMeter); err != nil {
		t.Fatal(err)
	}
}

// The host cut alone holds the heating, infrastructure and operator records,
// each once and each under its own source and home.
func TestHostPublicationIncludesHeatingInfrastructureAndOperatorRecords(t *testing.T) {
	f := newHostPublicationFixture(t, &ownedHeatingTestInstance{})
	f.publishAll(t)
	filter := driver.Filter{}
	cut, err := f.site.Tree().SemanticInput(filter).Capture(f.ctx, filter)
	if err != nil {
		t.Fatal(err)
	}
	var heating, infrastructure, operators int
	for _, snapshot := range cut.Snapshots {
		heatingHere := len(hostFactCandidates(snapshot, m57ModeField))
		infrastructureHere := len(hostFactCandidates(snapshot, f.infrastructure.field))
		operatorsHere := 0
		if hostResourceState(snapshot, hostTestOperatorMeter) == semreg.ResourceCurrent {
			operatorsHere = 1
		}
		for _, record := range []struct {
			count  int
			home   semreg.AssetID
			source semreg.SourceID
		}{{heatingHere, f.heating.asset, f.source}, {infrastructureHere, f.infrastructure.asset(), hostTestInfrastructureSource}, {operatorsHere, hostTestOperatorHome, operatorRecordSource}} {
			if record.count != 0 && (snapshot.AssetID != record.home || !hostSourceIsCurrent(snapshot, record.source)) {
				t.Fatalf("a record of %s is served at %s", record.source, snapshot.AssetID)
			}
		}
		heating, infrastructure, operators = heating+heatingHere, infrastructure+infrastructureHere, operators+operatorsHere
	}
	if heating != 1 || infrastructure != 1 || operators != 1 {
		t.Fatalf("host snapshot: heating facts=%d, infrastructure facts=%d, operator resources=%d, want one of each", heating, infrastructure, operators)
	}

	// Count samples by exact fact and metric family. The hub holds the same
	// accepted records, so reading both publications would duplicate them.
	scrape, _ := startHostedMetrics(t, &gatewayHost{site: f.site}, f.owner.hub)
	body := scrape()
	for _, fact := range []semreg.DefinitionID{m57ModeField, f.infrastructure.field} {
		for _, family := range []string{"helianthus_semantic_fact_state{", "helianthus_semantic_open_conflicts{"} {
			var count int
			for _, line := range strings.Split(body, "\n") {
				if strings.HasPrefix(line, family) && strings.Contains(line, `fact="`+string(fact)+`"`) {
					count++
				}
			}
			if count != 1 {
				t.Errorf("%s %s: got %d samples, want one", family, fact, count)
			}
		}
	}
	if strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
		t.Fatalf("scrape withheld duplicate or invalid samples:\n%s", body)
	}
}

// A value keeps its identity, times, quality, evidence and freshness policy on
// the way to the host, and both stores judge its age and availability alike.
func TestHostPublicationKeepsTheAcceptedValueAcrossUpdateAndAging(t *testing.T) {
	f := newHostPublicationFixture(t, &ownedHeatingTestInstance{})
	f.publishAll(t)
	for _, token := range []string{"heat", "off"} {
		if err := f.publishHeating(token); err != nil {
			t.Fatal(err)
		}
		view, err := f.owner.hub.Inspect(f.heating.asset)
		if err != nil {
			t.Fatal(err)
		}
		served := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
		accepted, held := hostFactCandidates(view.Snapshot, m57ModeField), hostFactCandidates(served, m57ModeField)
		if len(accepted) != 1 || len(held) != 1 || held[0].Value.Symbol.Token != token {
			t.Fatalf("after %q the hub holds %+v and the host %+v", token, accepted, held)
		}
		a, h := accepted[0], held[0]
		for field, pair := range map[string][2]any{
			"candidate": {a.CandidateID, h.CandidateID}, "key": {a.Key, h.Key}, "value": {a.Value, h.Value}, "quality": {a.Quality, h.Quality},
			"received": {a.Times.ReceivedAt, h.Times.ReceivedAt}, "receipt": {a.Times.ReceiptMonotonic, h.Times.ReceiptMonotonic},
			"policy": {a.FreshnessPolicy, h.FreshnessPolicy}, "binding": {a.BindingID, h.BindingID}, "evidence": {a.Evidence, h.Evidence},
			"origin id": {a.Origin.OriginID, h.Origin.OriginID}, "origin source": {a.Origin.SourceID, h.Origin.SourceID}, "origin evidence": {a.Origin.Evidence, h.Origin.Evidence},
		} {
			if !reflect.DeepEqual(pair[0], pair[1]) {
				t.Errorf("%s changed on the way to the host: %+v, want %+v", field, pair[1], pair[0])
			}
		}
		// The fixture's policy keeps a value fresh for one hour and retains it
		// for two.
		for _, age := range []time.Duration{time.Minute, 90 * time.Minute, 3 * time.Hour} {
			at := time.Now().Add(age)
			fromHub, err := semhub.EvaluatePublication(view.Snapshot, at)
			if err != nil {
				t.Fatal(err)
			}
			fromHost, err := semhub.EvaluatePublication(served, at)
			if err != nil {
				t.Fatal(err)
			}
			hubFact, hostFact := fromHub.Facts[0], fromHost.Facts[0]
			if hubFact.Freshness != hostFact.Freshness || hubFact.EffectiveAvailability != hostFact.EffectiveAvailability {
				t.Errorf("at age %s the host reads %+v, the hub %+v", age, hostFact, hubFact)
			}
			if fresh := hostFact.Freshness == semreg.FreshnessFresh; fresh != (age < time.Hour) {
				t.Errorf("at age %s the host reads freshness %s", age, hostFact.Freshness)
			}
		}
	}
}

// A publication the host refuses is accepted by neither store, and the other
// owners keep their records.
func TestHostPublicationFailureKeepsOtherOwners(t *testing.T) {
	f := newHostPublicationFixture(t, &ownedHeatingTestInstance{})
	f.publishAll(t)
	homes := []semreg.AssetID{f.heating.asset, f.infrastructure.asset(), hostTestOperatorHome}
	before := map[semreg.AssetID]semreg.SnapshotID{}
	for _, home := range homes {
		before[home] = hostHomeSnapshot(t, f.ctx, f.site, home).SnapshotID
	}
	unchanged := func(what string) {
		t.Helper()
		for _, home := range homes {
			if now := hostHomeSnapshot(t, f.ctx, f.site, home).SnapshotID; now != before[home] {
				t.Errorf("%s changed the host records of %s", what, home)
			}
		}
	}
	// The second resource belongs to the infrastructure home.
	taken := f.infrastructure.resource("connection")
	err := f.setOperators(hostTestOperatorMeter, "resource:synthetic-second-meter", taken)
	if semreg.ErrorIdentifier(err) != semreg.DuplicateIdentity {
		t.Fatalf("publishing another owner's resource: %v", err)
	}
	unchanged("a refused operator set")
	view, inspectErr := f.owner.hub.Inspect(hostTestOperatorHome)
	if inspectErr != nil {
		t.Fatal(inspectErr)
	}
	if state := hostResourceState(view.Snapshot, "resource:synthetic-second-meter"); state != "" {
		t.Fatalf("the hub accepted a set the host refused: %s", state)
	}
	if desired := f.operators.Desired(hostTestOperatorHome); len(desired.Resources) != 1 {
		t.Fatalf("a refused set became the desired one: %+v", desired)
	}

	if err := f.operators.DeclareHome("asset:synthetic-later", f.infrastructure.domain.validator); err != nil {
		t.Fatal(err)
	}
	err = f.operators.Set("asset:synthetic-later", hostTestMeters("resource:synthetic-later"), operatorAudit{Declaration: m38Evidence().Digest})
	if !errors.Is(err, semhub.ErrTransaction) || portalOperatorClassify(err).reason != portalOperatorHomeNotAdmitted {
		t.Fatalf("publishing on a home outside the grant: %v", err)
	}
	unchanged("an ungranted home")

	// The next accepted set completes.
	if err := f.setOperators(hostTestOperatorMeter, "resource:synthetic-second-meter"); err != nil {
		t.Fatal(err)
	}
	if hostResourceState(hostHomeSnapshot(t, f.ctx, f.site, hostTestOperatorHome), "resource:synthetic-second-meter") != semreg.ResourceCurrent {
		t.Fatal("the corrected set is not in the host")
	}
}

// A stopped instance leaves no live sample in the host, its handle publishes
// nothing more, and the next start publishes under a new authority.
func TestHostPublicationStopWithdrawsOnlyTheStoppedSource(t *testing.T) {
	first, second := &ownedHeatingTestInstance{}, &ownedHeatingTestInstance{}
	f := newHostPublicationFixture(t, first, second)
	f.publishAll(t)
	others := func(what string) {
		t.Helper()
		if len(hostFactCandidates(hostHomeSnapshot(t, f.ctx, f.site, f.infrastructure.asset()), f.infrastructure.field)) != 1 ||
			hostResourceState(hostHomeSnapshot(t, f.ctx, f.site, hostTestOperatorHome), hostTestOperatorMeter) != semreg.ResourceCurrent {
			t.Fatalf("%s removed a record of another owner", what)
		}
	}
	f.owner.mu.Lock()
	publication, owned := f.owner.host, f.owner.owned
	f.owner.mu.Unlock()
	view, err := f.owner.hub.Inspect(f.heating.asset)
	if err != nil {
		t.Fatal(err)
	}
	running := waitRecoveryFixtureState(t, f.ctx, f.site, heatingRef, life.ObservedRunning)
	requireRecoveryFixtureDecision(t, f.ctx, f.site, heatingRef, life.MethodStop, running.DesiredRevision)
	stopped := waitRecoveryFixtureState(t, f.ctx, f.site, heatingRef, life.ObservedStopped)
	served := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
	if len(served.Facts) != 0 || hostSourceIsCurrent(served, f.source) {
		t.Fatalf("the stopped source is still live: facts=%+v sources=%+v", served.Facts, served.Sources)
	}
	others("the stop")
	// A commit that was already past the hub checks reaches a fenced authority.
	if err := publication.publish(owned, f.heating.asset, view.Snapshot); semreg.ErrorIdentifier(err) != semreg.StaleDriverGeneration {
		t.Fatalf("late host publication: %v", err)
	}
	if err := f.publishHeating("off"); err == nil {
		t.Fatal("the stopped start published")
	}
	if facts := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset).Facts; len(facts) != 0 {
		t.Fatalf("a late publication revived %+v", facts)
	}

	requireRecoveryFixtureDecision(t, f.ctx, f.site, heatingRef, life.MethodStart, stopped.DesiredRevision)
	f.admit(t, second)
	if err := f.publishHeating("heat"); err != nil {
		t.Fatal(err)
	}
	if facts := hostFactCandidates(hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset), m57ModeField); len(facts) != 1 {
		t.Fatalf("the restarted source has %d facts", len(facts))
	}
	others("the restart")

	if err := f.setOperators(); err != nil {
		t.Fatal(err)
	}
	if state := hostResourceState(hostHomeSnapshot(t, f.ctx, f.site, hostTestOperatorHome), hostTestOperatorMeter); state != semreg.ResourceWithdrawn {
		t.Fatalf("the withdrawn operator record is %s", state)
	}
	if len(hostFactCandidates(hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset), m57ModeField)) != 1 {
		t.Fatal("the operator withdrawal removed the heating record")
	}
}

// The grants name the admitted source and homes and nothing else, and the
// opened host refuses the rest.
func TestHostPublicationGrantsNameOnlyAdmittedHomes(t *testing.T) {
	heating := gatewayHostInstance{Kind: heatingKind, Instance: heatingInstanceKey}
	configured := heating
	configured.asset = "asset:synthetic-heating"
	other := gatewayHostInstance{Kind: heatingKind, Instance: "second", asset: "asset:synthetic-second"}
	homes := []semreg.AssetID{hostTestOperatorHome}
	const source semreg.SourceID = "source:synthetic-heating"
	operator := host.HostPublicationGrant{Source: operatorRecordSource, Assets: homes}
	heatingAt := func(home semreg.AssetID) []host.HostPublicationGrant {
		return []host.HostPublicationGrant{{Source: source, Assets: []semreg.AssetID{home}}}
	}
	for name, tc := range map[string]struct {
		source    semreg.SourceID
		instances []gatewayHostInstance
		homes     []semreg.AssetID
		want      []host.HostPublicationGrant
	}{
		"default home":      {source, []gatewayHostInstance{heating}, nil, heatingAt(gatewayInstanceAsset(heatingRef.Driver, heatingRef.Instance))},
		"configured home":   {source, []gatewayHostInstance{other, configured}, homes, append(heatingAt("asset:synthetic-heating"), operator)},
		"another instance":  {source, []gatewayHostInstance{other}, homes, []host.HostPublicationGrant{operator}},
		"no source":         {"", []gatewayHostInstance{configured}, homes, []host.HostPublicationGrant{operator}},
		"nothing published": {"", nil, nil, nil},
	} {
		if got := hostPublicationGrants(tc.source, tc.instances, tc.homes); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: grants=%+v, want %+v", name, got, tc.want)
		}
	}

	ctx := context.Background()
	opened, err := openGatewayHostWithRestore(ctx, filepath.Join(t.TempDir(), "runtime_state.json"), nil, []host.HostPublicationGrant{operator}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := opened.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := opened.site.OpenOwnedPublication(ctx, source); semreg.ErrorIdentifier(err) != semreg.InvalidValue {
		t.Fatalf("a source outside the grants: %v", err)
	}
	owned, err := opened.site.OpenOwnedPublication(ctx, operatorRecordSource)
	if err != nil {
		t.Fatal(err)
	}
	if err := owned.Publish(ctx, semreg.PublicationBatch{AssetID: "asset:synthetic-ungranted", SourceID: operatorRecordSource}); semreg.ErrorIdentifier(err) != semreg.InvalidValue {
		t.Fatalf("a home outside the grant: %v", err)
	}
}

// The provider grants no home the host keeps for itself, so such a record
// does not stop the gateway from starting.
func TestHostPublicationLeavesTheInstallationHomeOut(t *testing.T) {
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	for _, home := range []semreg.AssetID{installationHome, hostTestOperatorHome} {
		if err := publisher.DeclareHome(home, operatorRecordPacks()...); err != nil {
			t.Fatal(err)
		}
	}
	if homes := publisher.hostHomes(); !reflect.DeepEqual(homes, []semreg.AssetID{hostTestOperatorHome}) {
		t.Fatalf("homes=%v", homes)
	}
}

const (
	hostShellInfrastructureHome semreg.AssetID    = "asset:synthetic-grid"
	hostShellGrid               semreg.ResourceID = "resource:synthetic-grid-connection"
	hostShellArray              semreg.ResourceID = "resource:synthetic-array"
)

func hostShellAnchor(home semreg.AssetID, id semreg.ResourceID, kind, slot string) portalconfig.OperatorRecord {
	return portalconfig.OperatorRecord{Form: portalconfig.OperatorFormAnchor, Home: string(home), ResourceID: string(id), Kind: kind, Slot: slot}
}

func hostShellSection(revision string, records ...portalconfig.OperatorRecord) portalconfig.OperatorRecordSet {
	return portalconfig.OperatorRecordSet{Format: portalconfig.OperatorRecordsFormat, Revision: revision, Records: append([]portalconfig.OperatorRecord{}, records...)}
}

// startHostPublicationShell composes the process shell's host as startup does,
// with the real preflight, runtime state and heating driver on a scripted
// endpoint.
func startHostPublicationShell(t *testing.T, state, root string, endpoint *scriptedEndpoint) *gatewayProcessShell {
	t.Helper()
	return startHostPublicationShellAs(t, state, root, rctlGUID, endpoint)
}

// startHostPublicationShellAs calls each of prepare before the shell opens its
// host.
func startHostPublicationShellAs(t *testing.T, state, root, guid string, endpoint *scriptedEndpoint, prepare ...func(*gatewayProcessShell)) *gatewayProcessShell {
	t.Helper()
	shell := prepareHostPublicationShell(t, state, root, guid, endpoint, prepare...)
	if err := shell.acquireSemRegHost(nil); err != nil {
		t.Fatal(err)
	}
	return shell
}

func prepareHostPublicationShell(t *testing.T, state, root, guid string, endpoint *scriptedEndpoint, prepare ...func(*gatewayProcessShell)) *gatewayProcessShell {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	cfg := gatewaycore.DefaultConfig()
	cfg.RuntimeStatePath, cfg.PortalConfigRoot = state, root
	cfg.TransportConfig.Protocol, cfg.TransportConfig.Network = gatewaycore.TransportENH, "tcp"
	cfg.TransportConfig.Address, cfg.TransportConfig.Dial = endpoint.bound(), nil
	cfg.TransportConfig.DialTimeout = time.Second
	cfg.ScanSource, cfg.InstanceGUID = 49, guid
	cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	instance := heatingHostInstance(cfg, true)
	options := map[string]any{}
	if err := json.Unmarshal(instance.Options, &options); err != nil {
		t.Fatal(err)
	}
	maps.Copy(options, map[string]any{"scan": false, "startup_source_override": 49})
	var err error
	if instance.Options, err = json.Marshal(options); err != nil {
		t.Fatal(err)
	}
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg, sidecars: &managedSidecars{hostInstances: []gatewayHostInstance{instance}}}
	if shell.semanticHub, err = preflightSemanticHub(cfg, true); err != nil {
		t.Fatal(err)
	}
	if shell.runtimeStateMgr, _, err = loadGatewayRuntimeState(ctx, cfg, gatewayBuildInfo{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := shell.runShutdown(nil); err != nil {
			t.Error(err)
		}
		if err := shell.runtimeStateMgr.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	for _, step := range prepare {
		step(shell)
	}
	return shell
}

// publishShellHeating publishes one heating value under the authority that the
// instance's own admission issues.
func publishShellHeating(t *testing.T, shell *gatewayProcessShell) *m57Publication {
	t.Helper()
	waitRecoveryFixtureState(t, shell.ctx, shell.semregHost.site, heatingRef, life.ObservedRunning)
	publication := shell.heatingPublication
	var handle *semhub.Handle
	awaitConnectedCondition(t, shell.ctx, "heating publication authority", func() bool {
		publication.mu.Lock()
		start := publication.start
		publication.mu.Unlock()
		var err error
		handle, err = publication.publicationHandle(start)
		return err == nil && handle != nil
	})
	heating := m57ThermalPublication()
	heating.asset = gatewayInstanceAsset(heatingRef.Driver, heatingRef.Instance)
	publication.mu.Lock()
	hostSide, owned := publication.host, publication.owned
	publication.mu.Unlock()
	heating.commit = func(tx *semhub.Tx) error {
		return heatingTransaction{Tx: tx, host: hostSide, owned: owned}.Commit()
	}
	if err := publication.declarer(handle)(heating.asset, handle.Source(), []semreg.PackValidator{heating.validator}, func(semreg.Snapshot) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := heating.publish(shell.semanticHub, handle, m57Mode("heat")); err != nil {
		t.Fatal(err)
	}
	return heating
}

// The started process serves the three records from its host, keeps the shared
// reads as they were, applies a Portal replacement, and carries the configured
// records over a restart.
func TestHostPublicationComposedAtStartupAndByThePortal(t *testing.T) {
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	store, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	grid := hostShellAnchor(hostShellInfrastructureHome, hostShellGrid, "resource.grid_connection", "synthetic-grid")
	array := hostShellAnchor(hostTestOperatorHome, hostShellArray, "resource.pv_array", "synthetic-array")
	saved, err := store.ReplaceOperatorRecords(hostShellSection("0", grid, array))
	if err != nil {
		t.Fatal(err)
	}
	endpoint := newScriptedEndpoint(t, false)
	shell := startHostPublicationShell(t, state, root, endpoint)
	site := shell.semregHost.site
	heating := publishShellHeating(t, shell)
	require := func(at *host.Site, what string, gridState, arrayState semreg.ResourceState, facts int) {
		t.Helper()
		gotGrid := hostResourceState(hostHomeSnapshot(t, context.Background(), at, hostShellInfrastructureHome), hostShellGrid)
		gotArray := hostResourceState(hostHomeSnapshot(t, context.Background(), at, hostTestOperatorHome), hostShellArray)
		gotFacts := len(hostFactCandidates(hostHomeSnapshot(t, context.Background(), at, heating.asset), m57ModeField))
		if gotGrid != gridState || gotArray != arrayState || gotFacts != facts {
			t.Fatalf("%s: grid=%q array=%q heating facts=%d, want %q %q %d", what, gotGrid, gotArray, gotFacts, gridState, arrayState, facts)
		}
	}
	busRequests := func() int {
		return endpoint.requestCount(1, scriptRequestSend) + endpoint.requestCount(1, scriptRequestStart)
	}
	requests := busRequests()
	require(site, "startup", semreg.ResourceCurrent, semreg.ResourceCurrent, 1)

	// GraphQL and MCP share this read. It served the hub before the host was
	// bound to the surfaces and serves the host afterwards.
	control := &gatewayRuntimeControl{hub: shell.semanticHub}
	provider := newGatewaySemanticSnapshotProvider(control)
	metrics, err := newGatewaySemanticMetrics(provider, gatewaySemanticMetricRegistry())
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(time.Second)
	provider.now, metrics.now = func() time.Time { return at }, func() time.Time { return at }
	metrics.tree = site.Tree()
	ids := []semreg.AssetID{hostShellInfrastructureHome, hostTestOperatorHome, heating.asset}
	resetGatewayComposedSurfaces()
	t.Cleanup(resetGatewayComposedSurfaces)
	_, before, err := (*hostSemanticSnapshotProvider)(provider).Capture(shell.ctx, ids)
	if err != nil {
		t.Fatal(err)
	}
	scrape := metrics.text(shell.ctx)
	bindGatewayComposedSurfaces(shell.semregHost, nil)
	_, after, err := (*hostSemanticSnapshotProvider)(provider).Capture(shell.ctx, ids)
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		if before[i].UnavailableReason != "" || after[i].UnavailableReason != "" {
			t.Fatalf("%s: hub read %q, host read %q", id, before[i].UnavailableReason, after[i].UnavailableReason)
		}
		for _, resource := range before[i].Snapshot.Resources {
			held, ok := oprResourceIn(*after[i].Snapshot, resource.ResourceID)
			if !ok || !reflect.DeepEqual(held, resource) {
				t.Errorf("%s: resource %+v became %+v", id, resource, held)
			}
		}
		for _, envelope := range before[i].Snapshot.Facts {
			held := hostFactCandidates(*after[i].Snapshot, envelope.Key.FactID)
			if len(held) != 1 || !reflect.DeepEqual(held[0].Value, envelope.Candidates[0].Value) || !reflect.DeepEqual(held[0].Quality, envelope.Candidates[0].Quality) {
				t.Errorf("%s: fact %+v became %+v", id, envelope, held)
			}
		}
	}
	// A symbol has no value sample, so the other three per-fact families
	// state it once each.
	for _, family := range []string{"fact_state", "open_conflicts", "evidence_age"} {
		if got := strings.Count(scrape, "\nhelianthus_semantic_"+family+"{"); got != 1 {
			t.Errorf("heating %s: got %d samples, want one", family, got)
		}
	}
	if got := strings.Count(scrape, `fact="`+string(m57ModeField)+`"`); got != 3 || metrics.text(shell.ctx) != scrape {
		t.Fatalf("the scrape must expose the heating samples before and after the shared reads bind:\n%s", scrape)
	}
	if now := busRequests(); now != requests {
		t.Fatalf("the reads sent %d requests on the bus", now-requests)
	}

	// The Portal removes one record, and names a home the start did not admit.
	portalRuntime := &gatewayPortalConfigRuntime{store: store}
	callbacks := portalRuntime.callbacks(*shell.cfg, control).OperatorRecords
	opr27Await(t, callbacks, saved, []string{"published:", "published:"})
	replaced, err := callbacks.Replace(context.Background(), hostShellSection(saved.Revision, grid, hostShellAnchor("asset:synthetic-new", "resource:synthetic-new", "resource.meter", "synthetic-new")))
	if err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, replaced, []string{"published:", "waiting:home_not_declared"})
	require(site, "replacement", semreg.ResourceCurrent, semreg.ResourceWithdrawn, 1)
	if hostHomeSnapshot(t, shell.ctx, site, "asset:synthetic-new").AssetID != "" {
		t.Fatal("a home outside the grants is in the host")
	}
	replaced, err = callbacks.Replace(context.Background(), hostShellSection(replaced.Revision, grid, array))
	if err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, replaced, []string{"published:", "published:"})
	require(site, "record added again", semreg.ResourceCurrent, semreg.ResourceCurrent, 1)

	portalRuntime.operators.close()
	resetGatewayComposedSurfaces()
	if err := shell.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if err := shell.runtimeStateMgr.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	restarted := startHostPublicationShell(t, state, root, endpoint)
	require(restarted.semregHost.site, "restart", semreg.ResourceCurrent, semreg.ResourceCurrent, 0)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

// A process that ended without a withdrawal leaves its records in the host's
// recovery file. The next one withdraws the samples and keeps only the records
// that are still configured.
func TestHostPublicationTakesOverAnInterruptedProcess(t *testing.T) {
	ctx, state := context.Background(), filepath.Join(t.TempDir(), "runtime_state.json")
	infrastructure := slotStartInfrastructure()
	home := infrastructure.asset()
	grants := []host.HostPublicationGrant{{Source: hostTestInfrastructureSource, Assets: []semreg.AssetID{home}}, {Source: operatorRecordSource, Assets: []semreg.AssetID{hostTestOperatorHome}}}
	open := func(names ...semreg.ResourceID) (*gatewayHost, *hostPublication, *semhub.Hub) {
		t.Helper()
		hub, err := semhub.New(semhub.Options{})
		if err != nil {
			t.Fatal(err)
		}
		opened, err := openGatewayHostWithRestore(ctx, state, nil, grants, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = opened.Close(ctx) })
		if err := opened.Start(ctx); err != nil {
			t.Fatal(err)
		}
		publisher, err := operatorPublisherFor(hub)
		if err != nil {
			t.Fatal(err)
		}
		if err := publisher.DeclareHome(hostTestOperatorHome, infrastructure.domain.validator); err != nil {
			t.Fatal(err)
		}
		// Startup composes the set before the host is there.
		if err := publisher.Set(hostTestOperatorHome, hostTestMeters(names...), operatorAudit{Declaration: m38Evidence().Digest}); err != nil {
			t.Fatal(err)
		}
		if err := publisher.bindHost(&hostPublication{site: opened.site, hub: hub, source: operatorRecordSource, homes: publisher.hostHomes(), declarer: operatorRecordOwner}); err != nil {
			t.Fatal(err)
		}
		return opened, &hostPublication{site: opened.site, hub: hub, source: hostTestInfrastructureSource, homes: []semreg.AssetID{home}, declarer: m38Evidence().Owner}, hub
	}
	opened, publication, hub := open(hostTestOperatorMeter, "resource:synthetic-removed")
	handle, err := hub.AdmitSource(semhub.Admission{Source: hostTestInfrastructureSource, Driver: infrastructure.driver})
	if err != nil {
		t.Fatal(err)
	}
	infrastructure.declare(t, hub, handle)
	owned, err := publication.renew()
	if err != nil {
		t.Fatal(err)
	}
	infrastructure.commit = func(tx *semhub.Tx) error { return publication.commit(owned, tx) }
	infrastructure.publish(t, hub, []string{"connection"}, nil)
	kept, _ := oprResourceIn(hostHomeSnapshot(t, ctx, opened.site, hostTestOperatorHome), hostTestOperatorMeter)
	if err := opened.Close(ctx); err != nil {
		t.Fatal(err)
	}

	opened, publication, _ = open(hostTestOperatorMeter)
	if len(hostHomeSnapshot(t, ctx, opened.site, home).Facts) != 1 {
		t.Fatal("the recovery file did not hold the earlier sample; the case proves nothing")
	}
	if _, err := publication.renew(); err != nil {
		t.Fatal(err)
	}
	if facts := hostHomeSnapshot(t, ctx, opened.site, home).Facts; len(facts) != 0 {
		t.Fatalf("a sample of the earlier process is still live: %+v", facts)
	}
	operators := hostHomeSnapshot(t, ctx, opened.site, hostTestOperatorHome)
	if now, _ := oprResourceIn(operators, hostTestOperatorMeter); !reflect.DeepEqual(now, kept) {
		t.Fatalf("an unchanged record was republished: %+v, was %+v", now, kept)
	}
	if state := hostResourceState(operators, "resource:synthetic-removed"); state != semreg.ResourceWithdrawn {
		t.Fatalf("a record no longer configured is %q", state)
	}
}

// openOperatorSite starts a host that grants the given homes to the operator
// records.
func openOperatorSite(t *testing.T, ctx context.Context, stateDir string, clock life.Clock, homes ...semreg.AssetID) *host.Site {
	t.Helper()
	site, err := host.Open(ctx, host.Config{StateDir: stateDir, Clock: clock, HostPublicationGrants: []host.HostPublicationGrant{{Source: operatorRecordSource, Assets: homes}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = site.Close(ctx) })
	if err := site.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return site
}

// openOperatorHost opens a host without instances and an operator publisher
// with the given homes declared.
func openOperatorHost(t *testing.T, stateDir string, clock life.Clock, homes ...semreg.AssetID) (*host.Site, *operatorRecordPublisher, *hostPublication) {
	t.Helper()
	ctx := context.Background()
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	site := openOperatorSite(t, ctx, stateDir, clock, homes...)
	publisher, err := operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	for _, home := range homes {
		if err := publisher.DeclareHome(home, operatorRecordPacks()...); err != nil {
			t.Fatal(err)
		}
	}
	return site, publisher, &hostPublication{site: site, hub: hub, source: operatorRecordSource, homes: homes, declarer: operatorRecordOwner}
}

// An accepted batch stays in both stores while the next durable write fails.
func TestHostPublicationKeepsAcceptedRecordsWhenTheStoreRefuses(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	site, publisher, publication := openOperatorHost(t, dir, nil, hostTestOperatorHome)
	if err := publisher.bindHost(publication); err != nil {
		t.Fatal(err)
	}
	set := func(names ...semreg.ResourceID) error {
		return publisher.Set(hostTestOperatorHome, hostTestMeters(names...), operatorAudit{Declaration: m38Evidence().Digest})
	}
	if err := set(hostTestOperatorMeter); err != nil {
		t.Fatal(err)
	}
	const second, third semreg.ResourceID = "resource:synthetic-second-meter", "resource:synthetic-third-meter"
	both := func(what string, want ...semreg.ResourceID) {
		t.Helper()
		view, err := publication.hub.Inspect(hostTestOperatorHome)
		if err != nil {
			t.Fatal(err)
		}
		served := hostHomeSnapshot(t, ctx, site, hostTestOperatorHome)
		for _, id := range want {
			if inHub, inHost := hostResourceState(view.Snapshot, id), hostResourceState(served, id); inHub != semreg.ResourceCurrent || inHost != semreg.ResourceCurrent {
				t.Fatalf("%s: %s is %q in the hub and %q in the host", what, id, inHub, inHost)
			}
		}
	}
	if err := set(hostTestOperatorMeter, second); err != nil {
		t.Fatal(err)
	}
	restore, err := blockHostStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := set(hostTestOperatorMeter, second, third); err == nil {
		t.Fatal("a publication that the host could not announce was accepted")
	}
	both("refused batch", hostTestOperatorMeter, second)
	if state := hostResourceState(hostHomeSnapshot(t, ctx, site, hostTestOperatorHome), third); state != "" {
		t.Fatalf("a refused record is %q in the host", state)
	}
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	if err := set(hostTestOperatorMeter, second, third); err != nil {
		t.Fatal(err)
	}
	both("restored store", hostTestOperatorMeter, second, third)
}

// An identifier that belongs to a driver which publishes in the hub alone is
// refused before the host receives anything of the first publication.
func TestHostPublicationHubOnlyCollisionLeavesTheHostUnchanged(t *testing.T) {
	claimBinding := func(f *hostPublicationFixture) (semhub.Kind, string) {
		return semhub.KindBinding, string(f.heating.binding(f.handle))
	}
	claimService := func(f *hostPublicationFixture) (semhub.Kind, string) {
		return semhub.KindService, string(f.heating.serviceID(f.handle, f.heating.services[0]))
	}
	claimCapability := func(f *hostPublicationFixture) (semhub.Kind, string) {
		return semhub.KindCapability, string(f.heating.capabilityID(f.handle, f.heating.capabilities[0].definition))
	}
	for name, claim := range map[string]func(*hostPublicationFixture) (semhub.Kind, string){"binding": claimBinding, "service": claimService, "capability": claimCapability} {
		t.Run(name, func(t *testing.T) {
			f := newHostPublicationFixture(t, &ownedHeatingTestInstance{})
			kind, id := claim(f)
			if err := f.owner.hub.Reserve("synthetic.hub_only", kind, id); err != nil {
				t.Fatal(err)
			}
			before := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
			var collision *semhub.CollisionError
			if err := f.publishHeating("heat"); !errors.As(err, &collision) {
				t.Fatalf("publishing another driver's identifier: %v", err)
			}
			if after := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset); !reflect.DeepEqual(after, before) {
				t.Fatalf("the refused publication left sources=%+v bindings=%+v links=%+v in the host", after.Sources, after.Bindings, after.IdentityLinks)
			}
			// The refused batch holds none of its other identifiers.
			for other, claim := range map[string]func(*hostPublicationFixture) (semhub.Kind, string){"binding": claimBinding, "service": claimService, "capability": claimCapability} {
				kind, id := claim(f)
				if other == name {
					continue
				}
				if err := f.owner.hub.Reserve("synthetic.later", kind, id); err != nil {
					t.Errorf("the refused batch still holds its %s: %v", other, err)
				}
			}
		})
	}
}

// A hub refusal leaves the first publication private and keeps the authority
// and unrelated homes intact.
func TestHostPublicationHubRefusalAfterHostAcceptance(t *testing.T) {
	var refuse func()
	f := newHostPublicationFixtureOnHub(t, semhub.Options{Faults: func(stage string, _ semreg.AssetID) {
		// Capture through the host reader while the hub is deciding.
		if stage == "commit" && refuse != nil {
			refuse()
			refuse = nil
		}
	}}, &ownedHeatingTestInstance{})
	f.infrastructure.publish(t, f.owner.hub, []string{"connection"}, nil)
	if err := f.setOperators(hostTestOperatorMeter); err != nil {
		t.Fatal(err)
	}
	others := []semreg.AssetID{f.infrastructure.asset(), hostTestOperatorHome}
	before := map[semreg.AssetID]semreg.Snapshot{}
	for _, home := range others {
		before[home] = hostHomeSnapshot(t, f.ctx, f.site, home)
	}
	refused := f.handle
	untouched := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
	refuse = func() {
		if now := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset); !reflect.DeepEqual(now, untouched) {
			t.Errorf("the host served staged records before the hub decision: %+v", now.Resources)
		}
		if err := f.owner.hub.Reserve("synthetic.hub_only", semhub.KindService, string(f.heating.serviceID(refused, f.heating.services[0]))); err != nil {
			t.Error(err)
		}
	}
	var collision *semhub.CollisionError
	if err := f.publishHeating("heat"); !errors.As(err, &collision) {
		t.Fatalf("the hub did not refuse its commit: %v", err)
	}
	served := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
	left := f.owner.host.records(served)
	if hostSourceIsCurrent(served, f.source) || len(served.Facts)+len(served.Retained) != 0 ||
		len(left.bindings)+len(left.links)+len(left.resources)+len(left.services)+len(left.capabilities) != 0 {
		t.Fatalf("the refused publication left sources=%+v and records=%+v current in the host", served.Sources, left)
	}
	for _, link := range served.IdentityLinks {
		if link.State != semreg.LinkWithdrawn {
			t.Errorf("the refused publication left link %+v", link)
		}
	}
	for _, home := range others {
		if now := hostHomeSnapshot(t, f.ctx, f.site, home); !reflect.DeepEqual(now, before[home]) {
			t.Errorf("the refused publication changed the host records of %s", home)
		}
	}

	f.owner.mu.Lock()
	start := f.owner.start
	f.owner.mu.Unlock()
	f.useAuthority(t, start)
	if f.handle != refused {
		t.Fatalf("the start publishes under %s/%d after %s/%d", f.handle.Epoch(), f.handle.Generation(), refused.Epoch(), refused.Generation())
	}
	f.heating.services, f.heating.capabilities = nil, nil
	if err := f.publishHeating("heat"); err != nil {
		t.Fatal(err)
	}
	view, err := f.owner.hub.Inspect(f.heating.asset)
	if err != nil {
		t.Fatal(err)
	}
	for store, snapshot := range map[string]semreg.Snapshot{"hub": view.Snapshot, "host": hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)} {
		if len(hostFactCandidates(snapshot, m57ModeField)) != 1 || !hostSourceIsCurrent(snapshot, f.source) {
			t.Errorf("the next publication is not in the %s", store)
		}
	}
}

// A refused update with an additional binding leaves the previous value and
// authority in place, including while the host store cannot write.
func TestHostPublicationHubRefusalOfAnUpdateReturnsOnceTheStoreWorksAgain(t *testing.T) {
	var refuse func()
	instance := &ownedHeatingTestInstance{fenced: func() {}}
	f := newHostPublicationFixtureOnHub(t, semhub.Options{Faults: func(stage string, _ semreg.AssetID) {
		if stage == "commit" && refuse != nil {
			refuse()
			refuse = nil
		}
	}}, instance)
	capabilities := f.heating.capabilities
	f.heating.capabilities = nil
	if err := f.publishHeating("heat"); err != nil {
		t.Fatal(err)
	}
	accepted := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
	handle := f.handle
	binding := f.heating.binding(handle)
	view, err := f.owner.hub.Inspect(f.heating.asset)
	if err != nil {
		t.Fatal(err)
	}
	addition := withSecondSubject(view.Snapshot, semreg.LinkQualified)
	f.heating.capabilities = capabilities
	f.heating.changeBatch = func(batch *semreg.PublicationBatch) {
		batch.BindingUpserts = append(batch.BindingUpserts, addition.Bindings[1])
		batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, addition.IdentityLinks[1])
	}
	requireAccepted := func() {
		t.Helper()
		if snapshot := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset); !reflect.DeepEqual(snapshot, accepted) {
			t.Errorf("the host changed after a refused update: bindings=%+v facts=%+v resources=%+v", snapshot.Bindings, snapshot.Facts, snapshot.Resources)
		}
	}
	var restore func() error
	refuse = func() {
		requireAccepted()
		if err := f.owner.hub.Reserve("synthetic.hub_only", semhub.KindCapability, string(f.heating.capabilityID(handle, capabilities[0].definition))); err != nil {
			t.Error(err)
		}
		if restore, err = blockHostStore(instance.stateDir); err != nil {
			t.Error(err)
		}
	}
	var collision *semhub.CollisionError
	if err := f.publishHeating("off"); !errors.As(err, &collision) {
		t.Fatalf("the hub did not refuse its commit: %v", err)
	}
	requireAccepted()
	if restore == nil {
		t.Fatal("the store was not blocked")
	}
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	requireAccepted()
	f.heating.capabilities, f.heating.changeBatch = nil, nil
	f.owner.mu.Lock()
	start := f.owner.start
	f.owner.mu.Unlock()
	f.useAuthority(t, start)
	if f.handle != handle {
		t.Fatal("the refused binding replaced the authority")
	}
	if err := f.publishHeating("off"); err != nil {
		t.Fatal(err)
	}
	next := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
	facts := hostFactCandidates(next, m57ModeField)
	if len(next.Bindings) != 1 || next.Bindings[0].BindingID != binding || len(facts) != 1 ||
		reflect.DeepEqual(facts[0].Value, hostFactCandidates(accepted, m57ModeField)[0].Value) {
		t.Fatalf("the original binding did not publish the next value: bindings=%+v facts=%+v", next.Bindings, facts)
	}
}

// Facts of several bindings on one subject give the subject's resource the same
// origin every time, so an accepted publication compares equal to the host.
func TestHostPublicationNamesOneSubjectAlike(t *testing.T) {
	f := newHostPublicationFixture(t, &ownedHeatingTestInstance{})
	if err := f.publishHeating("heat"); err != nil {
		t.Fatal(err)
	}
	view, err := f.owner.hub.Inspect(f.heating.asset)
	if err != nil {
		t.Fatal(err)
	}
	base := f.owner.host.records(view.Snapshot)
	fact := hostFactCandidates(view.Snapshot, m57ModeField)[0]
	records := func() hostRecords {
		out := hostRecords{bindings: map[semreg.NativeBindingID]semreg.NativeBinding{}, links: map[semreg.NativeBindingID]semreg.IdentityLink{},
			resources: map[semreg.ResourceID]semreg.Resource{}, facts: map[semreg.CandidateID]semreg.FactCandidate{}}
		for _, suffix := range []string{"-a", "-b", "-c"} {
			id := *fact.BindingID + semreg.NativeBindingID(suffix)
			binding, link, next := base.bindings[*fact.BindingID], base.links[*fact.BindingID], fact
			binding.BindingID, link.BindingID, next.BindingID = id, id, &id
			next.CandidateID += semreg.CandidateID(suffix)
			out.bindings[id], out.links[id], out.facts[next.CandidateID] = binding, link, next
		}
		return out
	}
	first := records()
	if err := first.nameSubjects(f.source, hostRecords{}); err != nil || len(first.resources) != 1 {
		t.Fatalf("resources=%+v err=%v", first.resources, err)
	}
	for range 50 {
		again := records()
		if err := again.nameSubjects(f.source, hostRecords{}); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(again.resources, first.resources) {
			t.Fatalf("resources=%+v, want %+v", again.resources, first.resources)
		}
	}
}

const (
	hostMoveFirstHome  semreg.AssetID    = "asset:a"
	hostMoveLastHome   semreg.AssetID    = "asset:z"
	hostMoveOneMeter   semreg.ResourceID = "resource:synthetic-moving-one"
	hostMoveOtherMeter semreg.ResourceID = "resource:synthetic-moving-other"
)

func hostMoveRecords(first, last semreg.ResourceID) []portalconfig.OperatorRecord {
	var out []portalconfig.OperatorRecord
	for _, placed := range []struct {
		home semreg.AssetID
		id   semreg.ResourceID
	}{{hostMoveFirstHome, first}, {hostMoveLastHome, last}} {
		if placed.id != "" {
			out = append(out, hostShellAnchor(placed.home, placed.id, "resource.meter", strings.TrimPrefix(string(placed.id), "resource:")))
		}
	}
	return out
}

func requireHostMove(t *testing.T, site *host.Site, hub *semhub.Hub, what string, first, last semreg.ResourceID) {
	t.Helper()
	for home, want := range map[semreg.AssetID]semreg.ResourceID{hostMoveFirstHome: first, hostMoveLastHome: last} {
		view, err := hub.Inspect(home)
		if err != nil {
			t.Fatal(err)
		}
		for store, snapshot := range map[string]semreg.Snapshot{"hub": view.Snapshot, "host": hostHomeSnapshot(t, context.Background(), site, home)} {
			var current []semreg.ResourceID
			for _, resource := range snapshot.Resources {
				if resource.State == semreg.ResourceCurrent {
					current = append(current, resource.ResourceID)
				}
			}
			if want == "" && len(current) != 0 || want != "" && !reflect.DeepEqual(current, []semreg.ResourceID{want}) {
				t.Errorf("%s: the %s has %v in %s, want %q", what, store, current, home, want)
			}
		}
	}
}

// One Portal replacement moves a resource between two granted homes in either
// direction, and exchanges the resources of both.
func TestHostPublicationPortalMovesAResourceBetweenHomes(t *testing.T) {
	store, err := portalconfig.Open(t.TempDir(), portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	site, publisher, publication := openOperatorHost(t, t.TempDir(), nil, hostMoveFirstHome, hostMoveLastHome)
	if err := publisher.bindHost(publication); err != nil {
		t.Fatal(err)
	}
	saved, err := store.ReplaceOperatorRecords(hostShellSection("0", hostMoveRecords("", hostMoveOneMeter)...))
	if err != nil {
		t.Fatal(err)
	}
	portalRuntime := &gatewayPortalConfigRuntime{store: store}
	callbacks := portalRuntime.callbacks(gatewaycore.DefaultConfig(), &gatewayRuntimeControl{hub: publication.hub}).OperatorRecords
	t.Cleanup(func() { portalRuntime.operators.close() })
	requireHostMove(t, site, publication.hub, "start", "", hostMoveOneMeter)
	for _, step := range []struct {
		what        string
		first, last semreg.ResourceID
	}{
		{"move to the home that sorts first", hostMoveOneMeter, ""},
		{"move back", "", hostMoveOneMeter},
		{"second meter", hostMoveOtherMeter, hostMoveOneMeter},
		{"exchange", hostMoveOneMeter, hostMoveOtherMeter},
	} {
		records := hostMoveRecords(step.first, step.last)
		if saved, err = callbacks.Replace(context.Background(), hostShellSection(saved.Revision, records...)); err != nil {
			t.Fatal(err)
		}
		opr27Await(t, callbacks, saved, slices.Repeat([]string{"published:"}, len(records)))
		requireHostMove(t, site, publication.hub, step.what, step.first, step.last)
	}

	// The home that loses the resource also names a native resource that nothing
	// observes. It waits with its last accepted records, and so does the home
	// that is to receive the resource.
	native := oprEvidence("oprtest.native-unobserved")
	moved := hostMoveRecords("", hostMoveOneMeter)
	waiting := append(slices.Clone(moved), portalconfig.OperatorRecord{Form: portalconfig.OperatorFormIdentityLink, Home: string(hostMoveFirstHome),
		ResourceID: string(hostMoveOneMeter), BasisClass: string(semreg.RelationConfiguration), Native: &native})
	before := map[semreg.AssetID]semreg.SnapshotID{}
	for _, home := range publication.homes {
		before[home] = hostHomeSnapshot(t, context.Background(), site, home).SnapshotID
	}
	if saved, err = callbacks.Replace(context.Background(), hostShellSection(saved.Revision, waiting...)); err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, saved, slices.Repeat([]string{"waiting:" + portalOperatorNativeUnobserved}, 2))
	requireHostMove(t, site, publication.hub, "waiting move", hostMoveOneMeter, hostMoveOtherMeter)
	for home, id := range before {
		if now := hostHomeSnapshot(t, context.Background(), site, home).SnapshotID; now != id {
			t.Errorf("the waiting home %s has another host snapshot", home)
		}
	}
	if saved, err = callbacks.Replace(context.Background(), hostShellSection(saved.Revision, moved...)); err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, saved, []string{"published:"})
	requireHostMove(t, site, publication.hub, "move without the link", "", hostMoveOneMeter)
}

// requireHubMove checks the hub alone, for a host whose store is broken.
func requireHubMove(t *testing.T, hub *semhub.Hub, what string, first, last semreg.ResourceID) {
	t.Helper()
	for home, want := range map[semreg.AssetID]semreg.ResourceID{hostMoveFirstHome: first, hostMoveLastHome: last} {
		view, err := hub.Inspect(home)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range []semreg.ResourceID{hostMoveOneMeter, hostMoveOtherMeter} {
			if current := hostResourceState(view.Snapshot, id) == semreg.ResourceCurrent; current != (id == want) {
				t.Errorf("%s: %s in %s of the hub is current=%v", what, id, home, current)
			}
		}
	}
}

// Each read uses one actual host cut spanning both homes while an exchange is
// publishing, so a pair of individually consistent snapshots cannot hide a gap.
func TestHostPublicationConcurrentMoveShowsOnePlacement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	homes := []semreg.AssetID{hostMoveFirstHome, hostMoveLastHome}
	site, publisher, publication := openOperatorHost(t, t.TempDir(), nil, homes...)
	if err := publisher.bindHost(publication); err != nil {
		t.Fatal(err)
	}
	audit := operatorAudit{Declaration: m38Evidence().Digest}
	first := [2]semreg.ResourceID{hostMoveOneMeter, hostMoveOtherMeter}
	last := [2]semreg.ResourceID{first[1], first[0]}
	sets := map[semreg.AssetID]operatorAssetRecords{}
	for i, home := range homes {
		if err := publisher.Set(home, hostTestMeters(first[i]), audit); err != nil {
			t.Fatal(err)
		}
		sets[home] = operatorAssetRecords{Asset: home, Records: hostTestMeters(last[i]), Audit: audit}
	}
	filter := driver.Filter{Assets: homes}
	check := func() ([2]semreg.ResourceID, error) {
		var have [2]semreg.ResourceID
		cut, err := site.Tree().SemanticInput(filter).Capture(ctx, filter)
		if err != nil {
			return have, err
		}
		for _, snapshot := range cut.Snapshots {
			i := slices.Index(homes, snapshot.AssetID)
			for _, id := range first {
				if hostResourceState(snapshot, id) == semreg.ResourceCurrent {
					if have[i] != "" {
						return have, fmt.Errorf("two meters in %s", snapshot.AssetID)
					}
					have[i] = id
				}
			}
		}
		if have != first && have != last {
			return have, fmt.Errorf("partially published exchange: %v", have)
		}
		return have, nil
	}
	var readers sync.WaitGroup
	readers.Add(1)
	started, stop, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		defer readers.Done()
		_, err := check()
		close(started)
		for err == nil {
			select {
			case <-stop:
				result <- nil
				return
			default:
				_, err = check()
			}
		}
		result <- err
	}()
	<-started
	held, err := publisher.moveRecords(sets)
	close(stop)
	readers.Wait()
	if readErr := <-result; readErr != nil {
		t.Error(readErr)
	}
	if err != nil || len(held) != 0 {
		t.Fatalf("exchange held=%v err=%v", held, err)
	}
	if have, err := check(); err != nil || have != last {
		t.Fatalf("after the exchange placement=%v err=%v", have, err)
	}
}

// A failed move write keeps both homes in the host and hub. The Portal can
// publish the move after the store recovers.
func TestHostPublicationMoveWithAFailedDestinationKeepsBothHomes(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		first, last           semreg.ResourceID
		movedFirst, movedLast semreg.ResourceID
	}{
		{"to the home that sorts last", hostMoveOneMeter, "", "", hostMoveOneMeter},
		{"to the home that sorts first", "", hostMoveOneMeter, hostMoveOneMeter, ""},
		{"exchange", hostMoveOneMeter, hostMoveOtherMeter, hostMoveOtherMeter, hostMoveOneMeter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			start := func() (string, *host.Site, *operatorRecordPublisher, *hostPublication) {
				t.Helper()
				dir := t.TempDir()
				site, publisher, publication := openOperatorHost(t, dir, nil, hostMoveFirstHome, hostMoveLastHome)
				if err := publisher.bindHost(publication); err != nil {
					t.Fatal(err)
				}
				return dir, site, publisher, publication
			}

			t.Run("publisher", func(t *testing.T) {
				dir, site, publisher, publication := start()
				section := func(first, last semreg.ResourceID) map[semreg.AssetID]operatorAssetRecords {
					sets := map[semreg.AssetID]operatorAssetRecords{}
					for _, home := range publication.homes {
						sets[home] = operatorAssetRecords{Asset: home, Audit: portalOperatorAudit(home, nil)}
					}
					for _, set := range portalOperatorAssetRecords(hostShellSection("1", hostMoveRecords(first, last)...)) {
						sets[set.Asset] = set
					}
					return sets
				}
				for home, set := range section(tc.first, tc.last) {
					if err := publisher.Set(home, set.Records, set.Audit); err != nil {
						t.Fatal(err)
					}
				}
				restore, err := blockHostStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				held, err := publisher.moveRecords(section(tc.movedFirst, tc.movedLast))
				if err == nil || len(held) != 2 {
					t.Fatalf("held=%v err=%v", held, err)
				}
				requireHostMove(t, site, publication.hub, "failed move", tc.first, tc.last)
				if err := restore(); err != nil {
					t.Fatal(err)
				}
				requireHostMove(t, site, publication.hub, "restored store", tc.first, tc.last)
			})

			t.Run("Portal", func(t *testing.T) {
				dir, site, _, publication := start()
				store, err := portalconfig.Open(t.TempDir(), portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = store.Close() })
				saved, err := store.ReplaceOperatorRecords(hostShellSection("0", hostMoveRecords(tc.first, tc.last)...))
				if err != nil {
					t.Fatal(err)
				}
				portalRuntime := &gatewayPortalConfigRuntime{store: store}
				callbacks := portalRuntime.callbacks(gatewaycore.DefaultConfig(), &gatewayRuntimeControl{hub: publication.hub}).OperatorRecords
				t.Cleanup(func() { portalRuntime.operators.close() })
				requireHostMove(t, site, publication.hub, "start", tc.first, tc.last)
				moved := hostMoveRecords(tc.movedFirst, tc.movedLast)
				restore, err := blockHostStore(dir)
				if err != nil {
					t.Fatal(err)
				}
				if saved, err = callbacks.Replace(ctx, hostShellSection(saved.Revision, moved...)); err != nil {
					t.Fatal(err)
				}
				opr27Await(t, callbacks, saved, slices.Repeat([]string{"waiting:" + portalOperatorPublicationFailed}, len(moved)))
				requireHostMove(t, site, publication.hub, "failed move", tc.first, tc.last)
				if err := restore(); err != nil {
					t.Fatal(err)
				}
				opr27Await(t, callbacks, saved, slices.Repeat([]string{"published:"}, len(moved)))
				requireHostMove(t, site, publication.hub, "restored store", tc.movedFirst, tc.movedLast)
			})
		})
	}
}

// A meter moves between the installation home, which the hub alone holds, and a
// granted home. While the set of the home that gives it up waits, both homes keep
// their records in either direction.
func TestHostPublicationMoveOfTheInstallationHomeWaitsInBothHomes(t *testing.T) {
	for name, homes := range map[string][2]semreg.AssetID{
		"from the installation home": {installationHome, hostMoveFirstHome},
		"to the installation home":   {hostMoveFirstHome, installationHome},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, from, to := context.Background(), homes[0], homes[1]
			site, publisher, publication := openOperatorHost(t, t.TempDir(), nil, hostMoveFirstHome)
			if err := publisher.DeclareHome(installationHome, operatorRecordPacks()...); err != nil {
				t.Fatal(err)
			}
			if err := publisher.bindHost(publication); err != nil {
				t.Fatal(err)
			}
			operators := &portalOperatorRecords{publisher: publisher, desired: map[semreg.AssetID]operatorAssetRecords{}, outcomes: map[semreg.AssetID]portalOperatorOutcome{}}
			snapshots := func() map[string]semreg.Snapshot {
				t.Helper()
				out := map[string]semreg.Snapshot{"host": hostHomeSnapshot(t, ctx, site, hostMoveFirstHome)}
				for _, home := range homes {
					view, err := publication.hub.Inspect(home)
					if err != nil {
						t.Fatal(err)
					}
					out["hub "+string(home)] = view.Snapshot
				}
				return out
			}
			require := func(what string, at, notAt semreg.AssetID) {
				t.Helper()
				held := snapshots()
				if here, there := hostResourceState(held["hub "+string(at)], hostMoveOneMeter), hostResourceState(held["hub "+string(notAt)], hostMoveOneMeter); here != semreg.ResourceCurrent || there == semreg.ResourceCurrent {
					t.Errorf("%s: in the hub the meter is %q at %s and %q at %s", what, here, at, there, notAt)
				}
				if current := hostResourceState(held["host"], hostMoveOneMeter) == semreg.ResourceCurrent; current != (at == hostMoveFirstHome) {
					t.Errorf("%s: in the host the meter is current=%v", what, current)
				}
			}
			meter := func(home semreg.AssetID) portalconfig.OperatorRecord {
				return hostShellAnchor(home, hostMoveOneMeter, "resource.meter", "synthetic-moving-one")
			}
			operators.apply(hostShellSection("1", meter(from)))
			require("start", from, to)
			before := snapshots()
			native := oprEvidence("oprtest.native-unobserved")
			operators.apply(hostShellSection("2", meter(to), portalconfig.OperatorRecord{Form: portalconfig.OperatorFormIdentityLink, Home: string(from),
				ResourceID: string(hostMoveOneMeter), BasisClass: string(semreg.RelationConfiguration), Native: &native}))
			operators.retry()
			require("waiting move", from, to)
			if after := snapshots(); !reflect.DeepEqual(after, before) {
				t.Errorf("the waiting move changed a home: %+v, was %+v", after, before)
			}
			for _, home := range homes {
				if outcome := operators.outcomes[home]; outcome.status != portalconfig.OperatorRecordWaiting || outcome.reason != portalOperatorNativeUnobserved {
					t.Errorf("the outcome of %s is %+v", home, outcome)
				}
			}
			operators.apply(hostShellSection("3", meter(to)))
			require("move without the link", to, from)
		})
	}
}

// A home whose startup set still waits receives a meter in a replacement, while
// the home that gives the meter up waits too. The startup watcher does not publish
// the receiving home by itself.
func TestHostPublicationStartupRetryDoesNotSplitAMove(t *testing.T) {
	_, publisher, publication := openOperatorHost(t, t.TempDir(), nil, hostMoveFirstHome, hostMoveLastHome)
	native := oprEvidence("oprtest.native-unobserved")
	link := func(home semreg.AssetID) portalconfig.OperatorRecord {
		return portalconfig.OperatorRecord{Form: portalconfig.OperatorFormIdentityLink, Home: string(home), ResourceID: string(hostMoveOneMeter), BasisClass: string(semreg.RelationConfiguration), Native: &native}
	}
	if err := publisher.Compose(portalOperatorAssetRecords(hostShellSection("1", append(hostMoveRecords("", hostMoveOneMeter), link(hostMoveFirstHome))...))); err != nil {
		t.Fatal(err)
	}
	operators := &portalOperatorRecords{publisher: publisher, desired: map[semreg.AssetID]operatorAssetRecords{
		hostMoveLastHome: {Asset: hostMoveLastHome},
	}, outcomes: map[semreg.AssetID]portalOperatorOutcome{}}
	operators.apply(hostShellSection("2", append(hostMoveRecords(hostMoveOneMeter, ""), link(hostMoveLastHome))...))
	if err := publisher.Retry(); err != nil {
		t.Fatal(err)
	}
	requireHubMove(t, publication.hub, "startup retry", "", hostMoveOneMeter)
	if pending := publisher.Pending(); !reflect.DeepEqual(pending, []semreg.AssetID{hostMoveFirstHome}) {
		t.Fatalf("pending=%v", pending)
	}
	operators.apply(hostShellSection("3", hostMoveRecords(hostMoveOneMeter, "")...))
	requireHubMove(t, publication.hub, "move without the link", hostMoveOneMeter, "")
	if pending := publisher.Pending(); len(pending) != 0 {
		t.Fatalf("pending=%v after the move", pending)
	}
}

// The second hub commit fails after the first. The host reader keeps the
// original placement during the decision, after refusal, and after reopening.
func TestHostPublicationFailedSecondHubCommitReturnsBothHomes(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		first, last           semreg.ResourceID
		movedFirst, movedLast semreg.ResourceID
	}{
		{"to the home that sorts last", hostMoveOneMeter, "", "", hostMoveOneMeter},
		{"to the home that sorts first", "", hostMoveOneMeter, hostMoveOneMeter, ""},
		{"exchange", hostMoveOneMeter, hostMoveOtherMeter, hostMoveOtherMeter, hostMoveOneMeter},
	} {
		for _, lasting := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/lasting=%v", tc.name, lasting), func(t *testing.T) {
				t.Parallel()
				ctx, dir := context.Background(), t.TempDir()
				homes := []semreg.AssetID{hostMoveFirstHome, hostMoveLastHome}
				site, publisher, publication := openOperatorHost(t, dir, nil, homes...)
				if err := publisher.bindHost(publication); err != nil {
					t.Fatal(err)
				}
				section := func(first, last semreg.ResourceID) map[semreg.AssetID]operatorAssetRecords {
					sets := map[semreg.AssetID]operatorAssetRecords{}
					for _, home := range homes {
						sets[home] = operatorAssetRecords{Asset: home, Audit: portalOperatorAudit(home, nil)}
					}
					for _, set := range portalOperatorAssetRecords(hostShellSection("1", hostMoveRecords(first, last)...)) {
						sets[set.Asset] = set
					}
					return sets
				}
				if held, err := publisher.moveRecords(section(tc.first, tc.last)); err != nil || len(held) != 0 {
					t.Fatalf("held=%v err=%v", held, err)
				}
				for home, set := range section(tc.first, tc.last) {
					if err := publisher.Set(home, set.Records, set.Audit); err != nil {
						t.Fatal(err)
					}
				}
				current := func(snapshot semreg.Snapshot) semreg.ResourceID {
					for _, id := range []semreg.ResourceID{hostMoveOneMeter, hostMoveOtherMeter} {
						if hostResourceState(snapshot, id) == semreg.ResourceCurrent {
							return id
						}
					}
					return ""
				}
				placed := func() (hub, host [2]semreg.ResourceID) {
					for i, home := range homes {
						view, err := publication.hub.Inspect(home)
						if err != nil {
							t.Error(err)
						}
						hub[i], host[i] = current(view.Snapshot), current(hostHomeSnapshot(t, ctx, site, home))
					}
					return hub, host
				}
				original, moved := [2]semreg.ResourceID{tc.first, tc.last}, [2]semreg.ResourceID{tc.movedFirst, tc.movedLast}
				// The provider's clock gives the second home's batch no time, so the hub
				// refuses it.
				var broken atomic.Bool
				broken.Store(true)
				refused, now := 0, publisher.now
				publisher.mu.Lock()
				publisher.now = func() (semreg.TimePoint, semreg.MonotonicPoint) {
					wall, mono := now()
					if !broken.Load() {
						return wall, mono
					}
					hub, host := placed()
					if refused == 0 && (hub == original || hub == moved) {
						return wall, mono
					}
					if host != original {
						t.Errorf("the host served %v during the hub decision, want %v", host, original)
					}
					refused++
					if !lasting {
						broken.Store(false)
					}
					return semreg.TimePoint{}, mono
				}
				publisher.mu.Unlock()
				held, err := publisher.moveRecords(section(tc.movedFirst, tc.movedLast))
				if err == nil || len(held) != 2 {
					t.Fatalf("held=%v err=%v", held, err)
				}
				publisher.mu.Lock()
				attempts := refused
				publisher.mu.Unlock()
				if attempts == 0 {
					t.Fatal("the hub did not refuse the second home; the case proves nothing")
				}
				if _, host := placed(); host != original {
					t.Fatalf("after the failure the host has %v, want %v", host, original)
				}
				if lasting {
					if hub, _ := placed(); hub == original {
						t.Fatal("the hub could return; the case proves nothing")
					}
					// Nothing else changes a home that still has to return.
					if held, _ := publisher.moveRecords(section(tc.movedFirst, tc.movedLast)); len(held) != 2 {
						t.Errorf("a move over a home that has to return holds %v", held)
					}
					for home, set := range section(tc.movedFirst, tc.movedLast) {
						if err := publisher.Set(home, set.Records, set.Audit); !errors.Is(err, errOperatorHostUnsettled) {
							t.Errorf("a set of %s, which has to return: %v", home, err)
						}
					}
					broken.Store(false)
					select {
					case <-publisher.settled:
					case <-time.After(10 * time.Second):
						t.Fatal("the homes did not return")
					}
				}
				requireHostMove(t, site, publication.hub, "returned homes", tc.first, tc.last)

				// The files as they are now are those of an interrupted process.
				if err := site.Close(ctx); err != nil {
					t.Fatal(err)
				}
				site = openOperatorSite(t, ctx, dir, nil, homes...)
				if _, host := placed(); host != original {
					t.Fatalf("after a restart the host has %v, want %v", host, original)
				}
			})
		}
	}
}

// A move that waits for a driver's binding completes in both homes once the
// driver publishes it, without another replacement.
func TestHostPublicationWaitingMoveCompletesAfterTheDriverPublishes(t *testing.T) {
	f := newOprFixture(t)
	ctx := context.Background()
	homes := []semreg.AssetID{oprDriverAsset, oprHomeAsset}
	site := openOperatorSite(t, ctx, t.TempDir(), nil, homes...)
	if err := f.publisher.bindHost(&hostPublication{site: site, hub: f.hub, source: operatorRecordSource, homes: homes, declarer: operatorRecordOwner}); err != nil {
		t.Fatal(err)
	}
	operators := &portalOperatorRecords{publisher: f.publisher, desired: map[semreg.AssetID]operatorAssetRecords{}, outcomes: map[semreg.AssetID]portalOperatorOutcome{}}
	require := func(what string, at, notAt semreg.AssetID) {
		t.Helper()
		for store, snapshot := range map[string]func(semreg.AssetID) semreg.Snapshot{
			"hub": func(home semreg.AssetID) semreg.Snapshot {
				view, err := f.hub.Inspect(home)
				if err != nil {
					t.Fatal(err)
				}
				return view.Snapshot
			},
			"host": func(home semreg.AssetID) semreg.Snapshot { return hostHomeSnapshot(t, ctx, site, home) },
		} {
			if here, there := hostResourceState(snapshot(at), oprArray), hostResourceState(snapshot(notAt), oprArray); here != semreg.ResourceCurrent || there == semreg.ResourceCurrent {
				t.Fatalf("%s: in the %s the array is %q at %s and %q at %s", what, store, here, at, there, notAt)
			}
		}
	}
	operators.apply(hostShellSection("1", hostShellAnchor(oprDriverAsset, oprArray, "resource.pv_array", "array-1")))
	require("start", oprDriverAsset, oprHomeAsset)
	native := oprEvidence("oprtest.native-late")
	operators.apply(hostShellSection("2", hostShellAnchor(oprHomeAsset, oprArray, "resource.pv_array", "array-1"),
		portalconfig.OperatorRecord{Form: portalconfig.OperatorFormIdentityLink, Home: string(oprDriverAsset), ResourceID: string(oprInverter), BasisClass: string(semreg.RelationConfiguration), Native: &native}))
	operators.retry()
	require("waiting move", oprDriverAsset, oprHomeAsset)
	if err := f.publishDriver(t, func(batch *semreg.PublicationBatch, current semreg.Snapshot) {
		late := current.Bindings[0]
		late.BindingID, late.NativeResource, late.Revision = "binding:synthetic-late", native, "1"
		link := current.IdentityLinks[0]
		link.BindingID, link.Revision = late.BindingID, "1"
		batch.BindingUpserts, batch.IdentityLinkUpserts = []semreg.NativeBinding{late}, []semreg.IdentityLink{link}
	}); err != nil {
		t.Fatal(err)
	}
	operators.retry()
	require("observed", oprHomeAsset, oprDriverAsset)
	if outcome := operators.outcomes[oprHomeAsset]; outcome.status != portalconfig.OperatorRecordPublished {
		t.Fatalf("the receiving home is %+v", outcome)
	}
}

// A start that finds two resources exchanged since an interrupted process takes
// both over in their new homes.
func TestHostPublicationTakesOverMovedResources(t *testing.T) {
	dir := t.TempDir()
	start := func(first, last semreg.ResourceID) (*host.Site, *hostPublication) {
		t.Helper()
		site, publisher, publication := openOperatorHost(t, dir, nil, hostMoveFirstHome, hostMoveLastHome)
		for home, id := range map[semreg.AssetID]semreg.ResourceID{hostMoveFirstHome: first, hostMoveLastHome: last} {
			if err := publisher.Set(home, hostTestMeters(id), operatorAudit{Declaration: m38Evidence().Digest}); err != nil {
				t.Fatal(err)
			}
		}
		if err := publisher.bindHost(publication); err != nil {
			t.Fatal(err)
		}
		return site, publication
	}
	site, publication := start(hostMoveOneMeter, hostMoveOtherMeter)
	requireHostMove(t, site, publication.hub, "first process", hostMoveOneMeter, hostMoveOtherMeter)
	if err := site.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	site, publication = start(hostMoveOtherMeter, hostMoveOneMeter)
	requireHostMove(t, site, publication.hub, "second process", hostMoveOtherMeter, hostMoveOneMeter)
}

// A recovered sample stays private when the real host store refuses its
// withdrawal. The normal startup path can serve the host once cleanup succeeds.
func TestHostPublicationStartupWithholdsRecoveredSampleWhenWithdrawalFails(t *testing.T) {
	ctx := context.Background()
	cfg := gatewaycore.DefaultConfig()
	dir := t.TempDir()
	cfg.RuntimeStatePath = filepath.Join(dir, "runtime_state.json")
	heating := m57ThermalPublication()
	const source = "source:synthetic-predecessor"
	grants := []host.HostPublicationGrant{{Source: source, Assets: []semreg.AssetID{heating.asset}}}
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := hub.AdmitSource(semhub.Admission{Source: source, Driver: "fixture.heating"})
	if err != nil {
		t.Fatal(err)
	}
	if err := heating.declare(hub, handle, "fixture.heating"); err != nil {
		t.Fatal(err)
	}
	original, err := host.Open(ctx, host.Config{StateDir: dir, HostPublicationGrants: grants})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = original.Close(ctx) })
	if err := original.Start(ctx); err != nil {
		t.Fatal(err)
	}
	publication := &hostPublication{site: original, hub: hub, source: source}
	owned, err := publication.open()
	if err != nil {
		t.Fatal(err)
	}
	heating.commit = func(tx *semhub.Tx) error { return publication.commit(owned, tx) }
	if err := heating.publish(hub, handle, m57Mode("heat")); err != nil {
		t.Fatal(err)
	}
	if err := writeHostPublicationNote(dir, grants); err != nil {
		t.Fatal(err)
	}
	if err := original.Close(ctx); err != nil {
		t.Fatal(err)
	}
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg, bindings: &managedSidecarBindings{}}
	t.Cleanup(func() { _ = shell.runShutdown(nil) })
	previous := gatewayProcessShellStepObserver
	t.Cleanup(func() { gatewayProcessShellStepObserver = previous })
	var restore func() error
	gatewayProcessShellStepObserver = func(step string) {
		if step != "acquire:host publications" {
			return
		}
		gatewayProcessShellStepObserver = previous
		held := hostHomeSnapshot(t, ctx, shell.semregHost.site, heating.asset)
		if len(held.Facts) != 1 || !hostSourceIsCurrent(held, source) {
			t.Fatalf("the private host did not recover the earlier sample: %+v", held.Facts)
		}
		if restore, err = blockHostStore(dir); err != nil {
			t.Fatal(err)
		}
	}
	if err := shell.acquireSemRegHost(nil); err == nil || !strings.Contains(err.Error(), "withdraw recovered publication") {
		t.Fatalf("startup with the failed withdrawal returned %v", err)
	}
	if restore == nil || shell.semregHost != nil || shell.bindings.host != nil {
		t.Fatal("startup exposed the host before the recovered sample could be withdrawn")
	}
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	if err := shell.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if err := shell.acquireSemRegHost(nil); err != nil {
		t.Fatal(err)
	}
	if held := hostHomeSnapshot(t, ctx, shell.bindings.host.site, heating.asset); len(held.Facts) != 0 || hostSourceIsCurrent(held, source) {
		t.Fatalf("recovered sample survived the successful startup: %+v", held.Facts)
	}
}

// The state that a running process leaves when it ends without a withdrawal is
// cleared by a next start under another instance identity, before that start
// publishes anything. If withdrawal fails, startup cannot attach the host to
// the serving surfaces.
func TestHostPublicationClearsTheSourceOfAnEarlierIdentity(t *testing.T) {
	const otherGUID = "7b0e2f4c-5d61-4a3b-9c82-1f6e0d9a4b57"
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	endpoint := newScriptedEndpoint(t, false)
	shell := startHostPublicationShell(t, state, root, endpoint)
	heating := publishShellHeating(t, shell)
	earlier := shell.heatingPublication.source
	// The files as they are now are those of an interrupted process.
	interrupted := t.TempDir()
	if err := os.CopyFS(interrupted, os.DirFS(filepath.Dir(state))); err != nil {
		t.Fatal(err)
	}
	if err := shell.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if err := shell.runtimeStateMgr.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The copy holds the earlier sample; without it the case proves nothing.
	probe := t.TempDir()
	if err := os.CopyFS(probe, os.DirFS(interrupted)); err != nil {
		t.Fatal(err)
	}
	opened, err := openGatewayHostWithRestore(context.Background(), filepath.Join(probe, "runtime_state.json"), nil, []host.HostPublicationGrant{{Source: earlier, Assets: []semreg.AssetID{heating.asset}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := opened.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if held := hostHomeSnapshot(t, context.Background(), opened.site, heating.asset); len(hostFactCandidates(held, m57ModeField)) != 1 || !hostSourceIsCurrent(held, earlier) {
		t.Fatalf("the interrupted state holds facts=%+v sources=%+v", held.Facts, held.Sources)
	}
	if err := opened.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	failing := t.TempDir()
	if err := os.CopyFS(failing, os.DirFS(interrupted)); err != nil {
		t.Fatal(err)
	}
	var restore func() error
	withheld := prepareHostPublicationShell(t, filepath.Join(failing, "runtime_state.json"), root, otherGUID, endpoint, func(shell *gatewayProcessShell) {
		shell.bindings = &managedSidecarBindings{}
		previous := gatewayProcessShellStepObserver
		t.Cleanup(func() { gatewayProcessShellStepObserver = previous })
		gatewayProcessShellStepObserver = func(step string) {
			if step != "acquire:host publications" {
				return
			}
			gatewayProcessShellStepObserver = previous
			waitRecoveryFixtureState(t, shell.ctx, shell.semregHost.site, heatingRef, life.ObservedRunning)
			if held := hostHomeSnapshot(t, shell.ctx, shell.semregHost.site, heating.asset); len(held.Facts) != 1 || !hostSourceIsCurrent(held, earlier) {
				t.Fatalf("the private host did not recover the earlier sample: %+v", held.Facts)
			}
			var err error
			if restore, err = blockHostStore(failing); err != nil {
				t.Fatal(err)
			}
		}
	})
	if err := withheld.acquireSemRegHost(nil); err == nil || !strings.Contains(err.Error(), "withdraw recovered publication") {
		t.Fatalf("the gateway started serving with failed heating cleanup: %v", err)
	}
	if restore == nil {
		t.Fatal("the store was not blocked; the case proves nothing")
	}
	if withheld.semregHost != nil || withheld.bindings.host != nil {
		t.Fatal("startup exposed the host containing the earlier sample")
	}
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	if err := withheld.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if err := withheld.runtimeStateMgr.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	recovered := startHostPublicationShellAs(t, filepath.Join(failing, "runtime_state.json"), root, otherGUID, endpoint)
	if held := hostHomeSnapshot(t, recovered.ctx, recovered.semregHost.site, heating.asset); len(held.Facts) != 0 || hostSourceIsCurrent(held, earlier) {
		t.Fatalf("after recovery the host still serves facts=%+v sources=%+v", held.Facts, held.Sources)
	}
	awaitConnectedCondition(t, recovered.ctx, "note without the earlier source", func() bool {
		noted, err := readHostPublicationNote(failing)
		return err == nil && len(grantedHomes(noted, recovered.heatingPublication.source)) == 1 && len(grantedHomes(noted, earlier)) == 0
	})
	publishShellHeating(t, recovered)
	if facts := hostFactCandidates(hostHomeSnapshot(t, context.Background(), recovered.semregHost.site, heating.asset), m57ModeField); len(facts) != 1 || *facts[0].Origin.SourceID != recovered.heatingPublication.source {
		t.Fatalf("after the recovery the host holds facts=%+v", facts)
	}
	if err := recovered.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if err := recovered.runtimeStateMgr.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	// A note that is missing or cannot be read names no source. The start finds the
	// earlier one in the host's recovery, and names it before it withdraws the sample.
	for what, content := range map[string]string{"missing": "", "no JSON": "{", "no grant": `[{"Source":"","Assets":null}]`} {
		malformed := t.TempDir()
		if err := os.CopyFS(malformed, os.DirFS(interrupted)); err != nil {
			t.Fatal(err)
		}
		note := filepath.Join(malformed, hostPublicationNote)
		damage := func() error { return os.WriteFile(note, []byte(content), 0o600) }
		if content == "" {
			damage = func() error { return os.Remove(note) }
		}
		if err := damage(); err != nil {
			t.Fatal(err)
		}
		reached := false
		next := startHostPublicationShellAs(t, filepath.Join(malformed, "runtime_state.json"), root, otherGUID, endpoint, func(shell *gatewayProcessShell) {
			previous := gatewayProcessShellStepObserver
			t.Cleanup(func() { gatewayProcessShellStepObserver = previous })
			gatewayProcessShellStepObserver = func(step string) {
				if step != "acquire:host publications" {
					return
				}
				gatewayProcessShellStepObserver, reached = previous, true
				if held := hostHomeSnapshot(t, context.Background(), shell.semregHost.site, heating.asset); len(held.Facts) != 1 || !hostSourceIsCurrent(held, earlier) {
					t.Errorf("%s: the host recovered no sample; the case proves nothing: %+v", what, held.Sources)
				}
				if noted, err := readHostPublicationNote(malformed); err != nil || !slices.Contains(grantedHomes(noted, earlier), heating.asset) {
					t.Errorf("%s: before the cleanup the note has %+v, err=%v", what, noted, err)
				}
			}
		})
		if !reached {
			t.Fatalf("%s: the cleanup was not reached; the case proves nothing", what)
		}
		if held := hostHomeSnapshot(t, context.Background(), next.semregHost.site, heating.asset); len(held.Facts) != 0 || hostSourceIsCurrent(held, earlier) {
			t.Errorf("%s: the earlier source is still live: facts=%+v sources=%+v", what, held.Facts, held.Sources)
		}
		if noted, err := readHostPublicationNote(malformed); err != nil || len(grantedHomes(noted, earlier)) != 0 || len(grantedHomes(noted, next.heatingPublication.source)) != 1 {
			t.Errorf("%s: after the cleanup the note has %+v, err=%v", what, noted, err)
		}
		if err := next.runShutdown(nil); err != nil {
			t.Fatal(err)
		}
		if err := next.runtimeStateMgr.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	}

	restarted := startHostPublicationShellAs(t, filepath.Join(interrupted, "runtime_state.json"), root, otherGUID, endpoint)
	if restarted.heatingPublication.source == earlier {
		t.Fatal("the other identity has the same source")
	}
	served := hostHomeSnapshot(t, context.Background(), restarted.semregHost.site, heating.asset)
	if len(served.Facts) != 0 || hostSourceIsCurrent(served, earlier) {
		t.Fatalf("the earlier source is still live: facts=%+v sources=%+v", served.Facts, served.Sources)
	}
	noted, err := readHostPublicationNote(interrupted)
	if err != nil {
		t.Fatal(err)
	}
	homes := []semreg.AssetID{heating.asset}
	if want := []host.HostPublicationGrant{{Source: restarted.heatingPublication.source, Assets: homes}}; !reflect.DeepEqual(noted, want) {
		t.Fatalf("noted=%+v, want %+v", noted, want)
	}

	// The other identity publishes a sample of the same subject.
	publishShellHeating(t, restarted)
	view, err := restarted.semanticHub.Inspect(heating.asset)
	if err != nil {
		t.Fatal(err)
	}
	for store, snapshot := range map[string]semreg.Snapshot{"hub": view.Snapshot, "host": hostHomeSnapshot(t, context.Background(), restarted.semregHost.site, heating.asset)} {
		facts := hostFactCandidates(snapshot, m57ModeField)
		if len(facts) != 1 || facts[0].Origin.SourceID == nil || *facts[0].Origin.SourceID != restarted.heatingPublication.source || hostSourceIsCurrent(snapshot, earlier) {
			t.Errorf("after the first sample of the other identity the %s holds facts=%+v sources=%+v", store, facts, snapshot.Sources)
		}
	}
}

func TestHostPublicationHeatingSuccessorRestoresTheWithdrawnSubject(t *testing.T) {
	ctx := context.Background()
	state := filepath.Join(t.TempDir(), "runtime_state.json")
	heating := m57ThermalPublication()
	heating.asset = gatewayInstanceAsset(heatingRef.Driver, heatingRef.Instance)
	subject := semreg.ResourceID(*heating.key(m57ModeField).Dimensions[0].Value.Text)
	first, err := primaryHeatingSourceID(rctlGUID)
	if err != nil {
		t.Fatal(err)
	}
	second, err := primaryHeatingSourceID("7b0e2f4c-5d61-4a3b-9c82-1f6e0d9a4b57")
	if err != nil {
		t.Fatal(err)
	}
	earlier, successor := semreg.SourceID(first), semreg.SourceID(second)
	open := func(sources ...semreg.SourceID) *gatewayHost {
		t.Helper()
		var grants []host.HostPublicationGrant
		for _, source := range sources {
			grants = append(grants, host.HostPublicationGrant{Source: source, Assets: []semreg.AssetID{heating.asset}})
		}
		opened, err := openGatewayHostWithRestore(ctx, state, nil, grants, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = opened.Close(ctx) })
		if err := opened.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return opened
	}
	publish := func(opened *gatewayHost, source semreg.SourceID, token string) (*semhub.Hub, error) {
		t.Helper()
		hub, err := semhub.New(semhub.Options{})
		if err != nil {
			t.Fatal(err)
		}
		publication := &hostPublication{site: opened.site, hub: hub, source: source, homes: []semreg.AssetID{heating.asset}}
		owned, err := publication.open()
		if err != nil {
			t.Fatal(err)
		}
		handle, err := hub.AdmitSource(semhub.Admission{Source: source, Driver: string(heatingRef.Driver)})
		if err != nil {
			t.Fatal(err)
		}
		owner := newOwnedHeatingPublication(hub, source, string(heatingRef.Driver), heatingRef, nil)
		if err := owner.declarer(handle)(heating.asset, source, []semreg.PackValidator{heating.validator}, func(semreg.Snapshot) error { return nil }); err != nil {
			t.Fatal(err)
		}
		heating.commit = func(tx *semhub.Tx) error { return heatingTransaction{Tx: tx, host: publication, owned: owned}.Commit() }
		return hub, heating.publish(hub, handle, m57Mode(token))
	}
	opened := open(earlier)
	if _, err := publish(opened, earlier, "heat"); err != nil {
		t.Fatal(err)
	}
	if err := opened.Close(ctx); err != nil {
		t.Fatal(err)
	}
	opened = open(earlier, successor)
	recovered := hostHomeSnapshot(t, ctx, opened.site, heating.asset)
	if len(hostFactCandidates(recovered, m57ModeField)) != 1 || !hostSourceIsCurrent(recovered, earlier) || hostResourceState(recovered, subject) != semreg.ResourceCurrent {
		t.Fatalf("restart did not recover the earlier subject and sample: %+v", recovered)
	}
	refusedHub, err := publish(opened, successor, "off")
	var refusal *semreg.Error
	if !errors.As(err, &refusal) || refusal.ID != semreg.DuplicateIdentity {
		t.Fatalf("publication before confirmed withdrawal returned %v", err)
	}
	refusedView, err := refusedHub.Inspect(heating.asset)
	if err != nil {
		t.Fatal(err)
	}
	if held := hostHomeSnapshot(t, ctx, opened.site, heating.asset); held.SnapshotID != recovered.SnapshotID || len(refusedView.Snapshot.Facts) != 0 {
		t.Fatal("the refused successor changed the accepted host cut or published in the hub")
	}
	old := &hostPublication{site: opened.site, source: earlier}
	if err := old.clear(); err != nil {
		t.Fatal(err)
	}
	withdrawn := hostHomeSnapshot(t, ctx, opened.site, heating.asset)
	if len(withdrawn.Facts) != 0 || hostSourceIsCurrent(withdrawn, earlier) || hostResourceState(withdrawn, subject) != semreg.ResourceWithdrawn {
		t.Fatalf("withdrawal did not leave the subject without a live sample: %+v", withdrawn)
	}
	hub, err := publish(opened, successor, "off")
	if err != nil {
		t.Fatal(err)
	}
	hostSnapshot := hostHomeSnapshot(t, ctx, opened.site, heating.asset)
	before, _ := oprResourceIn(withdrawn, subject)
	after, _ := oprResourceIn(hostSnapshot, subject)
	if after.State != semreg.ResourceCurrent || after.Kind != before.Kind || after.Revision != laterRevision(before.Revision, "1") ||
		after.Origin.SourceID == nil || *after.Origin.SourceID != successor {
		t.Fatalf("the successor did not restore the same subject: before=%+v after=%+v", before, after)
	}
	view, err := hub.Inspect(heating.asset)
	if err != nil {
		t.Fatal(err)
	}
	wantValue := m57Mode("off")[0].value
	for store, snapshot := range map[string]semreg.Snapshot{"host": hostSnapshot, "hub": view.Snapshot} {
		var current []semreg.SourceID
		for _, source := range snapshot.Sources {
			if source.State == semreg.SourceCurrent {
				current = append(current, source.SourceID)
			}
		}
		facts := hostFactCandidates(snapshot, m57ModeField)
		if !slices.Equal(current, []semreg.SourceID{successor}) || len(facts) != 1 || facts[0].Origin.SourceID == nil ||
			*facts[0].Origin.SourceID != successor || !reflect.DeepEqual(facts[0].Value, &wantValue) {
			t.Errorf("%s has current sources %v and samples %+v", store, current, facts)
		}
	}
}

// A heating batch that the host refuses takes its subject back: the home has no
// current source after a refused first batch, and an earlier accepted value
// keeps its subject after a later one.
func TestHostPublicationRefusalTakesTheSubjectBack(t *testing.T) {
	f := newHostPublicationFixture(t, &ownedHeatingTestInstance{})
	f.owner.mu.Lock()
	publication, owned := f.owner.host, f.owner.owned
	f.owner.mu.Unlock()
	f.heating.commit = nil // the hub alone
	if err := f.publishHeating("heat"); err != nil {
		t.Fatal(err)
	}
	view, err := f.owner.hub.Inspect(f.heating.asset)
	if err != nil {
		t.Fatal(err)
	}
	refused := view.Snapshot
	refused.IdentityLinks = slices.Clone(refused.IdentityLinks)
	for i := range refused.IdentityLinks {
		refused.IdentityLinks[i].State = semreg.LinkCandidate // a promoted fact needs a qualified link
	}
	refuse := func() semreg.Snapshot {
		t.Helper()
		if err := publication.publish(owned, f.heating.asset, refused); semreg.ErrorIdentifier(err) != semreg.IdentityNotQualified {
			t.Fatalf("the host did not refuse the batch: %v", err)
		}
		return hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
	}
	untouched := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
	served := refuse()
	if hostSourceIsCurrent(served, f.source) || hostSourceIsCurrent(served, heatingSubjectSource) || len(served.Facts) != 0 {
		t.Fatalf("a refused first batch left sources=%+v facts=%+v", served.Sources, served.Facts)
	}
	if !reflect.DeepEqual(served, untouched) {
		t.Fatalf("a refused first batch left sources=%+v resources=%+v", served.Sources, served.Resources)
	}
	if err := publication.publish(owned, f.heating.asset, view.Snapshot); err != nil {
		t.Fatal(err)
	}
	served = refuse()
	facts := hostFactCandidates(served, m57ModeField)
	if len(facts) != 1 {
		t.Fatalf("a refused later batch left facts=%+v", served.Facts)
	}
	subject := semreg.ResourceID(*facts[0].Key.Dimensions[0].Value.Text)
	if hostResourceState(served, subject) != semreg.ResourceCurrent {
		t.Fatalf("a refused later batch left the subject %q", hostResourceState(served, subject))
	}

	// A batch adds a fact of a second subject, read from another native resource.
	const second = hostSecondSubject
	withSecond := func(state semreg.LinkState) semreg.Snapshot { return withSecondSubject(view.Snapshot, state) }
	subjects := &hostPublication{source: f.source}
	before := subjects.records(served)
	if len(before.bindings) == 0 || len(before.resources) != 1 {
		t.Fatalf("the accepted subject has bindings=%+v resources=%+v", before.bindings, before.resources)
	}
	if err := publication.publish(owned, f.heating.asset, withSecond(semreg.LinkCandidate)); semreg.ErrorIdentifier(err) != semreg.IdentityNotQualified {
		t.Fatalf("the host did not refuse the second subject: %v", err)
	}
	accepted := served
	if served = hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset); !reflect.DeepEqual(served, accepted) {
		t.Fatalf("the refused second subject left resources=%+v, want %+v", served.Resources, accepted.Resources)
	}
	after := subjects.records(served)
	if !reflect.DeepEqual(after.bindings, before.bindings) || !reflect.DeepEqual(slices.Collect(maps.Keys(after.resources)), []semreg.ResourceID{subject}) {
		t.Fatalf("the refused second subject left bindings=%+v resources=%+v, want %+v and %s", after.bindings, after.resources, before.bindings, subject)
	}
	if facts := hostFactCandidates(served, m57ModeField); len(facts) != 1 {
		t.Fatalf("the refused second subject left facts=%+v", facts)
	}
	if err := publication.publish(owned, f.heating.asset, withSecond(semreg.LinkQualified)); err != nil {
		t.Fatal(err)
	}
	served = hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
	if len(hostFactCandidates(served, m57ModeField)) != 2 || hostResourceState(served, subject) != semreg.ResourceCurrent || hostResourceState(served, second) != semreg.ResourceCurrent {
		t.Fatalf("the accepted second subject gives facts=%+v resources=%+v", served.Facts, served.Resources)
	}
}

// A refused heating batch claims no name in its home: the host's snapshot stays as
// it was, and another granted source publishes the subject's name afterwards.
func TestHostPublicationRefusedSubjectClaimsNoName(t *testing.T) {
	evidence := []semreg.EvidenceRef{m38Evidence()}
	descriptor := semreg.SourceDescriptor{SourceID: hostTestLaterSource, ProtocolID: "synthetic.protocol", ProfileID: "synthetic.profile", ProfileVersion: "1",
		RegistryEvidence: evidence[0], StartedAt: hostWallPoint(time.Now()), State: semreg.SourceCurrent, Revision: "1"}
	for _, tc := range []struct {
		name string
		want semreg.ErrorID
		// taken is a record of the other source that the host holds first.
		taken bool
	}{{"unqualified link", semreg.IdentityNotQualified, false}, {"binding of another source", semreg.DuplicateIdentity, true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHostPublicationFixture(t, &ownedHeatingTestInstance{})
			f.owner.mu.Lock()
			publication, owned := f.owner.host, f.owner.owned
			f.owner.mu.Unlock()
			f.heating.commit = nil // the hub alone
			if err := f.publishHeating("heat"); err != nil {
				t.Fatal(err)
			}
			view, err := f.owner.hub.Inspect(f.heating.asset)
			if err != nil {
				t.Fatal(err)
			}
			wanted := view.Snapshot
			later, err := f.site.OpenOwnedPublication(f.ctx, hostTestLaterSource)
			if err != nil {
				t.Fatal(err)
			}
			batch := semreg.PublicationBatch{AssetID: f.heating.asset, SourceID: hostTestLaterSource, SourceUpserts: []semreg.SourceDescriptor{descriptor}}
			if tc.taken {
				first := batch
				first.BindingUpserts = []semreg.NativeBinding{{BindingID: wanted.Bindings[0].BindingID, AssetID: f.heating.asset, SourceID: hostTestLaterSource,
					NativeResource: evidence[0], State: semreg.BindingCurrent, Revision: "1"}}
				if err := later.Publish(f.ctx, first); err != nil {
					t.Fatal(err)
				}
				batch.SourceUpserts = nil
			} else {
				wanted.IdentityLinks = slices.Clone(wanted.IdentityLinks)
				for i := range wanted.IdentityLinks {
					wanted.IdentityLinks[i].State = semreg.LinkCandidate // a promoted fact needs a qualified link
				}
			}
			before := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
			if err := publication.publish(owned, f.heating.asset, wanted); semreg.ErrorIdentifier(err) != tc.want {
				t.Fatalf("the host did not refuse the batch: %v", err)
			}
			if after := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset); !reflect.DeepEqual(after, before) {
				t.Errorf("the refused batch left sources=%+v resources=%+v, want %+v and %+v", after.Sources, after.Resources, before.Sources, before.Resources)
			}
			subject := semreg.ResourceID(*hostFactCandidates(wanted, m57ModeField)[0].Key.Dimensions[0].Value.Text)
			slot := "synthetic-later"
			batch.ResourceUpserts = []semreg.Resource{{ResourceID: subject, Kind: "resource.meter", State: semreg.ResourceCurrent, Revision: "1",
				Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: evidence},
				Origin: semreg.OriginRef{OriginID: "origin:synthetic-later", Kind: semreg.OriginOperator, Evidence: evidence}}}
			if err := later.Publish(f.ctx, batch); err != nil {
				t.Errorf("another source cannot publish the name of the refused subject: %v", err)
			}
		})
	}
}

const hostSecondSubject = "m57-second-system"

// withSecondSubject adds a fact of a second subject, read from another native
// resource through a link in the given state.
func withSecondSubject(out semreg.Snapshot, state semreg.LinkState) semreg.Snapshot {
	binding, link, fact := out.Bindings[0], out.IdentityLinks[0], hostFactCandidates(out, m57ModeField)[0]
	id, text, native := binding.BindingID+"-second", hostSecondSubject, m57Evidence("second system")
	binding.BindingID, binding.NativeResource = id, native
	link.BindingID, link.State, link.Basis = id, state, []semreg.EvidenceRef{native}
	fact.CandidateID += "-second"
	fact.Key.Dimensions = []semreg.Dimension{{ID: fact.Key.Dimensions[0].ID, Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}}
	fact.BindingID, fact.Origin.BindingID, fact.Origin.OriginID = &id, &id, fact.Origin.OriginID+"-second"
	fact.Evidence, fact.Origin.Evidence = link.Basis, link.Basis
	out.Bindings = append(slices.Clone(out.Bindings), binding)
	out.IdentityLinks = append(slices.Clone(out.IdentityLinks), link)
	out.Facts = append(slices.Clone(out.Facts), semreg.FactEnvelope{Key: fact.Key, Candidates: []semreg.FactCandidate{fact}})
	return out
}

// A failed durable write leaves neither a new subject nor a reservation for
// its name, for a first publication and for an update.
func TestHostPublicationRefusedSubjectLeavesOnceTheStoreWorksAgain(t *testing.T) {
	for _, accepted := range []bool{false, true} {
		t.Run(fmt.Sprintf("accepted=%v", accepted), func(t *testing.T) {
			instance := &ownedHeatingTestInstance{}
			f := newHostPublicationFixture(t, instance)
			f.owner.mu.Lock()
			publication, owned := f.owner.host, f.owner.owned
			f.owner.mu.Unlock()
			if !accepted {
				f.heating.commit = nil
			}
			if err := f.publishHeating("heat"); err != nil {
				t.Fatal(err)
			}
			view, err := f.owner.hub.Inspect(f.heating.asset)
			if err != nil {
				t.Fatal(err)
			}
			wanted := view.Snapshot
			refused := semreg.ResourceID(*hostFactCandidates(wanted, m57ModeField)[0].Key.Dimensions[0].Value.Text)
			if accepted {
				wanted, refused = withSecondSubject(wanted, semreg.LinkQualified), hostSecondSubject
			}
			before := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
			staged, err := publication.stage(owned, map[semreg.AssetID]semreg.Snapshot{f.heating.asset: wanted})
			if err != nil || staged == nil {
				t.Fatalf("the subject and fact did not stage together: %v", err)
			}
			if now := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset); !reflect.DeepEqual(now, before) {
				t.Fatalf("staging changed the served state: resources=%+v facts=%+v", now.Resources, now.Facts)
			}
			restore, err := blockHostStore(instance.stateDir)
			if err != nil {
				t.Fatal(err)
			}
			if err := staged.Commit(f.ctx); err == nil {
				t.Fatal("the host accepted the subject and fact while its store was broken")
			}
			if now := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset); !reflect.DeepEqual(now, before) {
				t.Fatalf("the refused batch changed the served state: resources=%+v facts=%+v", now.Resources, now.Facts)
			}
			if err := restore(); err != nil {
				t.Fatal(err)
			}
			later, err := f.site.OpenOwnedPublication(f.ctx, hostTestLaterSource)
			if err != nil {
				t.Fatal(err)
			}
			evidence := []semreg.EvidenceRef{m38Evidence()}
			slot := "synthetic-later"
			batch := semreg.PublicationBatch{AssetID: f.heating.asset, SourceID: hostTestLaterSource,
				SourceUpserts: []semreg.SourceDescriptor{{SourceID: hostTestLaterSource, ProtocolID: "synthetic.protocol",
					ProfileID: "synthetic.profile", ProfileVersion: "1", RegistryEvidence: evidence[0], StartedAt: hostWallPoint(time.Now()),
					State: semreg.SourceCurrent, Revision: "1"}},
				ResourceUpserts: []semreg.Resource{{ResourceID: refused, Kind: "resource.meter", State: semreg.ResourceCurrent, Revision: "1",
					Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: evidence},
					Origin: semreg.OriginRef{OriginID: "origin:synthetic-later", Kind: semreg.OriginOperator, Evidence: evidence}}},
			}
			if err := later.Publish(f.ctx, batch); err != nil {
				t.Fatalf("another source could not claim the refused subject: %v", err)
			}
			now := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
			if hostResourceState(now, refused) != semreg.ResourceCurrent || !slices.EqualFunc(now.Facts, before.Facts, func(a, b semreg.FactEnvelope) bool { return reflect.DeepEqual(a, b) }) {
				t.Fatalf("claim changed accepted facts or did not publish the resource: resources=%+v facts=%+v", now.Resources, now.Facts)
			}
		})
	}
}

// blockHostStore makes every later write of the host's recovery file fail until
// the returned function runs.
func blockHostStore(stateDir string) (func() error, error) {
	locks, err := filepath.Glob(filepath.Join(stateDir, "lifecycle", "*.lock"))
	if err != nil || len(locks) != 1 {
		return nil, errors.Join(err, errors.New("the host has not exactly one lifecycle file"))
	}
	// The host writes its file through this temporary name.
	blocked := strings.TrimSuffix(locks[0], ".lock") + ".tmp"
	return func() error { return os.RemoveAll(blocked) }, os.MkdirAll(filepath.Join(blocked, "blocked"), 0o700)
}

// A stop whose withdrawal the host could not store leaves no sample once the
// store works again, although no later start or notification follows.
func TestHostPublicationStopWithdrawsOnceTheStoreWorksAgain(t *testing.T) {
	type block struct {
		undo func() error
		err  error
	}
	blocked := make(chan block, 1)
	var armed atomic.Bool
	instance := &ownedHeatingTestInstance{}
	instance.fenced = func() {
		if armed.CompareAndSwap(true, false) {
			undo, err := blockHostStore(instance.stateDir)
			blocked <- block{undo, err}
		}
	}
	f := newHostPublicationFixture(t, instance)
	f.publishAll(t)
	running := waitRecoveryFixtureState(t, f.ctx, f.site, heatingRef, life.ObservedRunning)
	armed.Store(true)
	requireRecoveryFixtureDecision(t, f.ctx, f.site, heatingRef, life.MethodStop, running.DesiredRevision)
	store := <-blocked
	if store.err != nil {
		t.Fatal(store.err)
	}
	// The last notification of the stop has been read. The host reports STOPPED
	// only after its store works again.
	awaitConnectedCondition(t, f.ctx, "end of the lifecycle notifications", func() bool {
		f.owner.mu.Lock()
		defer f.owner.mu.Unlock()
		return f.owner.start == life.NativeStart{} && len(f.owner.journal.Read(f.owner.cursor).Events) == 0
	})
	if facts := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset).Facts; len(facts) != 1 {
		t.Fatalf("the host stored the withdrawal; the case proves nothing: %+v", facts)
	}
	if err := store.undo(); err != nil {
		t.Fatal(err)
	}
	awaitConnectedCondition(t, f.ctx, "withdrawal of the stopped source", func() bool {
		served := hostHomeSnapshot(t, f.ctx, f.site, f.heating.asset)
		return len(served.Facts) == 0 && !hostSourceIsCurrent(served, f.source) && !hostSourceIsCurrent(served, heatingSubjectSource)
	})
	waitRecoveryFixtureState(t, f.ctx, f.site, heatingRef, life.ObservedStopped)
	if hostResourceState(hostHomeSnapshot(t, f.ctx, f.site, hostTestOperatorHome), hostTestOperatorMeter) != semreg.ResourceCurrent {
		t.Fatal("the withdrawal removed a record of another owner")
	}
}

const hostForeignMeter semreg.ResourceID = "resource:synthetic-foreign-meter"

// openSiteWithForeignMeter starts a host that grants the homes to the operator
// records and already holds a meter of another owner in a home of its own.
func openSiteWithForeignMeter(t *testing.T, ctx context.Context, homes ...semreg.AssetID) *host.Site {
	t.Helper()
	return openSiteWithForeignMeterIn(t, ctx, "asset:synthetic-foreign", homes...)
}

func openSiteWithForeignMeterIn(t *testing.T, ctx context.Context, foreignHome semreg.AssetID, homes ...semreg.AssetID) *host.Site {
	t.Helper()
	site, err := host.Open(ctx, host.Config{StateDir: t.TempDir(), HostPublicationGrants: []host.HostPublicationGrant{
		{Source: operatorRecordSource, Assets: homes}, {Source: hostTestInfrastructureSource, Assets: []semreg.AssetID{foreignHome}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = site.Close(ctx) })
	if err := site.Start(ctx); err != nil {
		t.Fatal(err)
	}
	publishHostForeignMeter(t, ctx, site, foreignHome)
	return site
}

func publishHostForeignMeter(t *testing.T, ctx context.Context, site *host.Site, foreignHome semreg.AssetID) {
	t.Helper()
	other, err := site.OpenOwnedPublication(ctx, hostTestInfrastructureSource)
	if err != nil {
		t.Fatal(err)
	}
	slot, evidence := "synthetic-foreign", []semreg.EvidenceRef{m38Evidence()}
	if err := other.Publish(ctx, semreg.PublicationBatch{AssetID: foreignHome, SourceID: hostTestInfrastructureSource,
		SourceUpserts: []semreg.SourceDescriptor{{SourceID: hostTestInfrastructureSource, ProtocolID: "synthetic.protocol", ProfileID: "synthetic.profile", ProfileVersion: "1",
			RegistryEvidence: evidence[0], StartedAt: hostWallPoint(time.Now()), State: semreg.SourceCurrent, Revision: "1"}},
		ResourceUpserts: []semreg.Resource{{ResourceID: hostForeignMeter, Kind: "resource.meter", State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: evidence},
			Origin: semreg.OriginRef{OriginID: "origin:synthetic-foreign", Kind: semreg.OriginOperator, Evidence: evidence}}},
	}); err != nil {
		t.Fatal(err)
	}
}

// A set that the host refuses when the configuration provider is bound at
// startup is served by neither store. The set of another home stays, and a
// corrected set is accepted.
func TestHostPublicationRefusedAtStartupIsInNeitherStore(t *testing.T) {
	ctx := context.Background()
	homes := []semreg.AssetID{hostMoveFirstHome, hostMoveLastHome}
	site := openSiteWithForeignMeter(t, ctx, homes...)
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	audit := operatorAudit{Declaration: m38Evidence().Digest}
	var sets []operatorAssetRecords
	for home, records := range map[semreg.AssetID]operatorRecords{hostMoveFirstHome: hostTestMeters(hostForeignMeter, hostMoveOneMeter), hostMoveLastHome: hostTestMeters(hostMoveOtherMeter)} {
		if err := publisher.DeclareHome(home, operatorRecordPacks()...); err != nil {
			t.Fatal(err)
		}
		sets = append(sets, operatorAssetRecords{Asset: home, Records: records, Audit: audit, ConfigurationOnly: true})
	}
	if err := publisher.Compose(sets); err != nil {
		t.Fatal(err)
	}
	err = publisher.bindHost(&hostPublication{site: site, hub: hub, source: operatorRecordSource, homes: homes, declarer: operatorRecordOwner})
	var refusal *semreg.Error
	if !errors.As(err, &refusal) || refusal.ID != semreg.DuplicateIdentity {
		t.Fatalf("binding a set with another owner's resource: %v", err)
	}
	requireHostMove(t, site, hub, "refused startup set", "", hostMoveOtherMeter)
	if err := publisher.Set(hostMoveFirstHome, hostTestMeters(hostMoveOneMeter), audit); err != nil {
		t.Fatal(err)
	}
	requireHostMove(t, site, hub, "corrected set", hostMoveOneMeter, hostMoveOtherMeter)
}

func TestHostPublicationRefusedStartupReplacementKeepsRecoveredRecords(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	home := hostMoveFirstHome
	const foreignHome semreg.AssetID = "asset:synthetic-foreign"
	site, publisher, publication := openOperatorHost(t, dir, nil, home)
	relation := oprInverterArray(oprArray)
	accepted := hostTestMeters(hostMoveOneMeter)
	accepted.Resources = append(accepted.Resources, operatorResource{ID: oprInverter, Kind: "resource.inverter", Class: semreg.AnchorEquipment, Slot: "inverter"}, oprArrayResource(oprArray, "array"))
	accepted.Relations = []operatorRelation{relation}
	acceptedAudit := oprAudit("accepted-before-restart")
	if err := publisher.Set(home, accepted, acceptedAudit); err != nil {
		t.Fatal(err)
	}
	if err := publisher.bindHost(publication); err != nil {
		t.Fatal(err)
	}
	before := hostHomeSnapshot(t, ctx, site, home)
	if err := site.Close(ctx); err != nil {
		t.Fatal(err)
	}

	site, err := host.Open(ctx, host.Config{StateDir: dir, HostPublicationGrants: []host.HostPublicationGrant{
		{Source: operatorRecordSource, Assets: []semreg.AssetID{home}},
		{Source: hostTestInfrastructureSource, Assets: []semreg.AssetID{foreignHome}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = site.Close(ctx) })
	if err := site.Start(ctx); err != nil {
		t.Fatal(err)
	}
	publishHostForeignMeter(t, ctx, site, foreignHome)
	if recovered := hostHomeSnapshot(t, ctx, site, home); len(recovered.Resources) != 3 || len(recovered.Relations) != 1 ||
		!reflect.DeepEqual(recovered.Resources, before.Resources) || !reflect.DeepEqual(recovered.Relations, before.Relations) {
		t.Fatalf("restart did not recover the accepted records: resources=%+v relations=%+v", recovered.Resources, recovered.Relations)
	}
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	publisher, err = operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.DeclareHome(home, operatorRecordPacks()...); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Compose([]operatorAssetRecords{{Asset: home, Records: hostTestMeters(hostMoveOneMeter, hostForeignMeter), Audit: oprAudit("refused-on-restart"), ConfigurationOnly: true}}); err != nil {
		t.Fatal(err)
	}
	err = publisher.bindHost(&hostPublication{site: site, hub: hub, source: operatorRecordSource, homes: []semreg.AssetID{home}, declarer: operatorRecordOwner})
	var refusal *semreg.Error
	if !errors.As(err, &refusal) || refusal.ID != semreg.DuplicateIdentity {
		t.Fatalf("binding a replacement containing another owner's resource: %v", err)
	}
	if after := hostHomeSnapshot(t, ctx, site, home); !reflect.DeepEqual(after.Resources, before.Resources) || !reflect.DeepEqual(after.Relations, before.Relations) {
		t.Errorf("the refused replacement changed the recovered host records: resources=%+v relations=%+v", after.Resources, after.Relations)
	}
	view, err := hub.Inspect(home)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range before.Resources {
		got, _ := oprResourceIn(view.Snapshot, want.ResourceID)
		got.Revision = want.Revision
		if !reflect.DeepEqual(got, want) {
			t.Errorf("the hub holds %+v, want the recovered record %+v", got, want)
		}
	}
	gotRelation, _ := oprRelationIn(view.Snapshot, relation)
	gotRelation.Revision = before.Relations[0].Revision
	if !reflect.DeepEqual(gotRelation, before.Relations[0]) {
		t.Errorf("the hub holds relation %+v, want the recovered relation %+v", gotRelation, before.Relations[0])
	}
	if hostResourceState(view.Snapshot, hostForeignMeter) == semreg.ResourceCurrent {
		t.Error("the hub serves the refused resource")
	}
	if err := publisher.Set(home, hostTestMeters(hostMoveOneMeter), acceptedAudit); err != nil {
		t.Fatal(err)
	}
	view, err = hub.Inspect(home)
	if err != nil {
		t.Fatal(err)
	}
	for store, snapshot := range map[string]semreg.Snapshot{"hub": view.Snapshot, "host": hostHomeSnapshot(t, ctx, site, home)} {
		if _, present := oprRelationIn(snapshot, relation); present || hostResourceState(snapshot, oprArray) != semreg.ResourceWithdrawn ||
			hostResourceState(snapshot, hostMoveOneMeter) != semreg.ResourceCurrent {
			t.Errorf("the %s did not apply the corrected replacement: resources=%+v relations=%+v", store, snapshot.Resources, snapshot.Relations)
		}
	}
}

func TestHostPublicationRefusedStartupMoveKeepsBothHomes(t *testing.T) {
	ctx := context.Background()
	const foreignHome semreg.AssetID = "asset:synthetic-foreign"
	const independentHome semreg.AssetID = "asset:independent"
	const independentMeter semreg.ResourceID = "resource:independent-meter"
	homes := []semreg.AssetID{hostMoveFirstHome, independentHome, hostMoveLastHome}
	for _, exchange := range []bool{false, true} {
		name := "move"
		var other semreg.ResourceID
		if exchange {
			name, other = "exchange", hostMoveOtherMeter
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			site, publisher, publication := openOperatorHost(t, dir, nil, homes...)
			before := hostShellSection("1", hostMoveRecords(hostMoveOneMeter, other)...)
			if err := publisher.Compose(portalOperatorAssetRecords(before)); err != nil {
				t.Fatal(err)
			}
			if err := publisher.bindHost(publication); err != nil {
				t.Fatal(err)
			}
			if err := site.Close(ctx); err != nil {
				t.Fatal(err)
			}

			site, err := host.Open(ctx, host.Config{StateDir: dir, HostPublicationGrants: []host.HostPublicationGrant{
				{Source: operatorRecordSource, Assets: homes},
				{Source: hostTestInfrastructureSource, Assets: []semreg.AssetID{foreignHome}},
			}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = site.Close(ctx) })
			if err := site.Start(ctx); err != nil {
				t.Fatal(err)
			}
			publishHostForeignMeter(t, ctx, site, foreignHome)
			currentHomes := homes
			if !exchange {
				currentHomes = homes[1:]
			}
			publisher, publication = startupOperatorRecordsFixture(t, site, currentHomes...)
			if !exchange {
				publication.earlier = []semreg.AssetID{hostMoveFirstHome}
			}
			declarations := append(hostMoveRecords(other, hostMoveOneMeter),
				hostShellAnchor(hostMoveLastHome, hostForeignMeter, "resource.meter", "foreign"),
				hostShellAnchor(independentHome, independentMeter, "resource.meter", "independent"))
			if err := publisher.prepareStartup(portalOperatorAssetRecords(hostShellSection("2", declarations...))); err != nil {
				t.Fatal(err)
			}
			var refusal *semreg.Error
			if err := publisher.bindHost(publication); !errors.As(err, &refusal) || refusal.ID != semreg.DuplicateIdentity {
				t.Fatalf("startup move refusal = %v", err)
			}
			requireOperatorStartupSettled(t, publisher)
			requireHostMove(t, site, publication.hub, "refused startup "+name, hostMoveOneMeter, other)
			for _, set := range portalOperatorAssetRecords(before) {
				view, err := publication.hub.Inspect(set.Asset)
				if err != nil {
					t.Fatal(err)
				}
				resource, _ := oprResourceIn(view.Snapshot, set.Records.Resources[0].ID)
				if !slices.Equal(resource.Origin.Evidence, []semreg.EvidenceRef{set.Audit.evidence()}) {
					t.Errorf("the hub changed the accepted audit in %s: %+v", set.Asset, resource.Origin.Evidence)
				}
			}
			view, err := publication.hub.Inspect(independentHome)
			if err != nil {
				t.Fatal(err)
			}
			for store, snapshot := range map[string]semreg.Snapshot{"hub": view.Snapshot, "host": hostHomeSnapshot(t, ctx, site, independentHome)} {
				if state := hostResourceState(snapshot, independentMeter); state != semreg.ResourceCurrent {
					t.Errorf("the %s has the independent meter as %q", store, state)
				}
			}
		})
	}
}

func TestHostPublicationRefusedAnchorKeepsAcceptedRecordsAcrossCleanRestart(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	homes := []semreg.AssetID{hostMoveFirstHome, hostMoveLastHome}
	const removed semreg.ResourceID = "resource:removed-meter"
	const added semreg.ResourceID = "resource:added-meter"
	original := hostMoveRecords(hostMoveOneMeter, hostMoveOtherMeter)
	original = append(original,
		hostShellAnchor(hostMoveFirstHome, oprInverter, "resource.inverter", "inverter"),
		hostShellAnchor(hostMoveFirstHome, oprArray, "resource.pv_array", "array"))
	relation := oprInverterArray(oprArray)
	original = append(original, portalconfig.OperatorRecord{Form: portalconfig.OperatorFormRelation, Home: string(hostMoveFirstHome), Definition: &relation.Definition, From: string(relation.From), To: string(relation.To)})
	originalSection := hostShellSection("1", original...)
	site, publisher, publication := openOperatorHost(t, dir, nil, homes...)
	withRemoved := hostShellSection("0", append(slices.Clone(original), hostShellAnchor(hostMoveFirstHome, removed, "resource.meter", "removed"))...)
	if err := publisher.Compose(portalOperatorAssetRecords(withRemoved)); err != nil {
		t.Fatal(err)
	}
	if err := publisher.bindHost(publication); err != nil {
		t.Fatal(err)
	}
	for _, set := range portalOperatorAssetRecords(originalSection) {
		if err := publisher.Set(set.Asset, set.Records, set.Audit); err != nil {
			t.Fatal(err)
		}
	}
	before := hostHomeSnapshot(t, ctx, site, hostMoveFirstHome)
	if len(before.Relations) != 1 || hostResourceState(before, removed) != semreg.ResourceWithdrawn {
		t.Fatalf("the initial section has no accepted relation or withdrawal: %+v", before)
	}
	// Use the process shell's clean host shutdown path.
	publisher.releaseHost()
	if err := site.Close(ctx); err != nil {
		t.Fatal(err)
	}

	site = openOperatorSite(t, ctx, dir, nil, homes...)
	changed := hostMoveRecords(hostMoveOneMeter, hostMoveOtherMeter)
	changed[0].Slot = "edited-slot"
	changed = append(changed, hostShellAnchor(hostMoveLastHome, added, "resource.meter", "added"))
	cfg := gatewaycore.DefaultConfig()
	cfg.PortalConfigRoot = t.TempDir()
	store, err := portalconfig.Open(cfg.PortalConfigRoot, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	section, err := store.ReplaceOperatorRecords(hostShellSection("0", changed...))
	if err != nil {
		t.Fatal(err)
	}
	cfg.HTTPAddr = ""
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg}
	if err := shell.acquireRunConfiguration(); err != nil {
		t.Fatal(err)
	}
	hub := shell.semanticHub
	for _, home := range homes {
		view, err := hub.Inspect(home)
		if err != nil {
			t.Fatal(err)
		}
		if len(view.Snapshot.Resources) != 0 || len(view.Snapshot.Relations) != 0 {
			t.Fatalf("preflight published records for %s before binding the recovered host", home)
		}
	}
	publisher, err = operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(publisher.releaseHost)
	publication = &hostPublication{site: site, hub: hub, source: operatorRecordSource, homes: publisher.hostHomes(), declarer: operatorRecordOwner}
	var refusal *semreg.Error
	if err := publisher.bindHost(publication); !errors.As(err, &refusal) || refusal.ID != semreg.IdentityDrift {
		t.Errorf("startup anchor refusal = %v", err)
	}
	requireOperatorStartupSettled(t, publisher)
	check := func() {
		t.Helper()
		for _, home := range homes {
			view, err := publication.hub.Inspect(home)
			if err != nil {
				t.Fatal(err)
			}
			for store, snapshot := range map[string]semreg.Snapshot{"hub": view.Snapshot, "host": hostHomeSnapshot(t, ctx, site, home)} {
				if home == hostMoveLastHome {
					for _, id := range []semreg.ResourceID{hostMoveOtherMeter, added} {
						if state := hostResourceState(snapshot, id); state != semreg.ResourceCurrent {
							t.Errorf("the %s has %s as %q in the unrelated home", store, id, state)
						}
					}
					continue
				}
				for _, want := range before.Resources {
					got, _ := oprResourceIn(snapshot, want.ResourceID)
					if want.State == semreg.ResourceWithdrawn {
						if got.State == semreg.ResourceCurrent {
							t.Errorf("the %s revived %s", store, want.ResourceID)
						}
						continue
					}
					got.Revision = want.Revision
					if !reflect.DeepEqual(got, want) {
						t.Errorf("the %s has %s as %q with anchor %+v, want the accepted record", store, want.ResourceID, got.State, got.Anchor)
					}
				}
				gotRelation, _ := oprRelationIn(snapshot, relation)
				gotRelation.Revision = before.Relations[0].Revision
				if !reflect.DeepEqual(gotRelation, before.Relations[0]) {
					t.Errorf("the %s lost the accepted relation: %+v", store, gotRelation)
				}
			}
		}
	}
	check()
	operators := &portalOperatorRecords{publisher: publisher, desired: map[semreg.AssetID]operatorAssetRecords{}, outcomes: map[semreg.AssetID]portalOperatorOutcome{}}
	operators.apply(section)
	if got := operators.outcomes[hostMoveFirstHome]; got.status != portalconfig.OperatorRecordRefused || got.reason != string(semreg.IdentityDrift) {
		t.Errorf("the Portal reports %+v for the anchor refusal", got)
	}
	if got := operators.outcomes[hostMoveLastHome]; got.status != portalconfig.OperatorRecordPublished {
		t.Errorf("the Portal reports %+v for the unrelated home", got)
	}
	check()
}

func startupOperatorRecordsFixture(t *testing.T, site *host.Site, homes ...semreg.AssetID) (*operatorRecordPublisher, *hostPublication) {
	t.Helper()
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	for _, home := range homes {
		if err := publisher.DeclareHome(home, operatorRecordPacks()...); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(publisher.releaseHost)
	return publisher, &hostPublication{site: site, hub: hub, source: operatorRecordSource, homes: homes, declarer: operatorRecordOwner}
}

func requireOperatorStartupSettled(t *testing.T, publisher *operatorRecordPublisher) {
	t.Helper()
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if publisher.settling != nil || len(publisher.startup) != 0 || len(publisher.returning) != 0 {
		t.Error("the refused startup configuration is still being reconciled")
	}
}

// A replacement that moves a meter and adds a resource of another driver to
// either home of the move is refused as a whole: the meter stays in its home,
// and both homes keep their records.
func TestHostPublicationRefusedMoveKeepsBothHomes(t *testing.T) {
	ctx := context.Background()
	store, err := portalconfig.Open(t.TempDir(), portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	homes := []semreg.AssetID{hostMoveFirstHome, hostMoveLastHome}
	site := openSiteWithForeignMeter(t, ctx, homes...)
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	for _, home := range homes {
		if err := publisher.DeclareHome(home, operatorRecordPacks()...); err != nil {
			t.Fatal(err)
		}
	}
	if err := publisher.bindHost(&hostPublication{site: site, hub: hub, source: operatorRecordSource, homes: homes, declarer: operatorRecordOwner}); err != nil {
		t.Fatal(err)
	}
	saved, err := store.ReplaceOperatorRecords(hostShellSection("0", hostMoveRecords(hostMoveOneMeter, hostMoveOtherMeter)...))
	if err != nil {
		t.Fatal(err)
	}
	portalRuntime := &gatewayPortalConfigRuntime{store: store}
	callbacks := portalRuntime.callbacks(gatewaycore.DefaultConfig(), &gatewayRuntimeControl{hub: hub}).OperatorRecords
	t.Cleanup(func() { portalRuntime.operators.close() })
	requireHostMove(t, site, hub, "start", hostMoveOneMeter, hostMoveOtherMeter)
	snapshots := func() map[string]semreg.SnapshotID {
		t.Helper()
		out := map[string]semreg.SnapshotID{}
		for _, home := range homes {
			view, err := hub.Inspect(home)
			if err != nil {
				t.Fatal(err)
			}
			out["hub "+string(home)], out["host "+string(home)] = view.Snapshot.SnapshotID, hostHomeSnapshot(t, ctx, site, home).SnapshotID
		}
		return out
	}
	before := snapshots()
	for what, records := range map[string][]portalconfig.OperatorRecord{
		"the home that gives the meter up": hostMoveRecords(hostForeignMeter, hostMoveOneMeter),
		"the home that receives the meter": append(hostMoveRecords("", hostMoveOneMeter), hostMoveRecords("", hostForeignMeter)...),
	} {
		if saved, err = callbacks.Replace(ctx, hostShellSection(saved.Revision, records...)); err != nil {
			t.Fatal(err)
		}
		opr27Await(t, callbacks, saved, slices.Repeat([]string{"refused:" + string(semreg.DuplicateIdentity)}, 2))
		if after := snapshots(); !maps.Equal(after, before) {
			t.Errorf("a replacement refused in %s changed a home: %v, was %v", what, after, before)
		}
		requireHostMove(t, site, hub, "refused in "+what, hostMoveOneMeter, hostMoveOtherMeter)
	}
	if saved, err = callbacks.Replace(ctx, hostShellSection(saved.Revision, hostMoveRecords("", hostMoveOneMeter)...)); err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, saved, []string{"published:"})
	requireHostMove(t, site, hub, "move without the other driver's resource", "", hostMoveOneMeter)
}

// A meter does not move into a home where the host holds a different meter of
// another owner with the same anchor. It stays in its home in both stores, and
// it moves once its anchor is free.
func TestHostPublicationMoveOntoATakenAnchorKeepsTheMeter(t *testing.T) {
	ctx := context.Background()
	homes := []semreg.AssetID{hostMoveFirstHome, hostMoveLastHome}
	site := openSiteWithForeignMeterIn(t, ctx, hostMoveLastHome, homes...)
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	for _, home := range homes {
		if err := publisher.DeclareHome(home, operatorRecordPacks()...); err != nil {
			t.Fatal(err)
		}
	}
	if err := publisher.bindHost(&hostPublication{site: site, hub: hub, source: operatorRecordSource, homes: homes, declarer: operatorRecordOwner}); err != nil {
		t.Fatal(err)
	}
	operators := &portalOperatorRecords{publisher: publisher, desired: map[semreg.AssetID]operatorAssetRecords{}, outcomes: map[semreg.AssetID]portalOperatorOutcome{}}
	require := func(what string, first, last, foreign semreg.ResourceState) {
		t.Helper()
		for home, want := range map[semreg.AssetID]semreg.ResourceState{hostMoveFirstHome: first, hostMoveLastHome: last} {
			view, err := hub.Inspect(home)
			if err != nil {
				t.Fatal(err)
			}
			for store, snapshot := range map[string]semreg.Snapshot{"hub": view.Snapshot, "host": hostHomeSnapshot(t, ctx, site, home)} {
				if state := hostResourceState(snapshot, hostMoveOneMeter); state != want {
					t.Errorf("%s: the meter is %q in %s of the %s, want %q", what, state, home, store, want)
				}
			}
		}
		if state := hostResourceState(hostHomeSnapshot(t, ctx, site, hostMoveLastHome), hostForeignMeter); state != foreign {
			t.Errorf("%s: the other owner's meter is %q", what, state)
		}
	}
	meter := func(home semreg.AssetID, slot string) portalconfig.OperatorRecord {
		return hostShellAnchor(home, hostMoveOneMeter, "resource.meter", slot)
	}
	operators.apply(hostShellSection("1", meter(hostMoveFirstHome, "synthetic-foreign")))
	require("start", semreg.ResourceCurrent, "", semreg.ResourceCurrent)
	operators.apply(hostShellSection("2", meter(hostMoveLastHome, "synthetic-foreign")))
	require("move onto a taken anchor", semreg.ResourceCurrent, "", semreg.ResourceCurrent)
	for _, home := range homes {
		if outcome := operators.outcomes[home]; outcome.status != portalconfig.OperatorRecordRefused || outcome.reason != string(semreg.DuplicateIdentity) {
			t.Errorf("the outcome of %s is %+v", home, outcome)
		}
	}
	operators.apply(hostShellSection("3", meter(hostMoveLastHome, "synthetic-free")))
	require("refused change to the anchor", semreg.ResourceCurrent, "", semreg.ResourceCurrent)
	for _, home := range homes {
		if outcome := operators.outcomes[home]; outcome.status != portalconfig.OperatorRecordRefused || outcome.reason != string(semreg.IdentityDrift) {
			t.Errorf("the outcome of an identity change in %s is %+v", home, outcome)
		}
	}
	foreign, err := site.OpenOwnedPublication(ctx, hostTestInfrastructureSource)
	if err != nil {
		t.Fatal(err)
	}
	if err := foreign.Withdraw(ctx); err != nil {
		t.Fatal(err)
	}
	operators.apply(hostShellSection("4", meter(hostMoveLastHome, "synthetic-foreign")))
	require("move after the anchor was released", semreg.ResourceWithdrawn, semreg.ResourceCurrent, semreg.ResourceWithdrawn)
}

// A deletion that the host could not store leaves the record in both stores, and
// the saved section completes it when it is submitted again.
func TestHostPublicationPortalDeletesOnceTheStoreWorksAgain(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	store, err := portalconfig.Open(t.TempDir(), portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	site, publisher, publication := openOperatorHost(t, dir, nil, hostMoveFirstHome, hostMoveLastHome)
	if err := publisher.bindHost(publication); err != nil {
		t.Fatal(err)
	}
	saved, err := store.ReplaceOperatorRecords(hostShellSection("0", hostMoveRecords(hostMoveOneMeter, hostMoveOtherMeter)...))
	if err != nil {
		t.Fatal(err)
	}
	portalRuntime := &gatewayPortalConfigRuntime{store: store}
	callbacks := portalRuntime.callbacks(gatewaycore.DefaultConfig(), &gatewayRuntimeControl{hub: publication.hub}).OperatorRecords
	t.Cleanup(func() { portalRuntime.operators.close() })
	requireHostMove(t, site, publication.hub, "start", hostMoveOneMeter, hostMoveOtherMeter)
	restore, err := blockHostStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if saved, err = callbacks.Replace(ctx, hostShellSection(saved.Revision, hostMoveRecords("", hostMoveOtherMeter)...)); err != nil {
		t.Fatal(err)
	}
	requireHostMove(t, site, publication.hub, "deletion that was not stored", hostMoveOneMeter, hostMoveOtherMeter)
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	if saved, err = callbacks.Replace(ctx, saved); err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, saved, []string{"published:"})
	requireHostMove(t, site, publication.hub, "resubmitted section", "", hostMoveOtherMeter)
}

// A process that does not get the host's lock leaves the note of the running
// one as it is, so the next owner still withdraws the records of that one.
func TestHostPublicationRefusedStartKeepsTheNote(t *testing.T) {
	state := filepath.Join(t.TempDir(), "runtime_state.json")
	configured := func(first, last semreg.ResourceID) string {
		t.Helper()
		root := t.TempDir()
		store, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if _, err := store.ReplaceOperatorRecords(hostShellSection("0", hostMoveRecords(first, last)...)); err != nil {
			t.Fatal(err)
		}
		return root
	}
	endpoint, other := newScriptedEndpoint(t, false), configured("", hostMoveOtherMeter)
	winner := startHostPublicationShell(t, state, configured(hostMoveOneMeter, ""), endpoint)
	noted, err := readHostPublicationNote(filepath.Dir(state))
	if err != nil || !reflect.DeepEqual(grantedHomes(noted, operatorRecordSource), []semreg.AssetID{hostMoveFirstHome}) {
		t.Fatalf("noted=%+v err=%v", noted, err)
	}
	cfg := gatewaycore.DefaultConfig()
	cfg.RuntimeStatePath, cfg.PortalConfigRoot = state, other
	refused := &gatewayProcessShell{ctx: winner.ctx, cfg: &cfg}
	if refused.semanticHub, err = preflightSemanticHub(cfg, false); err != nil {
		t.Fatal(err)
	}
	if err := refused.acquireSemRegHost(nil); err == nil {
		t.Error("a second process started on the locked state directory")
	}
	if err := refused.runShutdown(nil); err != nil {
		t.Error(err)
	}
	if now, err := readHostPublicationNote(filepath.Dir(state)); err != nil || !reflect.DeepEqual(now, noted) {
		t.Fatalf("the refused start left noted=%+v err=%v, want %+v", now, err, noted)
	}
	if got := hostResourceState(hostHomeSnapshot(t, winner.ctx, winner.semregHost.site, hostMoveFirstHome), hostMoveOneMeter); got != semreg.ResourceCurrent {
		t.Fatalf("the running process serves its record as %q", got)
	}
	// The files as they are now are those of an interrupted process.
	interrupted := t.TempDir()
	if err := os.CopyFS(interrupted, os.DirFS(filepath.Dir(state))); err != nil {
		t.Fatal(err)
	}
	if err := winner.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if err := winner.runtimeStateMgr.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	next := startHostPublicationShell(t, filepath.Join(interrupted, "runtime_state.json"), other, endpoint)
	if got := hostResourceState(hostHomeSnapshot(t, next.ctx, next.semregHost.site, hostMoveFirstHome), hostMoveOneMeter); got != semreg.ResourceWithdrawn {
		t.Errorf("the next owner serves the record of the interrupted process as %q", got)
	}
}

// A process that read the note before another one ran and ended opens its host
// with the homes of that one too.
func TestHostPublicationReadsTheNoteUnderTheLock(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	grant := func(home semreg.AssetID) []host.HostPublicationGrant {
		return []host.HostPublicationGrant{{Source: operatorRecordSource, Assets: []semreg.AssetID{home}}}
	}
	opens := 0
	opened, noted, err := openNotedGatewayHost(ctx, dir, grant(hostMoveLastHome), func(grants []host.HostPublicationGrant) (*gatewayHost, error) {
		if opens++; opens == 1 {
			site, publisher, publication := openOperatorHost(t, dir, nil, hostMoveFirstHome)
			if err := writeHostPublicationNote(dir, grant(hostMoveFirstHome)); err != nil {
				return nil, err
			}
			if err := publisher.bindHost(publication); err != nil {
				return nil, err
			}
			if err := publisher.Set(hostMoveFirstHome, hostTestMeters(hostMoveOneMeter), operatorAudit{Declaration: m38Evidence().Digest}); err != nil {
				return nil, err
			}
			// It ends without a withdrawal.
			if err := site.Close(ctx); err != nil {
				return nil, err
			}
		}
		return openGatewayHostWithRestore(ctx, filepath.Join(dir, "runtime_state.json"), nil, grants, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = opened.Close(ctx) })
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if opens != 2 || !reflect.DeepEqual(noted, grant(hostMoveFirstHome)) {
		t.Fatalf("opened %d times with the note %+v", opens, noted)
	}
	state := func() semreg.ResourceState {
		return hostResourceState(hostHomeSnapshot(t, ctx, opened.site, hostMoveFirstHome), hostMoveOneMeter)
	}
	if got := state(); got != semreg.ResourceCurrent {
		t.Fatalf("the ended process left its record as %q; the case proves nothing", got)
	}
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := operatorPublisherFor(hub)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.bindHost(&hostPublication{site: opened.site, hub: hub, source: operatorRecordSource, earlier: grantedHomes(noted, operatorRecordSource), declarer: operatorRecordOwner}); err != nil {
		t.Fatal(err)
	}
	if got := state(); got != semreg.ResourceWithdrawn {
		t.Fatalf("the record of the ended process is %q", got)
	}
}

// The first start has neither a note nor a journal, and opens its host once. A
// missing note beside a journal is looked up in the host's recovery.
func TestHostPublicationFirstStartOpensOnce(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	grants := []host.HostPublicationGrant{{Source: operatorRecordSource, Assets: []semreg.AssetID{hostMoveFirstHome}}}
	for i, want := range []struct {
		opens int
		noted []host.HostPublicationGrant
	}{{1, nil}, {2, grants}} {
		opens := 0
		opened, noted, err := openNotedGatewayHost(ctx, dir, nil, func(earlier []host.HostPublicationGrant) (*gatewayHost, error) {
			opens++
			return openGatewayHostWithRestore(ctx, filepath.Join(dir, "runtime_state.json"), nil, earlier, nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := opened.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if opens != want.opens || !reflect.DeepEqual(noted, want.noted) {
			t.Errorf("start %d: opened %d times with %+v, want %d times with %+v", i+1, opens, noted, want.opens, want.noted)
		}
		if i != 0 {
			continue
		}
		// A process publishes a record and ends without a withdrawal. Its note is lost.
		site, publisher, publication := openOperatorHost(t, dir, nil, hostMoveFirstHome)
		if err := publisher.bindHost(publication); err != nil {
			t.Fatal(err)
		}
		if err := publisher.Set(hostMoveFirstHome, hostTestMeters(hostMoveOneMeter), operatorAudit{Declaration: m38Evidence().Digest}); err != nil {
			t.Fatal(err)
		}
		if err := site.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// When neither the note nor the host's recovery can be read, no host opens and the
// note stays as it is. Here another process holds the recovery.
func TestHostPublicationWithoutKnownSourcesOpensNoHost(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	openOperatorSite(t, ctx, dir, nil, hostMoveFirstHome)
	path := filepath.Join(dir, hostPublicationNote)
	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	opened, _, err := openNotedGatewayHost(ctx, dir, nil, func(grants []host.HostPublicationGrant) (*gatewayHost, error) {
		return openGatewayHostWithRestore(ctx, filepath.Join(dir, "runtime_state.json"), nil, grants, nil)
	})
	if err == nil || opened != nil {
		t.Errorf("opened=%v err=%v", opened, err)
	}
	if content, err := os.ReadFile(path); err != nil || string(content) != "{" {
		t.Errorf("the note is %q, err=%v", content, err)
	}
}

// A process that ended without a withdrawal leaves its operator records in a
// home that the next start no longer configures. That start withdraws them, and
// a resource that moved is published in its new home.
func TestHostPublicationReleasesAHomeNoLongerConfigured(t *testing.T) {
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	store, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	saved, err := store.ReplaceOperatorRecords(hostShellSection("0", hostMoveRecords(hostMoveOneMeter, "")...))
	if err != nil {
		t.Fatal(err)
	}
	endpoint := newScriptedEndpoint(t, false)
	shell := startHostPublicationShell(t, state, root, endpoint)
	if got := hostResourceState(hostHomeSnapshot(t, shell.ctx, shell.semregHost.site, hostMoveFirstHome), hostMoveOneMeter); got != semreg.ResourceCurrent {
		t.Fatalf("the configured record is %q in the host", got)
	}
	// The files as they are now are those of an interrupted process.
	interrupted := []string{t.TempDir(), t.TempDir()}
	for _, dir := range interrupted {
		if err := os.CopyFS(dir, os.DirFS(filepath.Dir(state))); err != nil {
			t.Fatal(err)
		}
	}
	stop := func(shell *gatewayProcessShell) {
		t.Helper()
		if err := shell.runShutdown(nil); err != nil {
			t.Fatal(err)
		}
		if err := shell.runtimeStateMgr.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	stop(shell)
	for i, step := range []struct {
		what  string
		last  semreg.ResourceID
		state semreg.ResourceState
		homes []semreg.AssetID
	}{
		{"moved", hostMoveOneMeter, semreg.ResourceCurrent, []semreg.AssetID{hostMoveLastHome}},
		{"removed", "", "", nil},
	} {
		if saved, err = store.ReplaceOperatorRecords(hostShellSection(saved.Revision, hostMoveRecords("", step.last)...)); err != nil {
			t.Fatal(err)
		}
		restarted := startHostPublicationShell(t, filepath.Join(interrupted[i], "runtime_state.json"), root, endpoint)
		site := restarted.semregHost.site
		if got := hostResourceState(hostHomeSnapshot(t, restarted.ctx, site, hostMoveFirstHome), hostMoveOneMeter); got != semreg.ResourceWithdrawn {
			t.Errorf("%s: the record is %q in the home that is no longer configured", step.what, got)
		}
		if got := hostResourceState(hostHomeSnapshot(t, restarted.ctx, site, hostMoveLastHome), hostMoveOneMeter); got != step.state {
			t.Errorf("%s: the record is %q in its new home, want %q", step.what, got, step.state)
		}
		noted, err := readHostPublicationNote(interrupted[i])
		if err != nil {
			t.Fatal(err)
		}
		if homes := grantedHomes(noted, operatorRecordSource); !reflect.DeepEqual(homes, step.homes) {
			t.Errorf("%s: noted homes=%v, want %v", step.what, homes, step.homes)
		}
		stop(restarted)
	}
}

// A start that cannot withdraw a moved meter from the home that is no longer
// configured tries again. The meter reaches its new home in the same process
// once the store works, without another Portal submission.
func TestHostPublicationReleasesAHomeNoLongerConfiguredOnceTheStoreWorksAgain(t *testing.T) {
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	store, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	saved, err := store.ReplaceOperatorRecords(hostShellSection("0", hostMoveRecords(hostMoveOneMeter, "")...))
	if err != nil {
		t.Fatal(err)
	}
	endpoint := newScriptedEndpoint(t, false)
	shell := startHostPublicationShell(t, state, root, endpoint)
	// The files as they are now are those of an interrupted process.
	interrupted := t.TempDir()
	if err := os.CopyFS(interrupted, os.DirFS(filepath.Dir(state))); err != nil {
		t.Fatal(err)
	}
	if err := shell.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if err := shell.runtimeStateMgr.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if saved, err = store.ReplaceOperatorRecords(hostShellSection(saved.Revision, hostMoveRecords("", hostMoveOneMeter)...)); err != nil {
		t.Fatal(err)
	}
	var restore func() error
	restarted := startHostPublicationShellAs(t, filepath.Join(interrupted, "runtime_state.json"), root, rctlGUID, endpoint, func(shell *gatewayProcessShell) {
		previous := gatewayProcessShellStepObserver
		t.Cleanup(func() { gatewayProcessShellStepObserver = previous })
		gatewayProcessShellStepObserver = func(step string) {
			if step != "acquire:host publications" {
				return
			}
			gatewayProcessShellStepObserver = previous
			waitRecoveryFixtureState(t, shell.ctx, shell.semregHost.site, heatingRef, life.ObservedRunning)
			var err error
			if restore, err = blockHostStore(interrupted); err != nil {
				t.Fatal(err)
			}
		}
	})
	if restore == nil {
		t.Fatal("the store was not blocked; the case proves nothing")
	}
	portalRuntime := &gatewayPortalConfigRuntime{store: store}
	callbacks := portalRuntime.callbacks(*restarted.cfg, &gatewayRuntimeControl{hub: restarted.semanticHub}).OperatorRecords
	t.Cleanup(func() { portalRuntime.operators.close() })
	opr27Await(t, callbacks, saved, []string{"waiting:" + portalOperatorPublicationFailed})
	site := restarted.semregHost.site
	if got := hostResourceState(hostHomeSnapshot(t, restarted.ctx, site, hostMoveFirstHome), hostMoveOneMeter); got != semreg.ResourceCurrent {
		t.Fatalf("the earlier record is %q while the store is broken; the case proves nothing", got)
	}
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, saved, []string{"published:"})
	if was, now := hostResourceState(hostHomeSnapshot(t, restarted.ctx, site, hostMoveFirstHome), hostMoveOneMeter), hostResourceState(hostHomeSnapshot(t, restarted.ctx, site, hostMoveLastHome), hostMoveOneMeter); was != semreg.ResourceWithdrawn || now != semreg.ResourceCurrent {
		t.Fatalf("after the recovery the meter is %q in its earlier home and %q in its new one", was, now)
	}
}

// While the note cannot be written, the host receives no record that a later
// start could not withdraw. The hub serves the records, and a start under
// another identity finds no sample of the earlier one.
func TestHostPublicationWithoutANoteStaysInTheHub(t *testing.T) {
	const otherGUID = "7b0e2f4c-5d61-4a3b-9c82-1f6e0d9a4b57"
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	store, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := store.ReplaceOperatorRecords(hostShellSection("0", hostMoveRecords(hostMoveOneMeter, "")...)); err != nil {
		t.Fatal(err)
	}
	// A directory that is not empty takes the place of the note alone.
	if err := os.MkdirAll(filepath.Join(filepath.Dir(state), hostPublicationNote, "blocked"), 0o700); err != nil {
		t.Fatal(err)
	}
	endpoint := newScriptedEndpoint(t, false)
	shell := startHostPublicationShell(t, state, root, endpoint)
	heating := publishShellHeating(t, shell)
	earlier := shell.heatingPublication.source
	for home, inHub := range map[semreg.AssetID]func(semreg.Snapshot) bool{
		heating.asset:     func(s semreg.Snapshot) bool { return len(hostFactCandidates(s, m57ModeField)) == 1 },
		hostMoveFirstHome: func(s semreg.Snapshot) bool { return hostResourceState(s, hostMoveOneMeter) == semreg.ResourceCurrent },
	} {
		view, err := shell.semanticHub.Inspect(home)
		if err != nil {
			t.Fatal(err)
		}
		if !inHub(view.Snapshot) {
			t.Errorf("the hub does not serve the records of %s", home)
		}
		if held := hostHomeSnapshot(t, shell.ctx, shell.semregHost.site, home); len(held.Sources)+len(held.Facts)+len(held.Resources) != 0 {
			t.Errorf("the host received records of %s that no note names: %+v", home, held)
		}
	}
	interrupted := t.TempDir()
	if err := os.CopyFS(interrupted, os.DirFS(filepath.Dir(state))); err != nil {
		t.Fatal(err)
	}
	if err := shell.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if err := shell.runtimeStateMgr.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	restarted := startHostPublicationShellAs(t, filepath.Join(interrupted, "runtime_state.json"), root, otherGUID, endpoint)
	if served := hostHomeSnapshot(t, restarted.ctx, restarted.semregHost.site, heating.asset); len(served.Facts) != 0 || hostSourceIsCurrent(served, earlier) {
		t.Fatalf("the earlier source is live after the restart: facts=%+v sources=%+v", served.Facts, served.Sources)
	}
}

// The grants of a start cover each noted source and home once more.
func TestHostPublicationGrantsCoverEarlierHeating(t *testing.T) {
	grant := func(source semreg.SourceID, homes ...semreg.AssetID) host.HostPublicationGrant {
		return host.HostPublicationGrant{Source: source, Assets: homes}
	}
	now := []host.HostPublicationGrant{grant("source:now", "asset:now")}
	noted := []host.HostPublicationGrant{grant("source:earlier", "asset:now"), grant("source:now", "asset:earlier", "asset:now")}
	want := []host.HostPublicationGrant{grant("source:now", "asset:now", "asset:earlier"), noted[0]}
	if got := withEarlierGrants(now, noted); !reflect.DeepEqual(got, want) {
		t.Errorf("grants=%+v, want %+v", got, want)
	}
	if len(now[0].Assets) != 1 {
		t.Errorf("the grant of this start changed: %+v", now)
	}
	if got := withEarlierGrants(nil, noted); !reflect.DeepEqual(got, noted) {
		t.Errorf("without a heating instance: %+v", got)
	}
	unnoted := grant("source:unnoted", "asset:now")
	if got := notedGrants(append(slices.Clone(want), unnoted), noted); !reflect.DeepEqual(got, []host.HostPublicationGrant{want[0], noted[0]}) {
		t.Errorf("noted grants=%+v", got)
	}
}

// Records configured on the home the host keeps for itself stay in the hub, and
// the Portal can still change and withdraw them once the host is bound.
func TestHostPublicationPortalWithdrawsAnInstallationHomeRecord(t *testing.T) {
	root := t.TempDir()
	store, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	saved, err := store.ReplaceOperatorRecords(hostShellSection("0", hostShellAnchor(installationHome, hostTestOperatorMeter, "resource.meter", "synthetic-meter")))
	if err != nil {
		t.Fatal(err)
	}
	shell := startHostPublicationShell(t, filepath.Join(t.TempDir(), "runtime_state.json"), root, newScriptedEndpoint(t, false))
	portalRuntime := &gatewayPortalConfigRuntime{store: store}
	callbacks := portalRuntime.callbacks(*shell.cfg, &gatewayRuntimeControl{hub: shell.semanticHub}).OperatorRecords
	t.Cleanup(func() { portalRuntime.operators.close() })
	opr27Await(t, callbacks, saved, []string{"published:"})
	state := func(id semreg.ResourceID) semreg.ResourceState {
		t.Helper()
		view, err := shell.semanticHub.Inspect(installationHome)
		if err != nil {
			t.Fatal(err)
		}
		return hostResourceState(view.Snapshot, id)
	}
	if got := state(hostTestOperatorMeter); got != semreg.ResourceCurrent {
		t.Fatalf("the configured record is %q in the hub", got)
	}
	const second semreg.ResourceID = "resource:synthetic-second-meter"
	saved, err = callbacks.Replace(context.Background(), hostShellSection(saved.Revision, hostShellAnchor(installationHome, second, "resource.meter", "synthetic-second")))
	if err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, saved, []string{"published:"})
	if was, now := state(hostTestOperatorMeter), state(second); was != semreg.ResourceWithdrawn || now != semreg.ResourceCurrent {
		t.Fatalf("after the change the records are %q and %q", was, now)
	}
	if _, err = callbacks.Replace(context.Background(), hostShellSection(saved.Revision)); err != nil {
		t.Fatal(err)
	}
	if got := state(second); got != semreg.ResourceWithdrawn {
		t.Fatalf("the removed record is %q in the hub", got)
	}
}
