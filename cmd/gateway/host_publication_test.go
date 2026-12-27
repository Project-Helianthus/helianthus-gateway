package main

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"path/filepath"
	"reflect"
	"strings"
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
	source, err := primaryHeatingSourceID(rctlGUID)
	if err != nil {
		t.Fatal(err)
	}
	f := &hostPublicationFixture{source: semreg.SourceID(source), heating: m57ThermalPublication(), infrastructure: slotStartInfrastructure()}
	homes := map[semreg.SourceID]semreg.AssetID{f.source: f.heating.asset, hostTestInfrastructureSource: f.infrastructure.asset(), operatorRecordSource: hostTestOperatorHome}
	var grants []host.HostPublicationGrant
	for source, home := range homes {
		grants = append(grants, host.HostPublicationGrant{Source: source, Assets: []semreg.AssetID{home}})
	}
	f.ctx, f.site, f.owner = startOwnedHeatingTestWithGrants(t, grants, instances...)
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
	for name, tc := range map[string]struct {
		source    semreg.SourceID
		instances []gatewayHostInstance
		homes     []semreg.AssetID
		want      []host.HostPublicationGrant
	}{
		"default home":      {source, []gatewayHostInstance{heating}, nil, []host.HostPublicationGrant{{Source: source, Assets: []semreg.AssetID{gatewayInstanceAsset(heatingRef.Driver, heatingRef.Instance)}}}},
		"configured home":   {source, []gatewayHostInstance{other, configured}, homes, []host.HostPublicationGrant{{Source: source, Assets: []semreg.AssetID{"asset:synthetic-heating"}}, operator}},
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
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	cfg := gatewaycore.DefaultConfig()
	cfg.RuntimeStatePath, cfg.PortalConfigRoot = state, root
	cfg.TransportConfig.Protocol, cfg.TransportConfig.Network = gatewaycore.TransportENH, "tcp"
	cfg.TransportConfig.Address, cfg.TransportConfig.Dial = endpoint.bound(), nil
	cfg.TransportConfig.DialTimeout = time.Second
	cfg.ScanSource, cfg.InstanceGUID = 49, rctlGUID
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
	if shell.semanticHub, err = preflightSemanticHub(cfg); err != nil {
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
	if err := shell.acquireSemRegHost(nil); err != nil {
		t.Fatal(err)
	}
	return shell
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
	waitRecoveryFixtureState(t, shell.ctx, site, heatingRef, life.ObservedRunning)

	// The instance's own admission issues the authority the test publishes with.
	publication := shell.heatingPublication
	var handle *semhub.Handle
	awaitConnectedCondition(t, shell.ctx, "heating publication authority", func() bool {
		publication.mu.Lock()
		start := publication.start
		publication.mu.Unlock()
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
	if !strings.Contains(scrape, string(m57ModeField)) || metrics.text(shell.ctx) != scrape {
		t.Fatalf("the scrape changed with the host reads bound:\n%s\nwas:\n%s", metrics.text(shell.ctx), scrape)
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
