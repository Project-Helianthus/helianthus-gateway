package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

type operatorStationFactory struct {
	gatewayHostTestFactory
	initial semreg.PublicationBatch
}

func (f *operatorStationFactory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return f, nil
}

func (f *operatorStationFactory) Start(ctx context.Context, session driver.Session) error {
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	if err := tx.Stage(f.initial); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (*operatorStationFactory) FenceWithdrawal() {}
func (*operatorStationFactory) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

func operatorStationFixture() (semreg.PublicationBatch, semreg.ResourceID, []semreg.ResourceID) {
	const station semreg.ResourceID = "resource:station-fixture"
	children := []semreg.ResourceID{"resource:station-fixture:evse-a", "resource:station-fixture:evse-b"}
	batch := semreg.PublicationBatch{SourceUpserts: []semreg.SourceDescriptor{{
		ProtocolID: "protocol.fixture", ProfileID: "profile.fixture", ProfileVersion: "1",
		RegistryEvidence: oraEvidence("oratest.registry", string(station)), StartedAt: surfaceTime(time.Now()),
		State: semreg.SourceCurrent, Revision: "1",
	}}}
	for _, id := range append([]semreg.ResourceID{station}, children...) {
		kind, class := semreg.DefinitionID("resource.charging_station"), semreg.AnchorEquipment
		var parent *semreg.ResourceID
		if id != station {
			kind, class, parent = "resource.evse", semreg.AnchorComponent, new(semreg.ResourceID)
			*parent = station
		}
		slot := string(id)
		evidence := []semreg.EvidenceRef{oraEvidence("oratest.station_endpoint", slot)}
		binding := semreg.NativeBindingID("binding:" + id)
		batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{
			ResourceID: id, Kind: kind, State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Parent: parent, Slot: &slot, Evidence: evidence},
			Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:" + id), Kind: semreg.OriginOperator, Evidence: evidence},
		})
		batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{BindingID: binding, NativeResource: evidence[0], State: semreg.BindingCurrent, Revision: "1"})
		batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{BindingID: binding, Resource: &id, State: semreg.LinkQualified, Basis: evidence, Revision: "1"})
	}
	return batch, station, children
}

func TestOperatorRecordHostedStationRelation(t *testing.T) {
	ctx := t.Context()
	const home semreg.AssetID = "asset:station-fixture"
	ref := life.Ref{Driver: "station.fixture", Instance: "station"}
	batch, station, children := operatorStationFixture()
	factory := &operatorStationFactory{gatewayHostTestFactory: gatewayHostTestFactory{kind: ref.Driver}, initial: batch}
	definition := oraEVSEDefinition("evse.relation.asset_evse")
	record := func(child semreg.ResourceID) portalconfig.OperatorRecord {
		return portalconfig.OperatorRecord{Form: "relation", Home: string(home), Definition: &definition, From: string(station), To: string(child), BasisClass: "configuration"}
	}
	section := hostShellSection("1", record(children[0]), record(children[1]))
	config := gatewaycore.DefaultConfig()
	config.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime-state.json")
	config.PortalConfigRoot = t.TempDir()
	data, err := json.Marshal(section)
	energyPeerRequire(t, err)
	oprWriteSection(t, config.PortalConfigRoot, string(data))
	hub, err := preflightSemanticHub(config, true)
	energyPeerRequire(t, err)
	publisher, err := operatorPublisherFor(hub)
	energyPeerRequire(t, err)
	if homes := publisher.hostHomes(); len(homes) != 0 {
		t.Fatalf("the pending declaration supplied a grant for %v", homes)
	}
	// Supply the explicit authority through the host's typed grant API.
	grants := []host.HostPublicationGrant{{Source: operatorRecordSource, Assets: []semreg.AssetID{home}}}
	opened, err := openGatewayHostWithRestore(ctx, config.RuntimeStatePath, []gatewayHostInstance{
		{Kind: string(ref.Driver), Instance: string(ref.Instance), Enabled: true, asset: string(home)},
	}, grants, nil, factory)
	energyPeerRequire(t, err)
	t.Cleanup(func() {
		publisher.releaseHost()
		energyPeerRequire(t, opened.Close(context.Background()))
	})
	energyPeerRequire(t, opened.Start(ctx))
	energyPeerRequire(t, opened.site.WaitInitial(ctx))
	status, err := opened.site.Snapshot(ref)
	energyPeerRequire(t, err)
	if status.ObservedState != life.ObservedRunning {
		t.Fatalf("station was not admitted: %+v", status)
	}
	shell := &gatewayProcessShell{ctx: ctx, cfg: &config, semanticHub: hub}
	energyPeerRequire(t, shell.publishThroughHost(opened, publisher, "", grants, nil))
	energyPeerRequire(t, publisher.composeUnhostedStartup())
	if _, err := hub.Inspect(home); !errors.Is(err, semhub.ErrUnknownAsset) {
		t.Fatalf("legacy hub lookup = %v, want unknown asset", err)
	}
	read := func() semreg.Snapshot { return hostHomeSnapshot(t, ctx, opened.site, home) }
	wantAudit := portalOperatorAudit(home, section.Records)
	deadline := time.Now().Add(2 * time.Second)
	for len(read().Relations) != 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	snapshot := read()
	if parent, ok := oprResourceIn(snapshot, station); !ok || parent.Kind != "resource.charging_station" || parent.State != semreg.ResourceCurrent {
		t.Fatalf("hosted station = %+v, present=%t", parent, ok)
	}
	for i, child := range children {
		resource, ok := oprResourceIn(snapshot, child)
		if !ok || resource.Kind != "resource.evse" || resource.State != semreg.ResourceCurrent || resource.Anchor.Parent == nil || *resource.Anchor.Parent != station {
			t.Fatalf("hosted endpoint %s = %+v, present=%t", child, resource, ok)
		}
		binding := snapshot.Bindings
		link := batch.IdentityLinkUpserts[i+1]
		if !slices.ContainsFunc(binding, func(b semreg.NativeBinding) bool {
			return b.NativeResource == batch.BindingUpserts[i+1].NativeResource && b.State == semreg.BindingCurrent &&
				slices.ContainsFunc(snapshot.IdentityLinks, func(held semreg.IdentityLink) bool {
					return held.BindingID == b.BindingID && held.State == semreg.LinkQualified && held.Resource != nil && *held.Resource == *link.Resource
				})
		}) {
			t.Fatalf("endpoint %s has no qualified link to its acquired binding", child)
		}
	}
	for _, child := range children {
		relation, ok := oprRelationIn(snapshot, operatorRelation{Definition: definition, From: station, To: child})
		if !ok || relation.BasisClass != semreg.RelationConfiguration || relation.State != semreg.LinkQualified || !slices.Equal(relation.Basis, []semreg.EvidenceRef{wantAudit.evidence()}) {
			t.Fatalf("hosted station relation to %s = %+v, present=%t (pending=%v, failures=%v)", child, relation, ok, publisher.Pending(), publisher.Failures())
		}
	}
	opaque := hostShellSection("2", record(children[1]))
	updated := portalOperatorAssetRecords(opaque)[0]
	energyPeerRequire(t, publisher.Set(home, updated.Records, updated.Audit))
	if relations := read().Relations; len(relations) != 1 || relations[0].To != children[1] {
		t.Fatalf("replacement has relations %+v", relations)
	}
	energyPeerRequire(t, publisher.Set(home, operatorRecords{}, portalOperatorAudit(home, nil)))
	snapshot = read()
	if len(snapshot.Relations) != 0 || hostResourceState(snapshot, station) != semreg.ResourceCurrent {
		t.Fatalf("withdrawal changed driver ownership or kept relations: resources=%+v relations=%+v", snapshot.Resources, snapshot.Relations)
	}
}

const (
	stationKind        driver.DriverKind  = "station.fixture"
	stationSiblingKind driver.DriverKind  = "station.sibling"
	stationKey         driver.InstanceKey = "station"
	stationHome        semreg.AssetID     = "asset:station-home"
	stationSiblingHome semreg.AssetID     = "asset:station-sibling-home"
)

var stationRef = life.Ref{Driver: stationKind, Instance: stationKey}

// hostedStations is a synthetic driver of two kinds. Both can run an instance
// with the same key and publish the same slots. Each publication goes through
// the managed session of the instance's current attempt.
type hostedStations struct {
	mu       sync.Mutex
	initial  map[driver.DriverKind][]string
	sessions map[driver.DriverKind]driver.Session
}

type hostedStation struct {
	stations *hostedStations
	kind     driver.DriverKind
}

func newHostedStations(slots ...string) *hostedStations {
	return &hostedStations{initial: map[driver.DriverKind][]string{stationKind: slots, stationSiblingKind: slots}, sessions: map[driver.DriverKind]driver.Session{}}
}

func (*hostedStations) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{stationKind, stationSiblingKind}}
}

func (*hostedStations) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	var kind driver.DriverKind
	if err := json.Unmarshal(config.Options, &kind); err != nil || !config.Enabled {
		return nil, err
	}
	return []driver.InstancePlan{{Driver: kind, Instance: driver.InstanceKey(config.Instance)}}, nil
}

func (s *hostedStations) Construct(_ context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	return &hostedStation{stations: s, kind: plan.Driver}, nil
}

func (i *hostedStation) Start(ctx context.Context, session driver.Session) error {
	i.stations.mu.Lock()
	i.stations.sessions[i.kind] = session
	slots := i.stations.initial[i.kind]
	i.stations.mu.Unlock()
	if len(slots) == 0 {
		return nil
	}
	return i.stations.publish(ctx, i.kind, semreg.ResourceCurrent, slots...)
}

func (*hostedStation) FenceWithdrawal() {}

func (*hostedStation) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

func stationResource(kind driver.DriverKind, slot string) semreg.ResourceID {
	return semreg.ResourceID("resource:" + string(kind) + ":" + slot)
}

// publish acquires the slots of one instance. A slot that starts with "station"
// is a charging station, and "station/evse" an EVSE below that station.
func (s *hostedStations) publish(ctx context.Context, kind driver.DriverKind, state semreg.ResourceState, slots ...string) error {
	s.mu.Lock()
	session := s.sessions[kind]
	s.mu.Unlock()
	cut, err := session.SemanticInput().Capture(ctx, driver.Filter{})
	if err != nil {
		return err
	}
	revision := func(id semreg.ResourceID) semreg.Uint64 {
		for _, snapshot := range cut.Snapshots {
			if held, ok := oprResourceIn(snapshot, id); ok {
				return laterRevision(held.Revision, "1")
			}
		}
		return "1"
	}
	batch, err := session.Prepare(func(batch *semreg.PublicationBatch) {
		source, epoch := batch.SourceID, batch.SourceEpochID
		registry := oraEvidence("oratest.registry", string(kind))
		described := slices.ContainsFunc(cut.Snapshots, func(snapshot semreg.Snapshot) bool {
			return slices.ContainsFunc(snapshot.Sources, func(held semreg.SourceDescriptor) bool { return held.SourceID == source && held.SourceEpochID == epoch })
		})
		descriptors := []semreg.SourceDescriptor{{SourceID: source, SourceEpochID: epoch, ProtocolID: "protocol.fixture", ProfileID: "profile.fixture",
			ProfileVersion: "1", RegistryEvidence: registry, StartedAt: surfaceTime(time.Now()), State: semreg.SourceCurrent, Revision: "1"}}
		if !described {
			batch.SourceUpserts = descriptors
		}
		for _, slot := range slots {
			id, binding := stationResource(kind, slot), semreg.NativeBindingID("binding:"+string(kind)+":"+slot)
			native := []semreg.EvidenceRef{oraEvidence("oratest.station_endpoint", string(id))}
			resource := semreg.Resource{ResourceID: id, Kind: "resource.charging_station", State: state, Revision: revision(id),
				Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorNativeSlot, Slot: &slot, Evidence: native},
				Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:" + id), Kind: semreg.OriginNativeObservation, SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: native}}
			if parent, _, below := strings.Cut(slot, "/"); below {
				station := stationResource(kind, parent)
				resource.Kind, resource.Anchor.Class, resource.Anchor.Parent = "resource.evse", semreg.AnchorComponent, &station
			}
			batch.ResourceUpserts = append(batch.ResourceUpserts, resource)
			batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{BindingID: binding, AssetID: batch.AssetID, SourceID: source, SourceEpochID: epoch,
				DriverGeneration: batch.DriverGeneration, NativeResource: native[0], State: semreg.BindingCurrent, Revision: "1"})
			batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{BindingID: binding, AssetID: batch.AssetID, Resource: &id,
				State: semreg.LinkQualified, Basis: native, Revision: "1"})
		}
		slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return strings.Compare(string(a.ResourceID), string(b.ResourceID)) })
		slices.SortFunc(batch.BindingUpserts, func(a, b semreg.NativeBinding) int {
			return strings.Compare(string(a.BindingID), string(b.BindingID))
		})
		slices.SortFunc(batch.IdentityLinkUpserts, func(a, b semreg.IdentityLink) int {
			return strings.Compare(string(a.BindingID), string(b.BindingID))
		})
	})
	if err != nil {
		return err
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

// hostedStationProcess is one gateway process with the synthetic instances,
// composed by the production startup of the shell.
type hostedStationProcess struct {
	shell     *gatewayProcessShell
	callbacks *portal.ConfigOperatorRecords
	stop      func()
}

func stationInstances() []gatewayHostInstance {
	var out []gatewayHostInstance
	for kind, home := range map[driver.DriverKind]semreg.AssetID{stationKind: stationHome, stationSiblingKind: stationSiblingHome} {
		options, _ := json.Marshal(kind)
		out = append(out, gatewayHostInstance{Kind: string(kind), Instance: string(stationKey), Enabled: true, Options: options, asset: string(home)})
	}
	return out
}

func startHostedStations(t *testing.T, state, root string, stations *hostedStations) *hostedStationProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	cfg := gatewaycore.DefaultConfig()
	cfg.RuntimeStatePath, cfg.PortalConfigRoot, cfg.HeatingAdapterUnset = state, root, true
	heating, profile := activeHeatingFactory, activeProfileDriver
	activeHeatingFactory, activeProfileDriver = newOwningHeatingFactory(), &profileDriver{factory: stations, registered: true}
	bindGatewayTrustedHost(root)
	restore := func() {
		clearGatewayTrustedHost()
		activeHeatingFactory, activeProfileDriver = heating, profile
		cancel()
	}
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg, sidecars: &managedSidecars{hostInstances: stationInstances()}}
	var err error
	if shell.semanticHub, err = preflightSemanticHub(cfg, true); err == nil {
		err = shell.acquireSemRegHost(nil)
	}
	if err != nil {
		restore()
		t.Fatal(err)
	}
	store, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	energyPeerRequire(t, err)
	runtime := &gatewayPortalConfigRuntime{store: store}
	p := &hostedStationProcess{shell: shell, callbacks: runtime.callbacks(cfg, &gatewayRuntimeControl{hub: shell.semanticHub}).OperatorRecords}
	p.stop = sync.OnceFunc(func() {
		runtime.operators.close()
		if err := errors.Join(shell.runShutdown(nil), store.Close()); err != nil {
			t.Error(err)
		}
		restore()
	})
	t.Cleanup(p.stop)
	return p
}

func (p *hostedStationProcess) home(t *testing.T, home semreg.AssetID) semreg.Snapshot {
	t.Helper()
	return hostHomeSnapshot(t, context.Background(), p.shell.semregHost.site, home)
}

func (p *hostedStationProcess) replace(t *testing.T, records ...portalconfig.OperatorRecord) portalconfig.OperatorRecordSet {
	t.Helper()
	held, err := p.callbacks.Read(context.Background())
	energyPeerRequire(t, err)
	saved, err := p.callbacks.Replace(context.Background(), hostShellSection(held.Revision, records...))
	energyPeerRequire(t, err)
	return saved
}

func (p *hostedStationProcess) lifecycle(t *testing.T, ref life.Ref, method life.Method, want life.ObservedState) {
	t.Helper()
	status, err := p.shell.semregHost.site.Snapshot(ref)
	energyPeerRequire(t, err)
	_, err = p.shell.semregHost.site.SetDesired(p.shell.ctx, ref, method, status.DesiredRevision)
	energyPeerRequire(t, err)
	ctx, cancel := context.WithTimeout(p.shell.ctx, 10*time.Second)
	defer cancel()
	for {
		now, changed, err := p.shell.semregHost.site.Watch(ref)
		energyPeerRequire(t, err)
		if now.ObservedState == want && (method != life.MethodRestart || now.Epoch != status.Epoch || now.Generation != status.Generation) {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("%s: last status %+v, was %+v", method, now, status)
		}
	}
}

func stationRelation(home semreg.AssetID, from, to semreg.ResourceID) portalconfig.OperatorRecord {
	definition := oraEVSEDefinition("evse.relation.asset_evse")
	return portalconfig.OperatorRecord{Form: portalconfig.OperatorFormRelation, Home: string(home), Definition: &definition, From: string(from), To: string(to), BasisClass: "configuration"}
}

func writeStationGrants(t *testing.T, root string, grants ...operatorHomeGrant) {
	t.Helper()
	document := []map[string]string{}
	for _, grant := range grants {
		document = append(document, map[string]string{"driver": string(grant.owner.Driver), "instance": string(grant.owner.Instance), "home": string(grant.home)})
	}
	data, err := json.Marshal(document)
	energyPeerRequire(t, err)
	energyPeerRequire(t, os.WriteFile(filepath.Join(root, operatorHomeGrantsFile), data, 0o600))
}

// requireStationRelations asserts the complete relation set of one hosted home,
// with the configuration basis and the audit of the declaration that is accepted.
func requireStationRelations(t *testing.T, what string, snapshot semreg.Snapshot, records ...portalconfig.OperatorRecord) {
	t.Helper()
	audit := portalOperatorAudit(snapshot.AssetID, records)
	if len(snapshot.Relations) != len(records) {
		t.Fatalf("%s: relations = %+v, want %d", what, snapshot.Relations, len(records))
	}
	for _, record := range records {
		relation, ok := oprRelationIn(snapshot, operatorRelation{Definition: *record.Definition, From: semreg.ResourceID(record.From), To: semreg.ResourceID(record.To)})
		if !ok || relation.State != semreg.LinkQualified || relation.BasisClass != semreg.RelationConfiguration || !slices.Equal(relation.Basis, []semreg.EvidenceRef{audit.evidence()}) {
			t.Fatalf("%s: relation to %s = %+v, present=%t", what, record.To, relation, ok)
		}
		oprRequireOperatorOrigin(t, relation.Origin, audit)
	}
}

// The production startup publishes the configured relations of a granted driver
// home once both EVSEs are acquired. They follow a Portal replacement, survive a
// driver and a process restart, and leave with the configuration or the grant.
func TestOperatorRecordHostedStationLifecycle(t *testing.T) {
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	station, first, second := stationResource(stationKind, "station"), stationResource(stationKind, "station/evse-a"), stationResource(stationKind, "station/evse-b")
	toFirst, toSecond := stationRelation(stationHome, station, first), stationRelation(stationHome, station, second)
	data, err := json.Marshal(hostShellSection("1", toFirst, toSecond))
	energyPeerRequire(t, err)
	oprWriteSection(t, root, string(data))
	writeStationGrants(t, root, operatorHomeGrant{owner: stationRef, home: stationHome})

	stations := newHostedStations("station", "station/evse-a")
	process := startHostedStations(t, state, root, stations)
	configured, err := process.callbacks.Read(context.Background())
	energyPeerRequire(t, err)
	opr27Await(t, process.callbacks, configured, []string{"waiting:starting_end_unresolved", "waiting:starting_end_unresolved"})
	requireStationRelations(t, "one endpoint is missing", process.home(t, stationHome))

	// The second EVSE arrives without a lifecycle change or a hub event.
	energyPeerRequire(t, stations.publish(process.shell.ctx, stationKind, semreg.ResourceCurrent, "station/evse-b"))
	opr27Await(t, process.callbacks, configured, []string{"published:", "published:"})
	served := process.home(t, stationHome)
	requireStationRelations(t, "both endpoints are there", served, toFirst, toSecond)
	for _, child := range []semreg.ResourceID{first, second} {
		if resource, ok := oprResourceIn(served, child); !ok || resource.Kind != "resource.evse" || resource.Anchor.Parent == nil || *resource.Anchor.Parent != station {
			t.Fatalf("acquired endpoint %s = %+v", child, resource)
		}
	}
	if _, err := process.shell.semanticHub.Inspect(stationHome); !errors.Is(err, semhub.ErrUnknownAsset) {
		t.Fatalf("the hub declared the driver's home: %v", err)
	}

	opr27Await(t, process.callbacks, process.replace(t, toSecond), []string{"published:"})
	requireStationRelations(t, "replacement", process.home(t, stationHome), toSecond)

	stations.initial[stationKind] = []string{"station", "station/evse-a", "station/evse-b"}
	process.lifecycle(t, stationRef, life.MethodRestart, life.ObservedRunning)
	requireStationRelations(t, "driver restart", process.home(t, stationHome), toSecond)
	opr27Await(t, process.callbacks, process.replace(t, toFirst, toSecond), []string{"published:", "published:"})
	requireStationRelations(t, "relation added again", process.home(t, stationHome), toFirst, toSecond)
	opr27Await(t, process.callbacks, process.replace(t, toFirst), []string{"published:"})
	accepted := process.home(t, stationHome)
	process.stop()

	// The driver has not published yet. The recovered set stays as it is, and the
	// recovered resources admit no new relation.
	stations.initial[stationKind] = nil
	process = startHostedStations(t, state, root, stations)
	configured, err = process.callbacks.Read(context.Background())
	energyPeerRequire(t, err)
	opr27Await(t, process.callbacks, configured, []string{"published:"})
	if recovered := process.home(t, stationHome); !reflect.DeepEqual(recovered.Relations, accepted.Relations) {
		t.Fatalf("restart changed the relations to %+v, were %+v", recovered.Relations, accepted.Relations)
	}
	configured = process.replace(t, toFirst, toSecond)
	opr27Await(t, process.callbacks, configured, []string{"waiting:" + portalOperatorHomeNotAdmitted, "waiting:" + portalOperatorHomeNotAdmitted})
	if waiting := process.home(t, stationHome); hostResourceState(waiting, second) != semreg.ResourceCurrent || !reflect.DeepEqual(waiting.Relations, accepted.Relations) {
		t.Fatalf("an instance that has not published admitted %+v, was %+v", waiting.Relations, accepted.Relations)
	}
	energyPeerRequire(t, stations.publish(process.shell.ctx, stationKind, semreg.ResourceCurrent, "station", "station/evse-a", "station/evse-b"))
	opr27Await(t, process.callbacks, configured, []string{"published:", "published:"})

	// The withdrawal needs no driver and leaves the driver's records alone.
	process.lifecycle(t, stationRef, life.MethodStop, life.ObservedStopped)
	before := process.home(t, stationHome).Resources
	process.replace(t)
	served = process.home(t, stationHome)
	requireStationRelations(t, "withdrawal", served)
	if !reflect.DeepEqual(served.Resources, before) {
		t.Fatalf("the withdrawal changed the driver's resources to %+v, were %+v", served.Resources, before)
	}
	process.lifecycle(t, stationRef, life.MethodStart, life.ObservedRunning)
	energyPeerRequire(t, stations.publish(process.shell.ctx, stationKind, semreg.ResourceCurrent, "station", "station/evse-a"))
	opr27Await(t, process.callbacks, process.replace(t, toFirst), []string{"published:"})
	process.stop()

	// Without the grant the next start takes the relation back and waits.
	writeStationGrants(t, root)
	process = startHostedStations(t, state, root, stations)
	configured, err = process.callbacks.Read(context.Background())
	energyPeerRequire(t, err)
	opr27Await(t, process.callbacks, configured, []string{"waiting:home_not_declared"})
	served = process.home(t, stationHome)
	requireStationRelations(t, "grant removed", served)
	if hostResourceState(served, station) != semreg.ResourceCurrent {
		t.Fatalf("the driver's station left with the grant: %+v", served.Resources)
	}
}

// Two instances share their key and their slots. Only the first one's home is
// granted. Each refused or waiting replacement keeps the accepted set of that
// home, and nothing reaches the sibling's home.
func TestOperatorRecordHostedStationIsolation(t *testing.T) {
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	slots := []string{"station", "station/evse-a", "station/evse-b", "station-two", "station-two/evse-c"}
	of := func(slot string) semreg.ResourceID { return stationResource(stationKind, slot) }
	sibling := func(slot string) semreg.ResourceID { return stationResource(stationSiblingKind, slot) }
	accepted := stationRelation(stationHome, of("station"), of("station/evse-a"))
	foreignHome := stationRelation(stationSiblingHome, sibling("station"), sibling("station/evse-a"))
	data, err := json.Marshal(hostShellSection("1", accepted, foreignHome))
	energyPeerRequire(t, err)
	oprWriteSection(t, root, string(data))
	writeStationGrants(t, root, operatorHomeGrant{owner: stationRef, home: stationHome})
	stations := newHostedStations(slots...)
	process := startHostedStations(t, state, root, stations)
	configured, err := process.callbacks.Read(context.Background())
	energyPeerRequire(t, err)
	opr27Await(t, process.callbacks, configured, []string{"published:", "waiting:home_not_declared"})
	requireStationRelations(t, "granted home", process.home(t, stationHome), accepted)
	siblingBefore := process.home(t, stationSiblingHome)
	if len(siblingBefore.Resources) != len(slots) || hostSourceIsCurrent(siblingBefore, operatorRecordSource) || len(siblingBefore.Relations) != 0 {
		t.Fatalf("sibling home = %+v", siblingBefore)
	}

	for _, tc := range []struct {
		name   string
		record portalconfig.OperatorRecord
		want   string
	}{
		{"missing parent", stationRelation(stationHome, of("station-three"), of("station/evse-b")), "waiting:starting_end_unresolved"},
		{"missing child", stationRelation(stationHome, of("station"), of("station/evse-z")), "waiting:starting_end_unresolved"},
		{"foreign parent", stationRelation(stationHome, sibling("station"), of("station/evse-b")), "waiting:starting_end_unresolved"},
		{"foreign child", stationRelation(stationHome, of("station"), sibling("station/evse-b")), "waiting:starting_end_unresolved"},
		{"child of another station", stationRelation(stationHome, of("station"), of("station-two/evse-c")), "refused:relation_not_qualified"},
		{"child of the wrong kind", stationRelation(stationHome, of("station"), of("station-two")), "refused:identity_drift"},
		{"configuration-only resource", hostShellAnchor(stationHome, "resource:station-meter", "resource.meter", "station-meter"), "waiting:home_not_admitted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := process.home(t, stationHome)
			saved := process.replace(t, stationRelation(stationHome, of("station"), of("station/evse-b")), tc.record)
			opr27Await(t, process.callbacks, saved, []string{tc.want, tc.want})
			after := process.home(t, stationHome)
			requireStationRelations(t, tc.name, after, accepted)
			if !reflect.DeepEqual(after.Relations, before.Relations) || !reflect.DeepEqual(after.Resources, before.Resources) || len(after.Facts) != 0 {
				t.Fatalf("the replacement changed the home to %+v, was %+v", after, before)
			}
		})
	}
	siblingAfter := process.home(t, stationSiblingHome)
	if !reflect.DeepEqual(siblingAfter.Resources, siblingBefore.Resources) || len(siblingAfter.Relations) != 0 || hostSourceIsCurrent(siblingAfter, operatorRecordSource) {
		t.Fatalf("sibling home became %+v", siblingAfter)
	}

	// A later valid set is accepted after all of them.
	last := stationRelation(stationHome, of("station-two"), of("station-two/evse-c"))
	opr27Await(t, process.callbacks, process.replace(t, last), []string{"published:"})
	requireStationRelations(t, "valid replacement", process.home(t, stationHome), last)
}

// A set that waits gives its driver's home no grant, also when it holds a
// resource that only configuration knows. The installation's own grant does.
func TestOperatorRecordPendingSetGrantsNoDriverHome(t *testing.T) {
	relation := stationRelation(stationHome, stationResource(stationKind, "station"), stationResource(stationKind, "station/evse-a"))
	for name, tc := range map[string]struct {
		trusted []semreg.AssetID
		records []portalconfig.OperatorRecord
		want    []semreg.AssetID
	}{
		"relation":                          {nil, []portalconfig.OperatorRecord{relation}, []semreg.AssetID{}},
		"relation and own resource":         {nil, []portalconfig.OperatorRecord{relation, hostShellAnchor(stationHome, "resource:station-meter", "resource.meter", "station-meter")}, []semreg.AssetID{}},
		"own resource alone":                {nil, []portalconfig.OperatorRecord{hostShellAnchor(stationHome, "resource:station-meter", "resource.meter", "station-meter")}, []semreg.AssetID{stationHome}},
		"relation in a granted home":        {[]semreg.AssetID{stationHome}, []portalconfig.OperatorRecord{relation}, []semreg.AssetID{stationHome}},
		"granted home without a record set": {[]semreg.AssetID{stationHome}, nil, []semreg.AssetID{stationHome}},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			data, err := json.Marshal(hostShellSection("1", tc.records...))
			energyPeerRequire(t, err)
			oprWriteSection(t, root, string(data))
			hub, err := preflightSemanticHub(gatewaycore.Config{PortalConfigRoot: root}, true)
			energyPeerRequire(t, err)
			publisher, err := operatorPublisherFor(hub)
			energyPeerRequire(t, err)
			publisher.trustDriverHomes(instanceHomes(stationInstances()), tc.trusted)
			if homes := publisher.hostHomes(); !slices.Equal(homes, tc.want) {
				t.Fatalf("granted homes = %v, want %v", homes, tc.want)
			}
		})
	}
}

// A store failure keeps the accepted relations and is repeated without another
// commit of the driver.
func TestOperatorRecordHostedStationStoreFailure(t *testing.T) {
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	station := stationResource(stationKind, "station")
	first, second := stationRelation(stationHome, station, stationResource(stationKind, "station/evse-a")), stationRelation(stationHome, station, stationResource(stationKind, "station/evse-b"))
	writeStationGrants(t, root, operatorHomeGrant{owner: stationRef, home: stationHome})
	process := startHostedStations(t, state, root, newHostedStations("station", "station/evse-a", "station/evse-b"))
	opr27Await(t, process.callbacks, process.replace(t, first), []string{"published:"})
	unblock, err := blockHostStore(filepath.Dir(state))
	energyPeerRequire(t, err)
	saved := process.replace(t, second)
	opr27Await(t, process.callbacks, saved, []string{"waiting:" + portalOperatorPublicationFailed})
	requireStationRelations(t, "blocked store", process.home(t, stationHome), first)
	energyPeerRequire(t, unblock())
	opr27Await(t, process.callbacks, saved, []string{"published:"})
	requireStationRelations(t, "store works again", process.home(t, stationHome), second)
}

// The kernel keeps a resource that a relation names. The driver can withdraw an
// endpoint once the configuration no longer relates it.
func TestOperatorRecordHostedStationEndpointWithdrawal(t *testing.T) {
	root, state := t.TempDir(), filepath.Join(t.TempDir(), "runtime_state.json")
	station, child := stationResource(stationKind, "station"), stationResource(stationKind, "station/evse-a")
	relation := stationRelation(stationHome, station, child)
	writeStationGrants(t, root, operatorHomeGrant{owner: stationRef, home: stationHome})
	stations := newHostedStations("station", "station/evse-a")
	process := startHostedStations(t, state, root, stations)
	opr27Await(t, process.callbacks, process.replace(t, relation), []string{"published:"})
	if err := stations.publish(process.shell.ctx, stationKind, semreg.ResourceWithdrawn, "station/evse-a"); semreg.ErrorIdentifier(err) != semreg.DanglingReference {
		t.Fatalf("withdrawing a related endpoint: %v", err)
	}
	requireStationRelations(t, "refused withdrawal", process.home(t, stationHome), relation)
	process.replace(t)
	requireStationRelations(t, "configuration withdrawn", process.home(t, stationHome))
	energyPeerRequire(t, stations.publish(process.shell.ctx, stationKind, semreg.ResourceWithdrawn, "station/evse-a"))
	if got := hostResourceState(process.home(t, stationHome), child); got != semreg.ResourceWithdrawn {
		t.Fatalf("the endpoint is %q", got)
	}
	saved := process.replace(t, relation)
	opr27Await(t, process.callbacks, saved, []string{"waiting:starting_end_unresolved"})
	requireStationRelations(t, "withdrawn endpoint", process.home(t, stationHome))
}

// Each case changes one field that ties an endpoint to the granted instance, so
// it fails when the production check of that field is removed:
//
//   - Sources.SourceID, SourceEpochID, State: the instance's own attempt.
//   - ref.Driver, ref.Instance: the instance that the source belongs to.
//   - Origin.SourceID and Origin.Evidence: the publisher of the resource.
//   - Resource.State and ResourceID, for either end.
//   - Anchor.Parent: the station that the driver named itself.
func TestOperatorRecordHostedEndpointIdentity(t *testing.T) {
	root := t.TempDir()
	writeStationGrants(t, root, operatorHomeGrant{owner: stationRef, home: stationHome})
	process := startHostedStations(t, filepath.Join(t.TempDir(), "runtime_state.json"), root, newHostedStations("station", "station/evse-a", "station-two"))
	publisher, err := operatorPublisherFor(process.shell.semanticHub)
	energyPeerRequire(t, err)
	station, child := stationResource(stationKind, "station"), stationResource(stationKind, "station/evse-a")
	awaitConnectedCondition(t, process.shell.ctx, "the first publication", func() bool {
		return hostResourceState(process.home(t, stationHome), child) == semreg.ResourceCurrent
	})
	change := func(id semreg.ResourceID, edit func(*semreg.Resource)) func(*semreg.Snapshot, *life.Ref) {
		return func(held *semreg.Snapshot, _ *life.Ref) {
			held.Resources = slices.Clone(held.Resources)
			edit(&held.Resources[slices.IndexFunc(held.Resources, func(resource semreg.Resource) bool { return resource.ResourceID == id })])
		}
	}
	source := func(edit func(*semreg.SourceDescriptor)) func(*semreg.Snapshot, *life.Ref) {
		return func(held *semreg.Snapshot, _ *life.Ref) {
			held.Sources = slices.Clone(held.Sources)
			for i := range held.Sources {
				edit(&held.Sources[i])
			}
		}
	}
	other, two := semreg.SourceID("source:other-publisher"), stationResource(stationKind, "station-two")
	const unresolved, unadmitted, contradicted = "starting_end_unresolved", portalOperatorHomeNotAdmitted, "relation_not_qualified"
	for name, tc := range map[string]struct {
		edit func(*semreg.Snapshot, *life.Ref)
		want string
	}{
		"unchanged":         {func(*semreg.Snapshot, *life.Ref) {}, ""},
		"source identifier": {source(func(held *semreg.SourceDescriptor) { held.SourceID = other }), unadmitted},
		"source epoch":      {source(func(held *semreg.SourceDescriptor) { held.SourceEpochID += "x" }), unadmitted},
		"source state":      {source(func(held *semreg.SourceDescriptor) { held.State = semreg.SourceRetired }), unadmitted},
		"driver kind":       {func(_ *semreg.Snapshot, ref *life.Ref) { ref.Driver = stationSiblingKind }, unadmitted},
		"instance key":      {func(_ *semreg.Snapshot, ref *life.Ref) { ref.Instance = "another" }, unadmitted},
		"parent publisher":  {change(station, func(r *semreg.Resource) { r.Origin.SourceID = &other }), unresolved},
		"child publisher":   {change(child, func(r *semreg.Resource) { r.Origin.SourceID = &other }), unresolved},
		"child of the section": {change(child, func(r *semreg.Resource) {
			r.Origin = operatorOrigin(stationHome, "x", []semreg.EvidenceRef{portalOperatorAudit(stationHome, nil).evidence()})
		}), unresolved},
		"parent state":      {change(station, func(r *semreg.Resource) { r.State = semreg.ResourceWithdrawn }), unresolved},
		"child state":       {change(child, func(r *semreg.Resource) { r.State = semreg.ResourceWithdrawn }), unresolved},
		"parent identifier": {change(station, func(r *semreg.Resource) { r.ResourceID += "x" }), unresolved},
		"child identifier":  {change(child, func(r *semreg.Resource) { r.ResourceID += "x" }), unresolved},
		"child anchor":      {change(child, func(r *semreg.Resource) { r.Anchor.Parent = &two }), contradicted},
	} {
		t.Run(name, func(t *testing.T) {
			held, ref := process.home(t, stationHome), stationRef
			tc.edit(&held, &ref)
			publisher.mu.Lock()
			err := publisher.hostedRelationError(stationHome, ref, held, operatorRelation{Definition: oraEVSEDefinition("evse.relation.asset_evse"), From: station, To: child})
			publisher.mu.Unlock()
			if got := portalOperatorClassify(err).reason; got != tc.want {
				t.Fatalf("reason %q (%v), want %q", got, err, tc.want)
			}
		})
	}
}

// A grant that does not name the only publisher of its home stops the start
// before the host opens.
func TestOperatorRecordContradictoryGrantStopsTheHost(t *testing.T) {
	root := t.TempDir()
	writeStationGrants(t, root, operatorHomeGrant{owner: stationRef, home: stationSiblingHome})
	bindGatewayTrustedHost(root)
	t.Cleanup(clearGatewayTrustedHost)
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	cfg := gatewaycore.DefaultConfig()
	state := t.TempDir()
	cfg.RuntimeStatePath, cfg.PortalConfigRoot, cfg.HeatingAdapterUnset = filepath.Join(state, "runtime_state.json"), root, true
	hub, err := preflightSemanticHub(cfg, true)
	energyPeerRequire(t, err)
	shell := &gatewayProcessShell{ctx: t.Context(), cfg: &cfg, semanticHub: hub, sidecars: &managedSidecars{hostInstances: stationInstances()}}
	t.Cleanup(func() { energyPeerRequire(t, shell.runShutdown(nil)) })
	if err := shell.acquireSemRegHost(nil); err == nil || !strings.Contains(err.Error(), operatorHomeGrantsFile) {
		t.Fatalf("start with a contradictory grant: %v", err)
	}
	if entries, err := os.ReadDir(state); shell.semregHost != nil || err != nil || len(entries) != 0 {
		t.Fatalf("the refused start left host=%v files=%v, %v", shell.semregHost, entries, err)
	}
}

// A granted home that nobody declared keeps no other home from settling.
func TestOperatorRecordUndeclaredGrantLeavesOtherHomesAlone(t *testing.T) {
	const missing semreg.AssetID = "asset:synthetic-missing"
	site, publisher, publication := openOperatorHost(t, t.TempDir(), nil, hostTestOperatorHome)
	publication.homes = []semreg.AssetID{missing, hostTestOperatorHome}
	energyPeerRequire(t, publisher.Set(hostTestOperatorHome, hostTestMeters(hostTestOperatorMeter), operatorAudit{Declaration: m38Evidence().Digest}))
	energyPeerRequire(t, publisher.bindHost(publication))
	t.Cleanup(publisher.releaseHost)
	if got := hostResourceState(hostHomeSnapshot(t, t.Context(), site, hostTestOperatorHome), hostTestOperatorMeter); got != semreg.ResourceCurrent {
		t.Fatalf("the declared home holds the meter as %q", got)
	}
}
