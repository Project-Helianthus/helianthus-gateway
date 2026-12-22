//go:build vehicle_peer_fixture && !release

package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	vehicleObserverKind = "ee" + "bus-inbound"
	vehicleOwnerKind    = "fixture.vehicle"
	vehiclePeerPrefix   = "evse.coordination.peer."
	vehiclePeerRole     = "evse.dimension.coordination_peer_role"
	vehicleHeartbeat    = "deviceDiagnosisHeartbeatData"
	vehicleState        = "deviceDiagnosisStateData"
)

type vehiclePeerRoute struct {
	vehicle                   semreg.ResourceID
	role, actor, useCase, ski string
	entity                    []uint
	feature                   uint
	scenarios                 []uint
}

func (route vehiclePeerRoute) key(field string) semreg.FactKey {
	vehicle := string(route.vehicle)
	return semreg.FactKey{
		PackID: "helianthus.pack.evse", PackVersion: "1.0.0", FactID: semreg.DefinitionID(vehiclePeerPrefix + field),
		Dimensions: []semreg.Dimension{
			{ID: vehiclePeerRole, Value: semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: vehiclePeerRole, Token: route.role, Known: true}}},
			{ID: "evse.dimension.vehicle", Value: semreg.Value{Kind: semreg.ValueText, Text: &vehicle}},
		},
	}
}

func TestManagedVehiclePeerObservationGrants(t *testing.T) {
	// The bound only guards against a hang: the whole course takes over a minute on a loaded machine.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	first := vehiclePeerRoute{
		vehicle: "resource:vehicle:first", role: "energy_guard", actor: "EnergyGuard",
		useCase: "overloadProtectionByEvChargingCurrentCurtailment", ski: strings.Repeat("a", 40),
		entity: []uint{7}, feature: 12, scenarios: []uint{2, 3},
	}
	second := vehiclePeerRoute{
		vehicle: "resource:vehicle:second", role: "energy_broker", actor: "EnergyBroker",
		useCase: "coordinatedEvCharging", ski: strings.Repeat("b", 40),
		entity: []uint{9}, feature: 13, scenarios: []uint{6, 8},
	}
	ungranted := first
	ungranted.vehicle, ungranted.ski = "resource:vehicle:ungranted", strings.Repeat("c", 40)
	ungranted.entity, ungranted.feature = []uint{11}, 14
	ungrantedRole := second
	ungrantedRole.vehicle, ungrantedRole.ski = first.vehicle, strings.Repeat("e", 40)
	ungrantedRole.entity, ungrantedRole.feature = []uint{13}, 15

	root := t.TempDir()
	owner := life.Ref{Driver: vehicleOwnerKind, Instance: "vehicles"}
	observer := life.Ref{Driver: vehicleObserverKind, Instance: "observer"}
	grants := []portalconfig.ObservationGrant{}
	for _, route := range []vehiclePeerRoute{first, second} {
		grants = append(grants, portalconfig.ObservationGrant{
			Owner: portalconfig.ObservationGrantInstance(owner), Observer: portalconfig.ObservationGrantInstance(observer),
			Resource: route.vehicle,
			Keys: []semreg.FactKey{
				route.key("counter"), route.key("last_error_code"), route.key("operating_state"), route.key("timeout"), route.key("timestamp"),
			},
			Priority: 10,
			Freshness: semreg.FreshnessPolicy{
				PolicyID: "policy.fixture.peer", Version: "1.0.0", FreshForNS: "60000000000",
				RetainForNS: "120000000000", MaxWallUncertaintyNS: "1000000000",
			},
		})
	}
	if err := os.WriteFile(filepath.Join(root, portalconfig.ObservationGrantsFile), vehiclePeerJSON(t, grants), 0o600); err != nil {
		t.Fatal(err)
	}
	bindGatewayTrustedHost(root)
	t.Cleanup(clearGatewayTrustedHost)

	factories := gatewayDriverFactories()
	fixture := attachManagedVehicleFixture(t, factories, observer.Instance)
	routes := []vehiclePeerRoute{first, second, ungranted}
	type association struct {
		Vehicle      semreg.ResourceID
		Role         string
		RemoteSKI    string
		RemoteEntity []uint
	}
	var associations []association
	for _, route := range append(slices.Clone(routes), ungrantedRole) {
		associations = append(associations, association{route.vehicle, route.role, route.ski, route.entity})
	}
	options := vehiclePeerJSON(t, struct {
		Enabled                                            bool
		StateRoot, Interface, ListenAddress, PairingPolicy string
		OutputVehiclePeers                                 []association
	}{
		Enabled: true, StateRoot: filepath.Join(root, "peer"), Interface: "offline",
		ListenAddress: "192.0.2.1:4711", PairingPolicy: "closed", OutputVehiclePeers: associations,
	})
	instances := []gatewayHostInstance{
		{Kind: string(owner.Driver), Instance: string(owner.Instance), Enabled: true},
		{Kind: string(observer.Driver), Instance: string(observer.Instance), Enabled: true, Options: options},
	}
	ownerBatch := vehiclePeerOwnerBatch(t, routes)
	opened, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime-state.json"), instances,
		append(factories, vehiclePeerOwner{batch: ownerBatch})...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := opened.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := opened.site.WaitInitial(ctx); err != nil {
		t.Fatal(err)
	}
	if unmatched := opened.Unmatched(); len(unmatched) != 0 {
		t.Fatalf("ordinary factories left instances unmatched: %v", unmatched)
	}
	for _, ref := range []life.Ref{owner, observer} {
		status, err := opened.site.Snapshot(ref)
		if err != nil || status.ObservedState != life.ObservedRunning {
			t.Fatalf("%s startup: %+v, %v", ref, status, err)
		}
	}

	before := captureVehiclePeerCut(t, ctx, opened)
	if len(before.facts) != 0 || !reflect.DeepEqual(before.relations, ownerBatch.RelationUpserts) {
		t.Fatalf("initial cut has %d owned resources, %d relations and %d diagnosis facts", len(before.resources), len(before.relations), len(before.facts))
	}
	ownerAsset := before.resources[routes[0].vehicle].asset
	for _, resource := range ownerBatch.ResourceUpserts {
		got := before.resources[resource.ResourceID]
		if got.asset == "" || got.asset != ownerAsset || !reflect.DeepEqual(got.resource, resource) {
			t.Fatalf("initial cut did not retain %s under its configured owner: %+v", resource.ResourceID, got)
		}
	}
	guard := fixture.attach(t, first)
	broker := fixture.attach(t, second)
	noGrant := fixture.attach(t, ungranted)
	noRoleGrant := fixture.attach(t, ungrantedRole)
	guardReads := guard.waitReads(t, ctx, first)
	brokerReads := broker.waitReads(t, ctx, second)
	ungrantedReads := noGrant.waitReads(t, ctx, ungranted)
	ungrantedRoleReads := noRoleGrant.waitReads(t, ctx, ungrantedRole)
	if slices.Equal(guardReads[vehicleHeartbeat].SourceEntity, brokerReads[vehicleHeartbeat].SourceEntity) {
		t.Fatal("the two vehicle routes sent diagnosis reads from the same local entity")
	}

	guardSample := vehiclePeerSample{route: first, counter: 21, seconds: 4, code: "guard"}
	brokerSample := vehiclePeerSample{route: second, counter: 31, seconds: 59, code: "broker"}
	noGrant.reply(t, ungrantedReads, vehiclePeerSample{route: ungranted, counter: 41, seconds: 4, code: "ungranted"})
	noRoleGrant.reply(t, ungrantedRoleReads, vehiclePeerSample{route: ungrantedRole, counter: 47, seconds: 57, code: "ungranted-role"})
	guard.reply(t, guardReads, guardSample)
	broker.reply(t, brokerReads, brokerSample)
	assertVehiclePeerCut(t, ctx, opened, before, grants, guardSample, brokerSample)
	t.Log("both granted vehicle scopes received diagnosis without a write binding, and ungranted vehicle and role routes completed native reads only")

	guard.notify(t, broker, brokerReads[vehicleState].Counter, vehiclePeerStatePayload("wrong-vehicle"))
	brokerSample.counter++
	broker.notify(t, broker, brokerReads[vehicleHeartbeat].Counter, brokerSample.heartbeat())
	assertVehiclePeerCut(t, ctx, opened, before, grants, guardSample, brokerSample)
	t.Log("cross-vehicle diagnosis was rejected and owner resources and relations stayed intact")

	guard.disconnect(t)
	assertVehiclePeerCut(t, ctx, opened, before, grants, brokerSample)

	wrongRole, wrongPeer, wrongEntity := first, first, first
	wrongRole.actor = second.actor
	wrongPeer.ski = strings.Repeat("d", 40)
	wrongEntity.entity = []uint{8}
	for _, mismatch := range []struct {
		name  string
		route vehiclePeerRoute
	}{
		{name: "role", route: wrongRole},
		{name: "remote peer", route: wrongPeer},
		{name: "entity", route: wrongEntity},
	} {
		wrong := fixture.attach(t, mismatch.route)
		wrong.notify(t, guard, guardReads[vehicleState].Counter, vehiclePeerStatePayload("wrong-"+mismatch.name))
		brokerSample.counter++
		broker.notify(t, broker, brokerReads[vehicleHeartbeat].Counter, brokerSample.heartbeat())
		assertVehiclePeerCut(t, ctx, opened, before, grants, brokerSample)
		if subscriptions, reads, writeBound := wrong.traffic(t); subscriptions != 0 || len(reads) != 0 || writeBound {
			t.Fatalf("wrong %s received native traffic: %d subscriptions, %v reads, write binding %t", mismatch.name, subscriptions, reads, writeBound)
		}
		wrong.disconnect(t)
	}
	t.Log("wrong advertised role, remote peer and remote entity were rejected independently")

	replacement := fixture.attach(t, first)
	replacementReads := replacement.waitReads(t, ctx, first)
	replacementSample := vehiclePeerSample{route: first, counter: 51, seconds: 3}
	replacement.reply(t, replacementReads, replacementSample)
	assertVehiclePeerCut(t, ctx, opened, before, grants, replacementSample, brokerSample)

	guard.notify(t, replacement, replacementReads[vehicleState].Counter, vehiclePeerStatePayload("predecessor"))
	guard.disconnect(t)
	replacementSample.counter++
	replacement.notify(t, replacement, replacementReads[vehicleHeartbeat].Counter, replacementSample.heartbeat())
	assertVehiclePeerCut(t, ctx, opened, before, grants, replacementSample, brokerSample)
	replacementSample.code = "replacement"
	replacement.notify(t, replacement, replacementReads[vehicleState].Counter, vehiclePeerStatePayload(replacementSample.code))
	assertVehiclePeerCut(t, ctx, opened, before, grants, replacementSample, brokerSample)
	t.Log("replacement held only its own diagnosis, despite a late predecessor sample and disconnect")
}

// The factory's fixture handles have concrete registry return types. Keep
// reflection at that test-only boundary so Gateway imports no protocol types.
type managedVehicleFixture struct{ handle reflect.Value }
type managedVehiclePeer struct{ handle reflect.Value }

func attachManagedVehicleFixture(t *testing.T, factories []driver.Factory, key driver.InstanceKey) managedVehicleFixture {
	t.Helper()
	for _, factory := range factories {
		if !slices.Contains(factory.Descriptor().Kinds, driver.DriverKind(vehicleObserverKind)) {
			continue
		}
		return managedVehicleFixture{callVehicleFixture(t, reflect.ValueOf(factory), "AttachVehiclePeerFixture", reflect.ValueOf(key))}
	}
	t.Fatal("ordinary factory list has no managed peer factory")
	return managedVehicleFixture{}
}

func callVehicleFixture(t *testing.T, target reflect.Value, name string, args ...reflect.Value) reflect.Value {
	t.Helper()
	method := target.MethodByName(name)
	if !method.IsValid() {
		t.Fatalf("fixture method %s missing from %s", name, target.Type())
	}
	results := method.Call(args)
	if err := results[len(results)-1].Interface(); err != nil {
		t.Fatalf("fixture %s: %v", name, err)
	}
	return results[0]
}

func (f managedVehicleFixture) attach(t *testing.T, route vehiclePeerRoute) managedVehiclePeer {
	t.Helper()
	return managedVehiclePeer{callVehicleFixture(t, f.handle, "Attach",
		reflect.ValueOf(route.ski), reflect.ValueOf(route.entity), reflect.ValueOf(route.feature),
		reflect.ValueOf(route.actor), reflect.ValueOf(route.useCase), reflect.ValueOf(route.scenarios))}
}

type vehiclePeerRead struct {
	Counter                           uint64
	Function                          string
	SourceEntity, DestinationEntity   []uint
	SourceFeature, DestinationFeature uint
}

func (p managedVehiclePeer) traffic(t *testing.T) (int, []vehiclePeerRead, bool) {
	t.Helper()
	results := p.handle.MethodByName("Traffic").Call(nil)
	var reads []vehiclePeerRead
	if err := json.Unmarshal(vehiclePeerJSON(t, results[1].Interface()), &reads); err != nil {
		t.Fatal(err)
	}
	return int(results[0].Int()), reads, results[2].Bool()
}

func (p managedVehiclePeer) waitReads(t *testing.T, ctx context.Context, route vehiclePeerRoute) map[string]vehiclePeerRead {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		subscriptions, reads, writeBound := p.traffic(t)
		if subscriptions == 1 && len(reads) == 2 {
			byFunction := make(map[string]vehiclePeerRead)
			for _, read := range reads {
				if !slices.Equal(read.DestinationEntity, route.entity) || read.DestinationFeature != route.feature ||
					len(read.SourceEntity) == 0 || read.SourceFeature == 0 || read.Counter == 0 {
					t.Fatalf("%s initial read has wrong address or counter: %+v", route.vehicle, read)
				}
				byFunction[read.Function] = read
			}
			heartbeat, state := byFunction[vehicleHeartbeat], byFunction[vehicleState]
			if writeBound || heartbeat.Counter == 0 || state.Counter == 0 || heartbeat.Counter == state.Counter ||
				!slices.Equal(heartbeat.SourceEntity, state.SourceEntity) || heartbeat.SourceFeature != state.SourceFeature {
				t.Fatalf("%s initial reads = %+v, write binding = %t", route.vehicle, reads, writeBound)
			}
			return byFunction
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s initial reads: %d subscriptions, %v reads, write binding %t: %v", route.vehicle, subscriptions, reads, writeBound, ctx.Err())
		case <-tick.C:
		}
	}
}

func (p managedVehiclePeer) reply(t *testing.T, reads map[string]vehiclePeerRead, sample vehiclePeerSample) {
	t.Helper()
	peer := p.handle.Interface().(interface {
		Reply(uint64, json.RawMessage) error
	})
	if err := peer.Reply(reads[vehicleHeartbeat].Counter, sample.heartbeat()); err != nil {
		t.Fatal(err)
	}
	if sample.code != "" {
		if err := peer.Reply(reads[vehicleState].Counter, vehiclePeerStatePayload(sample.code)); err != nil {
			t.Fatal(err)
		}
	}
}

func (p managedVehiclePeer) notify(t *testing.T, target managedVehiclePeer, counter uint64, payload json.RawMessage) {
	t.Helper()
	callVehicleFixture(t, p.handle, "Notify", target.handle, reflect.ValueOf(counter), reflect.ValueOf(payload))
}

func (p managedVehiclePeer) disconnect(t *testing.T) {
	t.Helper()
	if err := p.handle.Interface().(interface{ Disconnect() error }).Disconnect(); err != nil {
		t.Fatal(err)
	}
}

type vehiclePeerSample struct {
	route   vehiclePeerRoute
	counter uint64
	seconds int
	code    string
}

func (s vehiclePeerSample) heartbeat() json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"timestamp":"2000-01-01T00:00:21Z","heartbeatCounter":%d,"heartbeatTimeout":"PT%dS"}`, s.counter, s.seconds))
}

func vehiclePeerStatePayload(code string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"operatingState":"failure","lastErrorCode":%q}`, code))
}

type vehiclePeerOwner struct{ batch semreg.PublicationBatch }

func (vehiclePeerOwner) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{vehicleOwnerKind}}
}
func (vehiclePeerOwner) Plan(c driver.Config) ([]driver.InstancePlan, error) {
	return []driver.InstancePlan{{Driver: vehicleOwnerKind, Instance: driver.InstanceKey(c.Instance)}}, nil
}
func (o vehiclePeerOwner) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return o, nil
}
func (o vehiclePeerOwner) Start(ctx context.Context, session driver.Session) error {
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	if err := tx.Stage(o.batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
func (vehiclePeerOwner) FenceWithdrawal() {}
func (vehiclePeerOwner) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

func vehiclePeerOwnerBatch(t *testing.T, routes []vehiclePeerRoute) semreg.PublicationBatch {
	t.Helper()
	proof := semreg.EvidenceRef{
		Owner: "owner.fixture", Kind: "evidence.fixture", Contract: "fixture.evidence/v1",
		Digest: vehiclePeerDigest(t, "synthetic vehicle resources"), Access: semreg.EvidenceAccessPublic, Redaction: semreg.RedactionNone,
	}
	origin := func(id semreg.ResourceID) semreg.OriginRef {
		return semreg.OriginRef{OriginID: semreg.OriginID("origin:" + id), Kind: semreg.OriginOperator, Evidence: []semreg.EvidenceRef{proof}}
	}
	resource := func(id semreg.ResourceID, kind semreg.DefinitionID, parent *semreg.ResourceID) semreg.Resource {
		class := semreg.AnchorEquipment
		if parent != nil {
			class = semreg.AnchorComponent
		}
		slot := string(id)
		return semreg.Resource{
			ResourceID: id, Kind: kind, State: semreg.ResourceCurrent, Revision: "1", Origin: origin(id),
			Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Parent: parent, Slot: &slot, Evidence: []semreg.EvidenceRef{proof}},
		}
	}
	relation := func(id semreg.DefinitionID, from, to semreg.ResourceID) semreg.RelationInstance {
		return semreg.RelationInstance{
			Definition: semreg.PackElement(semreg.DefinitionRef{Pack: semreg.PackRef{ID: "helianthus.pack.evse", Version: "1.0.0"}, ID: id, Version: "1.0.0"}),
			From:       from, To: to, State: semreg.LinkQualified, Revision: "1", BasisClass: semreg.RelationConfiguration,
			Basis: []semreg.EvidenceRef{proof}, Origin: origin(from),
		}
	}
	station := semreg.ResourceID("resource:station")
	batch := semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{
			ProtocolID: "protocol.fixture", ProfileID: "profile.fixture", ProfileVersion: "1.0.0", State: semreg.SourceCurrent,
			RegistryEvidence: proof, StartedAt: semreg.TimePoint{ClockID: "clock.utc", UnixNanoseconds: "946684800000000000", UncertaintyNS: "0"}, Revision: "1",
		}},
		ResourceUpserts: []semreg.Resource{resource(station, "resource.charging_station", nil)},
	}
	for index, route := range routes {
		point := semreg.ResourceID(fmt.Sprintf("resource:evse:%d", index))
		connector := semreg.ResourceID(fmt.Sprintf("resource:connector:%d", index))
		batch.ResourceUpserts = append(batch.ResourceUpserts,
			resource(point, "resource.evse", &station), resource(connector, "resource.connector", &point),
			resource(route.vehicle, "resource.vehicle", nil))
		batch.RelationUpserts = append(batch.RelationUpserts,
			relation("evse.relation.asset_evse", station, point), relation("evse.relation.evse_connector", point, connector),
			relation("evse.relation.connector_vehicle", connector, route.vehicle))
	}
	slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return cmp.Compare(a.ResourceID, b.ResourceID) })
	slices.SortFunc(batch.RelationUpserts, func(a, b semreg.RelationInstance) int {
		return cmp.Or(cmp.Compare(a.Definition.ID, b.Definition.ID), cmp.Compare(a.From, b.From), cmp.Compare(a.To, b.To))
	})
	return batch
}

type vehiclePeerOwnedResource struct {
	asset    semreg.AssetID
	resource semreg.Resource
}

type vehiclePeerCut struct {
	resources map[semreg.ResourceID]vehiclePeerOwnedResource
	relations []semreg.RelationInstance
	facts     []semreg.FactCandidate
	links     map[semreg.NativeBindingID]semreg.IdentityLink
	bindings  map[semreg.NativeBindingID]semreg.NativeBinding
}

func captureVehiclePeerCut(t *testing.T, ctx context.Context, opened *gatewayHost) vehiclePeerCut {
	t.Helper()
	cut, err := opened.site.Tree().SemanticInput(driver.Filter{}).Capture(ctx, driver.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	view := vehiclePeerCut{
		resources: make(map[semreg.ResourceID]vehiclePeerOwnedResource),
		links:     make(map[semreg.NativeBindingID]semreg.IdentityLink),
		bindings:  make(map[semreg.NativeBindingID]semreg.NativeBinding),
	}
	for _, snapshot := range cut.Snapshots {
		for _, resource := range snapshot.Resources {
			if previous, exists := view.resources[resource.ResourceID]; exists {
				t.Fatalf("resource %s appears under both %s and %s", resource.ResourceID, previous.asset, snapshot.AssetID)
			}
			view.resources[resource.ResourceID] = vehiclePeerOwnedResource{asset: snapshot.AssetID, resource: resource}
		}
		view.relations = append(view.relations, snapshot.Relations...)
		for _, fact := range snapshot.Facts {
			if strings.HasPrefix(string(fact.Key.FactID), vehiclePeerPrefix) {
				view.facts = append(view.facts, fact.Candidates...)
			}
		}
		for _, link := range snapshot.IdentityLinks {
			view.links[link.BindingID] = link
		}
		for _, binding := range snapshot.Bindings {
			view.bindings[binding.BindingID] = binding
		}
	}
	return view
}

func assertVehiclePeerCut(t *testing.T, ctx context.Context, opened *gatewayHost, before vehiclePeerCut, grants []portalconfig.ObservationGrant, samples ...vehiclePeerSample) {
	t.Helper()
	type expectedFact struct {
		key      semreg.FactKey
		value    semreg.Value
		evidence semreg.Digest
		route    vehiclePeerRoute
	}
	var expected []expectedFact
	for _, sample := range samples {
		route := sample.route
		rawRoute := fmt.Sprintf("%s/%v/%d", route.ski, route.entity, route.feature)
		payloadDigest := func(data json.RawMessage) semreg.Digest {
			return vehiclePeerDigest(t, struct {
				Route   string
				Partial bool
				Data    json.RawMessage
			}{Route: rawRoute, Data: data})
		}
		heartbeat := payloadDigest(sample.heartbeat())
		expected = append(expected,
			expectedFact{route.key("counter"), vehiclePeerQuantity(strconv.FormatUint(sample.counter, 10), "unit.one"), heartbeat, route},
			expectedFact{route.key("timeout"), vehiclePeerQuantity(strconv.Itoa(sample.seconds), "unit.second"), heartbeat, route},
			expectedFact{route.key("timestamp"), semreg.Value{Kind: semreg.ValueTime, Time: &semreg.TimePoint{
				ClockID: "clock.utc", UnixNanoseconds: "946684821000000000", UncertaintyNS: "0",
			}}, heartbeat, route},
		)
		if sample.code != "" {
			state := payloadDigest(vehiclePeerStatePayload(sample.code))
			expected = append(expected,
				expectedFact{route.key("operating_state"), semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{
					Namespace: vehiclePeerPrefix + "operating_state", Token: "failure", Known: true,
				}}, state, route},
				expectedFact{route.key("last_error_code"), semreg.Value{Kind: semreg.ValueText, Text: &sample.code}, state, route},
			)
		}
	}

	matches := func(view vehiclePeerCut) bool {
		if len(view.facts) != len(expected) {
			return false
		}
		for _, want := range expected {
			if !slices.ContainsFunc(view.facts, func(got semreg.FactCandidate) bool {
				return reflect.DeepEqual(got.Key, want.key) && got.Value != nil && reflect.DeepEqual(*got.Value, want.value)
			}) {
				return false
			}
		}
		for _, want := range expected {
			index := slices.IndexFunc(view.facts, func(got semreg.FactCandidate) bool { return reflect.DeepEqual(got.Key, want.key) })
			got := view.facts[index]
			grant := grants[slices.IndexFunc(grants, func(g portalconfig.ObservationGrant) bool { return g.Resource == want.route.vehicle })]
			if got.FreshnessPolicy != grant.Freshness || got.Quality.Assertion != semreg.AssertionObserved ||
				got.Quality.Qualification != semreg.QualificationQualified || got.Quality.Promotion != semreg.PromotionPromoted ||
				got.Origin.Kind != semreg.OriginNativeObservation || got.Origin.SourceID == nil {
				t.Fatalf("fact %v has incorrect grant policy, quality or origin: %+v", want.key, got)
			}
			if len(got.Evidence) != 1 || got.Evidence[0].Kind != "native.observation" || got.Evidence[0].Digest != want.evidence ||
				got.Evidence[0].Access != semreg.EvidenceAccessAuthorized {
				t.Fatalf("fact %v native evidence = %v, want authorized diagnosis payload %s", want.key, got.Evidence, want.evidence)
			}
			route := fmt.Sprintf("%s/%v/%d", want.route.ski, want.route.entity, want.route.feature)
			bindingEvidence := vehiclePeerDigest(t, []string{
				string(*got.Origin.SourceID), string(want.route.vehicle), want.route.role, route,
			})
			if got.BindingID == nil {
				t.Fatalf("fact %s on %s has no native binding", want.key.FactID, want.route.vehicle)
			}
			link := view.links[*got.BindingID]
			binding := view.bindings[*got.BindingID]
			if binding.NativeResource.Digest != bindingEvidence || link.Resource == nil || *link.Resource != want.route.vehicle ||
				link.State != semreg.LinkQualified || link.AssetID != view.resources[want.route.vehicle].asset {
				t.Fatalf("fact %s on %s native binding evidence = %s, link = %s, want %s qualified on the vehicle",
					want.key.FactID, want.route.vehicle, binding.NativeResource.Digest, vehiclePeerJSON(t, link), bindingEvidence)
			}
		}
		return true
	}
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		view := captureVehiclePeerCut(t, ctx, opened)
		if !reflect.DeepEqual(view.resources, before.resources) || !reflect.DeepEqual(view.relations, before.relations) {
			t.Fatal("diagnosis changed the configured resource ownership or vehicle links")
		}
		if matches(view) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("managed cut did not converge: got %+v, want samples %+v: %v", view.facts, samples, ctx.Err())
		case <-tick.C:
		}
	}
}

func vehiclePeerQuantity(coefficient string, unit semreg.DefinitionID) semreg.Value {
	return semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{
		Number: semreg.Decimal{Coefficient: coefficient}, Unit: unit,
	}}
}

func vehiclePeerDigest(t *testing.T, value any) semreg.Digest {
	t.Helper()
	return semreg.Digest(fmt.Sprintf("sha256:%x", sha256.Sum256(vehiclePeerJSON(t, value))))
}

func vehiclePeerJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
