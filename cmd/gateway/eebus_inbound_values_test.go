package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	eebusruntime "github.com/Project-Helianthus/helianthus-eebusreg"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// The synthetic node: the system itself, the hot-water circuit at entity 1 and
// heating zones at 2, 3 and 12. Entity 12 sorts before 2 and 3 as text, so a
// reader that numbered zones by slot order would swap them.
const eebusInboundTestSystem = "device/synthetic-device"

func eebusInboundTestSlot(entity int) string {
	return eebusInboundTestSystem + "/entity/" + strconv.Itoa(entity)
}

// eebusInboundFact is one published reading: a temperature in hundredths of a
// kelvin, or a token of the fact's own symbol namespace.
type eebusInboundFact struct {
	slot  string
	id    semreg.DefinitionID
	value semreg.Value
}

func (fact eebusInboundFact) candidate() semreg.CandidateID {
	return semreg.CandidateID("candidate:" + fact.slot + ":" + string(fact.id))
}

func eebusInboundKelvin(slot string, id semreg.DefinitionID, hundredths int) eebusInboundFact {
	return eebusInboundFact{slot, id, semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{
		Number: semreg.Decimal{Coefficient: strconv.Itoa(hundredths), Exponent10: -2}, Unit: "unit.kelvin",
	}}}
}

func eebusInboundToken(slot string, id semreg.DefinitionID, token string) eebusInboundFact {
	return eebusInboundFact{slot, id, semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{
		Namespace: id, Token: token, Known: true,
	}}}
}

// eebusInboundTestFacts are the readings of one node. Every zone has other
// numbers, so a value that reaches the wrong zone is seen.
func eebusInboundTestFacts() []eebusInboundFact {
	tank := eebusInboundTestSlot(1)
	facts := []eebusInboundFact{
		eebusInboundKelvin(eebusInboundTestSystem, "thermal.measurement.outdoor_air_temperature", 28065),
		eebusInboundToken(eebusInboundTestSystem, "thermal.overrun.one_time_dhw", "active"),
		eebusInboundKelvin(tank, "thermal.measurement.dhw_temperature", 32165),
		eebusInboundKelvin(tank, "thermal.setpoint.dhw_temperature_setpoint", 32315),
		eebusInboundToken(tank, "thermal.mode.dhw", "on"),
	}
	for index, entity := range []int{2, 3, 12} {
		zone := eebusInboundTestSlot(entity)
		facts = append(facts,
			eebusInboundKelvin(zone, "thermal.measurement.air_temperature", 29325+10*index),
			eebusInboundKelvin(zone, "thermal.setpoint.temperature_setpoint", 29425+10*index),
			eebusInboundToken(zone, "thermal.mode.zone", []string{"auto", "on", "off"}[index]))
	}
	return facts
}

func eebusInboundTestTexts() map[string]map[string]string {
	return map[string]map[string]string{
		eebusInboundTestSystem:   {"gateway_brand": "SyntheticBrand", "gateway_vendor": "SyntheticVendor"},
		eebusInboundTestSlot(1):  {"mode_changeable": "true"},
		eebusInboundTestSlot(2):  {"zone_name": "Zone 1", "mode_changeable": "true"},
		eebusInboundTestSlot(3):  {"zone_name": "Zone 2", "mode_changeable": "false"},
		eebusInboundTestSlot(12): {"zone_name": "Zone 3", "mode_changeable": "true"},
	}
}

// eebusInboundPeer is a synthetic peer driver. It publishes into the session
// that the real host gives to the configured primary instance.
type eebusInboundPeer struct {
	gatewayHostTestFactory
	sessions chan driver.Session
}

func (peer eebusInboundPeer) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return eebusInboundInstance{sessions: peer.sessions}, nil
}

type eebusInboundInstance struct {
	gatewayHostTestInstance
	sessions chan driver.Session
}

func (instance eebusInboundInstance) Start(_ context.Context, session driver.Session) error {
	instance.sessions <- session
	return nil
}

// eebusInboundTestNode is the publisher of one session.
type eebusInboundTestNode struct {
	t       *testing.T
	ctx     context.Context
	opened  *gatewayHost
	peer    eebusInboundPeer
	session driver.Session
	texts   map[string]map[string]string
	// revisions counts the publications of each fact and starts those of the
	// other records, which change only with the session. A changed record
	// must raise its revision by one.
	revisions map[semreg.CandidateID]int
	starts    int
	started   semreg.TimePoint
}

func openEEBusInboundTestNode(t *testing.T) *eebusInboundTestNode {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	peer := eebusInboundPeer{gatewayHostTestFactory{kind: peerRef.Driver}, make(chan driver.Session, 1)}
	opened, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), []gatewayHostInstance{{
		Kind: string(peerRef.Driver), Instance: string(peerRef.Instance), Enabled: true,
		Options: json.RawMessage(`{}`), statusID: peerStatusID,
	}}, peer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	node := &eebusInboundTestNode{t: t, ctx: ctx, opened: opened, peer: peer, revisions: map[semreg.CandidateID]int{}}
	node.accept()
	return node
}

// accept takes the session of the next start and publishes nothing.
func (node *eebusInboundTestNode) accept() {
	node.t.Helper()
	select {
	case node.session = <-node.peer.sessions:
	case <-node.ctx.Done():
		node.t.Fatal("the peer instance did not start")
	}
	if err := node.opened.site.WaitInitial(node.ctx); err != nil {
		node.t.Fatal(err)
	}
	node.starts++
	node.texts, node.started = nil, surfaceTime(time.Now())
}

func (node *eebusInboundTestNode) commit(fill func(*semreg.PublicationBatch)) {
	node.t.Helper()
	tx, err := node.session.Publisher().Begin(node.ctx)
	if err != nil {
		node.t.Fatal(err)
	}
	batch, err := node.session.Prepare(fill)
	if err == nil {
		err = tx.Stage(batch)
	}
	if err == nil {
		err = tx.Commit(node.ctx)
	}
	if err != nil {
		node.t.Fatal(errors.Join(err, tx.Abort(node.ctx)))
	}
}

// publish commits the resources and facts of the node and serves its texts.
func (node *eebusInboundTestNode) publish(facts []eebusInboundFact, texts map[string]map[string]string) {
	node.t.Helper()
	catalog, err := graph.Embedded()
	if err != nil {
		node.t.Fatal(err)
	}
	revision := semreg.Uint64(strconv.Itoa(node.starts))
	proof := []semreg.EvidenceRef{surfaceEvidence("inbound")}
	now := surfaceTime(time.Now())
	resourceID := func(slot string) semreg.ResourceID { return semreg.ResourceID("resource:" + slot) }
	kinds := map[string]semreg.DefinitionID{
		eebusInboundTestSystem: "resource.thermal_system", eebusInboundTestSlot(1): "resource.domestic_hot_water",
		eebusInboundTestSlot(2): "resource.zone", eebusInboundTestSlot(3): "resource.zone", eebusInboundTestSlot(12): "resource.zone",
	}
	node.commit(func(batch *semreg.PublicationBatch) {
		batch.SourceUpserts = []semreg.SourceDescriptor{{
			SourceID: batch.SourceID, SourceEpochID: batch.SourceEpochID, ProtocolID: "protocol.test", ProfileID: "profile.test",
			ProfileVersion: "1", RegistryEvidence: proof[0], StartedAt: node.started, State: semreg.SourceCurrent, Revision: revision,
		}}
		for slot, kind := range kinds {
			class, ok := catalog.ResourceKindClass(kind)
			if !ok {
				node.t.Fatalf("%s is not in the element catalog", kind)
			}
			id, binding := resourceID(slot), semreg.NativeBindingID("binding:"+slot)
			source, epoch := batch.SourceID, batch.SourceEpochID
			anchor := semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorNativeSlot, Slot: &slot, Evidence: proof}
			if slot != eebusInboundTestSystem {
				system := resourceID(eebusInboundTestSystem)
				anchor.Parent = &system
			}
			batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{
				ResourceID: id, Kind: kind, State: semreg.ResourceCurrent, Revision: revision, Anchor: anchor,
				Origin: semreg.OriginRef{Kind: semreg.OriginNativeObservation, OriginID: semreg.OriginID("origin:" + slot), SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: proof},
			})
			batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{
				BindingID: binding, AssetID: batch.AssetID, SourceID: batch.SourceID, SourceEpochID: batch.SourceEpochID,
				DriverGeneration: batch.DriverGeneration, NativeResource: proof[0], State: semreg.BindingCurrent, Revision: revision,
			})
			batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{
				AssetID: batch.AssetID, BindingID: binding, Resource: &id, State: semreg.LinkQualified, Basis: proof, Revision: revision,
			})
		}
		for _, fact := range facts {
			pack := semreg.PackRef{ID: "helianthus.pack.thermal", Version: "1.0.0"}
			subject, ok := catalog.FactSubject(pack, fact.id)
			if !ok {
				node.t.Fatalf("%s is not in the element catalog", fact.id)
			}
			id, binding, epoch := string(resourceID(fact.slot)), semreg.NativeBindingID("binding:"+fact.slot), batch.SourceEpochID
			node.revisions[fact.candidate()]++
			source, generation, value := batch.SourceID, batch.DriverGeneration, fact.value
			monotonic := semreg.MonotonicPoint{ClockEpochID: "epoch.observation", Nanoseconds: "1"}
			batch.FactUpserts = append(batch.FactUpserts, semreg.FactCandidate{
				CandidateID: fact.candidate(), Value: &value, Revision: semreg.Uint64(strconv.Itoa(node.revisions[fact.candidate()])), Evidence: proof,
				Key: semreg.FactKey{PackID: pack.ID, PackVersion: pack.Version, FactID: fact.id, Dimensions: []semreg.Dimension{{
					ID: semreg.DefinitionID(subject.Dimension), Value: semreg.Value{Kind: semreg.ValueText, Text: &id},
				}}},
				Quality: semreg.Quality{
					Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted,
					Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh,
					Reasons: []semreg.DefinitionID{"declared_by_specification"},
				},
				Times:           semreg.Times{PhenomenonAt: &now, SourceAt: &now, ReceivedAt: now, ReceiptMonotonic: monotonic, EvaluatedAt: now, EvaluateMonotonic: monotonic},
				FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy.heating", Version: "1.0.0", FreshForNS: "1000000000", RetainForNS: "2000000000", MaxWallUncertaintyNS: "0"},
				BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
				Origin: semreg.OriginRef{Kind: semreg.OriginNativeObservation, OriginID: semreg.OriginID("origin:" + string(fact.candidate())), SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: proof},
			})
		}
		slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return cmp.Compare(a.ResourceID, b.ResourceID) })
		slices.SortFunc(batch.BindingUpserts, func(a, b semreg.NativeBinding) int { return cmp.Compare(a.BindingID, b.BindingID) })
		slices.SortFunc(batch.IdentityLinkUpserts, func(a, b semreg.IdentityLink) int { return cmp.Compare(a.BindingID, b.BindingID) })
		slices.SortFunc(batch.FactUpserts, func(a, b semreg.FactCandidate) int { return cmp.Compare(a.CandidateID, b.CandidateID) })
	})
	first := node.texts == nil
	node.texts = texts
	if !first {
		return
	}
	native := node.session.Native()
	root := native.Root()
	for slot, named := range texts {
		ref, err := native.Node(driver.NodeSpec{Parent: &root, Kind: kinds[slot], Local: driver.NodeID(slot), Contract: "contract.test"})
		if err != nil {
			node.t.Fatal(err)
		}
		for name := range named {
			member := driver.MemberSpec{Local: driver.MemberID(name), Schema: "native.text", Mode: "read", Scope: "instance"}
			if err := native.ReadMember(ref, member, func(context.Context) ([]byte, error) { return []byte(node.texts[slot][name]), nil }); err != nil {
				node.t.Fatal(err)
			}
		}
	}
}

// withdraw takes back facts, as the driver does for a value that is no longer
// observed.
func (node *eebusInboundTestNode) withdraw(facts ...eebusInboundFact) {
	node.t.Helper()
	node.commit(func(batch *semreg.PublicationBatch) {
		for _, fact := range facts {
			batch.FactWithdrawals = append(batch.FactWithdrawals, fact.candidate())
		}
		slices.Sort(batch.FactWithdrawals)
	})
}

func (node *eebusInboundTestNode) overlay() graphql.PromotedSemanticOverlay {
	return peerSemanticOverlay(node.ctx, node.opened)
}

// desire asks the host to start or stop the peer instance and waits for it.
func (node *eebusInboundTestNode) desire(method life.Method, want life.ObservedState) {
	node.t.Helper()
	// The host refuses a transition while it still clears the one before.
	eebusInboundWait(node.t, 10*time.Second, "the host accepts "+string(method), func() bool {
		status, err := node.opened.site.Snapshot(peerRef)
		if err == nil {
			_, err = node.opened.site.SetDesired(node.ctx, peerRef, method, status.DesiredRevision)
		}
		return err == nil
	})
	eebusInboundWait(node.t, 10*time.Second, "the peer instance is "+string(want), func() bool {
		status, err := node.opened.site.Snapshot(peerRef)
		return err == nil && status.ObservedState == want
	})
}

// eebusInboundTestBase is an eBUS base provider with three zones and no
// values of its own.
func eebusInboundTestBase() *graphql.LiveSemanticProvider {
	base := graphql.NewLiveSemanticProvider()
	base.SetZones([]graphql.Zone{{ID: "zone-1", Name: "One"}, {ID: "zone-2", Name: "Two"}, {ID: "zone-3", Name: "Three"}})
	return base
}

func eebusInboundWait(t *testing.T, limit time.Duration, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func eebusInboundFloat(value *float64, want float64) bool { return value != nil && *value == want }
func eebusInboundBool(value *bool, want bool) bool        { return value != nil && *value == want }

func assertEEBusInboundGraphQL(t *testing.T, provider graphql.SemanticProvider) {
	t.Helper()
	dhw := provider.DHW()
	if dhw == nil || !eebusInboundFloat(dhw.State.CurrentTempC, 48.5) || !eebusInboundFloat(dhw.Config.TargetTempC, 50) ||
		dhw.Config.OperatingMode != "on" || !eebusInboundBool(dhw.Config.OperationModeChangeable, true) || !eebusInboundBool(dhw.State.OverrunActive, true) {
		t.Fatalf("hot-water values = %#v", dhw)
	}
	system := provider.System()
	if system == nil || !eebusInboundFloat(system.State.OutdoorTemperature, 7.5) ||
		system.GatewayBrand == nil || *system.GatewayBrand != "SyntheticBrand" || system.GatewayVendor == nil || *system.GatewayVendor != "SyntheticVendor" {
		t.Fatalf("system values = %#v", system)
	}
	zones := provider.Zones()
	if len(zones) != 3 {
		t.Fatalf("zones = %#v", zones)
	}
	for index, zone := range zones {
		number := index + 1
		mode := []string{"auto", "on", "off"}[index]
		if zone.ID != "zone-"+strconv.Itoa(number) || !eebusInboundFloat(zone.State.CurrentTempC, float64(200+number)/10) ||
			!eebusInboundFloat(zone.Config.TargetTempC, float64(210+number)/10) || zone.Config.OperatingMode != mode ||
			!eebusInboundBool(zone.Config.OperationModeChangeable, number != 2) ||
			zone.Config.SourceLabel == nil || *zone.Config.SourceLabel != "Zone "+strconv.Itoa(number) {
			t.Fatalf("zone %d values = %#v", number, zone)
		}
	}
}

func assertEEBusInboundEmpty(t *testing.T, what string, overlay graphql.PromotedSemanticOverlay) {
	t.Helper()
	if !reflect.DeepEqual(overlay, graphql.PromotedSemanticOverlay{}) {
		t.Fatalf("%s left values: %#v", what, overlay)
	}
}

// The published values reach every GraphQL heating field through the reader
// that the composition installs.
func TestEEBusInboundGraphQLReturnsHotWaterSystemAndThreeZones(t *testing.T) {
	node := openEEBusInboundTestNode(t)
	composed := graphql.NewPromotedSemanticProvider(eebusInboundTestBase(), node.overlay)
	if zones := composed.Zones(); composed.DHW() != nil || composed.System() != nil || zones[0].State.CurrentTempC != nil || zones[0].Config.SourceLabel != nil {
		t.Fatal("values before the first publication")
	}
	node.publish(eebusInboundTestFacts(), eebusInboundTestTexts())
	assertEEBusInboundGraphQL(t, composed)
}

func TestEEBusInboundNonNullEBusValueWins(t *testing.T) {
	node := openEEBusInboundTestNode(t)
	node.publish(eebusInboundTestFacts(), eebusInboundTestTexts())
	base := eebusInboundTestBase()
	ebusTemp, ebusMode, ebusTarget := 19.25, "heat", 55.0
	base.SetZones([]graphql.Zone{{ID: "zone-1", State: graphql.ZoneState{CurrentTempC: &ebusTemp}, Config: graphql.ZoneConfig{OperatingMode: ebusMode}}, {ID: "zone-2"}, {ID: "zone-3"}})
	base.SetDHW(&graphql.DhwStatus{Config: graphql.DhwConfig{TargetTempC: &ebusTarget}})
	composed := graphql.NewPromotedSemanticProvider(base, node.overlay)
	zones := composed.Zones()
	if !eebusInboundFloat(zones[0].State.CurrentTempC, ebusTemp) || zones[0].Config.OperatingMode != ebusMode {
		t.Fatalf("eBUS zone value lost: %#v", zones[0])
	}
	if !eebusInboundFloat(zones[0].Config.TargetTempC, 21.1) || !eebusInboundFloat(zones[2].State.CurrentTempC, 20.3) {
		t.Fatalf("eeBUS value did not fill the missing fields: %#v", zones)
	}
	dhw := composed.DHW()
	if !eebusInboundFloat(dhw.Config.TargetTempC, ebusTarget) || !eebusInboundFloat(dhw.State.CurrentTempC, 48.5) {
		t.Fatalf("hot-water precedence = %#v", dhw)
	}
}

// The driver withdraws every value of a connection that ends or changes. The
// host does it for an instance that stops. Neither may leave a value behind,
// and the values of the next connection or start are read again.
func TestEEBusInboundBindingChangeDuringCycleEmptiesOverlay(t *testing.T) {
	t.Run("connection change", func(t *testing.T) {
		node := openEEBusInboundTestNode(t)
		node.publish(eebusInboundTestFacts(), eebusInboundTestTexts())
		composed := graphql.NewPromotedSemanticProvider(eebusInboundTestBase(), node.overlay)
		assertEEBusInboundGraphQL(t, composed)
		node.withdraw(eebusInboundTestFacts()...)
		node.texts = map[string]map[string]string{}
		assertEEBusInboundEmpty(t, "a withdrawn connection", node.overlay())
		node.publish(eebusInboundTestFacts(), eebusInboundTestTexts())
		assertEEBusInboundGraphQL(t, composed)
	})
	t.Run("instance stop", func(t *testing.T) {
		node := openEEBusInboundTestNode(t)
		node.publish(eebusInboundTestFacts(), eebusInboundTestTexts())
		composed := graphql.NewPromotedSemanticProvider(eebusInboundTestBase(), node.overlay)
		assertEEBusInboundGraphQL(t, composed)
		node.desire(life.MethodStop, life.ObservedStopped)
		assertEEBusInboundEmpty(t, "a stopped instance", node.overlay())
		node.desire(life.MethodStart, life.ObservedRunning)
		node.accept()
		assertEEBusInboundEmpty(t, "a restart before its first publication", node.overlay())
		node.publish(eebusInboundTestFacts(), eebusInboundTestTexts())
		assertEEBusInboundGraphQL(t, composed)
	})
}

// A value whose profile drifted is withdrawn alone. Each published fact is
// withdrawn in turn, and only the field it feeds may change.
func TestEEBusInboundProfileDriftWithdrawsValue(t *testing.T) {
	node := openEEBusInboundTestNode(t)
	facts := eebusInboundTestFacts()
	node.publish(facts, eebusInboundTestTexts())
	complete := node.overlay()
	fields := map[semreg.DefinitionID]func(*graphql.PromotedSemanticOverlay, string){
		"thermal.measurement.outdoor_air_temperature": func(o *graphql.PromotedSemanticOverlay, _ string) { o.System.OutdoorTemperature = nil },
		"thermal.overrun.one_time_dhw":                func(o *graphql.PromotedSemanticOverlay, _ string) { o.DHW.OverrunActive = nil },
		"thermal.measurement.dhw_temperature":         func(o *graphql.PromotedSemanticOverlay, _ string) { o.DHW.CurrentTempC = nil },
		"thermal.setpoint.dhw_temperature_setpoint":   func(o *graphql.PromotedSemanticOverlay, _ string) { o.DHW.TargetTempC = nil },
		"thermal.mode.dhw":                            func(o *graphql.PromotedSemanticOverlay, _ string) { o.DHW.OperatingMode = nil },
	}
	zone := func(clearField func(*graphql.PromotedZoneOverlay)) func(*graphql.PromotedSemanticOverlay, string) {
		return func(o *graphql.PromotedSemanticOverlay, slot string) {
			id := map[string]string{eebusInboundTestSlot(2): "zone-1", eebusInboundTestSlot(3): "zone-2", eebusInboundTestSlot(12): "zone-3"}[slot]
			item := o.Zones[id]
			clearField(&item)
			o.Zones[id] = item
		}
	}
	fields["thermal.measurement.air_temperature"] = zone(func(z *graphql.PromotedZoneOverlay) { z.CurrentTempC = nil })
	fields["thermal.setpoint.temperature_setpoint"] = zone(func(z *graphql.PromotedZoneOverlay) { z.TargetTempC = nil })
	fields["thermal.mode.zone"] = zone(func(z *graphql.PromotedZoneOverlay) { z.OperatingMode = nil })
	want := node.overlay()
	for _, fact := range facts {
		before := node.overlay()
		fields[fact.id](&want, fact.slot)
		node.withdraw(fact)
		if got := node.overlay(); !reflect.DeepEqual(got, want) || reflect.DeepEqual(got, before) {
			t.Fatalf("after %s of %s was withdrawn: %#v, want %#v", fact.id, fact.slot, got, want)
		}
	}
	node.publish(facts, eebusInboundTestTexts())
	if got := node.overlay(); !reflect.DeepEqual(got, complete) {
		t.Fatalf("after the values were observed again: %#v, want %#v", got, complete)
	}
}

// Two starts of the same inputs publish the same graph and give the same
// overlay.
func TestEEBusInboundTwoLifecyclesGiveEqualGraphs(t *testing.T) {
	type published struct {
		Resources []string
		Facts     []string
		Overlay   graphql.PromotedSemanticOverlay
	}
	read := func(node *eebusInboundTestNode) published {
		scope := driver.Filter{Assets: []semreg.AssetID{gatewayInstanceAsset(peerRef.Driver, peerRef.Instance)}}
		cut, err := node.opened.site.Tree().SemanticInput(scope).Capture(node.ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		result := published{Overlay: node.overlay()}
		for _, snapshot := range cut.Snapshots {
			for _, resource := range snapshot.Resources {
				result.Resources = append(result.Resources, fmt.Sprintf("%s %s %s %s", resource.ResourceID, resource.Kind, *resource.Anchor.Slot, resource.State))
			}
			for _, envelope := range snapshot.Facts {
				for _, candidate := range envelope.Candidates {
					encoded, err := json.Marshal([]any{envelope.Key, candidate.Value, candidate.Quality})
					if err != nil {
						t.Fatal(err)
					}
					result.Facts = append(result.Facts, string(encoded))
				}
			}
		}
		slices.Sort(result.Resources)
		slices.Sort(result.Facts)
		return result
	}
	node := openEEBusInboundTestNode(t)
	node.publish(eebusInboundTestFacts(), eebusInboundTestTexts())
	first := read(node)
	if len(first.Resources) != 5 || len(first.Facts) != len(eebusInboundTestFacts()) {
		t.Fatalf("the first lifecycle published %d resources and %d facts", len(first.Resources), len(first.Facts))
	}
	node.desire(life.MethodStop, life.ObservedStopped)
	node.desire(life.MethodStart, life.ObservedRunning)
	node.accept()
	node.publish(eebusInboundTestFacts(), eebusInboundTestTexts())
	if second := read(node); !reflect.DeepEqual(first, second) {
		t.Fatalf("the second lifecycle differs:\n%+v\n%+v", first, second)
	}
}

// callEEBusTestMethod calls a native method of the primary instance.
func callEEBusTestMethod(t *testing.T, ctx context.Context, site *host.Site, name, input string, data any) {
	t.Helper()
	cut, err := site.Cut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cut.Close() }()
	var method tree.MethodRef
	instance := peerRef.Instance
	if _, err := cut.Walk(ctx, host.WalkFilter{PageSize: 100, Filter: tree.Filter{Instance: &instance}}, func(entry host.WalkEntry) error {
		if entry.Descriptor.Kind == tree.EntryMethod && entry.Descriptor.Local == name {
			method = tree.MethodRef(entry.Descriptor.Ref)
		}
		return nil
	}); err != nil || method == "" {
		t.Fatalf("method %s: %q %v", name, method, err)
	}
	prepared, err := cut.Prepare(ctx, host.MethodSelection{Method: method, Input: tree.Input{Encoded: []byte(input)}})
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := site.Invoke(ctx, prepared)
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := site.WaitOutcome(ctx, receipt.ID)
	if err != nil || outcome.Error != "" {
		t.Fatalf("%s: %v %s", name, err, outcome.Error)
	}
	if err := json.Unmarshal(outcome.Native, &struct {
		Data any `json:"data"`
	}{data}); err != nil {
		t.Fatal(err)
	}
}

// openEEBusTestInstallation starts a runtime on the state root the way the
// gateway did before the switch, and returns it with its own identity.
func openEEBusTestInstallation(t *testing.T, ctx context.Context, root string) (eebusruntime.Runtime, eebusruntime.AdminV1, string) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().(*net.TCPAddr).AddrPort()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	runtime, admin, err := eebusruntime.NewOperatorRuntimeV1(eebusruntime.Config{
		Enabled: true, StateRoot: root, Interface: peerLoopbackInterface(t), DiscoveryEnabled: true,
		ListenAddress: address, PairingPolicy: eebusruntime.PairingPolicyClosed,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Shutdown() })
	if err := runtime.Start(ctx); err != nil {
		t.Fatal(err)
	}
	snapshot, failure := admin.Snapshot(ctx, eebusruntime.AdminSnapshotRequestV1{View: eebusruntime.AdminViewV1Trusted})
	if failure != nil {
		t.Fatal(failure)
	}
	return runtime, admin, snapshot.LocalSKI
}

// openEEBusTestRegistered opens the host with the primary instance of the
// flags on the state root below dir.
func openEEBusTestRegistered(t *testing.T, ctx context.Context, dir string) *gatewayHost {
	t.Helper()
	usePeerFlags(t, peerOnLoopback(t, dir, "discovery-enabled=true")...)
	opened, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), []gatewayHostInstance{activePeer.hostInstance(true)}, activePeer.factory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := opened.site.WaitInitial(ctx); err != nil {
		t.Fatal(err)
	}
	return opened
}

type peerTestStatus struct {
	Window       string `json:"pairing_window"`
	TrustedCount int    `json:"trusted_count"`
}

// The registered instance takes over the state root of an installation that ran
// before the switch: it keeps the identity that partners trust, opens no
// pairing window and is the only runtime on the root.
func TestEEBusInboundRegisteredInstanceKeepsExistingStateRoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	dir := peerDir(t)
	root := filepath.Join(dir, "peer-state")
	before, _, identity := openEEBusTestInstallation(t, ctx, root)
	if identity == "" {
		t.Fatal("the installation has no identity")
	}
	if err := before.Shutdown(); err != nil {
		t.Fatal(err)
	}
	opened := openEEBusTestRegistered(t, ctx, dir)
	var status peerTestStatus
	callEEBusTestMethod(t, ctx, opened.site, "status", `{}`, &status)
	if status.Window != "closed" {
		t.Fatalf("pairing window after the switch = %q", status.Window)
	}
	if planned := opened.planned(); !slices.Equal(planned, []string{peerRef.String()}) {
		t.Fatalf("instances on the state root = %v", planned)
	}
	second, err := eebusruntime.New(eebusruntime.Config{
		Enabled: true, StateRoot: root, Interface: peerLoopbackInterface(t),
		ListenAddress: netip.MustParseAddrPort("127.0.0.1:47124"), PairingPolicy: eebusruntime.PairingPolicyClosed,
	})
	if err != nil {
		t.Fatal(err)
	}
	startErr := second.Start(ctx)
	_ = second.Shutdown()
	if startErr == nil {
		t.Fatal("a second runtime started on the state root of the registered instance")
	}
	if err := opened.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, after := openEEBusTestInstallation(t, ctx, root); after != identity {
		t.Fatal("the registered instance replaced the identity of the installation")
	}
}
