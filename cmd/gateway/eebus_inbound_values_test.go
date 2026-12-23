package main

import (
	"cmp"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	"github.com/gorilla/websocket"
	"github.com/grandcat/zeroconf"
	"github.com/miekg/dns"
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
	return peerSemanticOverlay(node.ctx, node.opened, eebusInboundTestBase().Zones())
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

// hasPeerZoneValues reports whether the zone has the values published for the
// zone with this number.
func hasPeerZoneValues(zone graphql.Zone, number int) bool {
	return eebusInboundFloat(zone.State.CurrentTempC, float64(200+number)/10) && eebusInboundFloat(zone.Config.TargetTempC, float64(210+number)/10) &&
		zone.Config.OperatingMode == []string{"auto", "on", "off"}[number-1] && eebusInboundBool(zone.Config.OperationModeChangeable, number != 2)
}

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
		if zone.ID != "zone-"+strconv.Itoa(number) || !hasPeerZoneValues(zone, number) ||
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

// The driver publishes a zone name only for a zone that the user labelled. The
// values of the other zones reach GraphQL all the same, each in its own zone.
func TestEEBusInboundUnlabelledZonesKeepTheirValues(t *testing.T) {
	for _, labelled := range [][]int{{}, {3}, {2, 12}} {
		t.Run(fmt.Sprint("labelled entities ", labelled), func(t *testing.T) {
			node := openEEBusInboundTestNode(t)
			texts := eebusInboundTestTexts()
			for _, entity := range []int{2, 3, 12} {
				if !slices.Contains(labelled, entity) {
					delete(texts[eebusInboundTestSlot(entity)], "zone_name")
				}
			}
			node.publish(eebusInboundTestFacts(), texts)
			zones := graphql.NewPromotedSemanticProvider(eebusInboundTestBase(), node.overlay).Zones()
			for index, zone := range zones {
				number := index + 1
				if !hasPeerZoneValues(zone, number) {
					t.Errorf("zone %d values = %#v", number, zone)
				}
				if wantLabel := slices.Contains(labelled, []int{2, 3, 12}[index]); (zone.Config.SourceLabel != nil) != wantLabel {
					t.Errorf("zone %d label = %v; want one: %t", number, zone.Config.SourceLabel, wantLabel)
				}
			}
		})
	}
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

// callPeerTestMethod calls a native method of the primary instance.
func callPeerTestMethod(t *testing.T, ctx context.Context, site *host.Site, name, input string, data any) {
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

// peerTestNetwork is the interface and address on which a test runtime
// discovers its partner: the loopback interface where it carries multicast,
// else the first other interface that does.
func peerTestNetwork(t *testing.T) (net.Interface, netip.Addr) {
	t.Helper()
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	slices.SortStableFunc(interfaces, func(a, b net.Interface) int {
		return cmp.Compare(b.Flags&net.FlagLoopback, a.Flags&net.FlagLoopback)
	})
	const usable = net.FlagUp | net.FlagRunning | net.FlagMulticast
	for _, iface := range interfaces {
		if iface.Flags&usable != usable || iface.Flags&net.FlagPointToPoint != 0 {
			continue
		}
		addresses, err := iface.Addrs()
		if err != nil {
			t.Fatal(err)
		}
		for _, address := range addresses {
			if prefix, err := netip.ParsePrefix(address.String()); err == nil && prefix.Addr().Is4() {
				return iface, prefix.Addr()
			}
		}
	}
	t.Fatal("no interface carries multicast and has an IPv4 address")
	return net.Interface{}, netip.Addr{}
}

// peerTestInstallation is an eeBUS runtime that runs the way the gateway ran
// it before the switch, with its own identity.
type peerTestInstallation struct {
	runtime eebusruntime.Runtime
	admin   eebusruntime.AdminV1
	ski     string
	actions int
}

func openPeerTestInstallation(t *testing.T, ctx context.Context, root string) *peerTestInstallation {
	t.Helper()
	iface, address := peerTestNetwork(t)
	listener, err := net.Listen("tcp4", netip.AddrPortFrom(address, 0).String())
	if err != nil {
		t.Fatal(err)
	}
	endpoint := listener.Addr().(*net.TCPAddr).AddrPort()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	runtime, admin, err := eebusruntime.NewOperatorRuntimeV1(eebusruntime.Config{
		Enabled: true, StateRoot: root, Interface: iface.Name, DiscoveryEnabled: true,
		ListenAddress: netip.AddrPortFrom(address, endpoint.Port()), PairingPolicy: eebusruntime.PairingPolicyClosed,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Shutdown() })
	if err := runtime.Start(ctx); err != nil {
		t.Fatal(err)
	}
	installation := &peerTestInstallation{runtime: runtime, admin: admin}
	installation.ski = installation.view(t, ctx, eebusruntime.AdminViewV1Trusted).LocalSKI
	return installation
}

func (installation *peerTestInstallation) view(t *testing.T, ctx context.Context, view eebusruntime.AdminViewV1) eebusruntime.AdminSnapshotV1 {
	t.Helper()
	snapshot, failure := installation.admin.Snapshot(ctx, eebusruntime.AdminSnapshotRequestV1{View: view})
	if failure != nil {
		t.Fatalf("%s view: %s", view, failure.Code)
	}
	return snapshot
}

func (installation *peerTestInstallation) trusted(t *testing.T, ctx context.Context) []string {
	t.Helper()
	var trusted []string
	for _, partner := range installation.view(t, ctx, eebusruntime.AdminViewV1Trusted).Trusted {
		trusted = append(trusted, partner.SKI)
	}
	return trusted
}

func (installation *peerTestInstallation) precondition(revision uint64) eebusruntime.MutationPreconditionV1 {
	installation.actions++
	return eebusruntime.MutationPreconditionV1{IdempotencyKey: fmt.Sprint("pairing-", installation.actions), ExpectedStateRevision: revision}
}

// pair takes the operator steps that make the partner a trusted one. A step
// that is refused, because the state moved on, is taken again.
func (installation *peerTestInstallation) pair(t *testing.T, ctx context.Context, ski string) {
	t.Helper()
	windowOpen := false
	eebusInboundWait(t, 20*time.Second, "the installation connects to its partner", func() bool {
		snapshot := installation.view(t, ctx, eebusruntime.AdminViewV1Discovered)
		if !windowOpen {
			_, failure := installation.admin.OpenPairingWindow(ctx, eebusruntime.OpenPairingWindowRequestV1{
				MutationPreconditionV1: installation.precondition(snapshot.StateRevision), Duration: 2 * time.Minute,
			})
			windowOpen = failure == nil
			return false
		}
		index := slices.IndexFunc(snapshot.Discovered, func(row eebusruntime.DiscoveredPartnerV1) bool { return row.SKI == ski })
		if index < 0 {
			return false
		}
		selected, failure := installation.admin.Select(ctx, eebusruntime.SelectRequestV1{
			MutationPreconditionV1: installation.precondition(snapshot.StateRevision), Observation: snapshot.Discovered[index].Observation, ExpectedSKI: ski,
		})
		if failure != nil {
			return false
		}
		_, failure = installation.admin.Connect(ctx, eebusruntime.ConnectRequestV1{
			MutationPreconditionV1: installation.precondition(selected.StateRevision), Selection: selected.Selection,
		})
		return failure == nil
	})
	eebusInboundWait(t, 20*time.Second, "the installation trusts its partner", func() bool {
		if slices.Contains(installation.trusted(t, ctx), ski) {
			return true
		}
		snapshot := installation.view(t, ctx, eebusruntime.AdminViewV1Candidate)
		for _, candidate := range snapshot.Candidates {
			if candidate.SKI == ski && candidate.AssociationComplete {
				_, _ = installation.admin.Confirm(ctx, eebusruntime.ConfirmRequestV1{
					MutationPreconditionV1: installation.precondition(snapshot.StateRevision), Candidate: candidate.Candidate, ExpectedSKI: ski,
				})
			}
		}
		return false
	})
}

// peerTestAnnouncement is the service type and the text record of an announced
// service.
type peerTestAnnouncement struct {
	service string
	text    []string
}

// listenPeerTestAnnouncements receives the services announced on the network of
// the test, over each address family that carries multicast there. It is opened
// before the installation that it is to hear.
func listenPeerTestAnnouncements(t *testing.T) <-chan peerTestAnnouncement {
	t.Helper()
	iface, _ := peerTestNetwork(t)
	announced := make(chan peerTestAnnouncement)
	stop := make(chan struct{})
	var readers sync.WaitGroup
	t.Cleanup(readers.Wait) // Runs after the sockets below are closed.
	t.Cleanup(func() { close(stop) })
	listening := 0
	for network, group := range map[string]string{"udp4": "224.0.0.251", "udp6": "ff02::fb"} {
		connection, err := net.ListenMulticastUDP(network, &iface, &net.UDPAddr{IP: net.ParseIP(group), Port: 5353})
		if err != nil {
			t.Logf("no announcements over %s: %v", network, err)
			continue
		}
		listening++
		t.Cleanup(func() { _ = connection.Close() })
		readers.Go(func() {
			buffer := make([]byte, 65536)
			for {
				size, _, err := connection.ReadFromUDP(buffer)
				if err != nil {
					return
				}
				var message dns.Msg
				if message.Unpack(buffer[:size]) != nil {
					continue
				}
				for _, record := range slices.Concat(message.Answer, message.Extra) {
					text, ok := record.(*dns.TXT)
					if !ok {
						continue
					}
					labels := dns.SplitDomainName(text.Hdr.Name)
					if len(labels) != 4 {
						continue
					}
					select {
					case announced <- peerTestAnnouncement{labels[1] + "." + labels[2], text.Txt}:
					case <-stop:
						return
					}
				}
			}
		})
	}
	if listening == 0 {
		t.Fatal("no announcements can be received")
	}
	return announced
}

// openPeerTestPartner opens a synthetic partner that accepts every connection.
// It announces itself the way the installation does, with its own identity, and
// answers the connection handshake. It returns the SKI.
func openPeerTestPartner(t *testing.T, announcements <-chan peerTestAnnouncement, installation string) string {
	t.Helper()
	const partnerID = "synthetic-partner"
	var announcement peerTestAnnouncement
	for deadline := time.After(20 * time.Second); !slices.Contains(announcement.text, "ski="+installation); {
		select {
		case announcement = <-announcements:
		case <-deadline:
			t.Fatal("the installation announced no service")
		}
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	public, err := key.PublicKey.ECDH()
	if err != nil {
		t.Fatal(err)
	}
	identity := sha1.Sum(public.Bytes()) // The SKI is this digest of the public key.
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: partnerID}, SubjectKeyId: identity[:],
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true, IsCA: true,
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	iface, address := peerTestNetwork(t)
	listener, err := net.Listen("tcp4", netip.AddrPortFrom(address, 0).String())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upgrader := websocket.Upgrader{Subprotocols: websocket.Subprotocols(request), CheckOrigin: func(*http.Request) bool { return true }}
		connection, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		send := func(kind byte, body string) {
			_ = connection.WriteMessage(websocket.BinaryMessage, append([]byte{kind}, body...))
		}
		const ready = `{"connectionHello":[{"phase":"ready"},{"waiting":60000}]}`
		for {
			_, message, err := connection.ReadMessage()
			if err != nil {
				return
			}
			switch text := string(message); {
			case text == "\x00\x00":
				send(0, "\x00")
				send(1, ready)
			case strings.Contains(text, `"prolongationRequest":true`):
				send(1, ready)
			case strings.Contains(text, `"announceMax"`):
				send(1, `{"messageProtocolHandshake":[{"handshakeType":"select"},{"version":[{"major":1},{"minor":0}]},{"formats":[{"format":["JSON-UTF8"]}]}]}`)
			case strings.Contains(text, `"connectionPinState"`):
				send(1, `{"connectionPinState":[{"pinState":"none"}]}`)
			case strings.Contains(text, `"accessMethodsRequest"`):
				send(1, `{"accessMethods":[{"id":"`+partnerID+`"}]}`)
			}
		}
	}))
	_ = server.Listener.Close()
	server.Listener = listener
	server.TLS = &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{certificate}, PrivateKey: key}},
		ClientAuth:   tls.RequireAnyClientCert, MinVersion: tls.VersionTLS12,
	}
	server.StartTLS()
	t.Cleanup(func() {
		server.CloseClientConnections()
		server.Close()
	})
	ski := hex.EncodeToString(identity[:])
	text := slices.Clone(announcement.text)
	for index, field := range text {
		switch name, _, _ := strings.Cut(field, "="); name {
		case "id":
			text[index] = "id=" + partnerID
		case "ski":
			text[index] = "ski=" + ski
		}
	}
	announced, err := zeroconf.RegisterProxy(partnerID, announcement.service, "local.", listener.Addr().(*net.TCPAddr).Port,
		partnerID, []string{address.String()}, text, []net.Interface{iface})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(announced.Shutdown)
	return ski
}

// openPeerTestRegistered opens the host with the primary instance of the
// flags on the state root below dir.
func openPeerTestRegistered(t *testing.T, ctx context.Context, dir string) *gatewayHost {
	t.Helper()
	iface, address := peerTestNetwork(t)
	usePeerFlags(t, peerOnLoopback(t, dir, "discovery-enabled=true", "interfaces="+iface.Name, "subnets="+netip.PrefixFrom(address, 32).String())...)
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

type peerTestPartners struct {
	Partners []struct {
		SKI string `json:"remote_ski"`
	} `json:"partners"`
}

// The registered instance takes over the state root of an installation that ran
// before the switch: it keeps the identity that partners trust and the partners
// that the installation trusts, opens no pairing window and is the only runtime
// on the root.
func TestEEBusInboundRegisteredInstanceKeepsExistingStateRoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	dir := peerDir(t)
	root := filepath.Join(dir, "peer-state")
	announcements := listenPeerTestAnnouncements(t)
	before := openPeerTestInstallation(t, ctx, root)
	if before.ski == "" {
		t.Fatal("the installation has no identity")
	}
	partner := openPeerTestPartner(t, announcements, before.ski)
	before.pair(t, ctx, partner)
	trusted := before.trusted(t, ctx)
	if !slices.Equal(trusted, []string{partner}) {
		t.Fatalf("trusted partners before the switch = %v, want %s", trusted, partner)
	}
	if err := before.runtime.Shutdown(); err != nil {
		t.Fatal(err)
	}
	opened := openPeerTestRegistered(t, ctx, dir)
	var status peerTestStatus
	callPeerTestMethod(t, ctx, opened.site, "status", `{}`, &status)
	if status.Window != "closed" || status.TrustedCount != len(trusted) {
		t.Fatalf("after the switch: pairing window %q, %d trusted partners; want closed, %d", status.Window, status.TrustedCount, len(trusted))
	}
	var kept peerTestPartners
	callPeerTestMethod(t, ctx, opened.site, "partners", `{"view":"trusted"}`, &kept)
	var after []string
	for _, row := range kept.Partners {
		after = append(after, row.SKI)
	}
	if !slices.Equal(after, trusted) {
		t.Fatalf("trusted partners after the switch = %v, want %v", after, trusted)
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
	if after := openPeerTestInstallation(t, ctx, root); after.ski != before.ski {
		t.Fatal("the registered instance replaced the identity of the installation")
	}
}
