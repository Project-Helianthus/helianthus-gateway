package main

import (
	"bytes"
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
const peerInboundTestSystem = "device/synthetic-device"

func peerInboundTestSlot(entity int) string {
	return peerInboundTestSystem + "/entity/" + strconv.Itoa(entity)
}

// peerInboundFact is one published reading: a temperature in hundredths of a
// kelvin, or a token of the fact's own symbol namespace.
type peerInboundFact struct {
	slot  string
	id    semreg.DefinitionID
	value semreg.Value
}

func (fact peerInboundFact) candidate() semreg.CandidateID {
	return semreg.CandidateID("candidate:" + fact.slot + ":" + string(fact.id))
}

func peerInboundKelvin(slot string, id semreg.DefinitionID, hundredths int) peerInboundFact {
	return peerInboundFact{slot, id, semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{
		Number: semreg.Decimal{Coefficient: strconv.Itoa(hundredths), Exponent10: -2}, Unit: "unit.kelvin",
	}}}
}

func peerInboundToken(slot string, id semreg.DefinitionID, token string) peerInboundFact {
	return peerInboundFact{slot, id, semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{
		Namespace: id, Token: token, Known: true,
	}}}
}

// peerInboundTestFacts are the readings of one node. Every zone has other
// numbers, so a value that reaches the wrong zone is seen.
func peerInboundTestFacts() []peerInboundFact {
	tank := peerInboundTestSlot(1)
	facts := []peerInboundFact{
		peerInboundKelvin(peerInboundTestSystem, "thermal.measurement.outdoor_air_temperature", 28065),
		peerInboundToken(peerInboundTestSystem, "thermal.overrun.one_time_dhw", "active"),
		peerInboundKelvin(tank, "thermal.measurement.dhw_temperature", 32165),
		peerInboundKelvin(tank, "thermal.setpoint.dhw_temperature_setpoint", 32315),
		peerInboundToken(tank, "thermal.mode.dhw", "on"),
	}
	for index, entity := range []int{2, 3, 12} {
		zone := peerInboundTestSlot(entity)
		facts = append(facts,
			peerInboundKelvin(zone, "thermal.measurement.air_temperature", 29325+10*index),
			peerInboundKelvin(zone, "thermal.setpoint.temperature_setpoint", 29425+10*index),
			peerInboundToken(zone, "thermal.mode.zone", []string{"auto", "on", "off"}[index]))
	}
	return facts
}

func peerInboundTestTexts() map[string]map[string]string {
	return map[string]map[string]string{
		peerInboundTestSystem:   {"gateway_brand": "SyntheticBrand", "gateway_vendor": "SyntheticVendor"},
		peerInboundTestSlot(1):  {"mode_changeable": "true"},
		peerInboundTestSlot(2):  {"zone_name": "Zone 1", "mode_changeable": "true"},
		peerInboundTestSlot(3):  {"zone_name": "Zone 2", "mode_changeable": "false"},
		peerInboundTestSlot(12): {"zone_name": "Zone 3", "mode_changeable": "true"},
	}
}

// peerInboundPeer is a synthetic peer driver. It publishes into the session
// that the real host gives to the configured primary instance.
type peerInboundPeer struct {
	gatewayHostTestFactory
	sessions chan driver.Session
}

func (peer peerInboundPeer) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return peerInboundInstance{sessions: peer.sessions}, nil
}

type peerInboundInstance struct {
	gatewayHostTestInstance
	sessions chan driver.Session
}

func (instance peerInboundInstance) Start(_ context.Context, session driver.Session) error {
	instance.sessions <- session
	return nil
}

// peerInboundTestNode is the publisher of one session.
type peerInboundTestNode struct {
	t       *testing.T
	ctx     context.Context
	opened  *gatewayHost
	peer    peerInboundPeer
	session driver.Session
	texts   map[string]map[string]string
	// revisions counts the publications of each fact and starts those of the
	// other records, which change only with the session. A changed record
	// must raise its revision by one.
	revisions map[semreg.CandidateID]int
	starts    int
	started   semreg.TimePoint
}

func openPeerInboundTestNode(t *testing.T) *peerInboundTestNode {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	peer := peerInboundPeer{gatewayHostTestFactory{kind: peerRef.Driver}, make(chan driver.Session, 1)}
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
	node := &peerInboundTestNode{t: t, ctx: ctx, opened: opened, peer: peer, revisions: map[semreg.CandidateID]int{}}
	node.accept()
	return node
}

// accept takes the session of the next start and publishes nothing.
func (node *peerInboundTestNode) accept() {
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

func (node *peerInboundTestNode) commit(fill func(*semreg.PublicationBatch)) {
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
func (node *peerInboundTestNode) publish(facts []peerInboundFact, texts map[string]map[string]string) {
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
		peerInboundTestSystem: "resource.thermal_system", peerInboundTestSlot(1): "resource.domestic_hot_water",
		peerInboundTestSlot(2): "resource.zone", peerInboundTestSlot(3): "resource.zone", peerInboundTestSlot(12): "resource.zone",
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
			if slot != peerInboundTestSystem {
				system := resourceID(peerInboundTestSystem)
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
func (node *peerInboundTestNode) withdraw(facts ...peerInboundFact) {
	node.t.Helper()
	node.commit(func(batch *semreg.PublicationBatch) {
		for _, fact := range facts {
			batch.FactWithdrawals = append(batch.FactWithdrawals, fact.candidate())
		}
		slices.Sort(batch.FactWithdrawals)
	})
}

func (node *peerInboundTestNode) overlay() graphql.PromotedSemanticOverlay {
	return peerSemanticOverlay(node.ctx, node.opened, peerInboundTestBase().Zones())
}

// desire asks the host to start or stop the peer instance and waits for it.
func (node *peerInboundTestNode) desire(method life.Method, want life.ObservedState) {
	node.t.Helper()
	// The host refuses a transition while it still clears the one before.
	peerInboundWait(node.t, 10*time.Second, "the host accepts "+string(method), func() bool {
		status, err := node.opened.site.Snapshot(peerRef)
		if err == nil {
			_, err = node.opened.site.SetDesired(node.ctx, peerRef, method, status.DesiredRevision)
		}
		return err == nil
	})
	peerInboundWait(node.t, 10*time.Second, "the peer instance is "+string(want), func() bool {
		status, err := node.opened.site.Snapshot(peerRef)
		return err == nil && status.ObservedState == want
	})
}

// peerInboundTestBase is the provider of another driver with three zones
// and no values of its own.
func peerInboundTestBase() *graphql.LiveSemanticProvider {
	base := graphql.NewLiveSemanticProvider()
	base.SetZones([]graphql.Zone{{ID: "zone-1", Name: "One"}, {ID: "zone-2", Name: "Two"}, {ID: "zone-3", Name: "Three"}})
	return base
}

func peerInboundWait(t *testing.T, limit time.Duration, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func peerInboundFloat(value *float64, want float64) bool { return value != nil && *value == want }
func peerInboundBool(value *bool, want bool) bool        { return value != nil && *value == want }

// hasPeerZoneValues reports whether the zone has the values published for the
// zone with this number.
func hasPeerZoneValues(zone graphql.Zone, number int) bool {
	return peerInboundFloat(zone.State.CurrentTempC, float64(200+number)/10) && peerInboundFloat(zone.Config.TargetTempC, float64(210+number)/10) &&
		zone.Config.OperatingMode == []string{"auto", "on", "off"}[number-1] && peerInboundBool(zone.Config.OperationModeChangeable, number != 2)
}

func assertPeerInboundGraphQL(t *testing.T, provider graphql.SemanticProvider) {
	t.Helper()
	dhw := provider.DHW()
	if dhw == nil || !peerInboundFloat(dhw.State.CurrentTempC, 48.5) || !peerInboundFloat(dhw.Config.TargetTempC, 50) ||
		dhw.Config.OperatingMode != "on" || !peerInboundBool(dhw.Config.OperationModeChangeable, true) || !peerInboundBool(dhw.State.OverrunActive, true) {
		t.Fatalf("hot-water values = %#v", dhw)
	}
	system := provider.System()
	if system == nil || !peerInboundFloat(system.State.OutdoorTemperature, 7.5) ||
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

func assertPeerInboundEmpty(t *testing.T, what string, overlay graphql.PromotedSemanticOverlay) {
	t.Helper()
	if !reflect.DeepEqual(overlay, graphql.PromotedSemanticOverlay{}) {
		t.Fatalf("%s left values: %#v", what, overlay)
	}
}

// The published values reach every GraphQL heating field through the reader
// that the composition installs.
func TestPeerInboundGraphQLReturnsHotWaterSystemAndThreeZones(t *testing.T) {
	node := openPeerInboundTestNode(t)
	composed := graphql.NewPromotedSemanticProvider(peerInboundTestBase(), node.overlay)
	if zones := composed.Zones(); composed.DHW() != nil || composed.System() != nil || zones[0].State.CurrentTempC != nil || zones[0].Config.SourceLabel != nil {
		t.Fatal("values before the first publication")
	}
	node.publish(peerInboundTestFacts(), peerInboundTestTexts())
	assertPeerInboundGraphQL(t, composed)
}

// The driver publishes a zone name only for a zone that the user labelled. The
// values of the other zones reach GraphQL all the same, each in its own zone.
func TestPeerInboundUnlabelledZonesKeepTheirValues(t *testing.T) {
	for _, labelled := range [][]int{{}, {3}, {2, 12}} {
		t.Run(fmt.Sprint("labelled entities ", labelled), func(t *testing.T) {
			node := openPeerInboundTestNode(t)
			texts := peerInboundTestTexts()
			for _, entity := range []int{2, 3, 12} {
				if !slices.Contains(labelled, entity) {
					delete(texts[peerInboundTestSlot(entity)], "zone_name")
				}
			}
			node.publish(peerInboundTestFacts(), texts)
			zones := graphql.NewPromotedSemanticProvider(peerInboundTestBase(), node.overlay).Zones()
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

func TestPeerInboundNonNullBaseValueWins(t *testing.T) {
	node := openPeerInboundTestNode(t)
	node.publish(peerInboundTestFacts(), peerInboundTestTexts())
	base := peerInboundTestBase()
	baseTemp, baseMode, baseTarget := 19.25, "heat", 55.0
	base.SetZones([]graphql.Zone{{ID: "zone-1", State: graphql.ZoneState{CurrentTempC: &baseTemp}, Config: graphql.ZoneConfig{OperatingMode: baseMode}}, {ID: "zone-2"}, {ID: "zone-3"}})
	base.SetDHW(&graphql.DhwStatus{Config: graphql.DhwConfig{TargetTempC: &baseTarget}})
	composed := graphql.NewPromotedSemanticProvider(base, node.overlay)
	zones := composed.Zones()
	if !peerInboundFloat(zones[0].State.CurrentTempC, baseTemp) || zones[0].Config.OperatingMode != baseMode {
		t.Fatalf("zone value of the other driver lost: %#v", zones[0])
	}
	if !peerInboundFloat(zones[0].Config.TargetTempC, 21.1) || !peerInboundFloat(zones[2].State.CurrentTempC, 20.3) {
		t.Fatalf("peer value did not fill the missing fields: %#v", zones)
	}
	dhw := composed.DHW()
	if !peerInboundFloat(dhw.Config.TargetTempC, baseTarget) || !peerInboundFloat(dhw.State.CurrentTempC, 48.5) {
		t.Fatalf("hot-water precedence = %#v", dhw)
	}
}

// The driver withdraws every value of a connection that ends or changes. The
// host does it for an instance that stops. Neither may leave a value behind,
// and the values of the next connection or start are read again.
func TestPeerInboundBindingChangeDuringCycleEmptiesOverlay(t *testing.T) {
	t.Run("connection change", func(t *testing.T) {
		node := openPeerInboundTestNode(t)
		node.publish(peerInboundTestFacts(), peerInboundTestTexts())
		composed := graphql.NewPromotedSemanticProvider(peerInboundTestBase(), node.overlay)
		assertPeerInboundGraphQL(t, composed)
		node.withdraw(peerInboundTestFacts()...)
		node.texts = map[string]map[string]string{}
		assertPeerInboundEmpty(t, "a withdrawn connection", node.overlay())
		node.publish(peerInboundTestFacts(), peerInboundTestTexts())
		assertPeerInboundGraphQL(t, composed)
	})
	t.Run("instance stop", func(t *testing.T) {
		node := openPeerInboundTestNode(t)
		node.publish(peerInboundTestFacts(), peerInboundTestTexts())
		composed := graphql.NewPromotedSemanticProvider(peerInboundTestBase(), node.overlay)
		assertPeerInboundGraphQL(t, composed)
		node.desire(life.MethodStop, life.ObservedStopped)
		assertPeerInboundEmpty(t, "a stopped instance", node.overlay())
		node.desire(life.MethodStart, life.ObservedRunning)
		node.accept()
		assertPeerInboundEmpty(t, "a restart before its first publication", node.overlay())
		node.publish(peerInboundTestFacts(), peerInboundTestTexts())
		assertPeerInboundGraphQL(t, composed)
	})
}

// A value whose profile drifted is withdrawn alone. Each published fact is
// withdrawn in turn, and only the field it feeds may change.
func TestPeerInboundProfileDriftWithdrawsValue(t *testing.T) {
	node := openPeerInboundTestNode(t)
	facts := peerInboundTestFacts()
	node.publish(facts, peerInboundTestTexts())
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
			id := map[string]string{peerInboundTestSlot(2): "zone-1", peerInboundTestSlot(3): "zone-2", peerInboundTestSlot(12): "zone-3"}[slot]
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
	node.publish(facts, peerInboundTestTexts())
	if got := node.overlay(); !reflect.DeepEqual(got, complete) {
		t.Fatalf("after the values were observed again: %#v, want %#v", got, complete)
	}
}

// Two starts of the same inputs publish the same graph and give the same
// overlay.
func TestPeerInboundTwoLifecyclesGiveEqualGraphs(t *testing.T) {
	type published struct {
		Resources []string
		Facts     []string
		Overlay   graphql.PromotedSemanticOverlay
	}
	read := func(node *peerInboundTestNode) published {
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
	node := openPeerInboundTestNode(t)
	node.publish(peerInboundTestFacts(), peerInboundTestTexts())
	first := read(node)
	if len(first.Resources) != 5 || len(first.Facts) != len(peerInboundTestFacts()) {
		t.Fatalf("the first lifecycle published %d resources and %d facts", len(first.Resources), len(first.Facts))
	}
	node.desire(life.MethodStop, life.ObservedStopped)
	node.desire(life.MethodStart, life.ObservedRunning)
	node.accept()
	node.publish(peerInboundTestFacts(), peerInboundTestTexts())
	if second := read(node); !reflect.DeepEqual(first, second) {
		t.Fatalf("the second lifecycle differs:\n%+v\n%+v", first, second)
	}
}

// invokePeerTestMethod calls a native method of the primary instance and
// returns its native result.
func invokePeerTestMethod(t *testing.T, ctx context.Context, site *host.Site, name, input string) []byte {
	t.Helper()
	encoded, failure := callPeerTestMethod(t, ctx, site, name, input)
	if failure != "" {
		t.Fatalf("%s: %s", name, failure)
	}
	return encoded
}

// callPeerTestMethod returns the error code the driver answers instead of
// failing the test on it.
func callPeerTestMethod(t *testing.T, ctx context.Context, site *host.Site, name, input string) ([]byte, string) {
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
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return outcome.Native, string(outcome.Error)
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

// readPeerTestView decodes the data that a read of the primary instance answers
// and returns the state revision of the answer.
func readPeerTestView(t *testing.T, ctx context.Context, site *host.Site, name, input string, data any) uint64 {
	t.Helper()
	envelope := struct {
		Revision uint64 `json:"state_revision"`
		Data     any    `json:"data"`
	}{Data: data}
	if err := json.Unmarshal(invokePeerTestMethod(t, ctx, site, name, input), &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope.Revision
}

type peerTestStatus struct {
	Window       string `json:"pairing_window"`
	TrustedCount int    `json:"trusted_count"`
}

type peerTestPartners struct {
	Partners []struct {
		SKI         string `json:"remote_ski"`
		Observation string `json:"observation_id"`
	} `json:"partners"`
}

func trustedPeerTestPartners(t *testing.T, ctx context.Context, site *host.Site) []string {
	t.Helper()
	var view peerTestPartners
	readPeerTestView(t, ctx, site, "partners", `{"view":"trusted"}`, &view)
	var trusted []string
	for _, row := range view.Partners {
		trusted = append(trusted, row.SKI)
	}
	return trusted
}

// pairPeerTestPartner takes the operator steps that make the partner a trusted
// one. A step that is refused, because the state moved on, is taken again.
func pairPeerTestPartner(t *testing.T, ctx context.Context, site *host.Site, ski string) {
	t.Helper()
	type outcome struct {
		Revision  uint64 `json:"state_revision"`
		Selection string `json:"selection_id"`
	}
	actions := 0
	act := func(name string, revision uint64, input map[string]any) (result outcome, accepted bool) {
		t.Helper()
		actions++
		input["idempotency_key"], input["expected_state_revision"] = fmt.Sprint("pairing-", actions), revision
		encoded, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		answer, failure := callPeerTestMethod(t, ctx, site, name, string(encoded))
		if failure != "" {
			return outcome{}, false
		}
		if err := json.Unmarshal(answer, &result); err != nil {
			t.Fatal(err)
		}
		return result, true
	}
	windowOpen := false
	peerInboundWait(t, 20*time.Second, "the installation connects to its partner", func() bool {
		var discovered peerTestPartners
		revision := readPeerTestView(t, ctx, site, "partners", `{"view":"discovered"}`, &discovered)
		if !windowOpen {
			_, windowOpen = act("open_pairing_window", revision, map[string]any{"duration_ns": int64(2 * time.Minute)})
			return false
		}
		for _, row := range discovered.Partners {
			if row.SKI != ski {
				continue
			}
			selected, accepted := act("select", revision, map[string]any{"ski": ski, "observation_id": row.Observation})
			if !accepted {
				return false
			}
			_, accepted = act("connect", selected.Revision, map[string]any{"ski": ski, "selection_id": selected.Selection})
			return accepted
		}
		return false
	})
	peerInboundWait(t, 20*time.Second, "the installation trusts its partner", func() bool {
		if slices.Contains(trustedPeerTestPartners(t, ctx, site), ski) {
			return true
		}
		var candidates peerTestPartners
		revision := readPeerTestView(t, ctx, site, "partners", `{"view":"candidate"}`, &candidates)
		for _, row := range candidates.Partners {
			if row.SKI == ski {
				_, _ = act("confirm", revision, map[string]any{"ski": ski})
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

// openPeerTestRegistered opens the host with the primary instance of the flags
// on the state root below dir, and returns it with the certificate that its
// listener presents to partners.
func openPeerTestRegistered(t *testing.T, ctx context.Context, dir string) (*gatewayHost, []byte) {
	t.Helper()
	iface, address := peerTestNetwork(t)
	options := peerOnLoopback(t, dir, "discovery-enabled=true", "interfaces="+iface.Name, "subnets="+netip.PrefixFrom(address, 32).String())
	usePeerFlags(t, options...)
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
	_, port, err := net.SplitHostPort(peerAddress(t, options))
	if err != nil {
		t.Fatal(err)
	}
	var certificate []byte
	connection, err := tls.Dial("tcp4", net.JoinHostPort(address.String(), port), &tls.Config{
		InsecureSkipVerify: true, // The certificate is what the test reads.
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			certificate = bytes.Clone(raw[0])
			return nil
		},
	})
	if err == nil {
		_ = connection.Close()
	}
	if len(certificate) == 0 {
		t.Fatalf("the listener presented no certificate: %v", err)
	}
	return opened, certificate
}

// The registered instance runs on the state root that an earlier run left: it
// keeps the identity that partners trust and the partners that the earlier run
// trusted, opens no pairing window and is the only instance on the root.
func TestPeerInboundRegisteredInstanceKeepsExistingStateRoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	dir := peerDir(t)
	announcements := listenPeerTestAnnouncements(t)
	before, identity := openPeerTestRegistered(t, ctx, dir)
	certificate, err := x509.ParseCertificate(identity)
	if err != nil {
		t.Fatal(err)
	}
	partner := openPeerTestPartner(t, announcements, hex.EncodeToString(certificate.SubjectKeyId))
	pairPeerTestPartner(t, ctx, before.site, partner)
	trusted := trustedPeerTestPartners(t, ctx, before.site)
	if !slices.Equal(trusted, []string{partner}) {
		t.Fatalf("trusted partners of the earlier run = %v, want %s", trusted, partner)
	}
	if err := before.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	opened, after := openPeerTestRegistered(t, ctx, dir)
	if !bytes.Equal(after, identity) {
		t.Fatal("the registered instance replaced the identity of the installation")
	}
	var status peerTestStatus
	readPeerTestView(t, ctx, opened.site, "status", `{}`, &status)
	if status.Window != "closed" || status.TrustedCount != len(trusted) {
		t.Fatalf("on the existing state root: pairing window %q, %d trusted partners; want closed, %d", status.Window, status.TrustedCount, len(trusted))
	}
	if kept := trustedPeerTestPartners(t, ctx, opened.site); !slices.Equal(kept, trusted) {
		t.Fatalf("trusted partners on the existing state root = %v, want %v", kept, trusted)
	}
	if planned := opened.planned(); !slices.Equal(planned, []string{peerRef.String()}) {
		t.Fatalf("instances on the state root = %v", planned)
	}
	usePeerFlags(t, peerOnLoopback(t, dir)...)
	second, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), []gatewayHostInstance{activePeer.hostInstance(true)}, activePeer.factory)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Close(context.Background()) }()
	_ = second.Start(ctx)
	_ = second.site.WaitInitial(ctx)
	if state, err := second.site.Snapshot(peerRef); err != nil || state.ObservedState != life.ObservedFailed {
		t.Fatalf("a second instance on the state root is %+v (%v); want failed", state, err)
	}

	otherDir := peerDir(t)
	if _, other := openPeerTestRegistered(t, ctx, otherDir); bytes.Equal(other, identity) {
		t.Fatal("another state root has the same identity")
	}
}
