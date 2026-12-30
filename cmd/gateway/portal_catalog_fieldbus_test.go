package main

import (
	"context"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func fieldbusRecords(records []gatewayHostInstance, kind driver.DriverKind) []gatewayHostInstance {
	return slices.DeleteFunc(slices.Clone(records), func(record gatewayHostInstance) bool { return driver.DriverKind(record.Kind) != kind })
}

// omissions are the resources without a row, as "instance resource reason".
func (h *portalResourceHost) omissions() []string {
	h.t.Helper()
	_, _, diagnostics, err := newGatewayPortalCatalogSource(h.contributions).(*gatewayPortalCatalogSource).CaptureDiagnostics(time.Now)
	if err != nil {
		h.t.Fatal(err)
	}
	out := []string{}
	for _, omission := range diagnostics {
		out = append(out, omission.DriverID+" "+omission.ResourceID+" "+omission.Reason)
	}
	return out
}

func fieldbusPack(ref life.Ref, sample batteryModuleSample) portalResourceWant {
	return portalResourceWant{string(ref.Instance), "resource.battery_pack", "storage.state.soc", sample.Ratio, "unit.ratio"}
}

func portalRowIDs(rows []catalogv1.Resource) []string {
	var ids []string
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	return ids
}

// Two CAN batteries, one of the options and one declared, read by the
// registered driver from received frames, with the page of that driver.
func TestPortalResourcesOfDeclaredFieldbusBatteries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := startBatteryModules(t, false, false)
		f.deliver(t, f.input, "initial")
		f.deliver(t, f.peer, "peer")
		h := servePortalResources(t, f.host, 2, describingFactories(t, fieldbusRecords(f.sidecars.hostInstances, f.primary.Driver))...)
		first, second := fieldbusPack(f.primary, f.Samples["initial"]), fieldbusPack(f.sibling, f.Samples["peer"])
		want := []string{f.ResourcePrefix + string(f.primary.Instance) + "/battery", f.ResourcePrefix + string(f.sibling.Instance) + "/battery"}
		if got := portalRowIDs(h.require(first, second)); !slices.Equal(got, want) {
			t.Fatalf("rows = %q, want %q", got, want)
		}
		if got := h.omissions(); len(got) != 0 {
			t.Fatalf("omissions = %q", got)
		}
		h.requirePortalAbsence(f.sibling, first, second)
	})
}

// A battery that starts again has no row until it is read again. Its row then
// has the same identity, the new reading and the new source epoch. The row of
// the other battery stays as it was.
func TestPortalFieldbusBatteryRowFollowsItsSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := startBatteryModules(t, false, false)
		f.deliver(t, f.input, "initial")
		f.deliver(t, f.peer, "peer")
		h := servePortalResources(t, f.host, 2, describingFactories(t, fieldbusRecords(f.sidecars.hostInstances, f.primary.Driver))...)
		peer := fieldbusPack(f.sibling, f.Samples["peer"])
		before := h.require(fieldbusPack(f.primary, f.Samples["initial"]), peer)

		status, err := f.host.site.Snapshot(f.primary)
		if err != nil {
			t.Fatal(err)
		}
		requireRecoveryFixtureDecision(t, f.ctx, f.host.site, f.primary, life.MethodRestart, status.DesiredRevision)
		f.requireClosed(t, f.input)
		waitRecordedFieldbusEvent(t, f.ctx, f.next.waiting, "successor receive")
		waitForGatewayHostState(t, f.ctx, f.host, f.primary, life.ObservedRunning)
		m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == 2 })
		synctest.Wait()
		if between := h.require(peer); between[0].ID != before[1].ID || between[0].Source.SnapshotID != before[1].Source.SnapshotID {
			t.Fatalf("the other battery moved from %s to %s", before[1].Source.SnapshotID, between[0].Source.SnapshotID)
		}

		f.deliver(t, f.next, "successor")
		after := h.require(fieldbusPack(f.primary, f.Samples["successor"]), peer)
		if after[0].ID != before[0].ID || after[0].Source.SourceEpoch == before[0].Source.SourceEpoch || after[0].Source.BindingID == before[0].Source.BindingID {
			t.Fatalf("row %s in epoch %s after %s in epoch %s", after[0].ID, after[0].Source.SourceEpoch, before[0].ID, before[0].Source.SourceEpoch)
		}
	})
}

// zonesWant is the row of one published zone or circuit reading.
func zonesWant(t *testing.T, declaration zonesDeclaration, kind semreg.DefinitionID, facts []zonesFact, subject string) portalResourceWant {
	t.Helper()
	at := slices.IndexFunc(facts, func(fact zonesFact) bool { return fact.Subject == subject })
	if at < 0 {
		t.Fatalf("the fixture has no reading of %s", subject)
	}
	fact := facts[at]
	value, unit := portalQuantity(t, []semreg.FactCandidate{{Value: &semreg.Value{Quantity: &semreg.Quantity{
		Number: semreg.Decimal{Coefficient: fact.Coefficient, Exponent10: int32(fact.Exponent)}, Unit: semreg.DefinitionID(fact.Unit),
	}}}})
	return portalResourceWant{string(declaration.Instance), kind, semreg.DefinitionID(fact.Fact), value, unit}
}

// requireOwnReport checks that the report of a row accounts for no fact of another
// row.
func requireOwnReport(t *testing.T, row catalogv1.Resource, others ...string) {
	t.Helper()
	_, report := portalRowRecords(t, row)
	for _, disposition := range report.Dispositions {
		for _, key := range disposition.SourceKeys {
			for _, other := range others {
				if other != row.ID && portalKeyNames(key, semreg.ResourceID(other)) {
					t.Errorf("the report of %s accounts for %s of %s", row.ID, key.FactID, other)
				}
			}
		}
	}
}

// Two declared installations of variable refrigerant equipment. One has three
// zones in one asset, two of them with the same measurement, and a circuit. Each
// row shows the reading of its own resource. A zone that is not read, a stopped
// installation and a new session lend no value to another row.
func TestPortalResourcesOfDeclaredRefrigerantZones(t *testing.T) {
	fixture := loadZonesFixture(t)
	options := string(fixture.Primary.Options)
	at := strings.Index(options, `"second-unit"`)
	unit := at + strings.Index(options[at:], "33")
	fixture.Primary.Options = []byte(options[:unit] + `33,"wired_remote_humidity_zone":{"zone":"second-room","basis":"remote-mount","priority":1}` + options[unit+2:])
	const zones, supply, remote, second, circuit = "can/zones-a/thermal-system/", "supply-room", "remote-room", "second-room", "can/zones-a/refrigerant-circuit/declared-loop"
	const peerZones = "can/zones-b/thermal-system/"
	runZones(t, func(t *testing.T, ctx context.Context) {
		h := startZonesHost(t, ctx, fixture, map[string]int{fixture.Primary.Transport.Interface: 2, fixture.Sibling.Transport.Interface: 1}, nil, fixture.Primary, fixture.Sibling)
		primary, sibling := h.opened(fixture.Primary, 1), h.opened(fixture.Sibling, 1)
		served := servePortalResources(t, h.host, 2, describingFactories(t, fieldbusRecords(h.sidecars.hostInstances, fixture.Primary.Kind))...)
		// The remote control of one room is not read yet.
		h.deliver(primary, slices.DeleteFunc(slices.Clone(fixture.Publication), func(name string) bool { return name == "wired_humidity" })...)
		h.deliver(sibling, fixture.SiblingPublication...)

		air := zonesWant(t, fixture.Primary, "resource.zone", fixture.Facts, zones+supply)
		humidity := zonesWant(t, fixture.Primary, "resource.zone", fixture.Facts, zones+remote)
		pressure := zonesWant(t, fixture.Primary, "resource.refrigerant_circuit", fixture.Facts, circuit)
		secondHumidity := portalResourceWant{string(fixture.Primary.Instance), "resource.zone", humidity.fact, "81/100", humidity.unit}
		peerAir := zonesWant(t, fixture.Sibling, "resource.zone", fixture.SiblingFacts, peerZones+supply)
		peerHumidity := zonesWant(t, fixture.Sibling, "resource.zone", fixture.SiblingFacts, peerZones+remote)
		requireIDs := func(rows []catalogv1.Resource, want ...string) {
			t.Helper()
			if got := portalRowIDs(rows); !slices.Equal(got, want) {
				t.Fatalf("rows = %q, want %q", got, want)
			}
			for _, row := range rows {
				requireOwnReport(t, row, zones+supply, zones+remote, zones+second, circuit, peerZones+supply, peerZones+remote)
			}
		}
		requireIDs(served.require(air, secondHumidity, pressure, peerAir, peerHumidity), zones+supply, zones+second, circuit, peerZones+supply, peerZones+remote)
		if got := served.omissions(); !slices.Equal(got, []string{"zones-a " + zones + remote + " " + portalDropCapabilityUnbound}) {
			t.Fatalf("omissions = %q", got)
		}

		h.deliver(primary, "wired_humidity")
		complete := served.require(air, humidity, secondHumidity, pressure, peerAir, peerHumidity)
		requireIDs(complete, zones+supply, zones+remote, zones+second, circuit, peerZones+supply, peerZones+remote)
		if got := served.omissions(); len(got) != 0 {
			t.Fatalf("omissions = %q", got)
		}

		replacement := h.restart(fixture.Primary, primary)
		waitForGatewayHostState(t, ctx, h.host, fixture.Primary.ref(), life.ObservedRunning)
		m06Wait(t, func() bool { return len(served.contributions.snapshot().Accepted) == 2 })
		synctest.Wait()
		requireIDs(served.require(peerAir, peerHumidity), peerZones+supply, peerZones+remote)
		time.Sleep(time.Second)
		h.deliver(replacement, fixture.Successor...)
		successor := served.require(zonesWant(t, fixture.Primary, "resource.zone", fixture.SuccessorFacts, zones+supply),
			zonesWant(t, fixture.Primary, "resource.zone", fixture.SuccessorFacts, zones+remote),
			zonesWant(t, fixture.Primary, "resource.refrigerant_circuit", fixture.SuccessorFacts, circuit), peerAir, peerHumidity)
		requireIDs(successor, zones+supply, zones+remote, circuit, peerZones+supply, peerZones+remote)
		if successor[0].Source.SourceEpoch == complete[0].Source.SourceEpoch {
			t.Fatal("the new session kept the source epoch")
		}

		// The driver takes back a reading when another device has the address. The
		// row stays with the service, and no other zone lends it a value.
		h.fixture.Records["other_device"] = strings.Replace(h.fixture.Records["identity_room"], "0440", "0430", 1)
		h.deliver(replacement, "other_device")
		kept := 0
		for _, row := range portalReadServedFixture(t, served.catalog).Resources {
			if row.ID != zones+supply && row.ID != zones+remote {
				continue
			}
			kept++
			requireOwnReport(t, row, zones+supply, zones+remote, circuit)
			for _, fact := range []semreg.DefinitionID{air.fact, humidity.fact} {
				if found := served.rowFacts(row, fact); len(found) != 0 {
					t.Errorf("%s shows %s of a device that is gone: %+v", row.ID, fact, found)
				}
			}
		}
		if kept != 2 {
			t.Errorf("%d zone rows after the readings were taken back, want 2", kept)
		}

		served.stop(fixture.Primary.ref())
		m06Wait(t, func() bool { return len(served.contributions.snapshot().Accepted) == 1 })
		requireIDs(served.require(peerAir, peerHumidity), peerZones+supply, peerZones+remote)
	})
}
