package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

// portalResourceHost is a started host behind the served Portal catalog and the
// public graph tools.
type portalResourceHost struct {
	t             *testing.T
	host          *gatewayHost
	surface       managedReplaySurface
	catalog       *http.ServeMux
	contributions *gatewayPortalCatalogContributions
	withdraw      func()
}

// servePortalResources follows the pages that the drivers describe.
func servePortalResources(t *testing.T, host *gatewayHost, pages int, factories ...driver.Factory) *portalResourceHost {
	t.Helper()
	h := &portalResourceHost{t: t, host: host, surface: newManagedReplaySurface(t, host), catalog: http.NewServeMux()}
	h.contributions, h.withdraw = followedPages(t, host, factories...)
	source := newGatewayPortalCatalogSource(h.contributions)
	bindGatewayComposedSurfaces(host, source)
	h.catalog.Handle("/graphql/portal/v1", newPortalCatalogV1Handler(source))
	m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == pages })
	return h
}

// describingFactories are the registered drivers with the given records planned.
func describingFactories(t *testing.T, records []gatewayHostInstance) []driver.Factory {
	t.Helper()
	factories := gatewayDriverFactories()
	for _, record := range records {
		for _, factory := range factories {
			if slices.Contains(factory.Descriptor().Kinds, driver.DriverKind(record.Kind)) {
				if _, err := factory.Plan(driver.Config{Instance: record.Instance, Enabled: true, Transport: record.Transport, Options: record.Options}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	return factories
}

func (h *portalResourceHost) stop(ref life.Ref) {
	h.t.Helper()
	status, err := h.host.site.Snapshot(ref)
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err := h.host.declarations.setDesired(context.Background(), ref, life.MethodStop, status.DesiredRevision); err != nil {
		h.t.Fatal(err)
	}
	m06Wait(h.t, func() bool {
		status, err := h.host.site.Snapshot(ref)
		return err == nil && status.ObservedState == life.ObservedStopped
	})
}

func (h *portalResourceHost) cut() graph.CutRef {
	h.t.Helper()
	cut, err := h.host.site.Tree().SemanticInput(driver.Filter{}).Capture(context.Background(), driver.Filter{})
	if err != nil {
		h.t.Fatal(err)
	}
	return cut.Ref
}

// portalResourceWant is the row of one page.
type portalResourceWant struct {
	contributor string
	kind        semreg.DefinitionID
	fact        semreg.DefinitionID
	value       string
	unit        semreg.DefinitionID
}

func portalQuantity(t *testing.T, candidates []semreg.FactCandidate) (string, semreg.DefinitionID) {
	t.Helper()
	if len(candidates) != 1 || candidates[0].Value == nil || candidates[0].Value.Quantity == nil {
		t.Fatalf("no single quantity: %+v", candidates)
	}
	quantity := candidates[0].Value.Quantity
	value, ok := new(big.Rat).SetString(fmt.Sprintf("%se%d", quantity.Number.Coefficient, quantity.Number.Exponent10))
	if !ok {
		t.Fatalf("invalid quantity %+v", quantity)
	}
	return value.RatString(), quantity.Unit
}

func portalRowRecords(t *testing.T, row catalogv1.Resource) (semreg.Snapshot, projection.ProjectionReport) {
	t.Helper()
	var snapshot semreg.Snapshot
	var report projection.ProjectionReport
	if err := errors.Join(json.Unmarshal(row.Source.Snapshot, &snapshot), json.Unmarshal(row.Source.Projection, &report)); err != nil {
		t.Fatal(err)
	}
	return snapshot, report
}

// require compares the served catalog with the lens that the public graph tool
// gives for the resource of each row at the same cut, and returns the rows in
// the order of want.
func (h *portalResourceHost) require(want ...portalResourceWant) []catalogv1.Resource {
	h.t.Helper()
	t, before := h.t, h.cut()
	catalog := portalReadServedFixture(t, h.catalog)
	if len(catalog.Resources) != len(want) {
		t.Fatalf("%d rows, want %d: %+v", len(catalog.Resources), len(want), catalog.Resources)
	}
	var rows []catalogv1.Resource
	for _, expected := range want {
		// Rows of one page differ by their value alone.
		at := slices.IndexFunc(catalog.Resources, func(row catalogv1.Resource) bool {
			if row.ContributionDriverID != expected.contributor || slices.ContainsFunc(rows, func(seen catalogv1.Resource) bool { return seen.ID == row.ID }) {
				return false
			}
			snapshot, _ := portalRowRecords(t, row)
			if !slices.ContainsFunc(snapshot.Resources, func(resource semreg.Resource) bool {
				return string(resource.ResourceID) == row.ID && resource.Kind == expected.kind
			}) {
				return false
			}
			found := h.rowFacts(row, expected.fact)
			if len(found) == 0 {
				return false
			}
			value, _ := portalQuantity(t, found)
			return value == expected.value
		})
		if at < 0 {
			t.Fatalf("no row of %s with %s = %s", expected.contributor, expected.fact, expected.value)
		}
		row := catalog.Resources[at]
		rows = append(rows, row)
		if _, unit := h.rowValue(row, expected.fact); unit != expected.unit {
			t.Errorf("%s: unit %s, want %s", row.ID, unit, expected.unit)
		}
		lens := semreg.DefinitionID("lens.energy_flow")
		if strings.HasPrefix(string(expected.fact), "thermal.") {
			lens = "lens.thermal"
		}
		h.requireGraph(row, before, expected.kind, lens)
	}
	if after := h.cut(); after.CutID != before.CutID {
		t.Fatalf("the host moved from cut %s to %s during the comparison", before.CutID, after.CutID)
	}
	return rows
}

// rowValue is the value of the one fact that the report of the row accounts for.
func (h *portalResourceHost) rowValue(row catalogv1.Resource, fact semreg.DefinitionID) (string, semreg.DefinitionID) {
	h.t.Helper()
	return portalQuantity(h.t, h.rowFacts(row, fact))
}

func (h *portalResourceHost) rowFacts(row catalogv1.Resource, fact semreg.DefinitionID) []semreg.FactCandidate {
	h.t.Helper()
	snapshot, report := portalRowRecords(h.t, row)
	var found []semreg.FactCandidate
	for _, envelope := range snapshot.Facts {
		accounted := slices.ContainsFunc(report.Dispositions, func(disposition projection.ProjectionDisposition) bool {
			return slices.ContainsFunc(disposition.SourceKeys, func(key semreg.FactKey) bool { return reflect.DeepEqual(key, envelope.Key) })
		})
		if envelope.Key.FactID == fact && accounted {
			found = append(found, envelope.Candidates...)
		}
	}
	return found
}

func (h *portalResourceHost) lens(resource semreg.ResourceID, id semreg.DefinitionID) graph.LensResult {
	h.t.Helper()
	data, failed := h.surface.call(mcp.SemanticLensGetTool, map[string]any{
		"entry": map[string]any{"kind": graph.EntryResource, "resource": resource}, "lens": id,
		"direction": graph.DirectionBoth, "depth": 16, "page_size": graph.MaxPageSize,
	})
	var lens graph.LensResult
	if err := json.Unmarshal(data, &lens); err != nil || failed {
		h.t.Fatalf("%s at %s: %v %s", id, resource, err, data)
	}
	return lens
}

// requireGraph compares a row with the lens that the public tool gives for it.
func (h *portalResourceHost) requireGraph(row catalogv1.Resource, cut graph.CutRef, kind, lensID semreg.DefinitionID) {
	h.t.Helper()
	t, id, asset := h.t, semreg.ResourceID(row.ID), semreg.AssetID(row.Source.AssetID)
	snapshot, report := portalRowRecords(t, row)
	lens := h.lens(id, lensID)
	member := graph.CutMember{AssetID: asset, SnapshotID: semreg.SnapshotID(row.Source.SnapshotID)}
	if lens.Cut.CutID != cut.CutID || !slices.Contains(lens.Cut.Members, member) || snapshot.SnapshotID != member.SnapshotID || report.SnapshotID != member.SnapshotID || report.Revisions != snapshot.Revisions {
		t.Fatalf("%s: row at %s, report at %s, graph at %+v", id, row.Source.SnapshotID, report.SnapshotID, lens.Cut)
	}
	// Membership: the lens holds the resource, with its asset and kind.
	if !slices.ContainsFunc(lens.Resources, func(resource graph.LensResource) bool {
		return resource.Resource.ResourceID == id && resource.AssetID == asset && resource.Resource.Kind == kind
	}) {
		t.Errorf("%s is no %s of %s in the lens", id, kind, asset)
	}
	// Metadata: the service and the capability of the row are those of the graph.
	if !slices.ContainsFunc(lens.Capabilities, func(capability semreg.CapabilityInstance) bool {
		return capability.AssetID == asset && string(capability.Definition.ID) == row.CapabilityID && string(capability.BindingID) == row.Source.BindingID &&
			string(capability.SourceEpochID) == row.Source.SourceEpoch && string(capability.DriverGeneration) == fmt.Sprint(row.Source.DriverGeneration) &&
			slices.ContainsFunc(lens.Services, func(service semreg.ServiceInstance) bool {
				return service.AssetID == asset && service.InstanceID == capability.ServiceInstance && service.Resource != nil && *service.Resource == id && string(service.Definition.ID) == row.ServiceID
			})
	}) {
		t.Errorf("%s: the lens has no %s of %s in the binding of the row", id, row.CapabilityID, row.ServiceID)
	}
	// Edges: the relations of the resource in the lens planes are those of the
	// snapshot of the row.
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	lenses := catalog.Lenses()
	planes := lenses[slices.IndexFunc(lenses, func(candidate graph.Lens) bool { return candidate.ID == lensID })].Planes
	var edges, served []string
	for _, relation := range snapshot.Relations {
		held, _ := catalog.PlanesOf(relation.Definition)
		if relation.State == semreg.LinkQualified && (relation.From == id || relation.To == id) && slices.ContainsFunc(held, func(plane graph.PlaneID) bool { return slices.Contains(planes, plane) }) {
			edges = append(edges, fmt.Sprint(relation.Definition.ID, relation.From, relation.To))
		}
	}
	for _, relation := range lens.Relations {
		if relation.InPlane && relation.AssetID == asset && (relation.From == id || relation.To == id) {
			served = append(served, fmt.Sprint(relation.Definition.ID, relation.From, relation.To))
		}
	}
	slices.Sort(edges)
	slices.Sort(served)
	if !slices.Equal(edges, served) {
		t.Errorf("%s: edges %v, the lens has %v", id, edges, served)
	}
	// The report names that lens, and cites only what the lens holds.
	if report.Manifest.Lens == nil || *report.Manifest.Lens != lens.Lens {
		t.Fatalf("%s: the report names lens %v, want %s", id, report.Manifest.Lens, lens.Lens)
	}
	cited := map[semreg.ResourceID]bool{}
	for _, disposition := range report.Dispositions {
		for _, resource := range disposition.Resources {
			cited[resource] = true
			if !slices.ContainsFunc(lens.Resources, func(held graph.LensResource) bool {
				return held.Resource.ResourceID == resource && held.AssetID == asset
			}) {
				t.Errorf("%s: %s cites %s, which the lens does not hold", id, disposition.ItemID, resource)
			}
		}
		if disposition.Resources == nil && len(disposition.SourceKeys) == 0 && disposition.Reason == nil {
			t.Errorf("%s: %s is omitted without a reason", id, disposition.ItemID)
		}
	}
	if len(cited) == 0 {
		t.Errorf("%s: the report cites no resource", id)
	}
}

// requireViewsInReportLens fails unless the Portal shows each lens view of the
// page in the lens that the report of the row names, and that lens, read from
// its roots as the Portal does, holds every field of the view for the row.
func (h *portalResourceHost) requireViewsInReportLens(rows []catalogv1.Resource) {
	h.t.Helper()
	t := h.t
	accepted := h.contributions.snapshot().Accepted
	for _, row := range rows {
		at := slices.IndexFunc(accepted, func(descriptor contributionv1.AcceptedDescriptor) bool {
			return descriptor.Key.DriverID == row.ContributionDriverID && descriptor.Key.ManifestID == row.ContributionManifestID
		})
		if at < 0 {
			t.Fatalf("%s: no page %s", row.ID, row.ContributionManifestID)
		}
		page := accepted[at].Manifest
		_, report := portalRowRecords(t, row)
		if report.Manifest.Lens == nil {
			t.Fatalf("%s: the report names no lens", row.ID)
		}
		reported := *report.Manifest.Lens
		data, failed := h.surface.call(mcp.SemanticLensGetTool, map[string]any{
			"entry": map[string]any{"kind": graph.EntryLensRoots, "lens": reported}, "lens": reported,
			"direction": graph.DirectionBoth, "depth": 16, "page_size": graph.MaxPageSize,
		})
		var lens graph.LensResult
		if err := json.Unmarshal(data, &lens); err != nil || failed {
			t.Fatalf("%s from its roots: %v %s", reported, err, data)
		}
		shown := 0
		for _, view := range page.Views {
			if view.Slot != "lens" {
				continue
			}
			if view.Lens != "" && view.Lens != string(reported) {
				t.Errorf("%s: view %s is shown in %s, the report names %s", row.ID, view.ID, view.Lens, reported)
			}
			for _, field := range page.Fields {
				if !slices.Contains(view.FieldIDs, field.ID) {
					continue
				}
				if !slices.ContainsFunc(lens.Facts, func(fact graph.LensFact) bool {
					return fact.Subject == semreg.ResourceID(row.ID) && string(fact.Key.FactID) == field.Ref.ID
				}) {
					t.Errorf("%s: %s holds no %s of the row", row.ID, reported, field.Ref.ID)
				}
				shown++
			}
		}
		if shown == 0 {
			t.Errorf("%s: no lens view of the page has a field", row.ID)
		}
	}
}

// Two units behind one endpoint give two inverters in one asset. Each row has
// the identity and the reading of its own unit, and its report enters the lens
// at that inverter and leaves the other one out.
func TestPortalResourcesOfTwoInvertersOfOneAsset(t *testing.T) {
	second := recordedPVImage()
	second[52] = 'u'<<8 | '2' // its own serial number
	peer := h08ServePeer(t, "127.0.0.1:0")
	peer.mu.Lock()
	peer.units = map[byte][]uint16{1: h08Image(), 2: second}
	peer.mu.Unlock()
	entry := h08Entry("default", h08SunFamily, peer.endpoint())
	entry["units"] = []int{1, 2}
	// One cycle runs during the test, so the host stays on one cut.
	entry["pacing"] = map[string]any{"gap_ms": 50, "settle_ms": 0, "cycle_s": 60}
	bindings, _ := h08OpenBindings(t, *h08Accept(t, h08Encode(t, h08Document(entry))), nil)
	records := managedRecords(bindings.sidecars)
	asset := managedInstanceAsset(managedSunSpecID)
	m06Wait(t, func() bool {
		currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now, asset)
		return err == nil && len(currents) == 1 && len(slices.DeleteFunc(slices.Clone(currents[0].Snapshot.Facts), func(envelope semreg.FactEnvelope) bool {
			return envelope.Key.FactID != "pv.ac.aggregate_active_power"
		})) == 2
	})
	h := servePortalResources(t, bindings.host, 1, describingFactories(t, records)...)
	power := func(value string) portalResourceWant {
		return portalResourceWant{string(managedSunSpecID), "resource.inverter", "pv.ac.aggregate_active_power", value, "unit.watt"}
	}
	rows := h.require(power("2469/2"), power("8643/2"))
	if rows[0].Source.SnapshotID != rows[1].Source.SnapshotID || !reflect.DeepEqual(rows[0].Source.Snapshot, rows[1].Source.Snapshot) {
		t.Fatal("the rows of one asset do not share one snapshot")
	}
	h.requireViewsInReportLens(rows)
	for _, row := range rows {
		own := semreg.ResourceID(row.ID)
		snapshot, report := portalRowRecords(t, row)
		lens := servedLens(t, h.surface, own)
		if _, err := projection.ValidateReport(snapshot, report, &lens); err != nil {
			t.Fatalf("%s: the owner refuses the report: %v", own, err)
		}
		// Both units measure these: on the inverter, on its phases and on the
		// system that it belongs to.
		for item, kind := range map[semreg.DefinitionID]semreg.DefinitionID{
			"inverter.ac.power.active": "resource.inverter", "inverter.ac.frequency": "resource.inverter",
			"inverter.ac.voltage.phase_a": "resource.phase", "inverter.ac.energy_lifetime": "resource.pv_system",
		} {
			at := slices.IndexFunc(report.Dispositions, func(disposition projection.ProjectionDisposition) bool {
				return disposition.ItemID == "projection.gateway.pv."+item
			})
			if at < 0 {
				t.Fatalf("%s: %s is not accounted for", own, item)
			}
			disposition := report.Dispositions[at]
			if len(disposition.SourceKeys) != 1 || len(disposition.Resources) != 1 {
				t.Fatalf("%s: %s is %s from %+v", own, item, disposition.Outcome, disposition.SourceKeys)
			}
			subject := disposition.Resources[0]
			related := subject == own || slices.ContainsFunc(snapshot.Relations, func(relation semreg.RelationInstance) bool {
				return relation.From == own && relation.To == subject || relation.From == subject && relation.To == own
			})
			if !portalKeyNames(disposition.SourceKeys[0], subject) || !related || !slices.ContainsFunc(snapshot.Resources, func(resource semreg.Resource) bool {
				return resource.ResourceID == subject && resource.Kind == kind
			}) {
				t.Errorf("%s: %s cites %s from %+v", own, item, subject, disposition.SourceKeys)
			}
		}
		// An omission keeps its reason.
		at := slices.IndexFunc(report.Dispositions, func(disposition projection.ProjectionDisposition) bool {
			return disposition.ItemID == "projection.gateway.pv.inverter.events.1"
		})
		if at < 0 || report.Dispositions[at].Outcome != projection.ProjectionWithheld || report.Dispositions[at].Reason == nil || report.Dispositions[at].Resources != nil {
			t.Errorf("%s: the withheld event word is %+v", own, report.Dispositions[max(at, 0)])
		}
	}
}

func portalKeyNames(key semreg.FactKey, resource semreg.ResourceID) bool {
	return slices.ContainsFunc(key.Dimensions, func(dimension semreg.Dimension) bool {
		return dimension.Value.Text != nil && *dimension.Value.Text == string(resource)
	})
}

// requirePortalAbsence stops the second of two instances and then withdraws the
// remaining page. Neither changes the row or the values of the first one, no row
// takes the values of the absent one, and a withdrawn page leaves the host cut
// as it is, which is all that an output beside the Portal reads.
func (h *portalResourceHost) requirePortalAbsence(second life.Ref, wants ...portalResourceWant) {
	h.t.Helper()
	rows := h.require(wants...)
	if rows[0].ID == rows[1].ID || rows[0].Source.AssetID == rows[1].Source.AssetID {
		h.t.Fatalf("two devices share %s on %s", rows[0].ID, rows[0].Source.AssetID)
	}
	h.stop(second)
	m06Wait(h.t, func() bool { return len(h.contributions.snapshot().Accepted) == 1 })
	remaining := h.require(wants[0])
	if remaining[0].ID != rows[0].ID || remaining[0].Source.SnapshotID != rows[0].Source.SnapshotID {
		h.t.Fatalf("the remaining row moved from %s to %s", rows[0].ID, remaining[0].ID)
	}
	cut := h.cut()
	h.withdraw()
	catalog := portalReadServedFixture(h.t, h.catalog)
	if len(catalog.Resources) != 0 || len(catalog.Contributions) != 0 || slices.ContainsFunc(catalog.Domains, func(domain catalogv1.Domain) bool { return domain.SourceState != "ABSENT" }) {
		h.t.Fatalf("after the page is withdrawn: %+v", catalog)
	}
	if after := h.cut(); after.CutID != cut.CutID {
		h.t.Fatalf("the withdrawn page moved the host from %s to %s", cut.CutID, after.CutID)
	}
	if lens := servedLens(h.t, h.surface, semreg.ResourceID(rows[0].ID)); len(lens.Resources) == 0 {
		h.t.Fatal("the withdrawn page removed the resource from the graph")
	}
}

// One battery of the options and one declared battery, each read by the
// registered driver over its own serial line.
func TestPortalResourcesOfDeclaredSerialBatteries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := startBatterySerialFixture(t, false)
		h := servePortalResources(t, f.host, 2, describingFactories(t, h08HostRecords(f.sidecars))...)
		soc := func(ref life.Ref, value string) portalResourceWant {
			return portalResourceWant{string(ref.Instance), "resource.battery_pack", "storage.state.soc", value, "unit.ratio"}
		}
		h.requirePortalAbsence(f.sibling, soc(f.primary, "3/4"), soc(f.sibling, "41/100"))
	})
}

// One charger of the options and one declared charger with different limits.
func TestPortalResourcesOfDeclaredChargers(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	synctest.Test(t, func(t *testing.T) {
		sibling := slices.Clone(frames)
		sibling[len(sibling)-1] = decodeWallConnectorFrame(t, fixture.SuccessorReply)
		host, sidecars, _, _ := startWallConnector(t, endpoint, fixture.flags(t, fixture.SiblingDeclaration),
			map[string][][]byte{fixture.Primary.Path: frames, fixture.Sibling.Path: sibling}, "")
		time.Sleep(time.Second)
		synctest.Wait()
		h := servePortalResources(t, host, 2, describingFactories(t, h08HostRecords(sidecars))...)
		limit := func(subject wallConnectorSubject, value string) portalResourceWant {
			return portalResourceWant{string(subject.Instance), "resource.evse", "evse.limit.allocated_current", value, "unit.ampere"}
		}
		h.requirePortalAbsence(life.Ref{Driver: fixture.Sibling.Driver, Instance: fixture.Sibling.Instance},
			limit(fixture.Primary, fixture.InitialAmperes), limit(fixture.Sibling, fixture.SuccessorAmperes))
	})
}

// portalComponents publishes the given resources of one scripted instance, each
// with the service and the capability of a field, and a reading for each one
// that has a number. The first publication carries the source and the resources.
type portalComponents struct {
	revision int
	parts    []portalComponent
}

type portalComponent struct {
	id, kind  string
	field     contributionv1.Field
	dimension semreg.DefinitionID
	reading   string
	withheld  bool
	// parent and slot make the part a component without a service. more is a
	// second reading of the part, and system the PV system that it belongs to.
	parent, slot string
	more         *contributionv1.Field
	system       string
}

func (c *portalComponents) publish(ctx context.Context, session driver.Session) error {
	c.revision++
	catalog, err := graph.Embedded()
	if err != nil {
		return err
	}
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	revision, evidence := semreg.Uint64(fmt.Sprint(c.revision)), []semreg.EvidenceRef{surfaceEvidence("components")}
	var batch semreg.PublicationBatch
	if c.revision == 1 {
		batch.SourceUpserts = []semreg.SourceDescriptor{{ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: evidence[0],
			StartedAt: surfaceTime(time.Now().Add(-time.Second)), State: semreg.SourceCurrent, Revision: "1"}}
	}
	for _, part := range c.parts {
		id, slot, binding := semreg.ResourceID(part.id), part.id, semreg.NativeBindingID("binding:"+part.id)
		if c.revision == 1 {
			class, _ := catalog.ResourceKindClass(semreg.DefinitionID(part.kind))
			own := semreg.PublicationBatch{ResourceUpserts: []semreg.Resource{{
				ResourceID: id, Kind: semreg.DefinitionID(part.kind), State: semreg.ResourceCurrent, Revision: "1",
				Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: evidence},
				Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:" + slot), Evidence: evidence},
			}}}
			if part.kind == "resource.evse" || part.kind == "resource.connector" {
				surfaceAttachComponent(&own, own.ResourceUpserts[0], slot)
			}
			if part.parent != "" {
				parent := semreg.ResourceID(part.parent)
				anchor := &own.ResourceUpserts[0].Anchor
				anchor.Parent, anchor.Slot = &parent, &part.slot
			}
			if part.system != "" {
				own.RelationUpserts = append(own.RelationUpserts, semreg.RelationInstance{
					Definition: semreg.PackElement(semreg.DefinitionRef{Pack: semanticPack(hostPVPack), ID: "pv.relation.system_inverter", Version: "1.0.0"}),
					From:       semreg.ResourceID(part.system), To: id, State: semreg.LinkQualified, BasisClass: semreg.RelationConfiguration,
					Basis: evidence, Origin: own.ResourceUpserts[0].Origin, Revision: "1",
				})
			}
			batch.ResourceUpserts = append(batch.ResourceUpserts, own.ResourceUpserts...)
			batch.RelationUpserts = append(batch.RelationUpserts, own.RelationUpserts...)
			batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{BindingID: binding, NativeResource: evidence[0], State: semreg.BindingCurrent, Revision: "1"})
			batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{BindingID: binding, Resource: &id, State: semreg.LinkQualified, Basis: evidence, Revision: "1"})
			if part.field.ServiceRef.ID != "" {
				surfacePublishCapability(&batch, id, binding, part.field, evidence[0])
			}
			if part.withheld {
				batch.ServiceUpserts[len(batch.ServiceUpserts)-1].Availability = semreg.AvailabilityUnavailable
			}
		}
		if part.reading == "" {
			continue
		}
		fields := []contributionv1.Field{part.field}
		if part.more != nil {
			fields = append(fields, *part.more)
		}
		for _, field := range fields {
			ref, now := semanticRef(field.Ref), surfaceTime(time.Now())
			source, epoch, generation := semreg.SourceID("source:part"), semreg.SourceEpochID("epoch:part"), semreg.Uint64("1")
			batch.FactUpserts = append(batch.FactUpserts, semreg.FactCandidate{
				CandidateID: semreg.CandidateID("candidate:" + slot + field.Ref.ID), Revision: revision, Evidence: evidence,
				Key: semreg.FactKey{PackID: ref.Pack.ID, PackVersion: ref.Pack.Version, FactID: ref.ID,
					Dimensions: []semreg.Dimension{{ID: part.dimension, Value: semreg.Value{Kind: semreg.ValueText, Text: &slot}}}},
				Value: &semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: part.reading}, Unit: semreg.DefinitionID(field.UnitRef.ID)}},
				Quality: semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted,
					Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
				Times:           semreg.Times{ReceivedAt: now, EvaluatedAt: now},
				FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy.test", Version: "1.0.0", FreshForNS: "3600000000000", RetainForNS: "7200000000000", MaxWallUncertaintyNS: "0"},
				BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
				Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:native:" + slot), Kind: semreg.OriginNativeObservation, SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: evidence},
			})
		}
	}
	slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return cmp.Compare(a.ResourceID, b.ResourceID) })
	slices.SortFunc(batch.BindingUpserts, func(a, b semreg.NativeBinding) int { return cmp.Compare(a.BindingID, b.BindingID) })
	slices.SortFunc(batch.IdentityLinkUpserts, func(a, b semreg.IdentityLink) int { return cmp.Compare(a.BindingID, b.BindingID) })
	slices.SortFunc(batch.ServiceUpserts, func(a, b semreg.ServiceInstance) int { return cmp.Compare(a.InstanceID, b.InstanceID) })
	slices.SortFunc(batch.CapabilityUpserts, func(a, b semreg.CapabilityInstance) int { return cmp.Compare(a.InstanceID, b.InstanceID) })
	slices.SortFunc(batch.FactUpserts, func(a, b semreg.FactCandidate) int { return cmp.Compare(a.CandidateID, b.CandidateID) })
	if err := tx.Stage(batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// portalScriptedPage is one scripted instance with its page.
type portalScriptedPage struct {
	id         runtimecontrol.DriverID
	asset      string
	manifest   contributionv1.Manifest
	components *portalComponents
}

func portalScriptedCatalog(t *testing.T, pages ...portalScriptedPage) (*managedSidecarBindings, *gatewayPortalCatalogSource, *http.ServeMux) {
	t.Helper()
	drivers := &scriptedDrivers{starts: map[runtimecontrol.DriverID]func(context.Context, driver.Session) error{}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{}}
	documents := map[driver.InstanceKey]describedPage{}
	var records []gatewayHostInstance
	for _, page := range pages {
		drivers.starts[page.id] = func(ctx context.Context, session driver.Session) error {
			err := page.components.publish(ctx, session)
			if err != nil {
				t.Errorf("publication of %s refused: %v", page.id, err)
			}
			return err
		}
		drivers.methods[page.id] = map[string]scriptedMethod{"publish": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
			return []byte(`{}`), page.components.publish(ctx, session)
		}}
		document, err := json.Marshal(page.manifest)
		if err != nil {
			t.Fatal(err)
		}
		documents[driver.InstanceKey(page.id)] = describedPage{document: contributedBy(t, document, page.id)}
		records = append(records, gatewayHostInstance{Kind: managedHostKind(), Instance: string(page.id), Enabled: true, statusID: page.id, asset: page.asset})
	}
	bindings := scriptedRecordBindings(t, drivers, records)
	contributions, _ := followedPages(t, bindings.host, describingDrivers{drivers, documents})
	m06Wait(t, func() bool { return len(contributions.snapshot().Accepted) == len(pages) })
	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(bindings.host, source)
	mux := http.NewServeMux()
	mux.Handle("/graphql/portal/v1", newPortalCatalogV1Handler(source))
	return bindings, source, mux
}

// A publication that follows the capture leaves both inverters of one asset on
// the captured cut, with their own readings and a report whose lens is read from
// that cut. One catalog read captures the host once.
func TestPortalResourceReportsStayOnTheCapturedCut(t *testing.T) {
	inverter := func(id, reading string) portalComponent {
		return portalComponent{id: id, kind: "resource.inverter", field: driverPVPage(t).Fields[0], dimension: "pv.dimension.inverter", reading: reading, system: "resource:system"}
	}
	// Both inverters belong to one system. A phase has more readings than its
	// inverter and no relation to it, so a report entered at the resource with
	// most of them would not cite the inverter.
	phase := func(parent string) portalComponent {
		field := func(fact, unit string) contributionv1.Field {
			out := contributionv1.Field{Ref: driverPVPage(t).Fields[0].Ref, UnitRef: driverPVPage(t).Fields[0].UnitRef}
			out.Ref.ID, out.UnitRef.ID = fact, unit
			return out
		}
		current := field("pv.ac.current", "unit.ampere")
		return portalComponent{id: "resource:phase:" + parent, kind: "resource.phase", field: field("pv.ac.voltage", "unit.volt"), more: &current, dimension: "pv.dimension.phase", reading: "231", parent: parent, slot: "L1"}
	}
	components := &portalComponents{parts: []portalComponent{inverter(portalFirstInverter, "51"), inverter(portalSecondInverter, "62"),
		phase(portalFirstInverter), phase(portalSecondInverter), {id: "resource:system", kind: "resource.pv_system"}}}
	bindings, source, mux := portalScriptedCatalog(t, portalScriptedPage{id: "roof", manifest: driverPVPage(t), components: components})
	captures := 0
	publish := func() {}
	graphTree := bindings.hostTree()
	source.bindServedCut(func(ctx context.Context) (catalogv1.Capture, error) {
		return readGatewayPortalInput(ctx, portalCaptureCounter{graphTree.SemanticInput(driver.Filter{}), &captures}, graphTree.ListResources, source.contributions,
			func() time.Time {
				publish()
				return time.Now()
			}, portalAttribution{})
	})
	require := func(first, second string) string {
		t.Helper()
		captures = 0
		rows := portalReadServedFixture(t, mux).Resources
		if len(rows) != 2 || captures != 1 || rows[0].Source.SnapshotID != rows[1].Source.SnapshotID {
			t.Fatalf("%d rows from %d captures", len(rows), captures)
		}
		for i, want := range []struct{ id, reading string }{{portalFirstInverter, first}, {portalSecondInverter, second}} {
			snapshot, report := portalRowRecords(t, rows[i])
			at := slices.IndexFunc(report.Dispositions, func(disposition projection.ProjectionDisposition) bool {
				return disposition.ItemID == "projection.gateway.pv.inverter.ac.frequency"
			})
			disposition := report.Dispositions[at]
			if rows[i].ID != want.id || report.SnapshotID != snapshot.SnapshotID || report.Manifest.Lens == nil || *report.Manifest.Lens != "lens.energy_flow" ||
				!slices.Equal(disposition.Resources, []semreg.ResourceID{semreg.ResourceID(want.id)}) || len(disposition.SourceKeys) != 1 {
				t.Fatalf("row %s: lens %v, frequency %+v", rows[i].ID, report.Manifest.Lens, disposition)
			}
			at = slices.IndexFunc(report.Dispositions, func(disposition projection.ProjectionDisposition) bool {
				return disposition.ItemID == "projection.gateway.pv.inverter.ac.voltage.phase_a"
			})
			if voltage := report.Dispositions[at]; len(voltage.SourceKeys) != 1 || !portalKeyNames(voltage.SourceKeys[0], semreg.ResourceID("resource:phase:"+want.id)) {
				t.Fatalf("row %s accounts for the phase voltages %+v", rows[i].ID, voltage.SourceKeys)
			}
			held := slices.IndexFunc(snapshot.Facts, func(envelope semreg.FactEnvelope) bool {
				return reflect.DeepEqual(envelope.Key, disposition.SourceKeys[0])
			})
			if value, _ := portalQuantity(t, snapshot.Facts[held].Candidates); value != want.reading {
				t.Fatalf("row %s shows %s, want %s", rows[i].ID, value, want.reading)
			}
		}
		return rows[0].Source.SnapshotID
	}
	captured := require("51", "62")
	publish = func() {
		components.parts[0].reading, components.parts[1].reading = "53", "64"
		if err := bindings.nativeRead(context.Background(), "roof", "publish", struct{}{}, &struct{}{}); err != nil {
			t.Fatal(err)
		}
	}
	if got := require("51", "62"); got != captured {
		t.Fatalf("the read moved from %s to %s", captured, got)
	}
	publish = func() {}
	if got := require("53", "64"); got == captured {
		t.Fatal("the next read does not serve the publication")
	}
}

// portalCaptureCounter counts the cuts that a catalog read takes.
type portalCaptureCounter struct {
	driver.SemanticInput
	captures *int
}

func (c portalCaptureCounter) Capture(ctx context.Context, filter driver.Filter) (driver.SemanticCut, error) {
	*c.captures++
	return c.SemanticInput.Capture(ctx, filter)
}

// portalLensHook runs before for each lens read of a catalog read.
type portalLensHook struct {
	driver.SemanticInput
	before func(graph.EntryKind)
}

func (h portalLensHook) RetrieveLens(ctx context.Context, cut graph.CutRef, request graph.LensRequest) (graph.LensResult, error) {
	h.before(request.Entry.Kind)
	return h.SemanticInput.RetrieveLens(ctx, cut, request)
}

// A cut that the host drops after the resource listing has no rows, whether the
// lens members or the lens of a report are read next. A row without the lens of
// its report is not served in its place.
func TestPortalCatalogRefusesACutThatIsDroppedBeforeALensRead(t *testing.T) {
	inverter := func(id, reading string) portalComponent {
		return portalComponent{id: id, kind: "resource.inverter", field: driverPVPage(t).Fields[0], dimension: "pv.dimension.inverter", reading: reading}
	}
	components := &portalComponents{parts: []portalComponent{inverter(portalFirstInverter, "51"), inverter(portalSecondInverter, "62")}}
	page := driverPVPage(t)
	for i := range page.Views {
		if page.Views[i].Slot == "lens" {
			page.Views[i].Lens = portalInverterLens
		}
	}
	bindings, source, _ := portalScriptedCatalog(t, portalScriptedPage{id: "roof", manifest: page, components: components})
	graphTree, reading := bindings.hostTree(), 101
	supersede := func() {
		for range graph.MaxRetainedCuts {
			reading += 2 // A decimal has no trailing zero.
			components.parts[0].reading = fmt.Sprint(reading)
			if err := bindings.nativeRead(context.Background(), "roof", "publish", struct{}{}, &struct{}{}); err != nil {
				t.Fatal(err)
			}
			if _, err := graphTree.SemanticInput(driver.Filter{}).Capture(context.Background(), driver.Filter{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	read := func(before func(graph.EntryKind)) (catalogv1.Capture, error) {
		return readGatewayPortalInput(context.Background(), portalLensHook{graphTree.SemanticInput(driver.Filter{}), before},
			graphTree.ListResources, source.contributions, time.Now, portalAttribution{})
	}
	for _, kind := range []graph.EntryKind{graph.EntryLensRoots, graph.EntryResource} {
		t.Run(string(kind), func(t *testing.T) {
			dropped := false
			served, err := read(func(entry graph.EntryKind) {
				if entry == kind && !dropped {
					dropped = true
					supersede()
				}
			})
			if !dropped || semreg.ErrorIdentifier(err) != semreg.RevisionConflict || len(served.Resources) != 0 || len(served.LensMembers) != 0 {
				t.Fatalf("dropped=%t, %d rows, err=%v", dropped, len(served.Resources), err)
			}
			served, err = read(func(graph.EntryKind) {})
			if err != nil || len(served.Resources) != 2 {
				t.Fatalf("the next read has %d rows, err=%v", len(served.Resources), err)
			}
			for _, row := range served.Resources {
				if _, report := portalRowRecords(t, row); report.Manifest.Lens == nil || *report.Manifest.Lens != "lens.energy_flow" {
					t.Fatalf("row %s names the lens %v", row.ID, report.Manifest.Lens)
				}
			}
		})
	}
}

// portalKindPage describes chargers and connectors by their resource kind.
func portalKindPage(t *testing.T) contributionv1.Manifest {
	t.Helper()
	page := driverEVSEPage(t)
	page.Groups[0].ResourceContext = "resource.evse"
	connector := portalAllocationDescriptor(page.Contributor.DriverID, page.ManifestID, page.ManifestVersion)
	connector.Groups[0].ResourceContext, connector.Groups[0].Order = "resource.connector", 1
	connector.Fields[0].Order, connector.Views[0].Order = 1, 1
	connector.Views[0].ID, connector.Views[0].Lens = page.ManifestID+".connector", ""
	page.Groups = append(page.Groups, connector.Groups...)
	page.Fields = append(page.Fields, connector.Fields...)
	page.Views = append(page.Views, connector.Views...)
	page.Actions = append(page.Actions, connector.Actions...)
	return page
}

// A page that names resource kinds binds every resource of a kind that its own
// instance publishes with the service of the group. Another instance of the same
// asset, and a resource of the other kind, are not its rows.
func TestPortalPageBindsRepeatedKindsToTheirOwnInstance(t *testing.T) {
	page := portalKindPage(t)
	evse, connector := page.Fields[0], page.Fields[1]
	components := func(slots ...string) *portalComponents {
		out := &portalComponents{}
		for i, slot := range slots {
			part := portalComponent{id: "resource:evse:" + slot, kind: "resource.evse", field: evse, dimension: "evse.dimension.evse", reading: fmt.Sprint(11 + i)}
			if strings.HasPrefix(slot, "connector") {
				part = portalComponent{id: "resource:connector:" + slot, kind: "resource.connector", field: connector}
			}
			out.parts = append(out.parts, part)
		}
		return out
	}
	const asset = "asset:chargers"
	bindings, source, mux := portalScriptedCatalog(t,
		portalScriptedPage{"north", asset, page, components("a", "b", "connector-a", "connector-b")},
		portalScriptedPage{"south", asset, page, components("c", "connector-c")})
	catalog := portalReadServedFixture(t, mux)
	var got []string
	for _, row := range catalog.Resources {
		status, err := bindings.host.site.Snapshot(life.Ref{Driver: driver.DriverKind(managedHostKind()), Instance: driver.InstanceKey(row.ContributionDriverID)})
		if err != nil || row.Source.SourceEpoch != string(status.Epoch) || row.Source.AssetID != asset {
			t.Errorf("%s of %s is in epoch %s, want %s (%v)", row.ID, row.ContributionDriverID, row.Source.SourceEpoch, status.Epoch, err)
		}
		got = append(got, row.ContributionDriverID+" "+row.ID+" "+row.ServiceID)
	}
	want := []string{
		"north resource:connector:connector-a evse.service.connector", "north resource:connector:connector-b evse.service.connector",
		"north resource:evse:a evse.service.evse", "north resource:evse:b evse.service.evse",
		"south resource:connector:connector-c evse.service.connector", "south resource:evse:c evse.service.evse",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("rows = %q, want %q", got, want)
	}
	// Only a connector has the action of the connector group.
	if len(catalog.Actions) != 3 || slices.ContainsFunc(catalog.Actions, func(action catalogv1.Action) bool {
		return !strings.HasPrefix(action.ResourceID, "resource:connector:")
	}) {
		t.Fatalf("actions = %+v", catalog.Actions)
	}
	// The report of a charger accounts for its own limit and no other charger's.
	for _, row := range catalog.Resources {
		if row.ServiceID != "evse.service.evse" {
			continue
		}
		_, report := portalRowRecords(t, row)
		for _, disposition := range report.Dispositions {
			for _, key := range disposition.SourceKeys {
				if key.FactID == "evse.limit.configured_current" && !portalKeyNames(key, semreg.ResourceID(row.ID)) {
					t.Errorf("the report of %s accounts for %+v", row.ID, key)
				}
			}
		}
	}
	if _, _, omissions, err := source.CaptureDiagnostics(time.Now); err != nil || len(omissions) != 0 {
		t.Fatalf("omissions = %+v, %v", omissions, err)
	}
	// A page with a presentation slot asks for the service of its field alone, so
	// a connector is neither its row nor its omission.
	_, source, _ = portalScriptedCatalog(t, portalScriptedPage{"slot", "", driverEVSEPage(t), components("a", "connector-a")})
	rows, _, omissions, err := source.CaptureDiagnostics(time.Now)
	if err != nil || len(rows) != 1 || rows[0].ID != "resource:evse:a" || len(omissions) != 0 {
		t.Fatalf("rows = %+v, omissions = %+v, %v", rows, omissions, err)
	}
	// Two slots admit every resource. The service of the group decides, and a
	// group with another service does not join the row.
	slots := portalKindPage(t)
	slots.Groups[0].ResourceContext, slots.Groups[1].ResourceContext = "evse", "connector"
	_, source, _ = portalScriptedCatalog(t, portalScriptedPage{"slots", "", slots, components("a", "connector-a")})
	rows, _, omissions, err = source.CaptureDiagnostics(time.Now)
	if err != nil || len(rows) != 2 || len(omissions) != 0 || !slices.Equal(rows[0].Groups, []string{slots.Groups[1].ID}) || !slices.Equal(rows[1].Groups, []string{slots.Groups[0].ID}) {
		t.Fatalf("rows = %+v, omissions = %+v, %v", rows, omissions, err)
	}
}

// The report of a connector leaves out the charger that another instance
// publishes in the same asset, although that charger has another kind and is no
// row of the page. The charger of its own instance is no row either and stays.
func TestPortalReportLeavesOutResourcesOfAnotherInstance(t *testing.T) {
	kinds := portalKindPage(t)
	page := kinds
	page.Groups, page.Fields, page.Views = kinds.Groups[1:], kinds.Fields[1:], kinds.Views[len(kinds.Views)-1:]
	page.Diagnostics = []contributionv1.Diagnostic{}
	charger := func(slot, reading string) portalComponent {
		return portalComponent{id: "resource:evse:" + slot, kind: "resource.evse", field: kinds.Fields[0], dimension: "evse.dimension.evse", reading: reading}
	}
	connector := portalComponent{id: "resource:connector:north", kind: "resource.connector", field: kinds.Fields[1]}
	const asset = "asset:chargers"
	for name, own := range map[string][]portalComponent{"no charger of its own": nil, "a charger of its own": {charger("north", "13")}} {
		t.Run(name, func(t *testing.T) {
			_, _, mux := portalScriptedCatalog(t,
				portalScriptedPage{"north", asset, page, &portalComponents{parts: append([]portalComponent{connector}, own...)}},
				portalScriptedPage{"south", asset, driverEVSEPage(t), &portalComponents{parts: []portalComponent{charger("a-south", "17")}}})
			rows := portalReadServedFixture(t, mux).Resources
			if !slices.Equal(portalRowIDs(rows), []string{connector.id, "resource:evse:a-south"}) {
				t.Fatalf("rows = %q", portalRowIDs(rows))
			}
			for i, want := range [][]semreg.ResourceID{nil, {"resource:evse:a-south"}} {
				if i == 0 && own != nil {
					want = []semreg.ResourceID{"resource:evse:north"}
				}
				var keys, cited []semreg.ResourceID
				_, report := portalRowRecords(t, rows[i])
				for _, disposition := range report.Dispositions {
					cited = append(cited, disposition.Resources...)
					for _, key := range disposition.SourceKeys {
						keys = append(keys, semreg.ResourceID(*key.Dimensions[0].Value.Text))
					}
				}
				if !slices.Equal(slices.Compact(keys), want) || !slices.Equal(slices.Compact(cited), want) || report.Manifest.Lens == nil || *report.Manifest.Lens != "lens.energy_flow" {
					t.Errorf("the report of %s accounts for %q and cites %q in lens %v, want %q", rows[i].ID, keys, cited, report.Manifest.Lens, want)
				}
			}
		})
	}
}

// A connector that keeps its service and has no reading, of its own or of a
// resource related to it, has a report that names the lens. The lens is entered
// at that connector, and neither the reading nor the service of a sibling stands
// in for it.
func TestPortalReportOfAResourceWithoutAReadingNamesItsLens(t *testing.T) {
	kinds := portalKindPage(t)
	page := kinds
	page.Groups, page.Fields, page.Views = kinds.Groups[1:], kinds.Fields[1:], kinds.Views[len(kinds.Views)-1:]
	page.Diagnostics = []contributionv1.Diagnostic{}
	connector := func(slot, reading string) portalComponent {
		return portalComponent{id: "resource:connector:" + slot, kind: "resource.connector", field: kinds.Fields[1], dimension: "evse.dimension.connector", reading: reading}
	}
	charger := portalComponent{id: "resource:evse:a-south", kind: "resource.evse", field: kinds.Fields[0], dimension: "evse.dimension.evse", reading: "17"}
	const asset = "asset:chargers"
	for name, tc := range map[string]struct {
		own   []portalComponent
		south *portalScriptedPage
	}{
		"alone":                             {[]portalComponent{connector("b", "")}, nil},
		"beside a connector with a reading": {[]portalComponent{connector("a", "16"), connector("b", "")}, nil},
		"beside a connector without one":    {[]portalComponent{connector("a", ""), connector("b", "")}, nil},
		"beside a charger of another instance": {[]portalComponent{connector("b", "")},
			&portalScriptedPage{"south", asset, driverEVSEPage(t), &portalComponents{parts: []portalComponent{charger}}}},
		"beside a connector of another instance": {[]portalComponent{connector("b", "")},
			&portalScriptedPage{"south", asset, page, &portalComponents{parts: []portalComponent{connector("a", "16")}}}},
	} {
		t.Run(name, func(t *testing.T) {
			pages := []portalScriptedPage{{"north", asset, page, &portalComponents{parts: tc.own}}}
			if tc.south != nil {
				pages = append(pages, *tc.south)
			}
			bindings, source, _ := portalScriptedCatalog(t, pages...)
			var entries []string
			served, err := readGatewayPortalInput(context.Background(), portalEntryRecorder{bindings.hostTree().SemanticInput(driver.Filter{}), &entries},
				bindings.hostTree().ListResources, source.contributions, time.Now, portalAttribution{})
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range served.Resources {
				_, report := portalRowRecords(t, row)
				if report.Manifest.Lens == nil || *report.Manifest.Lens != "lens.energy_flow" {
					t.Errorf("the report of %s names lens %v", row.ID, report.Manifest.Lens)
				}
				for _, disposition := range report.Dispositions {
					for _, key := range disposition.SourceKeys {
						if !portalKeyNames(key, semreg.ResourceID(row.ID)) {
							t.Errorf("the report of %s accounts for %+v", row.ID, key)
						}
					}
				}
			}
			// Each report reads its lens once, at the resource of its row.
			ids := portalRowIDs(served.Resources)
			slices.Sort(ids)
			slices.Sort(entries)
			if !slices.Contains(ids, "resource:connector:b") || !slices.Equal(entries, ids) {
				t.Errorf("lenses entered at %q for the rows %q", entries, ids)
			}
		})
	}
}

// portalEntryRecorder keeps the resource at which each lens is entered.
type portalEntryRecorder struct {
	driver.SemanticInput
	entries *[]string
}

func (r portalEntryRecorder) RetrieveLens(ctx context.Context, cut graph.CutRef, request graph.LensRequest) (graph.LensResult, error) {
	if request.Entry.Kind == graph.EntryResource {
		*r.entries = append(*r.entries, string(request.Entry.Resource))
	}
	return r.SemanticInput.RetrieveLens(ctx, cut, request)
}

// A resource listing that fails for a reason of the host is an error of the
// request. It is not a catalog whose domains are absent, and the next read serves
// the rows.
func TestPortalCatalogReportsAFailedListing(t *testing.T) {
	charger := portalComponent{id: "resource:evse:a", kind: "resource.evse", field: driverEVSEPage(t).Fields[0], dimension: "evse.dimension.evse", reading: "16"}
	bindings, source, mux := portalScriptedCatalog(t, portalScriptedPage{"north", "", driverEVSEPage(t), &portalComponents{parts: []portalComponent{charger}}})
	graphTree, failure := bindings.hostTree(), errors.New("listing failed")
	source.bindServedCut(func(ctx context.Context) (catalogv1.Capture, error) {
		return readGatewayPortalInput(ctx, graphTree.SemanticInput(driver.Filter{}), func(ctx context.Context, request graph.ListRequest) (tree.ListResult, error) {
			if failure != nil {
				return tree.ListResult{}, failure
			}
			return graphTree.ListResources(ctx, request)
		}, source.contributions, time.Now, portalAttribution{})
	})
	body := string(portalMuxPost(t, mux, "/graphql/portal/v1", `{"operationName":"PortalCatalogV1","variables":{}}`))
	if want := `{"errors":[{"message":"listing failed"}]}` + "\n"; body != want {
		t.Fatalf("the failed read serves %s, want %s", body, want)
	}
	failure = nil
	if got := portalRowIDs(portalReadServedFixture(t, mux).Resources); !slices.Equal(got, []string{charger.id}) {
		t.Fatalf("the next read serves %q", got)
	}
}

// portalBundleRead gives an answer of the catalog endpoint to the catalog read of
// the served bundle. It returns the resources that the page accepts, or false if
// the page refuses the answer.
func portalBundleRead(t *testing.T, body []byte) ([]string, bool) {
	t.Helper()
	const script = `
const { readFileSync } = require("node:fs");
const context = require("node:vm").createContext({ HTMLElement: class {}, customElements: { define() {} }, console, TextEncoder,
  fetch: async () => ({ ok: true, json: async () => JSON.parse(readFileSync(0, "utf8")) }) });
require("node:vm").runInContext(readFileSync(process.argv[1], "utf8"), context);
context.readPortalCatalog("/graphql/portal/v1").then(
  (catalog) => ({ accepted: true, resources: catalog.resources.map((row) => row.resource_id) }),
  (error) => { if (error.message !== "invalid portal catalog") throw error; return { accepted: false }; },
).then((read) => console.log(JSON.stringify(read)));
`
	out := runPortalCatalogBundle(t, script, body)
	var read struct {
		Accepted  bool     `json:"accepted"`
		Resources []string `json:"resources"`
	}
	if err := json.Unmarshal(out, &read); err != nil {
		t.Fatalf("the served bundle answers %q: %v", out, err)
	}
	return read.Resources, read.Accepted
}

func runPortalCatalogBundle(t *testing.T, script string, body []byte) []byte {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed, so the served bundle cannot run")
	}
	command := exec.Command(node, "-e", script, filepath.Join("..", "..", "portal", "static", "assets", "app.js"))
	var stderr bytes.Buffer
	command.Stdin, command.Stderr = bytes.NewReader(body), &stderr
	out, err := command.Output()
	if err != nil {
		t.Fatalf("the served bundle did not run: %v\n%s", err, stderr.String())
	}
	return out
}

const portalCatalogRequest = `{"operationName":"PortalCatalogV1","variables":{}}`

// The served bundle reads both hosted and detached contributions from one
// catalog and renders the detached field in its matching lens.
func TestPortalCatalogOfAPageAndADetachedContributionIsAccepted(t *testing.T) {
	const hosted, detached = "resource:evse:a", "resource:evse:b"
	const lens = "lens.energy_flow"
	charger := driverEVSEPage(t).Fields[0]
	contribution := surfacePortalManifest("portal.detached", detached)
	contribution.Actions = []contributionv1.Action{}
	contribution.Views[0].Lens = lens
	page := driverEVSEPage(t)
	for i := range page.Groups {
		page.Groups[i].ResourceContext = hosted
	}
	bindings, source, mux := portalScriptedCatalog(t, portalScriptedPage{id: "north", manifest: page, components: &portalComponents{parts: []portalComponent{
		{id: hosted, kind: "resource.evse", field: charger, dimension: "evse.dimension.evse", reading: "16"},
		{id: detached, kind: "resource.evse", field: contribution.Fields[0], dimension: "evse.dimension.evse", reading: "13"},
	}}})
	if err := source.PortalCatalogContributions().PublishGeneration(contributionv1.DriverGeneration{DriverID: contribution.Contributor.DriverID, Generation: 1}, []contributionv1.Manifest{contribution}); err != nil {
		t.Fatal(err)
	}
	body := portalMuxPost(t, mux, "/graphql/portal/v1", portalCatalogRequest)
	rows, want := portalDecodeCatalog(t, body).Resources, []string{detached, hosted}
	if got := portalRowIDs(rows); !slices.Equal(got, want) {
		t.Fatalf("rows = %q, want %q", got, want)
	}
	if rows[0].ContributionDriverID != contribution.Contributor.DriverID || rows[1].ContributionDriverID != "north" {
		t.Fatalf("the rows are of %q and %q", rows[0].ContributionDriverID, rows[1].ContributionDriverID)
	}
	if rows[0].Source.Revision != rows[1].Source.Revision {
		t.Errorf("the rows are of the cuts %s and %s", rows[0].Source.Revision, rows[1].Source.Revision)
	}
	for _, row := range rows {
		sum := sha256.Sum256(row.Source.Evaluation)
		if row.Source.EvaluationDigest != hex.EncodeToString(sum[:]) {
			t.Errorf("%s has the digest %q of the evaluation %s", row.ID, row.Source.EvaluationDigest, row.Source.Evaluation)
		}
	}
	if got, accepted := portalBundleRead(t, body); !accepted || !slices.Equal(got, want) {
		t.Fatalf("the served bundle accepts the catalog: %t, with the rows %q, want %q", accepted, got, want)
	}
	const bundleContext = `
const { readFileSync } = require("node:fs");
const vm = require("node:vm");
const browser = { HTMLElement: class {}, customElements: { define() {} }, console, TextEncoder, AbortController, setTimeout, clearTimeout };
const context = vm.createContext(browser);
vm.runInContext(readFileSync(process.argv[1], "utf8"), context);
`
	query := runPortalCatalogBundle(t, bundleContext+`console.log(vm.runInContext("PORTAL_SEMANTIC_QUERY", context));`, nil)
	provider := &hubSemanticSnapshotProvider{hub: newTestSemanticHub(t), now: time.Now}
	serveManagedInstanceAssets(provider, gatewayComposedSurfaceState.Load())
	builder, hub := composedSurfaceHTTPParts()
	handler, _, _, _, err := newHTTPControlPlaneSemanticHandlers(builder, hub, provider)
	if err != nil {
		t.Fatal(err)
	}
	request, err := json.Marshal(map[string]any{
		"operationName": "PortalSemanticContributions", "query": string(query),
		"variables": map[string]any{"asset_ids": []string{rows[0].Source.AssetID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux.Handle("/graphql", handler)
	shared := portalMuxPost(t, mux, "/graphql", string(request))
	surface := newManagedReplaySurface(t, bindings.host)
	wireLens, failed := surface.call(mcp.SemanticLensGetTool, map[string]any{
		"entry": map[string]any{"kind": graph.EntryResource, "resource": detached}, "lens": lens,
		"direction": graph.DirectionBoth, "depth": 16, "page_size": graph.MaxPageSize, "cut_id": rows[0].Source.Revision,
	})
	if failed {
		t.Fatalf("matching lens: %s", wireLens)
	}
	payload, err := json.Marshal(map[string]any{
		"catalog": json.RawMessage(body), "shared": json.RawMessage(shared), "lens": wireLens,
		"hosted": hosted, "detached": detached, "hostedField": charger.Label.Default, "detachedField": contribution.Fields[0].Label.Default,
	})
	if err != nil {
		t.Fatal(err)
	}
	const render = `
const assert = require("node:assert/strict");
const { catalog, shared, lens, hosted, detached, hostedField, detachedField } = JSON.parse(readFileSync(0, "utf8"));
assert.equal(shared.errors, undefined, JSON.stringify(shared.errors));
const Shell = vm.runInContext("PortalShell", context);
const card = (html, id) => html.split("<li").find((row) => row.includes(id)) ?? "";
(async () => {
  for (const reversed of [false, true]) {
    if (reversed) catalog.data.portalCatalogV1.resources.reverse();
    browser.fetch = async (path) => ({ ok: true, json: async () => path === "/graphql" ? shared : catalog });
    const shell = new Shell(), list = {}, notice = {};
    shell.isConnected = true;
    shell.querySelector = (selector) => selector === '[data-role="semantic-notice"]' ? notice : null;
    shell._portalCatalogEndpoint = "/graphql/portal/v1";
    shell._semanticGraphqlEndpoint = "/graphql";
    shell.beginBootstrapLifecycle();
    shell._portalRead = { snapshot_operation: "semantic_snapshot", unavailable_operations: [] };
    for (const [view, check] of [
      ["overview", async () => {
        assert.equal(await shell.loadSemanticPreview(list), true, notice.textContent);
        assert.ok(card(list.innerHTML, hosted).includes(hostedField + ": 16e0 unit.ampere"), "hosted reading missing");
        assert.ok(card(list.innerHTML, detached).includes(detachedField + ": 13e0 unit.ampere"), "detached reading missing");
      }],
      ["lens", async () => {
        const admitted = await context.readPortalCatalog("/graphql/portal/v1");
        const shown = context.lensViewResources(admitted, lens);
        assert.ok(shown.some((row) => row.resource_id === detached), "detached resource missing from matching lens");
        const html = context.semanticContributionCards(admitted, [], lens, shown);
        assert.ok(card(html, detached).includes(detachedField + ": 13e0 unit.ampere"), "detached reading missing from lens card");
      }],
    ]) {
      try { await check(); }
      catch (error) { console.error(view, { reversed }, error); process.exitCode = 1; }
    }
  }
})();
`
	runPortalCatalogBundle(t, bundleContext+render, payload)

	var result graph.LensResult
	if err := json.Unmarshal(wireLens, &result); err != nil {
		t.Fatal(err)
	}
	snapshot, report := portalRowRecords(t, rows[0])
	var evaluation semreg.EvaluationView
	if err := json.Unmarshal(rows[0].Source.Evaluation, &evaluation); err != nil {
		t.Fatal(err)
	}
	if rows[0].Source.SnapshotID != string(snapshot.SnapshotID) ||
		evaluation.SnapshotID != snapshot.SnapshotID || evaluation.Revisions != snapshot.Revisions ||
		report.Manifest.Lens == nil || *report.Manifest.Lens != result.Lens {
		t.Fatalf("the detached source does not match the snapshot and lens at its cut")
	}
	if _, err := projection.ValidateReport(snapshot, report, &result); err != nil {
		t.Fatalf("the matching lens refuses the detached row report: %v", err)
	}
}

// A request whose cut SemReg drops gets an error and no catalog, whether the
// listing or a lens is read next. It does not state that every domain is absent.
// The next request serves the rows of the newest cut. An action that loses its cut
// in the same way is stale.
func TestPortalCatalogReportsALostCut(t *testing.T) {
	claim, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{
		"claim": catalogv1.Claims{ActionID: "publish", IdempotencyKey: "lost-cut", Deadline: time.Now().Add(time.Hour)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, lost := range []string{"listing", "lens"} {
		t.Run(lost, func(t *testing.T) {
			f := newPortalCutFixture(t)
			lose := func() (ran *bool) {
				supersede := func() {
					for range graph.MaxRetainedCuts {
						f.publish()
					}
				}
				if lost == "listing" {
					return f.afterCapture(supersede)
				}
				ran = new(bool)
				graphTree := f.bindings.hostTree()
				f.source.bindServedCut(func(ctx context.Context) (catalogv1.Capture, error) {
					return readGatewayPortalInput(ctx, portalLensHook{graphTree.SemanticInput(driver.Filter{}), func(graph.EntryKind) {
						if !*ran {
							*ran = true
							supersede()
						}
					}}, graphTree.ListResources, f.source.contributions, time.Now, portalAttribution{})
				})
				return ran
			}
			ran := lose()
			body := portalMuxPost(t, f.mux, "/graphql/portal/v1", portalCatalogRequest)
			var answer struct {
				Data   json.RawMessage `json:"data"`
				Errors []struct {
					Message string `json:"message"`
				} `json:"errors"`
			}
			if err := json.Unmarshal(body, &answer); err != nil {
				t.Fatal(err)
			}
			if !*ran || answer.Data != nil || len(answer.Errors) != 1 || !strings.Contains(answer.Errors[0].Message, string(semreg.RevisionConflict)) {
				t.Fatalf("ran=%t, the read of a lost cut serves %.400s", *ran, body)
			}
			next := portalMuxPost(t, f.mux, "/graphql/portal/v1", portalCatalogRequest)
			f.requireBoth(portalDecodeCatalog(t, next).Resources, f.newest())

			ran = lose()
			if got, want := string(portalMuxPost(t, f.mux, "/graphql/portal/v1", string(claim))), `{"errors":[{"message":"`+catalogv1.ErrStale.Error()+`"}]}`+"\n"; !*ran || got != want {
				t.Fatalf("ran=%t, the action on a lost cut answers %s, want %s", *ran, got, want)
			}

			if rows, accepted := portalBundleRead(t, body); accepted {
				t.Fatalf("the served bundle accepts the failed read with the rows %q", rows)
			}
			if rows, accepted := portalBundleRead(t, next); !accepted || !slices.Equal(rows, []string{portalFirstInverter, portalSecondInverter}) {
				t.Fatalf("the served bundle accepts the next read: %t, with the rows %q", accepted, rows)
			}
		})
	}
}

// A host without a page has a valid catalog that states every domain as absent.
func TestPortalCatalogOfAHostWithoutPagesIsEmpty(t *testing.T) {
	_, _, mux := portalScriptedCatalog(t)
	body := portalMuxPost(t, mux, "/graphql/portal/v1", portalCatalogRequest)
	catalog := portalDecodeCatalog(t, body)
	if len(catalog.Resources) != 0 || len(catalog.Domains) != len(registryPacks()) {
		t.Fatalf("%d rows and %d domains", len(catalog.Resources), len(catalog.Domains))
	}
	for _, domain := range catalog.Domains {
		if domain.SourceState != "ABSENT" {
			t.Errorf("domain %s is %s", domain.Pack.ID, domain.SourceState)
		}
	}
	if rows, accepted := portalBundleRead(t, body); !accepted || len(rows) != 0 {
		t.Fatalf("the served bundle accepts the empty catalog: %t, with the rows %q", accepted, rows)
	}
}

// A page that has actions and no field binds its resources by the same rule: by
// their kind or by the slot of the group. Each row offers its action.
func TestPortalActionPageBindsItsResources(t *testing.T) {
	charger := driverEVSEPage(t).Fields[0]
	for _, resourceContext := range []string{"resource.evse", "evse"} {
		page := driverEVSEPage(t)
		page.Groups = slices.Clone(page.Groups[:1])
		page.Groups[0].ResourceContext = resourceContext
		page.Fields, page.Diagnostics = []contributionv1.Field{}, []contributionv1.Diagnostic{}
		page.Views = slices.Clone(page.Views[:1])
		page.Views[0].FieldIDs, page.Views[0].DiagnosticIDs = []string{}, []string{}
		page.Contributor.NativeContract = contributionv1.NativeContractRef{Owner: managedHostKind(), Contract: "schema.test", Version: "1.0.0"}
		page.Actions = []contributionv1.Action{{ID: "publish", Group: page.Groups[0].ID, Label: contributionv1.Label{Key: "page.publish", Default: "Publish"},
			NativeMemberID: "publish", ServiceRef: charger.ServiceRef, CapabilityRef: charger.CapabilityRef}}
		components := func(ids ...string) *portalComponents {
			out := &portalComponents{}
			for _, id := range ids {
				out.parts = append(out.parts, portalComponent{id: id, kind: "resource.evse", field: charger, dimension: "evse.dimension.evse", reading: "16"})
			}
			return out
		}
		_, source, mux := portalScriptedCatalog(t,
			portalScriptedPage{id: "north", manifest: page, components: components("resource:evse:a", "resource:evse:b")},
			portalScriptedPage{id: "south", manifest: page, components: components("resource:evse:c")})
		catalog := portalReadServedFixture(t, mux)
		want := []string{"north resource:evse:a", "north resource:evse:b", "south resource:evse:c"}
		var rows, actions []string
		for _, row := range catalog.Resources {
			rows = append(rows, row.ContributionDriverID+" "+row.ID)
			if row.Source.EvaluationDigest == "" {
				t.Errorf("context %s: %s is served without its evaluation digest", resourceContext, row.ID)
			}
		}
		for _, action := range catalog.Actions {
			actions = append(actions, action.ContributionDriverID+" "+action.ResourceID)
		}
		if !slices.Equal(rows, want) || !slices.Equal(actions, want) {
			t.Errorf("context %s: rows = %q, actions = %q, want %q", resourceContext, rows, actions, want)
		}
		if _, _, omissions, err := source.CaptureDiagnostics(time.Now); err != nil || len(omissions) != 0 {
			t.Errorf("context %s: omissions = %+v, %v", resourceContext, omissions, err)
		}
	}
}

// portalNativePage is a page with one group for each context. Each group has the
// limit of a charger and, unless it is in bare, the native action "publish".
func portalNativePage(t *testing.T, bare []string, contexts ...string) contributionv1.Manifest {
	t.Helper()
	page := driverEVSEPage(t)
	group, field, view := page.Groups[0], page.Fields[0], page.Views[0]
	page.Groups, page.Fields, page.Views, page.Actions = nil, nil, nil, []contributionv1.Action{}
	page.Diagnostics = []contributionv1.Diagnostic{}
	page.Contributor.NativeContract = contributionv1.NativeContractRef{Owner: managedHostKind(), Contract: "schema.test", Version: "1.0.0"}
	for i, resourceContext := range contexts {
		id := fmt.Sprintf("group-%d", i+1)
		group.ID, group.ResourceContext, group.Order = id, resourceContext, int32(i)
		field.ID, field.Group, field.Order = id+".limit", id, int32(i)
		view.ID, view.Group, view.Order, view.FieldIDs, view.DiagnosticIDs = id+".summary", id, int32(i), []string{field.ID}, []string{}
		page.Groups, page.Fields, page.Views = append(page.Groups, group), append(page.Fields, field), append(page.Views, view)
		if !slices.Contains(bare, resourceContext) {
			page.Actions = append(page.Actions, contributionv1.Action{ID: id + ".publish", Group: id, Label: contributionv1.Label{Key: "page.publish", Default: "Publish"},
				NativeMemberID: "publish", ServiceRef: field.ServiceRef, CapabilityRef: field.CapabilityRef, Order: int32(i)})
		}
	}
	return page
}

// A native method gets no argument, so a page offers an action on a resource only
// if the method can act on no other one that the page asks for. A resource without
// a row counts, and every row keeps its reading. The action of another instance and
// an action that the page declares for one resource alone stay enabled and run the
// method of their instance.
func TestPortalNativeActionNeedsOneTarget(t *testing.T) {
	charger := func(id, reading string) portalComponent {
		return portalComponent{id: id, kind: "resource.evse", field: driverEVSEPage(t).Fields[0], dimension: "evse.dimension.evse", reading: reading}
	}
	const a, b, c = "resource:evse:a", "resource:evse:b", "resource:evse:c"
	withheld, silent := charger(b, "17"), charger(b, "17")
	withheld.withheld, silent.field.ServiceRef = true, contributionv1.DefinitionRef{}
	for name, tc := range map[string]struct {
		contexts, bare []string
		second         portalComponent
		// enabled holds the actions of the first instance by their resource.
		enabled map[string]bool
	}{
		"a kind":                               {[]string{"resource.evse"}, nil, charger(b, "17"), map[string]bool{a: false, b: false}},
		"a slot":                               {[]string{"evse"}, nil, charger(b, "17"), map[string]bool{a: false, b: false}},
		"identifiers":                          {[]string{a, b}, nil, charger(b, "17"), map[string]bool{a: false, b: false}},
		"a kind beside an unavailable service": {[]string{"resource.evse"}, nil, withheld, map[string]bool{a: false}},
		"a slot beside an unavailable service": {[]string{"evse"}, nil, withheld, map[string]bool{a: false}},
		"a kind beside no service":             {[]string{"resource.evse"}, nil, silent, map[string]bool{a: false}},
		"identifiers beside no service":        {[]string{a, b}, nil, silent, map[string]bool{a: false}},
		"one identifier beside another row":    {[]string{a, b}, []string{b}, charger(b, "17"), map[string]bool{a: true}},
		"one identifier beside no row":         {[]string{a}, nil, charger(b, "17"), map[string]bool{a: true}},
	} {
		t.Run(name, func(t *testing.T) {
			north, south := &portalComponents{parts: []portalComponent{charger(a, "16"), tc.second}}, &portalComponents{parts: []portalComponent{charger(c, "18")}}
			_, _, mux := portalScriptedCatalog(t,
				portalScriptedPage{"north", "asset:chargers", portalNativePage(t, tc.bare, tc.contexts...), north},
				portalScriptedPage{"south", "asset:chargers", portalNativePage(t, nil, "resource.evse"), south})
			catalog := portalReadServedFixture(t, mux)
			for _, row := range catalog.Resources {
				if value, _ := (&portalResourceHost{t: t}).rowValue(row, "evse.limit.configured_current"); value != map[string]string{a: "16", b: "17", c: "18"}[row.ID] {
					t.Errorf("%s shows %s", row.ID, value)
				}
			}
			portalRequireNativeTargets(t, mux, tc.enabled, north)
			portalRequireNativeTargets(t, mux, map[string]bool{c: true}, south)
		})
	}
}

// The first page names the chargers of two instances of one asset. The method of an
// instance acts on its own charger alone, so the second instance takes no action
// from the first one. The first page gets no row and no reading of the other
// charger, and names it as an omission.
func TestPortalNativeActionIgnoresTargetsOfAnotherInstance(t *testing.T) {
	const a, b, asset = "resource:evse:a", "resource:evse:b", "asset:chargers"
	charger := func(id, reading string) *portalComponents {
		return &portalComponents{parts: []portalComponent{{id: id, kind: "resource.evse", field: driverEVSEPage(t).Fields[0], dimension: "evse.dimension.evse", reading: reading}}}
	}
	for name, second := range map[string][]string{"alone": nil, "the second page names its own": {b}, "the second page names both": {a, b}, "the second page names the kind": {"resource.evse"}} {
		t.Run(name, func(t *testing.T) {
			north, south := charger(a, "16"), charger(b, "17")
			pages, want := []portalScriptedPage{{"north", asset, portalNativePage(t, nil, a, b), north}}, []string{a}
			if second != nil {
				pages, want = append(pages, portalScriptedPage{"south", asset, portalNativePage(t, nil, second...), south}), []string{a, b}
			}
			_, source, mux := portalScriptedCatalog(t, pages...)
			rows := portalReadServedFixture(t, mux).Resources
			if !slices.Equal(portalRowIDs(rows), want) {
				t.Fatalf("rows = %q, want %q", portalRowIDs(rows), want)
			}
			for i, row := range rows {
				if contributor := []string{"north", "south"}[i]; row.ContributionDriverID != contributor {
					t.Errorf("%s is a row of %s, want %s", row.ID, row.ContributionDriverID, contributor)
				}
				if value, _ := (&portalResourceHost{t: t}).rowValue(row, "evse.limit.configured_current"); value != []string{"16", "17"}[i] {
					t.Errorf("%s shows %s", row.ID, value)
				}
				_, report := portalRowRecords(t, row)
				if report.Manifest.Lens == nil || *report.Manifest.Lens != "lens.energy_flow" {
					t.Errorf("the report of %s names lens %v", row.ID, report.Manifest.Lens)
				}
				for _, disposition := range report.Dispositions {
					if slices.ContainsFunc(disposition.SourceKeys, func(key semreg.FactKey) bool { return !portalKeyNames(key, semreg.ResourceID(row.ID)) }) {
						t.Errorf("the report of %s accounts for %+v", row.ID, disposition.SourceKeys)
					}
				}
			}
			_, _, omissions, err := source.CaptureDiagnostics(time.Now)
			if err != nil || !slices.ContainsFunc(omissions, func(omission catalogv1.Omission) bool {
				return omission.DriverID == "north" && omission.ResourceID == b && omission.Reason == portalDropCapabilityUnbound
			}) {
				t.Errorf("omissions = %+v, %v", omissions, err)
			}
			portalRequireNativeTargets(t, mux, map[string]bool{a: true}, north)
			if second != nil {
				portalRequireNativeTargets(t, mux, map[string]bool{b: true}, south)
			}
		})
	}
}

// portalRequireNativeTargets checks the actions on the resources that owner
// publishes. An enabled action runs the method of owner once, and any other is
// refused before the method.
func portalRequireNativeTargets(t *testing.T, mux *http.ServeMux, enabled map[string]bool, owner *portalComponents) {
	t.Helper()
	got := map[string]bool{}
	for _, served := range portalReadServedFixture(t, mux).Actions {
		if !slices.ContainsFunc(owner.parts, func(part portalComponent) bool { return part.id == served.ResourceID }) {
			continue
		}
		// An executed method publishes, so each claim is made on a catalog of its own.
		catalog := portalReadServedFixture(t, mux)
		at := slices.IndexFunc(catalog.Actions, func(action catalogv1.Action) bool {
			return action.ID == served.ID && action.ResourceID == served.ResourceID
		})
		action, digest := portalSurfaceActionDigest(t, catalog, catalog.Actions[at])
		got[action.ResourceID] = action.Enabled
		if want := map[bool]string{true: "", false: catalogv1.ReasonNativeTargetAmbiguous}[action.Enabled]; !action.Discoverable || action.Reason != want {
			t.Errorf("the action on %s is %+v", action.ResourceID, action)
		}
		before := owner.revision
		claim, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": portalSurfaceClaim(catalog, action, digest, "claim:"+action.ResourceID)}})
		if err != nil {
			t.Fatal(err)
		}
		body := string(portalMuxPost(t, mux, "/graphql/portal/v1", string(claim)))
		calls, refused := owner.revision-before, strings.Contains(body, catalogv1.ErrUnauthorized.Error())
		if action.Enabled && (calls != 1 || strings.Contains(body, `"errors"`)) || !action.Enabled && (calls != 0 || !refused) {
			t.Errorf("the action on %s, enabled=%t, made %d native calls: %s", action.ResourceID, action.Enabled, calls, body)
		}
	}
	if !reflect.DeepEqual(got, enabled) {
		t.Errorf("actions = %v, want %v", got, enabled)
	}
}

// A contribution without a page names its resources by identifier. Its native
// action follows the same rule.
func TestPortalNativeActionOfAContributionWithoutAPageNeedsOneTarget(t *testing.T) {
	const a, b = "resource:evse:a", "resource:evse:b"
	for name, tc := range map[string]struct {
		contexts []string
		enabled  map[string]bool
	}{
		"two resources": {[]string{a, b}, map[string]bool{a: false, b: false}},
		"one resource":  {[]string{a}, map[string]bool{a: true}},
	} {
		t.Run(name, func(t *testing.T) {
			components := &portalComponents{}
			for i, id := range []string{a, b, "resource:evse:c"} {
				components.parts = append(components.parts, portalComponent{id: id, kind: "resource.evse", field: driverEVSEPage(t).Fields[0], dimension: "evse.dimension.evse", reading: fmt.Sprint(16 + i)})
			}
			_, source, mux := portalScriptedCatalog(t, portalScriptedPage{"north", "", portalNativePage(t, []string{"resource:evse:c"}, "resource:evse:c"), components})
			manifest := portalNativePage(t, nil, tc.contexts...)
			manifest.ManifestID, manifest.Contributor.DriverID = "portal.direct", managedHostKind()
			for i := range manifest.Views {
				manifest.Views[i].Lens = ""
			}
			if err := source.contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: managedHostKind(), Generation: 1}, []contributionv1.Manifest{manifest}); err != nil {
				t.Fatal(err)
			}
			portalRequireNativeTargets(t, mux, tc.enabled, components)
		})
	}
}

// A refrigerant circuit that loses its service or its capability has no row and
// keeps its reading. The report of the zone on the same page leaves that reading
// out, whichever way the page asks for the circuit.
func TestPortalReportLeavesOutAnOmittedResourceOfItsPage(t *testing.T) {
	const zone, circuit = "resource:zone:a", "resource:circuit:loop"
	pack := registryPack("helianthus.pack.thermal")
	field := func(id, group, fact, service, capability, unit string) contributionv1.Field {
		out := driverEVSEPage(t).Fields[0]
		out.ID, out.Group = id, group
		for ref, name := range map[*contributionv1.DefinitionRef]string{&out.Ref: fact, &out.ServiceRef: service, &out.CapabilityRef: capability, &out.UnitRef: unit} {
			*ref = contributionv1.DefinitionRef{Pack: pack, ID: name, Version: pack.Version}
		}
		return out
	}
	unavailable := func(part *portalComponent) { part.withheld = true }
	silent := func(part *portalComponent) { part.field.ServiceRef = contributionv1.DefinitionRef{} }
	for name, tc := range map[string]struct {
		resourceContext string
		change          func(*portalComponent)
	}{
		"a kind, unavailable":        {"resource.refrigerant_circuit", unavailable},
		"a slot, unavailable":        {"refrigerant_circuit", unavailable},
		"an identifier, unavailable": {circuit, unavailable},
		"a kind, no service":         {"resource.refrigerant_circuit", silent},
		"an identifier, no service":  {circuit, silent},
	} {
		t.Run(name, func(t *testing.T) {
			page := driverEVSEPage(t)
			page.ManifestID, page.Requires.Packs = "portal.zones", []contributionv1.PackRef{pack}
			page.Views, page.Diagnostics = []contributionv1.View{}, []contributionv1.Diagnostic{}
			page.Groups = []contributionv1.Group{page.Groups[0], page.Groups[0]}
			page.Groups[0].ID, page.Groups[0].ResourceContext, page.Groups[0].Order = "zone", "resource.zone", 0
			page.Groups[1].ID, page.Groups[1].ResourceContext, page.Groups[1].Order = "circuit", tc.resourceContext, 1
			page.Fields = []contributionv1.Field{
				field("zone.air", "zone", "thermal.measurement.air_temperature", "thermal.service.zone", "thermal.capability.read.zone", "unit.kelvin"),
				field("circuit.high", "circuit", "thermal.measurement.refrigerant_high_side_pressure", "thermal.service.refrigerant_circuit", "thermal.capability.read.refrigerant_circuit", "unit.pascal"),
			}
			page.Fields[1].Order = 1
			omitted := portalComponent{id: circuit, kind: "resource.refrigerant_circuit", field: page.Fields[1], dimension: "thermal.dimension.refrigerant_circuit", reading: "2400001"}
			tc.change(&omitted)
			_, _, mux := portalScriptedCatalog(t, portalScriptedPage{"north", "", page, &portalComponents{parts: []portalComponent{
				{id: zone, kind: "resource.zone", field: page.Fields[0], dimension: "thermal.dimension.zone", reading: "294"}, omitted}}})
			rows := portalReadServedFixture(t, mux).Resources
			if !slices.Equal(portalRowIDs(rows), []string{zone}) {
				t.Fatalf("rows = %q", portalRowIDs(rows))
			}
			snapshot, report := portalRowRecords(t, rows[0])
			if !slices.ContainsFunc(snapshot.Facts, func(envelope semreg.FactEnvelope) bool { return portalKeyNames(envelope.Key, circuit) }) {
				t.Fatal("the circuit has no reading in the snapshot")
			}
			own := 0
			for _, disposition := range report.Dispositions {
				for _, key := range disposition.SourceKeys {
					if !portalKeyNames(key, zone) {
						t.Errorf("%s accounts for %+v", disposition.ItemID, key)
					}
					own++
				}
				if slices.Contains(disposition.Resources, circuit) {
					t.Errorf("%s cites the circuit", disposition.ItemID)
				}
			}
			if own == 0 {
				t.Error("the report does not account for the zone")
			}
		})
	}
}

// Each part of a resource context that decides the binding.
func TestPortalContextSelectsResources(t *testing.T) {
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	service := contributionv1.DefinitionRef{ID: "evse.service.evse"}
	for _, id := range []semreg.ResourceID{"resource:evse:a", "fieldbus/left/evse.a", "a"} {
		entry := graph.ResourceEntry{ResourceID: id, Kind: "resource.evse", AssetID: "asset:a"}
		for resourceContext, want := range map[string]bool{
			string(id): true, string(id) + "b": false, // the resource itself
			"resource:evse:b": false, "fieldbus/left/evse.b": false, "fieldbus/right/evse.a": false, "b": false, // another resource
			"resource.evse": true, "resource.connector": false, "resource.unknown": false, // a kind of the catalog
			"evse": true, "connector": false, "service.evse": false, "": false, // the slot of the service
		} {
			if got := portalContextSelects(catalog, semreg.Snapshot{}, resourceContext, service, entry); got != want {
				t.Errorf("context %q selects %s: %t, want %t", resourceContext, id, got, want)
			}
		}
	}
}

// The identifier of a resource stands before a kind and a slot of the same name.
func TestPortalContextIdentifierStandsFirst(t *testing.T) {
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	service := contributionv1.DefinitionRef{ID: "evse.service.evse"}
	for _, id := range []semreg.ResourceID{"evse", "resource.evse"} {
		// A withdrawn resource keeps its identifier.
		snapshot := semreg.Snapshot{Resources: []semreg.Resource{{ResourceID: id, Kind: "resource.evse", State: semreg.ResourceWithdrawn}, {ResourceID: "sibling", Kind: "resource.evse"}}}
		for resource, want := range map[semreg.ResourceID]bool{id: true, "sibling": false} {
			if got := portalContextSelects(catalog, snapshot, string(id), service, graph.ResourceEntry{ResourceID: resource, Kind: "resource.evse"}); got != want {
				t.Errorf("context %q selects %s: %t, want %t", id, resource, got, want)
			}
		}
	}
	// The served rows: the group names one charger by the word of its service, or
	// by the name of its kind. The other charger is neither a row nor an omission.
	for _, id := range []string{"evse", "resource.evse"} {
		page := driverEVSEPage(t)
		page.Groups = slices.Clone(page.Groups)
		page.Groups[0].ResourceContext = id
		charger := func(id string, served bool) portalComponent {
			part := portalComponent{id: id, kind: "resource.evse"}
			if served {
				part.field, part.dimension, part.reading = page.Fields[0], "evse.dimension.evse", "16"
			}
			return part
		}
		_, source, _ := portalScriptedCatalog(t, portalScriptedPage{"north", "", page, &portalComponents{parts: []portalComponent{
			charger(id, true), charger("resource:evse:other", true), charger("resource:evse:silent", false)}}})
		rows, _, omissions, err := source.CaptureDiagnostics(time.Now)
		if err != nil || len(omissions) != 0 || !slices.Equal(portalRowIDs(rows), []string{id}) {
			t.Fatalf("context %s: rows = %q, omissions = %+v, %v", id, portalRowIDs(rows), omissions, err)
		}
	}
}

// One fact of more zones than a report has source keys for one item. Each row
// has a report of its own zone, so every zone has its row and its reading.
func TestPortalRowsOfMoreZonesThanOneReportHolds(t *testing.T) {
	pack := registryPack("helianthus.pack.thermal")
	page := driverEVSEPage(t)
	page.ManifestID, page.Requires.Packs = "portal.zones", []contributionv1.PackRef{pack}
	page.Groups, page.Fields, page.Views = slices.Clone(page.Groups), slices.Clone(page.Fields), []contributionv1.View{}
	page.Groups[0].ResourceContext = "resource.zone"
	field := &page.Fields[0]
	for ref, id := range map[*contributionv1.DefinitionRef]string{&field.Ref: "thermal.measurement.air_temperature", &field.ServiceRef: "thermal.service.zone",
		&field.CapabilityRef: "thermal.capability.read.zone", &field.UnitRef: "unit.kelvin"} {
		*ref = contributionv1.DefinitionRef{Pack: pack, ID: id, Version: pack.Version}
	}
	components := &portalComponents{}
	want := map[string]string{}
	for i := range 33 {
		// A coefficient has no trailing zero.
		id, reading := fmt.Sprintf("resource:zone:%02d", i), fmt.Sprint(281+i+i/9)
		components.parts = append(components.parts, portalComponent{id: id, kind: "resource.zone", field: *field, dimension: "thermal.dimension.zone", reading: reading})
		want[id] = reading
	}
	bindings, source, mux := portalScriptedCatalog(t, portalScriptedPage{"zones", "", page, components})
	captured, err := bindings.hostTree().SemanticInput(driver.Filter{}).Capture(context.Background(), driver.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	// A report of the whole asset is refused for its number of source keys.
	at := slices.IndexFunc(captured.Snapshots, func(snapshot semreg.Snapshot) bool { return snapshot.AssetID == managedInstanceAsset("zones") })
	var refused *semreg.Error
	if _, err := hostSemanticCurrentAt(captured.Snapshots[at], pack, time.Now()); !errors.As(err, &refused) || refused.ID != semreg.BoundsExceeded {
		t.Fatalf("the report of the whole asset: %v", err)
	}
	rows := portalReadServedFixture(t, mux).Resources
	if _, _, omissions, err := source.CaptureDiagnostics(time.Now); err != nil || len(omissions) != 0 || len(rows) != len(want) {
		t.Fatalf("%d rows, want %d; omissions = %+v, %v", len(rows), len(want), omissions, err)
	}
	for _, row := range rows {
		if value, _ := (&portalResourceHost{t: t}).rowValue(row, "thermal.measurement.air_temperature"); value != want[row.ID] {
			t.Errorf("%s shows %s, want %s", row.ID, value, want[row.ID])
		}
	}
}

// portalNamedPackPage is a page with the voltage of each battery pack that it
// names by its identifier.
func portalNamedPackPage(t *testing.T, ids ...string) contributionv1.Manifest {
	t.Helper()
	page := driverStoragePage(t)
	field := page.Fields[0]
	field.Ref.ID, field.UnitRef.ID = "storage.pack.voltage", "unit.volt"
	page.Groups, page.Fields, page.Views = nil, nil, []contributionv1.View{}
	for i, id := range ids {
		group := fmt.Sprintf("group-%d", i+1)
		page.Groups = append(page.Groups, contributionv1.Group{ID: group, Label: contributionv1.Label{Key: id, Default: id}, ResourceContext: id, Order: int32(i)})
		field.ID, field.Group, field.Order = group+".voltage", group, int32(i)
		page.Fields = append(page.Fields, field)
	}
	return page
}

// Pages that name their resources by identifier bind each group to that resource
// alone. A sibling in the same instance, a pack of another instance in the same
// asset and a pack that is not published lend no value, and the missing one is
// named. The identifiers have no colon.
func TestPortalPageBindsItsNamedResourcesAlone(t *testing.T) {
	pack := func(id, volts string) portalComponent {
		return portalComponent{id: id, kind: "resource.battery_pack", field: portalNamedPackPage(t, id).Fields[0], dimension: "storage.dimension.pack", reading: volts}
	}
	const leftOne, leftTwo, leftSpare = "fieldbus/left/pack.01", "fieldbus/left/pack.02", "fieldbus/left/pack.03"
	const rightOne, rightTwo = "fieldbus/right/pack.01", "fieldbus/right/pack.02"
	for name, asset := range map[string]string{"own assets": "", "one asset": "asset:batteries"} {
		t.Run(name, func(t *testing.T) {
			_, source, mux := portalScriptedCatalog(t,
				portalScriptedPage{"left", asset, portalNamedPackPage(t, leftOne, leftTwo), &portalComponents{parts: []portalComponent{pack(leftOne, "51"), pack(leftTwo, "52"), pack(leftSpare, "53")}}},
				portalScriptedPage{"right", asset, portalNamedPackPage(t, rightOne, rightTwo), &portalComponents{parts: []portalComponent{pack(rightOne, "54")}}})
			want := []struct{ contributor, id, group, reading string }{
				{"left", leftOne, "group-1", "51"}, {"left", leftTwo, "group-2", "52"}, {"right", rightOne, "group-1", "54"},
			}
			rows, _, omissions, err := source.CaptureDiagnostics(time.Now)
			if err != nil || len(rows) != len(want) {
				t.Fatalf("rows = %+v, omissions = %+v, %v", rows, omissions, err)
			}
			for i, row := range rows {
				if row.ID != want[i].id || row.ContributionDriverID != want[i].contributor || !slices.Equal(row.Groups, []string{want[i].group}) {
					t.Errorf("row %d is %s of %s through %v, want %+v", i, row.ID, row.ContributionDriverID, row.Groups, want[i])
				}
				if value, _ := (&portalResourceHost{t: t}).rowValue(row, "storage.pack.voltage"); value != want[i].reading {
					t.Errorf("row %s shows %s, want %s", row.ID, value, want[i].reading)
				}
			}
			if len(omissions) != 1 || omissions[0].DriverID != "right" || omissions[0].ResourceID != rightTwo || omissions[0].Reason != portalDropCapabilityUnbound {
				t.Errorf("omissions = %+v, want %s", omissions, rightTwo)
			}
			if served := portalReadServedFixture(t, mux).Resources; len(served) != len(want) {
				t.Errorf("the catalog serves %d rows, want %d", len(served), len(want))
			}
		})
	}
}

// A row has one service and one capability. Another group that names the same
// resource joins the row only with the same pair.
func TestPortalRowHasOneServiceAndCapability(t *testing.T) {
	const id = "fieldbus/left/pack.01"
	page := portalNamedPackPage(t, id, id)
	bindings, _, _ := portalScriptedCatalog(t, portalScriptedPage{"left", "", portalNamedPackPage(t, id), &portalComponents{parts: []portalComponent{
		{id: id, kind: "resource.battery_pack", field: page.Fields[0], dimension: "storage.dimension.pack", reading: "51"},
	}}})
	captured, err := bindings.hostTree().SemanticInput(driver.Filter{}).Capture(context.Background(), driver.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	asset := managedInstanceAsset("left")
	snapshot := captured.Snapshots[slices.IndexFunc(captured.Snapshots, func(snapshot semreg.Snapshot) bool { return snapshot.AssetID == asset })]
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	// The resource has the other service as well.
	service, other := page.Fields[0].ServiceRef, page.Fields[0].ServiceRef
	other.ID = "storage.service.interface"
	second := snapshot.Services[slices.IndexFunc(snapshot.Services, func(candidate semreg.ServiceInstance) bool { return candidate.Definition == semanticRef(service) })]
	second.Definition, second.InstanceID = semanticRef(other), "service:other"
	snapshot.Services = append(slices.Clone(snapshot.Services), second)
	cut := &gatewayPortalCut{catalog: catalog}
	for name, tc := range map[string]struct {
		change func(*contributionv1.Field)
		groups []string
	}{
		"the same pair":      {func(*contributionv1.Field) {}, []string{"group-1", "group-2"}},
		"another service":    {func(field *contributionv1.Field) { field.ServiceRef = other }, []string{"group-1"}},
		"another capability": {func(field *contributionv1.Field) { field.CapabilityRef.ID = "storage.capability.read.cell" }, []string{"group-1"}},
	} {
		changed := page
		changed.Fields = slices.Clone(page.Fields)
		tc.change(&changed.Fields[1])
		row, _, reason := cut.pageRow(driverPanel{descriptor: changed}, snapshot, graph.ResourceEntry{ResourceID: id, Kind: "resource.battery_pack", AssetID: asset})
		if reason != "" || !slices.Equal(row.Groups, tc.groups) || row.ServiceID != service.ID || row.CapabilityID != page.Fields[0].CapabilityRef.ID {
			t.Errorf("%s: groups %v of %s and %s, reason %q; want %v", name, row.Groups, row.ServiceID, row.CapabilityID, reason, tc.groups)
		}
	}
}

// A resource that a page asked for and that has no row is named with its reason,
// and the row of the other page stays.
func TestPortalOmissionsNameTheirReason(t *testing.T) {
	page := driverEVSEPage(t)
	charger := func(id string) portalComponent {
		return portalComponent{id: id, kind: "resource.evse", field: page.Fields[0], dimension: "evse.dimension.evse", reading: "16"}
	}
	unavailable := charger("resource:evse:b")
	unavailable.withheld = true
	otherLens := page
	otherLens.Views = slices.Clone(page.Views)
	otherLens.Views[0].Lens = "lens.hydraulic"
	otherKind := page
	otherKind.Groups = slices.Clone(page.Groups)
	otherKind.Groups[0].ResourceContext = "resource.meter"
	for name, tc := range map[string]struct {
		manifest  contributionv1.Manifest
		component portalComponent
		omission  catalogv1.Omission
	}{
		"the service is unavailable": {page, unavailable, catalogv1.Omission{ResourceID: "resource:evse:b", Reason: portalDropCapabilityUnavailable}},
		"outside the named lens":     {otherLens, charger("resource:evse:b"), catalogv1.Omission{ResourceID: "resource:evse:b", Reason: portalDropOutsideLens}},
		"no resource of the kind":    {otherKind, charger("resource:evse:b"), catalogv1.Omission{ResourceID: "resource.meter", Reason: portalDropCapabilityUnbound}},
	} {
		t.Run(name, func(t *testing.T) {
			_, source, mux := portalScriptedCatalog(t,
				portalScriptedPage{id: "north", manifest: page, components: &portalComponents{parts: []portalComponent{charger("resource:evse:a")}}},
				portalScriptedPage{id: "south", manifest: tc.manifest, components: &portalComponents{parts: []portalComponent{tc.component}}})
			catalog := portalReadServedFixture(t, mux)
			if len(catalog.Resources) != 1 || catalog.Resources[0].ID != "resource:evse:a" || catalog.Resources[0].ContributionDriverID != "north" {
				t.Fatalf("rows = %+v", catalog.Resources)
			}
			tc.omission.Domain, tc.omission.AssetID = hostEVSEPack.ID, string(managedInstanceAsset("south"))
			tc.omission.DriverID, tc.omission.ManifestID = "south", page.ManifestID
			if _, _, omissions, err := source.CaptureDiagnostics(time.Now); err != nil || !slices.Equal(omissions, []catalogv1.Omission{tc.omission}) {
				t.Fatalf("omissions = %+v, %v; want %+v", omissions, err, tc.omission)
			}
		})
	}
}

// A page that asks for a kind names each resource of its own instance that has no
// service, also beside a sibling with a row. It names no resource of another
// instance in the same asset, and a resource that two groups ask for only once.
func TestPortalKindPageNamesItsResourcesWithoutAService(t *testing.T) {
	page := driverEVSEPage(t)
	page.Groups = slices.Clone(page.Groups)
	page.Groups[0].ResourceContext = "resource.evse"
	named := portalKindPage(t)
	named.Groups[1].ResourceContext = "resource:evse:d"
	charger := func(id string, served bool) portalComponent {
		part := portalComponent{id: id, kind: "resource.evse"}
		if served {
			part.field, part.dimension, part.reading = page.Fields[0], "evse.dimension.evse", "16"
		}
		return part
	}
	const asset = "asset:chargers"
	_, source, mux := portalScriptedCatalog(t,
		portalScriptedPage{"north", asset, page, &portalComponents{parts: []portalComponent{charger("resource:evse:a", true), charger("resource:evse:b", false)}}},
		portalScriptedPage{"south", asset, named, &portalComponents{parts: []portalComponent{charger("resource:evse:c", true), charger("resource:evse:d", false)}}})
	if got := portalRowIDs(portalReadServedFixture(t, mux).Resources); !slices.Equal(got, []string{"resource:evse:a", "resource:evse:c"}) {
		t.Fatalf("rows = %q", got)
	}
	_, _, omissions, err := source.CaptureDiagnostics(time.Now)
	var got []string
	for _, omission := range omissions {
		got = append(got, omission.DriverID+" "+omission.ResourceID+" "+omission.Reason)
	}
	want := []string{"north resource:evse:b " + portalDropCapabilityUnbound, "south resource:evse:d " + portalDropCapabilityUnbound}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("omissions = %q, %v; want %q", got, err, want)
	}
}

// An instance that has not published the pack yet has no omission, also when
// another instance publishes it in the same asset. The page of the silent instance
// asks for a kind, a slot or an identifier.
func TestPortalSilentInstanceHasNoOmission(t *testing.T) {
	page := driverEVSEPage(t)
	charger := portalComponent{id: "resource:evse:a", kind: "resource.evse", field: page.Fields[0], dimension: "evse.dimension.evse", reading: "16"}
	const asset = "asset:chargers"
	for _, resourceContext := range []string{"resource.evse", "evse", "resource:evse:b"} {
		t.Run(resourceContext, func(t *testing.T) {
			silent := page
			silent.Groups = slices.Clone(page.Groups)
			silent.Groups[0].ResourceContext = resourceContext
			_, source, _ := portalScriptedCatalog(t,
				portalScriptedPage{"north", asset, page, &portalComponents{parts: []portalComponent{charger}}},
				portalScriptedPage{"south", asset, silent, &portalComponents{}})
			rows, _, omissions, err := source.CaptureDiagnostics(time.Now)
			if err != nil || !slices.Equal(portalRowIDs(rows), []string{charger.id}) || len(omissions) != 0 {
				t.Fatalf("rows = %q, omissions = %+v, %v", portalRowIDs(rows), omissions, err)
			}
		})
	}
}

// Two assets that publish one resource are not in the cut together. Neither page
// takes the row of the other, and a third page keeps its row.
func TestPortalPageOfAnExcludedAssetHasNoRow(t *testing.T) {
	page := driverEVSEPage(t)
	charger := func(id string) *portalComponents {
		return &portalComponents{parts: []portalComponent{{id: id, kind: "resource.evse", field: page.Fields[0], dimension: "evse.dimension.evse", reading: "16"}}}
	}
	bindings, source, mux := portalScriptedCatalog(t,
		portalScriptedPage{id: "north", manifest: page, components: charger("resource:evse:same")},
		portalScriptedPage{id: "south", manifest: page, components: charger("resource:evse:same")},
		portalScriptedPage{id: "west", manifest: page, components: charger("resource:evse:own")})
	cut, err := bindings.hostTree().SemanticInput(driver.Filter{}).Capture(context.Background(), driver.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	excluded := map[string]bool{}
	for _, row := range cut.Ref.NotIncluded {
		if row.Reason == graph.NotIncludedExcluded {
			excluded[string(row.AssetID)] = true
		}
	}
	if len(excluded) == 0 {
		t.Fatalf("the cut excludes no asset: %+v", cut.Ref)
	}
	rows := map[string]string{}
	for _, row := range portalReadServedFixture(t, mux).Resources {
		rows[row.ContributionDriverID] = row.ID
		if excluded[row.Source.AssetID] {
			t.Errorf("%s has a row on the excluded asset %s", row.ContributionDriverID, row.Source.AssetID)
		}
	}
	if len(rows) != 3-len(excluded) || rows["west"] != "resource:evse:own" {
		t.Fatalf("rows = %v with %v excluded", rows, excluded)
	}
	_, _, omissions, err := source.CaptureDiagnostics(time.Now)
	if err != nil || len(omissions) != len(excluded) {
		t.Fatalf("omissions = %+v, %v", omissions, err)
	}
	for _, omission := range omissions {
		if omission.Reason != portalDropAssetExcluded || !excluded[omission.AssetID] {
			t.Errorf("omission = %+v", omission)
		}
	}
}

// Pages can ask for the same graph resource. The catalog holds one row of it,
// and the unlabelled instance of the options stands before its labelled ones.
func TestPortalRowOfOneResourceWithSeveralPages(t *testing.T) {
	row := func(key driver.InstanceKey, option bool, resource string) portalPanelRow {
		return portalPanelRow{
			panel: driverPanel{descriptor: contributionv1.Manifest{Contributor: contributionv1.Contributor{DriverID: string(key)}},
				instance: driverPageInstance{ref: life.Ref{Driver: "test", Instance: key}, option: option}},
			resource: catalogv1.Resource{ID: resource, ContributionDriverID: string(key)},
		}
	}
	for name, tc := range map[string]struct {
		rows       []portalPanelRow
		kept, held []string
	}{
		"first configured":           {[]portalPanelRow{row("b", true, "one"), row("a", true, "one")}, []string{"b"}, []string{"a"}},
		"unlabelled before labelled": {[]portalPanelRow{row("a.east", true, "one"), row("a", true, "one")}, []string{"a"}, []string{"a.east"}},
		"declared keep their order":  {[]portalPanelRow{row("a.east", false, "one"), row("a", false, "one")}, []string{"a.east"}, []string{"a"}},
		"different resources":        {[]portalPanelRow{row("a.east", true, "one"), row("a", true, "two")}, []string{"a.east", "a"}, nil},
	} {
		var capture portalCapture
		capture.addPanelRows(tc.rows)
		var kept, held []string
		for _, resource := range capture.resources {
			kept = append(kept, resource.ContributionDriverID)
		}
		for _, omission := range capture.diagnostics {
			held = append(held, omission.DriverID)
			if omission.Reason != portalDropResourceHeld || omission.ResourceID != "one" {
				t.Errorf("%s: omission = %+v", name, omission)
			}
		}
		if !slices.Equal(kept, tc.kept) || !slices.Equal(held, tc.held) {
			t.Errorf("%s: kept %v, held %v", name, kept, held)
		}
	}
}
