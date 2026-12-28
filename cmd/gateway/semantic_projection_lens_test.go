package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

// lensReportItem is one element of a report: its outcome in the current read,
// its loss, and the kind of the resource it is cited from. An element without
// a kind is outside the lens or on a resource the lens does not reach.
type lensReportItem struct {
	id      semreg.DefinitionID
	outcome projection.ProjectionOutcome
	loss    projection.LossKind
	kind    semreg.DefinitionID
}

var chargingLensItems = []lensReportItem{
	{"evse.limit.allocated_current", projection.ProjectionExact, "", "resource.connector"},
	{"evse.energy.station_lifetime_charged", projection.ProjectionExact, "", "resource.charging_station"},
	{"evse.status.connection", projection.ProjectionExact, "", ""},
}

var storageLensItems = []lensReportItem{
	{"storage.state.soc", projection.ProjectionExact, "", "resource.battery_pack"},
	{"storage.capacity.charge", projection.ProjectionTransformed, projection.LossPolicy, "resource.battery_pack"},
	{"storage.status.operating", projection.ProjectionTransformed, projection.LossSymbol, ""},
	{"storage.cell.voltage_minimum", projection.ProjectionExact, "", ""},
}

// withChargingHost runs the test on two chargers that the registered driver
// reads over a synthetic line; withStorageHost on two batteries.
func withChargingHost(t *testing.T, run func(*testing.T, managedReplaySurface, []semreg.AssetID)) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	synctest.Test(t, func(t *testing.T) {
		_, _, surface, _ := startWallConnector(t, endpoint, fixture.flags(t, fixture.SiblingDeclaration),
			map[string][][]byte{fixture.Primary.Path: frames, fixture.Sibling.Path: frames}, "")
		time.Sleep(time.Second)
		synctest.Wait()
		run(t, surface, []semreg.AssetID{fixture.Primary.Asset, gatewayInstanceAsset(fixture.Sibling.Driver, fixture.Sibling.Instance)})
	})
}

func withStorageHost(t *testing.T, run func(*testing.T, managedReplaySurface, []semreg.AssetID)) {
	synctest.Test(t, func(t *testing.T) {
		f := startBatterySerialFixture(t, false)
		run(t, f.surface, []semreg.AssetID{batterySerialPrimaryAsset, f.siblingAsset})
	})
}

// reportEntry is where the energy lens of a report is entered: every report
// accounts for the source keys of its facts, the snapshot report for the
// services too.
func reportEntry(t *testing.T, snapshot semreg.Snapshot, report projection.ProjectionReport) semreg.ResourceID {
	t.Helper()
	var keys []semreg.FactKey
	for _, row := range report.Dispositions {
		if row.Kind == projection.ItemFact {
			keys = append(keys, row.SourceKeys...)
		}
	}
	var services []semreg.ServiceInstance
	if report.Manifest.TargetID == "target:semantic-snapshot-read" {
		services = snapshot.Services
	}
	lens, ok := projectionLens([]semreg.DefinitionID{"helianthus.pack.evse"})
	if !ok {
		t.Fatal("the catalog has no energy lens")
	}
	entry, ok := projectionLensEntry(lens, snapshot, keys, services)
	if !ok {
		t.Fatalf("%s has no resource to enter the lens at", snapshot.AssetID)
	}
	return entry
}

// servedLens reads the energy lens at one resource as an MCP client does.
func servedLens(t *testing.T, surface managedReplaySurface, entry semreg.ResourceID) graph.LensResult {
	t.Helper()
	data, failed := surface.call(mcp.SemanticLensGetTool, map[string]any{
		"entry": map[string]any{"kind": graph.EntryResource, "resource": entry}, "lens": "lens.energy_flow",
		"direction": graph.DirectionBoth, "depth": 16, "page_size": graph.MaxPageSize,
	})
	var lens graph.LensResult
	if err := json.Unmarshal(data, &lens); err != nil || failed {
		t.Fatalf("lens at %s: %v %s", entry, err, data)
	}
	return lens
}

// requireLensReport compares one report with the lens the MCP tool serves for
// the same revision, and returns the resources the report cites.
func requireLensReport(t *testing.T, surface managedReplaySurface, snapshot semreg.Snapshot, report projection.ProjectionReport, items []lensReportItem, current bool) []semreg.ResourceID {
	t.Helper()
	entry := reportEntry(t, snapshot, report)
	lens := servedLens(t, surface, entry)
	if !slices.Contains(lens.Cut.Members, graph.CutMember{AssetID: snapshot.AssetID, SnapshotID: report.SnapshotID}) || report.Revisions != snapshot.Revisions {
		t.Fatalf("%s: the report is of revision %s, the lens cut holds %+v", snapshot.AssetID, report.SnapshotID, lens.Cut.Members)
	}
	if report.Manifest.Lens == nil || *report.Manifest.Lens != lens.Lens {
		t.Fatalf("%s: the report names lens %v, not %s", snapshot.AssetID, report.Manifest.Lens, lens.Lens)
	}
	if _, err := projection.ValidateReport(snapshot, report, &lens); err != nil {
		t.Fatalf("%s: the owner refuses the report: %v", snapshot.AssetID, err)
	}
	kinds := map[semreg.ResourceID]semreg.DefinitionID{}
	for _, row := range lens.Resources {
		if row.AssetID == snapshot.AssetID {
			kinds[row.Resource.ResourceID] = row.Resource.Kind
		}
	}
	var all []semreg.ResourceID
	for _, row := range report.Dispositions {
		for _, id := range row.Resources {
			if kinds[id] == "" {
				t.Fatalf("%s: %s cites %s, which the lens does not hold for this asset", snapshot.AssetID, row.ItemID, id)
			}
			all = append(all, id)
		}
		explained := row.Outcome == projection.ProjectionExact || row.Outcome == projection.ProjectionTransformed || row.Reason != nil
		if !explained || len(row.SourceKeys) == 0 && row.Kind == projection.ItemFact && row.Resources != nil {
			t.Fatalf("%s: %s is %s for %v from %v", snapshot.AssetID, row.ItemID, row.Outcome, row.Reason, row.Resources)
		}
	}
	for _, item := range items {
		at := slices.IndexFunc(report.Dispositions, func(row projection.ProjectionDisposition) bool {
			return row.Kind == projection.ItemFact && row.ItemID == item.id
		})
		if at < 0 {
			t.Fatalf("%s: %s is not accounted for", snapshot.AssetID, item.id)
		}
		row := report.Dispositions[at]
		if current && (row.Outcome != item.outcome || (item.loss == "") != (len(row.Loss) == 0) || item.loss != "" && row.Loss[0].Kind != item.loss) {
			t.Errorf("%s: %s is %s with %+v; want %s with loss %q", snapshot.AssetID, item.id, row.Outcome, row.Loss, item.outcome, item.loss)
		}
		if item.kind == "" {
			if row.Resources != nil {
				t.Errorf("%s: %s cites %v, and the lens does not hold it", snapshot.AssetID, item.id, row.Resources)
			}
			continue
		}
		subject := semreg.ResourceID(*row.SourceKeys[0].Dimensions[0].Value.Text)
		if len(row.Resources) != 1 || row.Resources[0] != subject || kinds[subject] != item.kind {
			t.Errorf("%s: %s cites %v; want its %s %s", snapshot.AssetID, item.id, row.Resources, item.kind, subject)
		}
	}
	slices.Sort(all)
	return slices.Compact(all)
}

// requireOwnerCitations compares the lens and the resources of one typed
// current with the energy lens that the graph package evaluates over the served
// snapshot alone, without the driver host, and returns that lens. What a lens
// holds does not depend on the instant, so the one of the snapshot is used.
func requireOwnerCitations(t *testing.T, name string, served recordedCurrent) semreg.DefinitionID {
	t.Helper()
	snapshot, report := served.Snapshot, served.Projection
	entry := reportEntry(t, snapshot, report)
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	members := []semreg.Snapshot{snapshot}
	cut, err := graph.AssembleCut(members, catalog, graph.CutComplete)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	store, id := graph.NewCutStore(nil), cut.ID()
	if err := store.Retain(cut, members, catalog); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	lenses := catalog.Lenses()
	energy := lenses[slices.IndexFunc(lenses, func(lens graph.Lens) bool { return lens.ID == "lens.energy_flow" })]
	lens, err := graph.RetrieveLens(store, catalog, graph.LensRequest{
		CutID: &id, Lens: energy.ID, Entry: graph.EntryPoint{Kind: graph.EntryResource, Resource: entry},
		Direction: graph.DirectionBoth, Depth: energy.MaxDepth, PageSize: graph.MaxPageSize, Members: members,
	}, semreg.EvaluationContext{EvaluatedAt: snapshot.EvaluatedAt, EvaluateMonotonic: snapshot.EvaluateMonotonic})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if _, err := projection.ValidateReport(snapshot, report, &lens); err != nil {
		t.Fatalf("%s: the owner refuses the report: %v", name, err)
	}
	if report.Manifest.Lens == nil || *report.Manifest.Lens != lens.Lens {
		t.Errorf("%s: the report names lens %v, not %s", name, report.Manifest.Lens, lens.Lens)
	}
	text := func(key semreg.FactKey) string {
		encoded, err := json.Marshal(key)
		if err != nil {
			t.Fatal(err)
		}
		return string(encoded)
	}
	subjects, cited := map[string]semreg.ResourceID{}, 0
	for _, fact := range lens.Facts {
		subjects[text(fact.Key)] = fact.Subject
	}
	for _, row := range report.Dispositions {
		if row.Kind != projection.ItemFact {
			t.Errorf("%s: a typed current accounts for %s %s", name, row.Kind, row.ItemID)
		}
		var want []semreg.ResourceID
		for _, key := range row.SourceKeys {
			if subject, held := subjects[text(key)]; held {
				want = append(want, subject)
			}
		}
		slices.Sort(want)
		want = slices.Compact(want)
		cited += len(want)
		if !slices.Equal(row.Resources, want) {
			t.Errorf("%s: %s cites %v; the lens holds it at %v", name, row.ItemID, row.Resources, want)
		}
	}
	if cited == 0 {
		t.Errorf("%s: the lens holds no element of the report", name)
	}
	return lens.Lens
}

// The recorded replies are compared byte for byte elsewhere. Their lens and
// resources are those the graph package gives for the recorded snapshot.
func TestProjectionRecordingsCiteTheOwnerLens(t *testing.T) {
	for _, file := range []string{"m2m/pv.json", "m2m/storage.json", "m2m/evse.json"} {
		reply := recordedFile(t, file)
		if !bytes.Equal(reply, bytes.TrimSpace(reply)) {
			t.Errorf("%s has surrounding whitespace outside the response body", file)
		}
		requireOwnerCitations(t, file, decodeRecordedCurrent(t, reply))
	}
}

// Two assets of one family that the registered driver acquired: the snapshot
// read and the current read of each cite the energy lens at the revision they
// serve, and only resources of their own asset.
func TestProjectionReportsCiteTheSelectedLens(t *testing.T) {
	check := func(pack contributionv1.PackRef, items []lensReportItem) func(*testing.T, managedReplaySurface, []semreg.AssetID) {
		return func(t *testing.T, surface managedReplaySurface, assets []semreg.AssetID) {
			distinct := func(read string, cited [][]semreg.ResourceID) {
				if len(cited) != 2 || len(cited[0]) == 0 || len(cited[1]) == 0 || slices.ContainsFunc(cited[0], func(id semreg.ResourceID) bool { return slices.Contains(cited[1], id) }) {
					t.Fatalf("%s: the reports of two assets cite %v", read, cited)
				}
			}
			data, failed := surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": assets})
			var view semanticview.View
			if err := json.Unmarshal(data, &view); err != nil || failed || len(view.Assets) != 2 {
				t.Fatalf("snapshot read: %v %s", err, data)
			}
			var cited [][]semreg.ResourceID
			reports := map[semreg.AssetID]projection.ProjectionReport{}
			for _, asset := range view.Assets {
				if asset.Snapshot == nil || asset.Projection == nil {
					t.Fatalf("%s is %s", asset.AssetID, asset.UnavailableReason)
				}
				reports[asset.AssetID] = *asset.Projection
				cited = append(cited, requireLensReport(t, surface, *asset.Snapshot, *asset.Projection, items, false))
			}
			distinct("snapshot read", cited)
			one, two := view.Assets[0], view.Assets[1]
			lens := servedLens(t, surface, cited[0][0])
			if _, err := projection.ValidateReport(*two.Snapshot, *one.Projection, &lens); err == nil {
				t.Fatal("the report of one asset is valid for the other")
			}

			// Both assets come from one cut here, and each alone below.
			currents, err := hostSemanticCurrents(t.Context(), gatewayComposedTree(), pack, time.Now)
			if err != nil || len(currents) != 2 {
				t.Fatalf("%d current assets: %v", len(currents), err)
			}
			cited = nil
			for _, current := range currents {
				if current.Projection.SnapshotID != reports[current.Snapshot.AssetID].SnapshotID {
					t.Fatalf("%s: the two reads are of different revisions", current.Snapshot.AssetID)
				}
				cited = append(cited, requireLensReport(t, surface, current.Snapshot, current.Projection, items, true))
				raw, ok := hostSemanticCurrentRead(gatewayComposedTree, pack, time.Now)(t.Context(), string(current.Snapshot.AssetID))
				var alone struct{ Projection projection.ProjectionReport }
				if err := json.Unmarshal(raw, &alone); err != nil || !ok {
					t.Fatalf("typed read: %t %v", ok, err)
				}
				want, _ := json.Marshal(current.Projection)
				if got, _ := json.Marshal(alone.Projection); string(got) != string(want) {
					t.Fatalf("the typed read differs:\n%s\n%s", got, want)
				}
			}
			distinct("current read", cited)
		}
	}
	t.Run("charging", func(t *testing.T) { withChargingHost(t, check(hostEVSEPack, chargingLensItems)) })
	t.Run("storage", func(t *testing.T) { withStorageHost(t, check(hostStoragePack, storageLensItems)) })
}

// editedLens answers a lens read with a changed result.
type editedLens struct {
	driver.SemanticInput
	edit func(*graph.LensResult) error
}

func (e editedLens) RetrieveLens(ctx context.Context, cut graph.CutRef, request graph.LensRequest) (graph.LensResult, error) {
	result, err := e.SemanticInput.RetrieveLens(ctx, cut, request)
	if err == nil {
		result.Cut.Members = slices.Clone(result.Cut.Members)
		err = e.edit(&result)
	}
	return result, err
}

// An answer for another cut, revision, asset, lens or entry is not used, nor
// is a failed read. The report then names no lens and keeps its accounting.
func TestProjectionLensRefusesAnotherAnswer(t *testing.T) {
	check := func(pack contributionv1.PackRef) func(*testing.T, managedReplaySurface, []semreg.AssetID) {
		return func(t *testing.T, _ managedReplaySurface, assets []semreg.AssetID) {
			filter := driver.Filter{Assets: assets}
			input := gatewayComposedTree().SemanticInput(filter)
			cut, err := input.Capture(t.Context(), filter)
			if err != nil || len(cut.Snapshots) != 2 {
				t.Fatalf("%d publications: %v", len(cut.Snapshots), err)
			}
			snapshot, other, group := cut.Snapshots[0], cut.Snapshots[1], semreg.DefinitionID(pack.ID)
			lens := hostProjectionLens(t.Context(), input, cut.Ref, snapshot, group)
			if lens == nil {
				t.Fatal("the host serves no lens")
			}
			cited, err := hostFactProjection(snapshot, pack, lens)
			if err != nil || cited.Manifest.Lens == nil {
				t.Fatalf("the report names no lens: %v", err)
			}
			member := slices.IndexFunc(lens.Cut.Members, func(m graph.CutMember) bool { return m.AssetID == snapshot.AssetID })
			entry := hostProjectionLens(t.Context(), input, cut.Ref, other, group).Entry.Resource
			for name, edit := range map[string]func(*graph.LensResult) error{
				"cut":      func(l *graph.LensResult) error { l.Cut.CutID = l.Catalog; return nil },
				"revision": func(l *graph.LensResult) error { l.Cut.Members[member].SnapshotID = other.SnapshotID; return nil },
				"asset":    func(l *graph.LensResult) error { l.Cut.Members[member].AssetID = "asset:other"; return nil },
				"lens":     func(l *graph.LensResult) error { l.Lens = "lens.provenance"; return nil },
				"resource": func(l *graph.LensResult) error { l.Entry.Resource = entry; return nil },
				"selector": func(l *graph.LensResult) error {
					l.Entry = graph.EntryPoint{Kind: graph.EntryLensRoots, Lens: l.Lens}
					return nil
				},
				"failure": func(*graph.LensResult) error { return errors.New("synthetic failure") },
			} {
				if got := hostProjectionLens(t.Context(), editedLens{input, edit}, cut.Ref, snapshot, group); got != nil {
					t.Errorf("an answer for another %s is used", name)
				}
			}
			// The lens of the first asset is refused for the second.
			foreign := hostProjectionLens(t.Context(), input, cut.Ref, other, group)
			if _, err := hostFactProjection(snapshot, pack, foreign); semreg.ErrorIdentifier(err) != semreg.DanglingReference {
				t.Errorf("the lens of another asset: %v", err)
			}
			if hostProjectionLens(t.Context(), input, cut.Ref, snapshot, group, "helianthus.pack.thermal") != nil ||
				hostProjectionLens(t.Context(), input, cut.Ref, snapshot) != nil ||
				hostProjectionLens(t.Context(), input, cut.Ref, snapshot, "helianthus.pack.other") != nil {
				t.Error("a lens is chosen for groups without a common one")
			}
			plain, err := hostFactProjection(snapshot, pack, nil)
			if err != nil || plain.Manifest.Lens != nil {
				t.Fatalf("a report without a lens names %v: %v", plain.Manifest.Lens, err)
			}
			cited.Manifest.Lens = nil
			for i := range cited.Dispositions {
				cited.Dispositions[i].Resources = nil
			}
			got, _ := json.Marshal(cited)
			if want, _ := json.Marshal(plain); string(got) != string(want) {
				t.Errorf("the lens changed the accounting:\n%s\n%s", got, want)
			}
		}
	}
	t.Run("charging", func(t *testing.T) { withChargingHost(t, check(hostEVSEPack)) })
	t.Run("storage", func(t *testing.T) { withStorageHost(t, check(hostStoragePack)) })
}

// Every value group of the registry is read through a lens of the catalog. The
// equipment group alone has none, and does not change the lens of another.
func TestProjectionLensOfEveryGroup(t *testing.T) {
	const equipment semreg.DefinitionID = "helianthus.pack.equipment"
	groups := 0
	for _, pack := range registryPacks() {
		id := semreg.DefinitionID(pack.ID)
		lens, ok := projectionLens([]semreg.DefinitionID{id})
		if id == equipment {
			if ok {
				t.Errorf("%s is read through %s", id, lens.ID)
			}
			continue
		}
		groups++
		if !ok || lens.ID != projectionLenses[id] {
			t.Errorf("%s is read through %q", id, lens.ID)
		}
		if beside, ok := projectionLens([]semreg.DefinitionID{equipment, id}); !ok || beside.ID != lens.ID {
			t.Errorf("%s beside equipment is read through %q", id, beside.ID)
		}
	}
	if groups != len(projectionLenses) {
		t.Errorf("%d lenses for %d groups", len(projectionLenses), groups)
	}
}

// The lens is entered at the current resource at which it holds the most facts
// and services of the report, and the lower identifier decides between equals. A
// qualifier of a fact is not its subject, even when its text is the identifier
// of a resource. What the lens does not hold does not count.
func TestProjectionLensEntry(t *testing.T) {
	const (
		energy  semreg.DefinitionID = "helianthus.pack.evse"
		storage semreg.DefinitionID = "helianthus.pack.storage"
		heat    semreg.DefinitionID = "helianthus.pack.thermal"
	)
	versions := map[semreg.DefinitionID]semreg.SemanticVersion{energy: "1.0.0", storage: "1.1.0", heat: "1.0.0"}
	resource := func(id semreg.ResourceID, state semreg.ResourceState) semreg.Resource {
		return semreg.Resource{ResourceID: id, State: state}
	}
	dimension := func(id semreg.DefinitionID, text string) semreg.Dimension {
		return semreg.Dimension{ID: id, Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}
	}
	of := func(pack, id semreg.DefinitionID, dimensions ...semreg.Dimension) semreg.FactEnvelope {
		return semreg.FactEnvelope{Key: semreg.FactKey{PackID: pack, PackVersion: versions[pack], FactID: id, Dimensions: dimensions}}
	}
	zone := func(id string) semreg.FactEnvelope {
		return of(heat, "thermal.action.zone_state", dimension("thermal.dimension.zone", id))
	}
	connector := func(id string) semreg.FactEnvelope {
		return of(energy, "evse.status.connection", dimension("evse.dimension.connector", id))
	}
	station := func(id string) semreg.FactEnvelope {
		return of(energy, "evse.energy.station_lifetime_charged", dimension("evse.dimension.asset", id))
	}
	otherVersion := station("resource:a")
	otherVersion.Key.PackVersion = "9.0.0"
	// offered adds to the snapshot one service of the resource, with one
	// capability when one is named.
	type offer struct {
		resource            semreg.ResourceID
		pack                semreg.DefinitionID
		service, capability semreg.DefinitionID
		serviceState        semreg.Availability
		capabilityState     semreg.Availability
	}
	offered := func(snapshot semreg.Snapshot, offers ...offer) semreg.Snapshot {
		for i, o := range offers {
			definition := func(id semreg.DefinitionID) semreg.DefinitionRef {
				return semreg.DefinitionRef{Pack: semreg.PackRef{ID: o.pack, Version: versions[o.pack]}, ID: id, Version: versions[o.pack]}
			}
			id := semreg.ServiceInstanceID("service:" + strconv.Itoa(i))
			snapshot.Services = append(snapshot.Services, semreg.ServiceInstance{InstanceID: id, Definition: definition(o.service), Resource: &o.resource, Availability: o.serviceState})
			if o.capability != "" {
				snapshot.Capabilities = append(snapshot.Capabilities, semreg.CapabilityInstance{ServiceInstance: id, Definition: definition(o.capability), Availability: o.capabilityState})
			}
		}
		return snapshot
	}
	const available, unavailable, withdrawn = semreg.AvailabilityAvailable, semreg.AvailabilityUnavailable, semreg.AvailabilityWithdrawn
	zoneRead := func(id semreg.ResourceID) offer {
		return offer{id, heat, "thermal.service.zone", "thermal.capability.read.zone", available, available}
	}
	connectorRead := func(id semreg.ResourceID, service, capability semreg.Availability) offer {
		return offer{id, energy, "evse.service.connector", "evse.capability.read.connector", service, capability}
	}
	facts := func(envelopes ...semreg.FactEnvelope) []semreg.FactEnvelope { return envelopes }
	// Each zone has three facts of a preset that is named like resource:a, and
	// one fact without a preset: six qualifiers against four subjects.
	var presets []semreg.FactEnvelope
	for _, id := range []string{"resource:b", "resource:c"} {
		presets = append(presets, zone(id))
		for _, preset := range []semreg.DefinitionID{"thermal.preset.built_in", "thermal.preset.heating_setpoint", "thermal.preset.name"} {
			presets = append(presets, of(heat, preset, dimension("thermal.dimension.preset", "resource:a"), dimension("thermal.dimension.zone", id)))
		}
	}
	all := []semreg.Resource{resource("resource:a", semreg.ResourceCurrent), resource("resource:b", semreg.ResourceCurrent), resource("resource:c", semreg.ResourceCurrent)}
	resources := []semreg.Resource{resource("resource:c", semreg.ResourceCurrent), resource("resource:b", semreg.ResourceCurrent), resource("resource:a", semreg.ResourceWithdrawn)}
	for name, tc := range map[string]struct {
		pack     semreg.DefinitionID
		snapshot semreg.Snapshot
		want     semreg.ResourceID // of the snapshot report
		target   semreg.ResourceID // of a report that accounts only for the facts
	}{
		"most facts":     {heat, semreg.Snapshot{Resources: resources, Facts: facts(zone("resource:c"), zone("resource:c"), zone("resource:b"))}, "resource:c", "resource:c"},
		"services count": {heat, offered(semreg.Snapshot{Resources: resources, Facts: facts(zone("resource:b"))}, zoneRead("resource:c"), zoneRead("resource:c")), "resource:c", "resource:b"},
		"equal":          {heat, semreg.Snapshot{Resources: resources, Facts: facts(zone("resource:c"), zone("resource:b"))}, "resource:b", "resource:b"},
		"not current":    {heat, semreg.Snapshot{Resources: resources, Facts: facts(zone("resource:a"), zone("resource:a"), zone("resource:b"))}, "resource:b", "resource:b"},
		"no subject":     {heat, semreg.Snapshot{Resources: resources, Facts: facts(zone("resource:other"))}, "", ""},
		"qualifier":      {heat, semreg.Snapshot{Resources: all, Facts: presets}, "resource:b", "resource:b"},
		"only qualifier": {heat, semreg.Snapshot{Resources: all[:1], Facts: presets}, "", ""},

		"connector first":    {energy, semreg.Snapshot{Resources: all, Facts: facts(connector("resource:a"), station("resource:b"), station("resource:c"))}, "resource:b", "resource:b"},
		"connector between":  {energy, semreg.Snapshot{Resources: all, Facts: facts(connector("resource:b"), station("resource:a"), station("resource:c"))}, "resource:a", "resource:a"},
		"connector last":     {energy, semreg.Snapshot{Resources: all, Facts: facts(connector("resource:c"), station("resource:b"), station("resource:a"))}, "resource:a", "resource:a"},
		"more diagnostics":   {energy, semreg.Snapshot{Resources: all, Facts: facts(connector("resource:a"), connector("resource:a"), station("resource:c"))}, "resource:c", "resource:c"},
		"other planes only":  {energy, semreg.Snapshot{Resources: all, Facts: facts(connector("resource:a"))}, "", ""},
		"thermal diagnostic": {heat, semreg.Snapshot{Resources: all, Facts: facts(connector("resource:a"))}, "resource:a", "resource:a"},
		"other pack version": {energy, semreg.Snapshot{Resources: all, Facts: facts(otherVersion, station("resource:c"))}, "resource:c", "resource:c"},
		"storage": {storage, semreg.Snapshot{Resources: all, Facts: facts(of(storage, "storage.status.operating", dimension("storage.dimension.pack", "resource:a")),
			of(storage, "storage.state.soc", dimension("storage.dimension.pack", "resource:b")))}, "resource:b", "resource:b"},

		"service":              {energy, offered(semreg.Snapshot{Resources: all}, connectorRead("resource:b", available, available)), "resource:b", ""},
		"unavailable service":  {energy, offered(semreg.Snapshot{Resources: all}, connectorRead("resource:b", unavailable, unavailable)), "resource:b", ""},
		"withdrawn service":    {energy, offered(semreg.Snapshot{Resources: all}, connectorRead("resource:b", withdrawn, available)), "", ""},
		"withdrawn capability": {energy, offered(semreg.Snapshot{Resources: all}, connectorRead("resource:b", available, withdrawn)), "", ""},
		"no capability":        {energy, offered(semreg.Snapshot{Resources: all, Facts: facts(station("resource:c"))}, offer{"resource:a", energy, "evse.service.connector", "", available, ""}), "resource:c", "resource:c"},
		"service of other planes": {storage, offered(semreg.Snapshot{Resources: all, Facts: facts(station("resource:c"))},
			offer{"resource:a", storage, "storage.service.string", "storage.capability.read.pack", available, available}), "resource:c", "resource:c"},
		"capability of other planes": {energy, offered(semreg.Snapshot{Resources: all, Facts: facts(station("resource:c"))},
			offer{"resource:a", heat, "thermal.service.zone", "thermal.room.capability_set_zone_mode", available, available}), "resource:c", "resource:c"},
		"service of a resource that is not current": {energy, offered(semreg.Snapshot{Resources: resources, Facts: facts(station("resource:c"))}, connectorRead("resource:a", available, available)), "resource:c", "resource:c"},
	} {
		lens, ok := projectionLens([]semreg.DefinitionID{tc.pack})
		if !ok {
			t.Fatalf("%s: no lens for %s", name, tc.pack)
		}
		keys := make([]semreg.FactKey, 0, len(tc.snapshot.Facts))
		for _, envelope := range tc.snapshot.Facts {
			keys = append(keys, envelope.Key)
		}
		for report, read := range map[string]struct {
			services []semreg.ServiceInstance
			want     semreg.ResourceID
		}{"snapshot": {tc.snapshot.Services, tc.want}, "target": {nil, tc.target}} {
			if got, ok := projectionLensEntry(lens, tc.snapshot, keys, read.services); got != read.want || ok != (read.want != "") {
				t.Errorf("%s: the %s report enters at %q, %t; want %q", name, report, got, ok, read.want)
			}
		}
	}
}

// lensEntryRecorder records where a lens is entered and answers none.
type lensEntryRecorder struct {
	driver.SemanticInput
	entered []graph.EntryPoint
}

func (r *lensEntryRecorder) RetrieveLens(_ context.Context, _ graph.CutRef, request graph.LensRequest) (graph.LensResult, error) {
	r.entered = append(r.entered, request.Entry)
	return graph.LensResult{}, errors.New("synthetic refusal")
}

// The photovoltaic report accounts for some of the facts of its group. Its lens
// is entered at one of those, although another resource has more facts of the
// energy plane and a service. The lens of the snapshot report is entered there.
func TestProjectionTargetEntersTheLensAtAReportedFact(t *testing.T) {
	fact := func(id, dimension semreg.DefinitionID, resource string) semreg.FactEnvelope {
		return semreg.FactEnvelope{Key: semreg.FactKey{PackID: semreg.DefinitionID(hostPVPack.ID), PackVersion: semreg.SemanticVersion(hostPVPack.Version), FactID: id,
			Dimensions: []semreg.Dimension{{ID: dimension, Value: semreg.Value{Kind: semreg.ValueText, Text: &resource}}}}}
	}
	snapshot := semreg.Snapshot{
		Resources: []semreg.Resource{{ResourceID: "resource:input", State: semreg.ResourceCurrent}, {ResourceID: "resource:inverter", State: semreg.ResourceCurrent}},
		Facts: []semreg.FactEnvelope{fact("pv.dc.power", "pv.dimension.input", "resource:input"), fact("pv.dc.voltage", "pv.dimension.input", "resource:input"),
			fact("pv.ac.frequency", "pv.dimension.inverter", "resource:inverter")},
	}
	pack, recorder := semreg.DefinitionID(hostPVPack.ID), &lensEntryRecorder{}
	input := semreg.ResourceID("resource:input")
	of := func(id semreg.DefinitionID) semreg.DefinitionRef {
		return semreg.DefinitionRef{Pack: semanticPack(hostPVPack), ID: id, Version: semreg.SemanticVersion(hostPVPack.Version)}
	}
	snapshot.Services = []semreg.ServiceInstance{{InstanceID: "service:input", Definition: of("pv.service.input"), Resource: &input, Availability: semreg.AvailabilityAvailable}}
	snapshot.Capabilities = []semreg.CapabilityInstance{{ServiceInstance: "service:input", Definition: of("pv.capability.read.input"), Availability: semreg.AvailabilityAvailable}}
	hostProjectionLens(t.Context(), recorder, graph.CutRef{}, snapshot, pack)
	hostTargetLens(t.Context(), recorder, graph.CutRef{}, snapshot, pack, hostPackDispositions(snapshot, hostPVPack))
	want := []graph.EntryPoint{{Kind: graph.EntryResource, Resource: "resource:input"}, {Kind: graph.EntryResource, Resource: "resource:inverter"}}
	if !slices.Equal(recorder.entered, want) {
		t.Errorf("the lenses are entered at %+v; want %+v", recorder.entered, want)
	}
}

// The instances that feederDriver runs and the resources they publish.
const (
	feederDriverKind driver.DriverKind  = "feederfixture"
	feederStations   driver.InstanceKey = "feeder.stations"
	feederSupply     driver.InstanceKey = "feeder.supply"
	feederTwin       driver.InstanceKey = "feeder.twin"
	feederNeighbour  driver.InstanceKey = "feeder.neighbour"
	// The rival claims the station of the neighbour. The managed twin claims
	// the same station as the twin and is a managed driver instance.
	feederRival       driver.InstanceKey = "feeder.rival"
	feederManagedTwin driver.InstanceKey = "feeder.managed-twin"
	// The zones are an asset with two heating zones that no relation connects.
	feederZones driver.InstanceKey = "feeder.zones"

	feederStationOne   semreg.ResourceID = "resource:feeder:station-1"
	feederStationTwo   semreg.ResourceID = "resource:feeder:station-2"
	feederStationThree semreg.ResourceID = "resource:feeder:station-3"
	feederLine         semreg.ResourceID = "resource:feeder:line"
	feederZoneOne      semreg.ResourceID = "resource:feeder:zone-1"
	feederZoneTwo      semreg.ResourceID = "resource:feeder:zone-2"
)

// feederDriver publishes two charging stations on one asset and the feeder that
// supplies both on another. The twin is a third asset that claims one of the
// stations as its own. The neighbour is an asset with a station of its own.
type feederDriver struct {
	mu       sync.Mutex
	err      error
	sessions map[driver.InstanceKey]feederSession
	// connector, when it is set, is a third resource on the asset of the
	// stations. Its one fact is diagnostic, it has a service on the planes of
	// energy, and no relation reaches it.
	connector semreg.ResourceID
	// expired gives the counters a retention that ends at once.
	expired bool
	// presets names the presets of each zone, which are its only facts.
	presets map[semreg.ResourceID][]string
}

// feederSession is a running instance and the start of its clock.
type feederSession struct {
	driver.Session
	started time.Time
}

func (*feederDriver) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{feederDriverKind, driver.DriverKind(managedHostKind())}}
}

func (*feederDriver) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	return []driver.InstancePlan{{Driver: feederKind(driver.InstanceKey(config.Instance)), Instance: driver.InstanceKey(config.Instance)}}, nil
}

// feederKind is the driver kind that the instance is configured with.
func feederKind(instance driver.InstanceKey) driver.DriverKind {
	if instance == feederManagedTwin {
		return driver.DriverKind(managedHostKind())
	}
	return feederDriverKind
}

func (d *feederDriver) Construct(_ context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	return &feederInstance{driver: d, key: plan.Instance}, nil
}

type feederInstance struct {
	driver *feederDriver
	key    driver.InstanceKey
}

func (i *feederInstance) Start(ctx context.Context, session driver.Session) error {
	started := time.Now().Add(-time.Second)
	err := i.publish(ctx, session, started)
	i.driver.mu.Lock()
	defer i.driver.mu.Unlock()
	i.driver.err = errors.Join(i.driver.err, err)
	if i.driver.sessions == nil {
		i.driver.sessions = map[driver.InstanceKey]feederSession{}
	}
	i.driver.sessions[i.key] = feederSession{session, started}
	return err
}

func (*feederInstance) FenceWithdrawal() {}

func (*feederInstance) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

func (i *feederInstance) publish(ctx context.Context, session driver.Session, started time.Time) error {
	held := map[driver.InstanceKey][]semreg.ResourceID{feederStations: {feederStationOne, feederStationTwo}, feederSupply: {feederLine}, feederTwin: {feederStationOne}, feederNeighbour: {feederStationThree},
		feederRival: {feederStationThree}, feederManagedTwin: {feederStationOne}, feederZones: {feederZoneOne, feederZoneTwo}}[i.key]
	if i.key == feederStations && i.driver.connector != "" {
		held = append(held, i.driver.connector)
	}
	batch := semreg.PublicationBatch{SourceUpserts: []semreg.SourceDescriptor{{
		ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: surfaceEvidence("registry"),
		StartedAt: surfaceTime(started), State: semreg.SourceCurrent, Revision: "1",
	}}}
	for _, id := range held {
		resource, slot := id, string(id)
		kind, class := semreg.DefinitionID("resource.charging_station"), semreg.AnchorEquipment
		if id == feederLine {
			kind, class = "resource.feeder", semreg.AnchorFunction
		}
		if i.key == feederZones {
			kind, class = "resource.zone", semreg.AnchorFunction
		}
		anchor := semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: []semreg.EvidenceRef{surfaceEvidence(slot)}}
		if id == i.driver.connector {
			parent := feederStationOne
			kind, anchor.Class, anchor.Parent = "resource.connector", semreg.AnchorComponent, &parent
		}
		evidence := []semreg.EvidenceRef{surfaceEvidence(slot)}
		binding := semreg.NativeBindingID("binding:" + slot)
		origin := semreg.OriginRef{OriginID: semreg.OriginID("origin:" + slot), Kind: semreg.OriginOperator, Evidence: evidence}
		batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{ResourceID: id, Kind: kind, State: semreg.ResourceCurrent, Revision: "1", Origin: origin, Anchor: anchor})
		batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{BindingID: binding, NativeResource: evidence[0], State: semreg.BindingCurrent, Revision: "1"})
		batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{BindingID: binding, Resource: &resource, State: semreg.LinkQualified, Basis: evidence, Revision: "1"})
		if id == feederLine {
			for _, station := range []semreg.ResourceID{feederStationOne, feederStationTwo} {
				batch.RelationUpserts = append(batch.RelationUpserts, semreg.RelationInstance{Definition: semreg.CoreElement("relation.electrical_supply", "1.0.0"),
					From: feederLine, To: station, State: semreg.LinkQualified, BasisClass: semreg.RelationConfiguration, Basis: evidence, Origin: origin, Revision: "1"})
			}
			continue
		}
		if id == i.driver.connector {
			pack := semanticPack(hostEVSEPack)
			batch.FactUpserts = append(batch.FactUpserts, feederFact("evse.status.connection", "evse.dimension.connector", id, started,
				semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: "evse.status.connection", Token: "connected", Known: true}}, 1))
			batch.ServiceUpserts = append(batch.ServiceUpserts, semreg.ServiceInstance{InstanceID: semreg.ServiceInstanceID("service:" + slot),
				Definition: semreg.DefinitionRef{Pack: pack, ID: "evse.service.connector", Version: pack.Version}, Resource: &resource, BindingID: binding,
				Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Revision: "1"})
			continue
		}
		if i.key == feederZones {
			for _, preset := range i.driver.presets[id] {
				batch.FactUpserts = append(batch.FactUpserts, feederPreset(id, preset, started))
			}
			continue
		}
		counter := feederCounter(id, started, "36", 1)
		if i.driver.expired {
			counter.FreshnessPolicy.FreshForNS, counter.FreshnessPolicy.RetainForNS = "1", "2"
		}
		batch.FactUpserts = append(batch.FactUpserts, counter)
	}
	slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return cmp.Compare(a.ResourceID, b.ResourceID) })
	slices.SortFunc(batch.BindingUpserts, func(a, b semreg.NativeBinding) int { return cmp.Compare(a.BindingID, b.BindingID) })
	slices.SortFunc(batch.IdentityLinkUpserts, func(a, b semreg.IdentityLink) int { return cmp.Compare(a.BindingID, b.BindingID) })
	slices.SortFunc(batch.FactUpserts, func(a, b semreg.FactCandidate) int { return cmp.Compare(a.CandidateID, b.CandidateID) })
	return commitFeeder(ctx, session, batch)
}

// feederCounter is the charge counter of one station.
func feederCounter(id semreg.ResourceID, started time.Time, coefficient string, revision int) semreg.FactCandidate {
	energy := semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: coefficient, Exponent10: 5}, Unit: "unit.joule"}}
	return feederFact("evse.energy.station_lifetime_charged", "evse.dimension.asset", id, started, energy, revision)
}

// feederFact is one charging fact of one resource.
func feederFact(field, dimension semreg.DefinitionID, id semreg.ResourceID, started time.Time, value semreg.Value, revision int) semreg.FactCandidate {
	pack := semanticPack(hostEVSEPack)
	fact := (&settingsDriver{start: started}).candidate(field, dimension, string(id), value, revision)
	fact.CandidateID, fact.Key.PackID, fact.Key.PackVersion = semreg.CandidateID("candidate:"+string(id)), pack.ID, pack.Version
	return fact
}

// feederPreset is the name of one preset of a zone. The preset qualifies the
// fact and comes before the zone in its key.
func feederPreset(zone semreg.ResourceID, preset string, started time.Time) semreg.FactCandidate {
	fact := (&settingsDriver{start: started}).candidate("thermal.preset.name", "thermal.dimension.zone", string(zone), semreg.Value{Kind: semreg.ValueText, Text: &preset}, 1)
	fact.CandidateID = semreg.CandidateID("candidate:" + string(zone) + ":" + preset)
	fact.Key.Dimensions = slices.Insert(fact.Key.Dimensions, 0, semreg.Dimension{ID: "thermal.dimension.preset", Value: semreg.Value{Kind: semreg.ValueText, Text: &preset}})
	return fact
}

// republish gives the counter of one station a second revision.
func (d *feederDriver) republish(ctx context.Context, instance driver.InstanceKey, station semreg.ResourceID) error {
	return d.revise(ctx, instance, station, 2)
}

// revise gives the counter of one station the revision and a value of its own.
// A canonical coefficient does not end in zero.
func (d *feederDriver) revise(ctx context.Context, instance driver.InstanceKey, station semreg.ResourceID, revision int) error {
	d.mu.Lock()
	session := d.sessions[instance]
	d.mu.Unlock()
	fact := feederCounter(station, session.started, strconv.Itoa(26+10*revision), revision)
	return commitFeeder(ctx, session, semreg.PublicationBatch{ObservedAt: fact.Times.ReceivedAt, FactUpserts: []semreg.FactCandidate{fact}})
}

// unplug withdraws the supply of the second station, which the feeder owns.
func (d *feederDriver) unplug(ctx context.Context) error {
	d.mu.Lock()
	session := d.sessions[feederSupply]
	d.mu.Unlock()
	return commitFeeder(ctx, session, semreg.PublicationBatch{RelationWithdrawals: []semreg.RelationKey{{
		Definition: semreg.CoreElement("relation.electrical_supply", "1.0.0"), From: feederLine, To: feederStationTwo,
	}}})
}

func commitFeeder(ctx context.Context, session driver.Session, batch semreg.PublicationBatch) error {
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

// openFeederHost opens the host behind the public surface and returns the asset
// of the stations.
func openFeederHost(t *testing.T, instances ...driver.InstanceKey) (managedReplaySurface, semreg.AssetID, *feederDriver) {
	t.Helper()
	feeder := &feederDriver{}
	surface, asset := openFeeder(t, feeder, instances...)
	return surface, asset, feeder
}

func openFeeder(t *testing.T, feeder *feederDriver, instances ...driver.InstanceKey) (managedReplaySurface, semreg.AssetID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	var configured []gatewayHostInstance
	for _, instance := range instances {
		configured = append(configured, gatewayHostInstance{Kind: string(feederKind(instance)), Instance: string(instance), Enabled: true, statusID: runtimecontrol.DriverID(instance)})
	}
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), configured, feeder)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for _, instance := range instances {
		if status := waitForGatewayHostSettled(t, ctx, host, life.Ref{Driver: feederKind(instance), Instance: instance}); status.ObservedState != life.ObservedRunning {
			feeder.mu.Lock()
			defer feeder.mu.Unlock()
			t.Fatalf("%s is %s: %v", instance, status.ObservedState, feeder.err)
		}
	}
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	provider := &hubSemanticSnapshotProvider{hub: newTestSemanticHub(t), now: time.Now}
	serveManagedInstanceAssets(provider, gatewayComposedSurfaceState.Load())
	_, _, _, server, err := newHTTPControlPlaneSemanticHandlers(graphql.NewBuilder(nil, nil), graphql.NewBroadcastHub(nil), provider)
	if err != nil {
		t.Fatal(err)
	}
	if err := mcp.RegisterSemanticGraphTools(server, gatewayComposedTree()); err != nil {
		t.Fatal(err)
	}
	return managedReplaySurface{t: t, mux: server.Handler()}, gatewayInstanceAsset(feederDriverKind, feederStations)
}

// feederReports is the projection report of the stations in the snapshot read
// and in the typed current read, each for that asset alone.
func feederReports(t *testing.T, surface managedReplaySurface, asset semreg.AssetID) map[string]recordedCurrent {
	t.Helper()
	data, failed := surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{asset}})
	var view semanticview.View
	if err := json.Unmarshal(data, &view); err != nil || failed || len(view.Assets) != 1 || view.Assets[0].Projection == nil {
		t.Fatalf("snapshot read: %v %s", err, data)
	}
	raw, ok := hostSemanticCurrentRead(gatewayComposedTree, hostEVSEPack, time.Now)(t.Context(), string(asset))
	var current recordedCurrent
	if err := json.Unmarshal(raw, &current); err != nil || !ok {
		t.Fatalf("typed read: %t %v", ok, err)
	}
	return map[string]recordedCurrent{
		"snapshot read": {Snapshot: *view.Assets[0].Snapshot, Projection: *view.Assets[0].Projection},
		"current read":  current,
	}
}

// feederEnergy is the disposition of the charge counters of the stations.
func feederEnergy(t *testing.T, report projection.ProjectionReport) projection.ProjectionDisposition {
	t.Helper()
	at := slices.IndexFunc(report.Dispositions, func(row projection.ProjectionDisposition) bool {
		return row.Kind == projection.ItemFact && row.ItemID == "evse.energy.station_lifetime_charged"
	})
	if at < 0 || len(report.Dispositions[at].SourceKeys) != 2 {
		t.Fatalf("the two counters are not accounted for: %+v", report.Dispositions)
	}
	return report.Dispositions[at]
}

// Two stations are related only through a feeder of another asset. A read of
// their asset alone cites both, as the public lens of the same cut holds them,
// and the public lens accepts a pin to that cut.
func TestProjectionReportsCiteAcrossTheHostCut(t *testing.T) {
	surface, asset, _ := openFeederHost(t, feederStations, feederSupply)
	for name, served := range feederReports(t, surface, asset) {
		cited := requireLensReport(t, surface, served.Snapshot, served.Projection, nil, true)
		if want := []semreg.ResourceID{feederStationOne, feederStationTwo}; !slices.Equal(cited, want) || !slices.Equal(feederEnergy(t, served.Projection).Resources, want) {
			t.Errorf("%s: the report cites %v; the lens holds %v", name, cited, want)
		}
	}
	snapshots, omitted, cut, err := captureHostRead(t.Context(), gatewayComposedTree().SemanticInput(driver.Filter{}), asset)
	if err != nil || len(snapshots) != 1 || snapshots[0].AssetID != asset || len(omitted) != 0 {
		t.Fatalf("%d snapshots, %v omitted: %v", len(snapshots), omitted, err)
	}
	data, failed := surface.call(mcp.SemanticLensGetTool, map[string]any{
		"entry": map[string]any{"kind": graph.EntryResource, "resource": feederStationOne}, "lens": "lens.energy_flow",
		"direction": graph.DirectionBoth, "depth": 16, "page_size": graph.MaxPageSize, "cut_id": cut.CutID,
	})
	var pinned graph.LensResult
	if err := json.Unmarshal(data, &pinned); err != nil || failed || pinned.Cut.CutID != cut.CutID || len(pinned.Resources) != 3 {
		t.Fatalf("lens pinned to the cut of the read: %v %s", err, data)
	}
}

// feederConnectors are identifiers that sort before, between and after those of
// the two stations.
var feederConnectors = []semreg.ResourceID{"resource:feeder:a-connector", "resource:feeder:station-1-connector", "resource:feeder:z-connector"}

// A connector with a diagnostic fact and a service, but no relation to the
// stations, ties with each of them. Both reports cite the stations, whichever
// identifier sorts first: one when nothing relates them, both through a common
// feeder. The connector is not cited, and no relation is added for it.
func TestProjectionReportsCiteBesideADisconnectedConnector(t *testing.T) {
	for _, connector := range feederConnectors {
		for name, tc := range map[string]struct {
			instances []driver.InstanceKey
			want      []semreg.ResourceID
		}{
			"unrelated stations": {[]driver.InstanceKey{feederStations}, []semreg.ResourceID{feederStationOne}},
			"common feeder":      {[]driver.InstanceKey{feederStations, feederSupply}, []semreg.ResourceID{feederStationOne, feederStationTwo}},
		} {
			t.Run(string(connector)+"/"+name, func(t *testing.T) {
				surface, asset := openFeeder(t, &feederDriver{connector: connector}, tc.instances...)
				for read, served := range feederReports(t, surface, asset) {
					items := []lensReportItem{{"evse.status.connection", projection.ProjectionExact, "", ""}}
					if cited := requireLensReport(t, surface, served.Snapshot, served.Projection, items, true); !slices.Equal(cited, tc.want) {
						t.Errorf("%s: the report cites %v; want %v", read, cited, tc.want)
					}
					lens := servedLens(t, surface, feederStationOne)
					if slices.ContainsFunc(lens.Resources, func(row graph.LensResource) bool { return row.Resource.ResourceID == connector }) {
						t.Errorf("%s: the lens reaches the connector", read)
					}
				}
			})
		}
	}
}

// A disposition of the snapshot report names 32 source keys. The zone with 33
// presets has the most facts, and the report still cites the zone whose keys are
// named: the other one when all of its 32 presets sort first.
func TestProjectionSnapshotEntersTheLensAtANamedSourceKey(t *testing.T) {
	presets := func(prefix string, count int) []string {
		var names []string
		for i := range count {
			names = append(names, prefix+strconv.Itoa(100+i))
		}
		return names
	}
	for name, tc := range map[string]struct {
		presets map[semreg.ResourceID][]string
		want    semreg.ResourceID
	}{
		"fewer facts sort first, lower identifier":  {map[semreg.ResourceID][]string{feederZoneOne: presets("a", 32), feederZoneTwo: presets("b", 33)}, feederZoneOne},
		"fewer facts sort first, higher identifier": {map[semreg.ResourceID][]string{feederZoneOne: presets("b", 33), feederZoneTwo: presets("a", 32)}, feederZoneTwo},
		"more facts sort first":                     {map[semreg.ResourceID][]string{feederZoneOne: presets("b", 32), feederZoneTwo: presets("a", 33)}, feederZoneTwo},
	} {
		t.Run(name, func(t *testing.T) {
			surface, _ := openFeeder(t, &feederDriver{presets: tc.presets}, feederZones)
			asset := gatewayInstanceAsset(feederDriverKind, feederZones)
			data, failed := surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{asset}})
			var view semanticview.View
			if err := json.Unmarshal(data, &view); err != nil || failed || len(view.Assets) != 1 || view.Assets[0].Snapshot == nil || view.Assets[0].Projection == nil {
				t.Fatalf("snapshot read: %v %s", err, data)
			}
			if facts := len(view.Assets[0].Snapshot.Facts); facts != 65 {
				t.Fatalf("the snapshot holds %d facts", facts)
			}
			report := *view.Assets[0].Projection
			if report.Manifest.Lens == nil || *report.Manifest.Lens != "lens.thermal" {
				t.Fatalf("the report names lens %v", report.Manifest.Lens)
			}
			at := slices.IndexFunc(report.Dispositions, func(row projection.ProjectionDisposition) bool {
				return row.Kind == projection.ItemFact && row.ItemID == "thermal.preset.name"
			})
			if at < 0 || len(report.Dispositions[at].SourceKeys) != 32 {
				t.Fatalf("the preset names are not accounted for with 32 source keys: %+v", report.Dispositions)
			}
			if cited := report.Dispositions[at].Resources; !slices.Equal(cited, []semreg.ResourceID{tc.want}) {
				t.Errorf("the report cites %v; want %s", cited, tc.want)
			}
		})
	}
}

// Expired counters are still in the lens, so both reports cite them. The report
// of the charging group states how faithfully each fact is mapped, and its
// evaluation states that the fact is not available. The snapshot report takes
// the availability into its outcome and withholds the fact.
func TestProjectionReportsCiteExpiredFacts(t *testing.T) {
	surface, asset := openFeeder(t, &feederDriver{connector: feederConnectors[0], expired: true}, feederStations, feederSupply)
	outcomes := map[string]projection.ProjectionOutcome{"snapshot read": projection.ProjectionWithheld, "current read": projection.ProjectionExact}
	for read, served := range feederReports(t, surface, asset) {
		row := feederEnergy(t, served.Projection)
		if row.Outcome != outcomes[read] || !slices.Equal(row.Resources, []semreg.ResourceID{feederStationOne, feederStationTwo}) {
			t.Errorf("%s: the expired counters are %s from %v; want %s from both stations", read, row.Outcome, row.Resources, outcomes[read])
		}
		if read != "current read" {
			continue
		}
		counters := map[semreg.CandidateID]bool{}
		for _, envelope := range served.Snapshot.Facts {
			for _, candidate := range envelope.Candidates {
				counters[candidate.CandidateID] = envelope.Key.FactID == row.ItemID
			}
		}
		expired := 0
		for _, fact := range served.Evaluation.Facts {
			if counters[fact.CandidateID] && fact.Freshness == semreg.FreshnessExpired && fact.EffectiveAvailability == semreg.AvailabilityUnavailable {
				expired++
			}
		}
		if expired != 2 {
			t.Errorf("%s: %d counters are evaluated as unavailable: %+v", read, expired, served.Evaluation.Facts)
		}
	}
}

// unevaluableHost fails the capture of the whole host.
type unevaluableHost struct{ driver.GroupedSemanticInput }

func (u unevaluableHost) Capture(ctx context.Context, filter driver.Filter) (driver.SemanticCut, error) {
	if len(filter.Assets) == 0 {
		return driver.SemanticCut{}, errors.New("synthetic failure")
	}
	return u.GroupedSemanticInput.Capture(ctx, filter)
}

// An asset that the whole cut leaves out, or a whole cut that fails, does not
// withhold the values of a read. Its report names no lens.
func TestProjectionReadsServeValuesWithoutTheHostCut(t *testing.T) {
	t.Run("shared identity", func(t *testing.T) {
		surface, asset, _ := openFeederHost(t, feederStations, feederSupply, feederTwin)
		for name, served := range feederReports(t, surface, asset) {
			if row := feederEnergy(t, served.Projection); served.Projection.Manifest.Lens != nil || row.Resources != nil || row.Outcome != projection.ProjectionExact {
				t.Errorf("%s: lens %v, %+v", name, served.Projection.Manifest.Lens, row)
			}
		}
	})
	// The asset of a managed instance and a hosted asset are admitted apart. No
	// cut holds both, and one request still serves both.
	t.Run("shared identity with a managed instance", func(t *testing.T) {
		surface, stations, feeder := openFeederHost(t, feederStations, feederSupply, feederManagedTwin)
		twin := gatewayInstanceAsset(feederKind(feederManagedTwin), feederManagedTwin)
		for _, assets := range [][]semreg.AssetID{{stations, twin}, {twin, stations}} {
			data, failed := surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": assets})
			var view semanticview.View
			if err := json.Unmarshal(data, &view); err != nil || failed || len(view.Assets) != 2 {
				t.Fatalf("snapshot read: %v %s", err, data)
			}
			for _, asset := range view.Assets {
				if !slices.Contains(assets, asset.AssetID) || asset.Snapshot == nil || asset.Projection == nil {
					t.Errorf("%s is withheld: %s", asset.AssetID, asset.UnavailableReason)
					continue
				}
				if asset.Projection.Manifest.Lens != nil || slices.ContainsFunc(asset.Projection.Dispositions, func(row projection.ProjectionDisposition) bool { return row.Resources != nil }) {
					t.Errorf("%s cites a lens of a cut that leaves it out", asset.AssetID)
				}
			}
		}
		// The stations and then the twin publish before the grouped capture.
		// Separate reads could see the old stations and the new twin, revisions
		// that never existed together.
		input := gatewayComposedTree().SemanticInput(driver.Filter{})
		read := func(input driver.GroupedSemanticInput) map[semreg.AssetID]semreg.SnapshotID {
			t.Helper()
			snapshots, omitted, _, err := captureHostGroups(t.Context(), input, []semreg.AssetID{stations}, []semreg.AssetID{twin})
			if err != nil || len(snapshots) != 2 || len(omitted) != 0 {
				t.Fatalf("%d snapshots, %v omitted: %v", len(snapshots), omitted, err)
			}
			revisions := map[semreg.AssetID]semreg.SnapshotID{}
			for _, snapshot := range snapshots {
				revisions[snapshot.AssetID] = snapshot.SnapshotID
			}
			return revisions
		}
		before := read(input)
		got := read(&betweenGroups{GroupedSemanticInput: input, group: twin, publish: func() error {
			if err := feeder.republish(t.Context(), feederStations, feederStationOne); err != nil {
				return err
			}
			return feeder.republish(t.Context(), feederManagedTwin, feederStationOne)
		}})
		after := read(input)
		for _, asset := range []semreg.AssetID{stations, twin} {
			if before[asset] == after[asset] {
				t.Fatalf("%s did not publish", asset)
			}
			if got[asset] != after[asset] {
				t.Errorf("%s is served at %s; want %s, which was published with the other asset", asset, got[asset], after[asset])
			}
		}
		t.Run("both groups publish", func(t *testing.T) {
			revision := 2
			busy := publishingHost{input, func() error {
				revision++
				if revision > 16 {
					return errors.New("the read does not end while both groups publish")
				}
				if err := feeder.revise(t.Context(), feederStations, feederStationOne, revision); err != nil {
					return err
				}
				return feeder.revise(t.Context(), feederManagedTwin, feederStationOne, revision)
			}}
			hub := &hubSemanticSnapshotProvider{hub: newTestSemanticHub(t), now: time.Now}
			serveManagedInstanceAssets(hub, gatewayComposedSurfaceState.Load())
			registry, invoker := heatingReaders(composedReaderStatus())()
			server, err := mcp.NewServer(registry, invoker)
			if err != nil {
				t.Fatal(err)
			}
			provider := feederSnapshotProvider{(*hostSemanticSnapshotProvider)(hub), busy}
			if err := mcp.RegisterSemanticSnapshotTool(server, provider); err != nil {
				t.Fatal(err)
			}
			active := managedReplaySurface{t: t, mux: server.Handler()}
			data, failed := active.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{stations, twin}})
			var view semanticview.View
			if err := json.Unmarshal(data, &view); err != nil || failed || len(view.Assets) != 2 {
				t.Fatalf("snapshot read while both groups publish: failed=%t, decode=%v, data=%s", failed, err, data)
			}
			want := read(input)
			for _, asset := range view.Assets {
				id := asset.AssetID
				if want[id] == after[id] {
					t.Fatalf("%s did not publish", id)
				}
				if want[id] == "" || asset.Snapshot == nil || asset.Snapshot.SnapshotID != want[id] || asset.Projection == nil {
					t.Fatalf("want published snapshot and report for %s at %s, got %+v", id, want[id], asset)
				}
				delete(want, id)
				if asset.Projection.Manifest.Lens != nil || slices.ContainsFunc(asset.Projection.Dispositions, func(row projection.ProjectionDisposition) bool { return row.Resources != nil }) {
					t.Errorf("%s cites a lens while the whole cut changed", id)
				}
			}
		})
	})
	// One of the two assets publishes before every read of a group. The other one
	// is unchanged, so the host held it together with each of those revisions.
	for name, busy := range map[string]driver.InstanceKey{"busy managed instance": feederManagedTwin, "busy hosted asset": feederStations} {
		t.Run(name, func(t *testing.T) {
			_, stations, feeder := openFeederHost(t, feederStations, feederManagedTwin)
			twin := gatewayInstanceAsset(feederKind(feederManagedTwin), feederManagedTwin)
			publishing, quiet := twin, stations
			if busy == feederStations {
				publishing, quiet = stations, twin
			}
			input := gatewayComposedTree().SemanticInput(driver.Filter{})
			current := func(asset semreg.AssetID) semreg.SnapshotID {
				t.Helper()
				cut, err := input.Capture(t.Context(), driver.Filter{Assets: []semreg.AssetID{asset}})
				if err != nil || len(cut.Snapshots) != 1 {
					t.Fatalf("%d snapshots of %s: %v", len(cut.Snapshots), asset, err)
				}
				return cut.Snapshots[0].SnapshotID
			}
			fixed, revision := current(quiet), 1
			held := []semreg.SnapshotID{current(publishing)}
			for _, groups := range [][][]semreg.AssetID{{{stations}, {twin}}, {{twin}, {stations}}} {
				reads := 0
				snapshots, omitted, _, err := captureHostGroups(t.Context(), publishingHost{input, func() error {
					if reads++; reads > 16 {
						return errors.New("the read does not end while one asset publishes")
					}
					revision++
					if err := feeder.revise(t.Context(), busy, feederStationOne, revision); err != nil {
						return err
					}
					held = append(held, current(publishing))
					return nil
				}}, groups...)
				if err != nil || len(snapshots) != 2 || len(omitted) != 0 {
					t.Fatalf("%d snapshots, %v omitted: %v", len(snapshots), omitted, err)
				}
				for _, snapshot := range snapshots {
					if snapshot.AssetID == quiet && snapshot.SnapshotID != fixed || snapshot.AssetID == publishing && !slices.Contains(held, snapshot.SnapshotID) {
						t.Errorf("%s is served at %s, which the host did not hold", snapshot.AssetID, snapshot.SnapshotID)
					}
				}
			}
			if slices.Sort(held); len(slices.Compact(held)) != revision {
				t.Fatalf("%d publications gave %d revisions", revision, len(slices.Compact(held)))
			}
		})
	}
	t.Run("failed cut", func(t *testing.T) {
		_, asset, _ := openFeederHost(t, feederStations, feederSupply)
		input := unevaluableHost{gatewayComposedTree().SemanticInput(driver.Filter{})}
		snapshots, _, cut, err := captureHostRead(t.Context(), input, asset)
		if err != nil || len(snapshots) != 1 || snapshots[0].AssetID != asset {
			t.Fatalf("%d snapshots: %v", len(snapshots), err)
		}
		if lens := hostProjectionLens(t.Context(), input, cut, snapshots[0], semreg.DefinitionID(hostEVSEPack.ID)); lens != nil {
			t.Fatalf("a lens of cut %s is cited", lens.Cut.CutID)
		}
	})
}

// feederSnapshotProvider supplies the real host input with publication hooks
// at capture boundaries to the same provider used on the ordinary MCP route.
type feederSnapshotProvider struct {
	provider *hostSemanticSnapshotProvider
	input    driver.GroupedSemanticInput
}

func (p feederSnapshotProvider) Capture(ctx context.Context, ids []semreg.AssetID) (*semreg.PackMetadataRegistry, []semanticview.Input, error) {
	return p.provider.captureHost(ctx, p.input, ids)
}

// betweenGroups publishes once, before the capture that reads the target
// group, whether by itself or as part of a grouped capture.
type betweenGroups struct {
	driver.GroupedSemanticInput
	group   semreg.AssetID
	publish func() error
}

func (b *betweenGroups) Capture(ctx context.Context, filter driver.Filter) (driver.SemanticCut, error) {
	if err := b.publishBefore(filter); err != nil {
		return driver.SemanticCut{}, err
	}
	return b.GroupedSemanticInput.Capture(ctx, filter)
}

func (b *betweenGroups) CaptureGroups(ctx context.Context, filters []driver.Filter) (driver.GroupedCapture, error) {
	for _, filter := range filters {
		if err := b.publishBefore(filter); err != nil {
			return driver.GroupedCapture{}, err
		}
	}
	return b.GroupedSemanticInput.CaptureGroups(ctx, filters)
}

func (b *betweenGroups) publishBefore(filter driver.Filter) error {
	if publish := b.publish; publish != nil && slices.Equal(filter.Assets, []semreg.AssetID{b.group}) {
		b.publish = nil
		return publish()
	}
	return nil
}

// publishingHost publishes between the cut of the whole host and the next one.
type publishingHost struct {
	driver.GroupedSemanticInput
	publish func() error
}

func (p publishingHost) Capture(ctx context.Context, filter driver.Filter) (driver.SemanticCut, error) {
	if len(filter.Assets) != 0 {
		if err := p.publish(); err != nil {
			return driver.SemanticCut{}, err
		}
	}
	return p.GroupedSemanticInput.Capture(ctx, filter)
}

func (p publishingHost) CaptureGroups(ctx context.Context, filters []driver.Filter) (driver.GroupedCapture, error) {
	if err := p.publish(); err != nil {
		return driver.GroupedCapture{}, err
	}
	return p.GroupedSemanticInput.CaptureGroups(ctx, filters)
}

// The twin, which the read does not name, makes the whole cut leave out the
// stations but not the neighbour. The neighbour and then the stations publish
// before the named assets are read again: its old revision and their new one
// never existed together, so the read serves the new revision of both.
func TestProjectionReadServesOneCutOfTheNamedAssets(t *testing.T) {
	_, stations, feeder := openFeederHost(t, feederStations, feederTwin, feederNeighbour)
	neighbour := gatewayInstanceAsset(feederDriverKind, feederNeighbour)
	input := gatewayComposedTree().SemanticInput(driver.Filter{})
	pack := semreg.DefinitionID(hostEVSEPack.ID)
	read := func(input driver.GroupedSemanticInput) (map[semreg.AssetID]semreg.SnapshotID, *graph.LensResult) {
		t.Helper()
		snapshots, omitted, cut, err := captureHostRead(t.Context(), input, neighbour, stations)
		if err != nil || len(snapshots) != 2 || len(omitted) != 0 {
			t.Fatalf("%d snapshots, %v omitted: %v", len(snapshots), omitted, err)
		}
		revisions, lens := map[semreg.AssetID]semreg.SnapshotID{}, (*graph.LensResult)(nil)
		for _, snapshot := range snapshots {
			revisions[snapshot.AssetID] = snapshot.SnapshotID
			held := hostProjectionLens(t.Context(), input, cut, snapshot, pack)
			if snapshot.AssetID == neighbour {
				lens = held
			} else if held != nil {
				t.Errorf("the stations cite a lens of a cut that leaves them out")
			}
		}
		return revisions, lens
	}
	before, lens := read(input)
	if lens == nil {
		t.Error("the unchanged neighbour names no lens")
	}
	got, lens := read(publishingHost{input, func() error {
		if err := feeder.republish(t.Context(), feederNeighbour, feederStationThree); err != nil {
			return err
		}
		return feeder.republish(t.Context(), feederStations, feederStationOne)
	}})
	if lens != nil {
		t.Error("the neighbour names a lens of its old revision")
	}
	after, _ := read(input)
	for _, asset := range []semreg.AssetID{neighbour, stations} {
		if before[asset] == after[asset] {
			t.Fatalf("%s did not publish", asset)
		}
		if got[asset] != after[asset] {
			t.Errorf("%s is served at %s; want %s, which was published with the other asset", asset, got[asset], after[asset])
		}
	}
}

// The rival makes the whole cut leave out the neighbour, so the named assets
// are read again. The feeder withdraws the supply of one station before that
// second read. The stations publish nothing, and their report does not cite the
// station that was reached through the withdrawn relation.
func TestProjectionReadCitesNoWithdrawnRelation(t *testing.T) {
	_, stations, feeder := openFeederHost(t, feederStations, feederSupply, feederNeighbour, feederRival)
	neighbour := gatewayInstanceAsset(feederDriverKind, feederNeighbour)
	input := gatewayComposedTree().SemanticInput(driver.Filter{})
	read := func(input driver.GroupedSemanticInput) (semreg.SnapshotID, projection.ProjectionReport) {
		t.Helper()
		snapshots, _, cut, err := captureHostRead(t.Context(), input, stations, neighbour)
		at := slices.IndexFunc(snapshots, func(snapshot semreg.Snapshot) bool { return snapshot.AssetID == stations })
		if err != nil || len(snapshots) != 2 || at < 0 {
			t.Fatalf("%d snapshots: %v", len(snapshots), err)
		}
		lens := hostProjectionLens(t.Context(), input, cut, snapshots[at], semreg.DefinitionID(hostEVSEPack.ID))
		report, err := hostFactProjection(snapshots[at], hostEVSEPack, lens)
		if err != nil {
			t.Fatal(err)
		}
		return snapshots[at].SnapshotID, report
	}
	before, report := read(input)
	if cited := feederEnergy(t, report).Resources; !slices.Equal(cited, []semreg.ResourceID{feederStationOne, feederStationTwo}) {
		t.Fatalf("the quiet host cites %v", cited)
	}
	during, report := read(publishingHost{input, func() error { return feeder.unplug(t.Context()) }})
	if cited := feederEnergy(t, report).Resources; report.Manifest.Lens != nil || cited != nil {
		t.Errorf("the report names lens %v and cites %v after the supply was withdrawn", report.Manifest.Lens, cited)
	}
	after, report := read(input)
	if cited := feederEnergy(t, report).Resources; !slices.Equal(cited, []semreg.ResourceID{feederStationOne}) {
		t.Errorf("without the supply the report cites %v", cited)
	}
	if during != before || after != before {
		t.Fatalf("the stations published: %s, %s, %s", before, during, after)
	}
}
