package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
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
	entry, ok := projectionLensEntry(snapshot)
	if !ok {
		t.Fatalf("%s has no resource to enter the lens at", snapshot.AssetID)
	}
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
	entry, ok := projectionLensEntry(snapshot)
	if !ok {
		t.Fatalf("%s: no resource to enter the lens at", name)
	}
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
		requireOwnerCitations(t, file, decodeRecordedCurrent(t, recordedFile(t, file)))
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
			entry, _ := projectionLensEntry(other)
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

// The lens is entered at the current resource with the most facts and
// services, and the lower identifier decides between equals. A qualifier of a
// fact is not its subject, even when its text is the identifier of a resource.
func TestProjectionLensEntry(t *testing.T) {
	resource := func(id semreg.ResourceID, state semreg.ResourceState) semreg.Resource {
		return semreg.Resource{ResourceID: id, State: state}
	}
	dimension := func(id semreg.DefinitionID, text string) semreg.Dimension {
		return semreg.Dimension{ID: id, Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}
	}
	thermal := func(id semreg.DefinitionID, dimensions ...semreg.Dimension) semreg.FactEnvelope {
		return semreg.FactEnvelope{Key: semreg.FactKey{PackID: "helianthus.pack.thermal", PackVersion: "1.0.0", FactID: id, Dimensions: dimensions}}
	}
	fact := func(zone string) semreg.FactEnvelope {
		return thermal("thermal.action.zone_state", dimension("thermal.dimension.zone", zone))
	}
	service := func(id semreg.ResourceID) semreg.ServiceInstance { return semreg.ServiceInstance{Resource: &id} }
	// Each zone has three facts of a preset that is named like resource:a, and
	// one fact without a preset: six qualifiers against four subjects.
	var presets []semreg.FactEnvelope
	for _, zone := range []string{"resource:b", "resource:c"} {
		presets = append(presets, fact(zone))
		for _, id := range []semreg.DefinitionID{"thermal.preset.built_in", "thermal.preset.heating_setpoint", "thermal.preset.name"} {
			presets = append(presets, thermal(id, dimension("thermal.dimension.preset", "resource:a"), dimension("thermal.dimension.zone", zone)))
		}
	}
	unrelated := []semreg.Resource{resource("resource:a", semreg.ResourceCurrent), resource("resource:b", semreg.ResourceCurrent), resource("resource:c", semreg.ResourceCurrent)}
	resources := []semreg.Resource{resource("resource:c", semreg.ResourceCurrent), resource("resource:b", semreg.ResourceCurrent), resource("resource:a", semreg.ResourceWithdrawn)}
	for name, tc := range map[string]struct {
		snapshot semreg.Snapshot
		want     semreg.ResourceID
	}{
		"most facts":     {semreg.Snapshot{Resources: resources, Facts: []semreg.FactEnvelope{fact("resource:c"), fact("resource:c"), fact("resource:b")}}, "resource:c"},
		"services count": {semreg.Snapshot{Resources: resources, Facts: []semreg.FactEnvelope{fact("resource:b")}, Services: []semreg.ServiceInstance{service("resource:c"), service("resource:c")}}, "resource:c"},
		"equal":          {semreg.Snapshot{Resources: resources, Facts: []semreg.FactEnvelope{fact("resource:c"), fact("resource:b")}}, "resource:b"},
		"not current":    {semreg.Snapshot{Resources: resources, Facts: []semreg.FactEnvelope{fact("resource:a"), fact("resource:a"), fact("resource:b")}}, "resource:b"},
		"no subject":     {semreg.Snapshot{Resources: resources, Facts: []semreg.FactEnvelope{fact("resource:other")}}, ""},
		"qualifier":      {semreg.Snapshot{Resources: unrelated, Facts: presets}, "resource:b"},
		"only qualifier": {semreg.Snapshot{Resources: unrelated[:1], Facts: presets}, ""},
	} {
		if got, ok := projectionLensEntry(tc.snapshot); got != tc.want || ok != (tc.want != "") {
			t.Errorf("%s: entered at %q, %t; want %q", name, got, ok, tc.want)
		}
	}
}
