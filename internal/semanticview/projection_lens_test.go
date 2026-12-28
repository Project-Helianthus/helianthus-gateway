package semanticview

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/evse"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/storage"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

const reportLensID = semreg.DefinitionID("lens.energy_flow")

// lensFamily is one family of the lens tests: an energy fact and a read
// capability on one resource.
type lensFamily struct {
	validator  semreg.PackValidator
	fact       semreg.DefinitionID
	capability semreg.DefinitionID
	kind       semreg.DefinitionID
}

func lensFamilies() map[string]lensFamily {
	return map[string]lensFamily{
		"charging": {evse.New(), "evse.limit.allocated_current", "evse.capability.read.connector", "resource.connector"},
		"storage":  {storage.New(), "storage.state.soc", "storage.capability.read.pack", "resource.battery_pack"},
	}
}

func lensResourceID(name string) semreg.ResourceID { return semreg.ResourceID("resource:" + name) }

// lensInput is one asset of a family with its own resource.
func lensInput(t *testing.T, family lensFamily, name string) Input {
	t.Helper()
	s := m08FixtureOf(t, []semreg.PackValidator{family.validator}, func(t *testing.T, metadata semreg.PackMetadata) (semreg.FieldMetadata, semreg.CapabilityMetadata) {
		field := slices.IndexFunc(metadata.Fields, func(f semreg.FieldMetadata) bool { return f.Ref.ID == family.fact })
		capability := slices.IndexFunc(metadata.Capabilities, func(c semreg.CapabilityMetadata) bool { return c.Ref.ID == family.capability })
		if field < 0 || capability < 0 {
			t.Fatalf("%s or %s is not in the pack", family.fact, family.capability)
		}
		return metadata.Fields[field], metadata.Capabilities[capability]
	})
	// Two assets of one cut share no identifier.
	names := strings.NewReplacer(`"asset:test"`, `"asset:`+name+`"`, `"service:`, `"service:`+name+`:`, `"capability:`, `"capability:`+name+`:`, `"candidate:`, `"candidate:`+name+`:`)
	var renamed semreg.Snapshot
	if err := json.Unmarshal([]byte(names.Replace(string(m08JSON(t, s)))), &renamed); err != nil {
		t.Fatal(err)
	}
	s = renamed
	id, slot, evidence := lensResourceID(name), name, []semreg.EvidenceRef{s.Bindings[0].NativeResource}
	s.Resources = []semreg.Resource{{
		ResourceID: id, Kind: family.kind, State: semreg.ResourceCurrent, Revision: "1",
		Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: evidence},
		Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: "origin:operator:test", Evidence: evidence},
	}}
	s.IdentityLinks = []semreg.IdentityLink{{AssetID: s.AssetID, BindingID: s.Bindings[0].BindingID, State: semreg.LinkQualified, Basis: evidence, Revision: "1", Resource: &id}}
	subject := string(id)
	s.Facts[0].Key.Dimensions[0].Value.Text = &subject
	s.Facts[0].Candidates[0].Key = s.Facts[0].Key
	s.Services[0].Resource = &id
	m08Seal(t, &s)
	e := m08Evaluate(t, s)
	return Input{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e}
}

// ownerLens is the lens that the graph package evaluates over one cut of the
// inputs, entered at the resource.
func ownerLens(t *testing.T, id semreg.DefinitionID, entry semreg.ResourceID, inputs ...Input) graph.LensResult {
	t.Helper()
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	var members []semreg.Snapshot
	for _, in := range inputs {
		members = append(members, *in.Snapshot)
	}
	cut, err := graph.AssembleCut(members, catalog, graph.CutComplete)
	if err != nil {
		t.Fatal(err)
	}
	store := graph.NewCutStore(nil)
	if err := store.Retain(cut, members, catalog); err != nil {
		t.Fatal(err)
	}
	digest := cut.ID()
	result, err := graph.RetrieveLens(store, catalog, graph.LensRequest{
		CutID: &digest, Lens: id, Entry: graph.EntryPoint{Kind: graph.EntryResource, Resource: entry},
		Direction: graph.DirectionBoth, Depth: 8, PageSize: graph.MaxPageSize, Members: members,
	}, inputs[0].Evaluation.Context)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func lensRow(t *testing.T, report projection.ProjectionReport, kind projection.ItemKind, id semreg.DefinitionID) projection.ProjectionDisposition {
	t.Helper()
	for _, row := range report.Dispositions {
		if row.Kind == kind && row.ItemID == id {
			return row
		}
	}
	t.Fatalf("no disposition %s %s", kind, id)
	return projection.ProjectionDisposition{}
}

func TestReportSkipsEncodingKeysOfOtherFacts(t *testing.T) {
	in := lensInput(t, lensFamilies()["charging"], "one")
	lens := ownerLens(t, reportLensID, lensResourceID("one"), in)
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	key := in.Snapshot.Facts[0].Key
	key.FactID = "evse.energy.station_lifetime_charged"
	keys := []semreg.FactKey{key}
	allocations := testing.AllocsPerRun(5, func() {
		if resources := factResources(catalog, *in.Snapshot, &lens, keys); len(resources) != 0 {
			t.Fatalf("an unrelated fact cites %v", resources)
		}
	})
	if allocations != 0 {
		t.Errorf("comparing unrelated fact keys allocated %.0f times", allocations)
	}
}

// Two assets of one family in one cut: each report names the lens and only the
// resource of its own asset, and keeps every outcome, reason and loss.
func TestReportCitesTheLensOfItsAsset(t *testing.T) {
	for name, family := range lensFamilies() {
		t.Run(name, func(t *testing.T) {
			inputs := []Input{lensInput(t, family, "one"), lensInput(t, family, "two")}
			plain, err := Build(m08Registry(t), inputs)
			if err != nil {
				t.Fatal(err)
			}
			for i, asset := range []string{"one", "two"} {
				lens := ownerLens(t, reportLensID, lensResourceID(asset), inputs...)
				inputs[i].ReportLens = &lens
			}
			cited, err := Build(m08Registry(t), inputs)
			if err != nil {
				t.Fatal(err)
			}
			for i, asset := range []string{"one", "two"} {
				before, report := *plain.Assets[i].Projection, *cited.Assets[i].Projection
				if before.Manifest.Lens != nil || report.Manifest.Lens == nil || *report.Manifest.Lens != reportLensID {
					t.Fatalf("%s: lens %v without a result, %v with one", asset, before.Manifest.Lens, report.Manifest.Lens)
				}
				if report.SnapshotID != inputs[i].Snapshot.SnapshotID || report.Revisions != inputs[i].Snapshot.Revisions {
					t.Fatalf("%s: the report names another revision", asset)
				}
				if _, err := projection.ValidateReport(*inputs[i].Snapshot, report, inputs[i].ReportLens); err != nil {
					t.Fatalf("%s: %v", asset, err)
				}
				for _, item := range []struct {
					kind projection.ItemKind
					id   semreg.DefinitionID
				}{{projection.ItemFact, family.fact}, {projection.ItemCapability, family.capability}} {
					if got := lensRow(t, report, item.kind, item.id); got.Outcome != projection.ProjectionExact || !slices.Equal(got.Resources, []semreg.ResourceID{lensResourceID(asset)}) {
						t.Errorf("%s: %s is %s from %v", asset, item.id, got.Outcome, got.Resources)
					}
				}
				named := 0
				for row := range report.Dispositions {
					named += len(report.Dispositions[row].Resources)
					if got := report.Dispositions[row]; got.Outcome == projection.ProjectionUnknown && (got.Reason == nil || got.Resources != nil) {
						t.Errorf("%s: absent %s has reason %v and resources %v", asset, got.ItemID, got.Reason, got.Resources)
					}
					report.Dispositions[row].Resources = nil
				}
				report.Manifest.Lens = nil
				if named != 2 || string(m08JSON(t, report)) != string(m08JSON(t, before)) {
					t.Errorf("%s: %d citations; the accounting changed", asset, named)
				}
			}
		})
	}
}

// A result of another selection is refused. Each case changes one field of
// what identifies the result of this snapshot: the cut member's snapshot and
// asset, the lens the manifest selected, the catalog, the entry resource, and
// the state of that resource.
func TestReportRefusesALensOfAnotherSelection(t *testing.T) {
	for name, family := range lensFamilies() {
		one, two := lensInput(t, family, "one"), lensInput(t, family, "two")
		valid := func() graph.LensResult { return ownerLens(t, reportLensID, lensResourceID("one"), one, two) }
		selected := reportLensID
		manifest := projection.ProjectionManifest{TargetID: "target:test", TargetVersion: "1", KernelVersion: semreg.ContractKernelV1, PackVersions: []semreg.PackRef{}, MappingRevision: "1", Lens: &selected}
		key := one.Snapshot.Facts[0].Key
		requested := []projection.RequestedItem{{Kind: projection.ItemFact, ItemID: key.FactID}}
		rows := []projection.ProjectionDisposition{{Kind: projection.ItemFact, ItemID: key.FactID, Outcome: projection.ProjectionExact, SourceKeys: []semreg.FactKey{key}, Loss: []projection.LossDetail{}}}
		lens := valid()
		report, err := ProjectWithLens(*one.Snapshot, manifest, requested, rows, &lens)
		if err != nil || !slices.Equal(report.Dispositions[0].Resources, []semreg.ResourceID{lensResourceID("one")}) {
			t.Fatalf("%s: %+v, %v", name, report.Dispositions, err)
		}
		if rows[0].Resources != nil {
			t.Fatalf("%s: the caller's disposition was changed", name)
		}
		for _, tc := range []struct {
			name string
			edit func(*graph.LensResult)
			want semreg.ErrorID
		}{
			{"snapshot", func(l *graph.LensResult) { l.Cut.Members[0].SnapshotID = two.Snapshot.SnapshotID }, semreg.RevisionConflict},
			{"asset", func(l *graph.LensResult) { l.Cut.Members[0].AssetID = "asset:other" }, semreg.RevisionConflict},
			{"lens", func(l *graph.LensResult) { l.Lens = "lens.equipment_composition" }, semreg.ProjectionIncomplete},
			{"catalog", func(l *graph.LensResult) { l.Catalog = l.Cut.CutID }, semreg.DigestMismatch},
			{"entry", func(l *graph.LensResult) { l.Entry.Resource = lensResourceID("two") }, semreg.DanglingReference},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				lens := valid()
				tc.edit(&lens)
				if got, err := ProjectWithLens(*one.Snapshot, manifest, requested, rows, &lens); semreg.ErrorIdentifier(err) != tc.want || got.SnapshotID != "" {
					t.Fatalf("%v; want %s", err, tc.want)
				}
			})
		}
		t.Run(name+"/entry state", func(t *testing.T) {
			lens, retired := valid(), *one.Snapshot
			retired.Resources = slices.Clone(retired.Resources)
			retired.Resources[0].State = semreg.ResourceRetired
			if _, err := ProjectWithLens(retired, manifest, requested, rows, &lens); semreg.ErrorIdentifier(err) != semreg.DanglingReference {
				t.Fatalf("a lens entered at a retired resource: %v", err)
			}
		})
		t.Run(name+"/two results", func(t *testing.T) {
			lens, in := valid(), one
			in.Lens, in.ReportLens = &lens, &lens
			if _, err := Build(m08Registry(t), []Input{in}); semreg.ErrorIdentifier(err) != semreg.InvalidValue {
				t.Fatalf("a read with two lens results: %v", err)
			}
		})
	}
}

// A row of the lens that is not the snapshot's own record is no evidence: the
// disposition keeps its outcome and names no resource. Each case changes one
// field of the identity that a citation is matched by.
func TestReportCitesOnlyItsOwnRecords(t *testing.T) {
	for name, family := range lensFamilies() {
		one, two := lensInput(t, family, "one"), lensInput(t, family, "two")
		other := semreg.DefinitionID("definition.other")
		for _, tc := range []struct {
			name string
			item projection.ItemKind
			edit func(*graph.LensResult)
		}{
			{"fact asset", projection.ItemFact, func(l *graph.LensResult) { l.Facts[0].AssetID = "asset:two" }},
			{"fact pack", projection.ItemFact, func(l *graph.LensResult) { l.Facts[0].Key.PackID = other }},
			{"fact pack version", projection.ItemFact, func(l *graph.LensResult) { l.Facts[0].Key.PackVersion = "9.0.0" }},
			{"fact id", projection.ItemFact, func(l *graph.LensResult) { l.Facts[0].Key.FactID = other }},
			{"fact dimension", projection.ItemFact, func(l *graph.LensResult) { l.Facts[0].Key.Dimensions[0].ID = other }},
			{"fact dimension value", projection.ItemFact, func(l *graph.LensResult) {
				text := string(lensResourceID("two"))
				l.Facts[0].Key.Dimensions[0].Value.Text = &text
			}},
			{"fact revision", projection.ItemFact, func(l *graph.LensResult) { l.Facts[0].Revision = "2" }},
			{"fact subject", projection.ItemFact, func(l *graph.LensResult) { l.Facts[0].Subject = lensResourceID("two") }},
			{"fact omitted", projection.ItemFact, func(l *graph.LensResult) { l.Facts = nil }},
			{"capability asset", projection.ItemCapability, func(l *graph.LensResult) { l.Capabilities[0].AssetID = "asset:two" }},
			{"capability instance", projection.ItemCapability, func(l *graph.LensResult) { l.Capabilities[0].InstanceID = "capability:other" }},
			{"capability pack", projection.ItemCapability, func(l *graph.LensResult) { l.Capabilities[0].Definition.Pack.ID = other }},
			{"capability pack version", projection.ItemCapability, func(l *graph.LensResult) { l.Capabilities[0].Definition.Pack.Version = "9.0.0" }},
			{"capability definition", projection.ItemCapability, func(l *graph.LensResult) { l.Capabilities[0].Definition.ID = other }},
			{"capability version", projection.ItemCapability, func(l *graph.LensResult) { l.Capabilities[0].Definition.Version = "9.0.0" }},
			{"capability revision", projection.ItemCapability, func(l *graph.LensResult) { l.Capabilities[0].Revision = "2" }},
			{"capability omitted", projection.ItemCapability, func(l *graph.LensResult) { l.Capabilities = nil }},
			{"resource asset", projection.ItemFact, func(l *graph.LensResult) { l.Resources[0].AssetID = "asset:two" }},
			{"resource id", projection.ItemFact, func(l *graph.LensResult) { l.Resources[0].Resource.ResourceID = lensResourceID("two") }},
			{"resource of a capability", projection.ItemCapability, func(l *graph.LensResult) { l.Resources[0].AssetID = "asset:two" }},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				in := one
				lens := ownerLens(t, reportLensID, lensResourceID("one"), one, two)
				lens.Facts[0].Key = cloneKey(t, lens.Facts[0].Key)
				tc.edit(&lens)
				in.ReportLens = &lens
				id := family.fact
				if tc.item == projection.ItemCapability {
					id = family.capability
				}
				report := m08Build(t, in).Assets[0].Projection
				if row := lensRow(t, *report, tc.item, id); row.Outcome != projection.ProjectionExact || row.Resources != nil || *report.Manifest.Lens != reportLensID {
					t.Fatalf("%s is %s from %v", id, row.Outcome, row.Resources)
				}
			})
		}
	}
}

// A preset is a qualifier of a zone's fact, and its handle may be the
// identifier of another zone of the asset. The lens reaches both zones. The
// report cites the zone the fact is about, and a lens row that names the other
// zone as the subject is no evidence.
func TestReportDoesNotCiteTheQualifierOfAFact(t *testing.T) {
	family := lensFamily{thermal.New(), "thermal.preset.heating_setpoint", "thermal.capability.read.zone", "resource.zone"}
	in := lensInput(t, family, "zone")
	zone, preset, system := lensResourceID("zone"), lensResourceID("preset"), lensResourceID("system")
	s := in.Snapshot
	for id, kind := range map[semreg.ResourceID]semreg.DefinitionID{preset: "resource.zone", system: "resource.thermal_system"} {
		resource, slot := s.Resources[0], string(id)
		resource.ResourceID, resource.Kind, resource.Anchor.Slot = id, kind, &slot
		s.Resources = append(s.Resources, resource)
	}
	slices.SortFunc(s.Resources, func(a, b semreg.Resource) int { return strings.Compare(string(a.ResourceID), string(b.ResourceID)) })
	member := semreg.PackElement(semreg.DefinitionRef{Pack: family.validator.Pack(), ID: "thermal.relation.system_member", Version: "1.0.0"})
	for _, to := range []semreg.ResourceID{preset, zone} {
		s.Relations = append(s.Relations, semreg.RelationInstance{Definition: member, From: system, To: to, State: semreg.LinkQualified,
			BasisClass: semreg.RelationConfiguration, Basis: s.Resources[0].Anchor.Evidence, Origin: s.Resources[0].Origin, Revision: "1"})
	}
	dimension := func(id semreg.DefinitionID, resource semreg.ResourceID) semreg.Dimension {
		text := string(resource)
		return semreg.Dimension{ID: id, Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}
	}
	s.Facts[0].Key.Dimensions = []semreg.Dimension{dimension("thermal.dimension.preset", preset), dimension("thermal.dimension.zone", zone)}
	s.Facts[0].Candidates[0].Key = s.Facts[0].Key
	m08Seal(t, s)
	evaluation := m08Evaluate(t, *s)
	in.Evaluation = &evaluation
	for _, tc := range []struct{ subject, want semreg.ResourceID }{{zone, zone}, {preset, ""}} {
		lens := ownerLens(t, "lens.thermal", zone, in)
		if len(lens.Resources) != 3 || len(lens.Facts) != 1 || lens.Facts[0].Subject != zone {
			t.Fatalf("the lens reaches %d resources and holds %+v", len(lens.Resources), lens.Facts)
		}
		lens.Facts[0].Subject = tc.subject
		in.ReportLens = &lens
		var want []semreg.ResourceID
		if tc.want != "" {
			want = []semreg.ResourceID{tc.want}
		}
		if row := lensRow(t, *m08Build(t, in).Assets[0].Projection, projection.ItemFact, family.fact); row.Outcome != projection.ProjectionExact || !slices.Equal(row.Resources, want) {
			t.Errorf("a row of %s: %s from %v; want %v", tc.subject, row.Outcome, row.Resources, want)
		}
	}
}

// The states a lens cannot vouch for stay visible: an element outside the
// lens planes is accounted for without a resource, an ungraphed asset is not
// reported through a lens, and the cited result does not decide availability.
func TestReportKeepsAbsenceExplicit(t *testing.T) {
	for name, family := range lensFamilies() {
		t.Run(name+"/other plane", func(t *testing.T) {
			in := lensInput(t, family, "one")
			lens := ownerLens(t, "lens.provenance", lensResourceID("one"), in)
			in.ReportLens = &lens
			report := m08Build(t, in).Assets[0].Projection
			if row := lensRow(t, *report, projection.ItemFact, family.fact); row.Outcome != projection.ProjectionExact || row.Resources != nil || *report.Manifest.Lens != "lens.provenance" {
				t.Fatalf("%+v", row)
			}
		})
		t.Run(name+"/ungraphed", func(t *testing.T) {
			in := lensInput(t, family, "one")
			lens := ownerLens(t, reportLensID, lensResourceID("one"), in)
			lens.Cut.NotIncluded = []graph.NotIncludedAsset{{AssetID: in.AssetID, Reason: graph.NotIncludedUngraphed}}
			in.ReportLens = &lens
			report := m08Build(t, in).Assets[0].Projection
			if row := lensRow(t, *report, projection.ItemFact, family.fact); report.Manifest.Lens != nil || row.Resources != nil || row.Outcome != projection.ProjectionExact {
				t.Fatalf("lens %v, %+v", report.Manifest.Lens, row)
			}
		})
		t.Run(name+"/unsupported", func(t *testing.T) {
			in := lensInput(t, family, "one")
			candidate := &in.Snapshot.Facts[0].Candidates[0]
			candidate.Value, candidate.Quality.Qualification, candidate.Quality.Promotion = nil, semreg.QualificationUnsupported, semreg.PromotionUnpromoted
			m08Seal(t, in.Snapshot)
			evaluation := m08Evaluate(t, *in.Snapshot)
			in.Evaluation = &evaluation
			lens := ownerLens(t, reportLensID, lensResourceID("one"), in)
			in.ReportLens = &lens
			row := lensRow(t, *m08Build(t, in).Assets[0].Projection, projection.ItemFact, family.fact)
			if row.Outcome != projection.ProjectionUnsupported || row.Reason == nil || *row.Reason != "reason.synthetic" || !slices.Equal(row.Resources, []semreg.ResourceID{lensResourceID("one")}) {
				t.Fatalf("%+v", row)
			}
		})
		t.Run(name+"/unavailable", func(t *testing.T) {
			in := lensInput(t, family, "one")
			lens := ownerLens(t, reportLensID, lensResourceID("one"), in)
			if lens.Facts[0].Evaluation[0].EffectiveAvailability != semreg.AvailabilityAvailable {
				t.Fatal("the lens does not hold an available fact")
			}
			later := in.Evaluation.Context
			later.EvaluateMonotonic.Nanoseconds = "9"
			expired, err := semreg.EvaluateSnapshot(*in.Snapshot, later)
			if err != nil {
				t.Fatal(err)
			}
			in.Evaluation, in.ReportLens = &expired, &lens
			row := lensRow(t, *m08Build(t, in).Assets[0].Projection, projection.ItemFact, family.fact)
			if row.Outcome != projection.ProjectionWithheld || row.Reason == nil || *row.Reason != reasonPrefix+"fact_unavailable" || !slices.Equal(row.Resources, []semreg.ResourceID{lensResourceID("one")}) {
				t.Fatalf("%+v", row)
			}
		})
	}
}
