package catalogv1

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
)

func TestLensResourceIdentityAndAdditionalCatalogDomain(t *testing.T) {
	var fixture struct {
		Pack      contributionv1.PackRef `json:"pack"`
		Resources []struct {
			ResourceID string `json:"resource_id"`
			AssetID    string `json:"asset_id"`
		} `json:"resources"`
	}
	read := func(path string, value any) {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, value); err != nil {
			t.Fatal(err)
		}
	}
	read("testdata/additional-domain.json", &fixture)
	pack := fixture.Pack
	manifest, index := actionManifestAndIndexForPack(pack)
	first, second := actionResource(), actionResource()
	first.Domain, second.Domain = pack.ID, pack.ID
	first.ID, first.Source.AssetID = fixture.Resources[0].ResourceID, fixture.Resources[0].AssetID
	second.ID, second.Source.AssetID = fixture.Resources[1].ResourceID, fixture.Resources[1].AssetID
	for _, resource := range []*Resource{&first, &second} {
		resource.State = "CURRENT"
		resource.Source.SnapshotID, resource.Source.Revision = "snapshot:fixture", "revision"
		resource.Source.BindingID, resource.Source.SourceEpoch = "binding", "epoch"
		resource.Source.EvaluationDigest, resource.Source.DriverGeneration = "evaluation", 1
		resource.Source.Snapshot, resource.Source.Evaluation, resource.Source.Projection = json.RawMessage(`{}`), json.RawMessage(`{}`), json.RawMessage(`{}`)
		resource.Source.Selections = json.RawMessage(`[]`)
	}
	membership := map[string][]LensMember{"fixture.lens": {
		{ResourceID: first.ID, AssetID: first.Source.AssetID},
		{ResourceID: second.ID, AssetID: second.Source.AssetID},
	}}
	registered := registryDomains(t)
	source := &sourceFake{domains: append(append([]contributionv1.PackRef{}, registered...), pack), members: membership, resources: []Resource{first, second}}
	composer := New(index, source, &invokeFake{})
	if err := composer.Publish(manifest); err != nil {
		t.Fatal(err)
	}
	catalog, err := composer.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.Domains) != len(registered)+1 || catalog.Domains[0] != (Domain{Pack: pack, SourceState: "PRESENT"}) ||
		len(catalog.Resources) != 2 || catalog.Resources[0].ID != first.ID || catalog.Resources[1].ID != second.ID ||
		len(catalog.Actions) != 2 || catalog.Actions[0].ResourceID != first.ID || catalog.Actions[1].ResourceID != second.ID {
		t.Fatalf("incorrect resource identity or source state: %+v", catalog)
	}
	wire, err := CanonicalJSON(catalog)
	if err != nil {
		t.Fatal(err)
	}
	var schema, value map[string]any
	read("../../docs/schemas/portal-catalog-v1.schema.json", &schema)
	if err := json.Unmarshal(wire, &value); err != nil {
		t.Fatal(err)
	}
	if err := validateCatalogSchema(schema, value); err != nil {
		t.Fatalf("composer output failed schema validation: %v", err)
	}
	var negatives []struct {
		Name       string `json:"name"`
		ResourceID string `json:"resource_id"`
		Expect     string `json:"expect"`
	}
	read("testdata/catalog-negative-vectors.json", &negatives)
	for _, negative := range negatives {
		if negative.ResourceID == "" {
			continue
		}
		t.Run(negative.Name, func(t *testing.T) {
			source.resources[0].ID = negative.ResourceID
			defer func() { source.resources[0] = first }()
			if _, err := composer.Catalog(); err == nil || !strings.Contains(err.Error(), negative.Expect) {
				t.Fatalf("unknown ResourceID: %v", err)
			}
		})
	}
	t.Run("wrong asset", func(t *testing.T) {
		source.resources[0].Source.AssetID = second.Source.AssetID
		defer func() { source.resources[0] = first }()
		if _, err := composer.Catalog(); err == nil || !strings.Contains(err.Error(), "invalid detached resource_id") {
			t.Fatalf("resource admitted with a different lens member's asset: %v", err)
		}
	})
	t.Run("wrong lens", func(t *testing.T) {
		source.members = map[string][]LensMember{"fixture.other": membership["fixture.lens"]}
		defer func() { source.members = membership }()
		if _, err := composer.Catalog(); err == nil || !strings.Contains(err.Error(), "invalid detached resource_id") {
			t.Fatalf("resource admitted from another lens: %v", err)
		}
	})
	t.Run("wrong pack version", func(t *testing.T) {
		source.domains[len(registered)].Version = "2.4.2"
		got, err := composer.Catalog()
		if err != nil || len(got.Resources) != 0 || got.Domains[0].SourceState != "ABSENT" {
			t.Fatalf("manifest matched a different pack version: %v, %+v", err, got)
		}
	})
}

// The host binds a resource to groups of its page. Each part of the binding
// decides admission, and only a bound group offers its actions.
func TestHostBoundGroupsAdmitTheirResource(t *testing.T) {
	pack := contributionv1.PackRef{ID: "test.pack", Version: "1.0.0"}
	manifest, index := actionManifestAndIndexForPack(pack)
	manifest.Views[0].Lens = ""
	second := manifest.Actions[0]
	second.ID, second.Group, second.Order = "second", "second", 1
	manifest.Actions = append(manifest.Actions, second)
	group := manifest.Groups[0]
	group.ID, group.Order = "second", 1
	manifest.Groups = append(manifest.Groups, group)
	named := manifest
	named.ManifestID = "test.named"
	named.Views = append([]contributionv1.View{}, manifest.Views...)
	named.Views[0].Lens = "fixture.lens"
	resource := actionResource()
	resource.ID, resource.Source.AssetID = "resource:first", "asset:first"
	member := map[string][]LensMember{"fixture.lens": {{ResourceID: "resource:first", AssetID: "asset:first"}}}
	other := map[string][]LensMember{"fixture.lens": {{ResourceID: "resource:second", AssetID: "asset:first"}}}
	for name, tc := range map[string]struct {
		manifest string
		groups   []string
		members  map[string][]LensMember
		rows     int
		actions  []string
		refused  bool
	}{
		"bound":                         {"test.manifest", []string{"group"}, nil, 1, []string{"action"}, false},
		"bound to both":                 {"test.manifest", []string{"group", "second"}, nil, 1, []string{"action", "second"}, false},
		"not bound":                     {"test.manifest", nil, nil, 0, nil, false},
		"a group of no manifest":        {"test.manifest", []string{"other"}, nil, 0, nil, false},
		"bound in its lens":             {"test.named", []string{"group"}, member, 1, []string{"action"}, false},
		"bound outside its lens":        {"test.named", []string{"group"}, other, 0, nil, true},
		"bound beside the lens group":   {"test.named", []string{"second"}, other, 1, []string{"second"}, false},
		"a lens member the host leaves": {"test.named", nil, member, 1, []string{"action"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			row := resource
			row.ContributionManifestID, row.Groups = tc.manifest, tc.groups
			composer := New(index, &sourceFake{domains: []contributionv1.PackRef{pack}, members: tc.members, resources: []Resource{row}}, &invokeFake{})
			for _, published := range []contributionv1.Manifest{manifest, named} {
				if err := composer.Publish(published); err != nil {
					t.Fatal(err)
				}
			}
			catalog, err := composer.Catalog()
			if tc.refused {
				if err == nil {
					t.Fatalf("admitted %+v", catalog.Resources)
				}
				return
			}
			if err != nil || len(catalog.Resources) != tc.rows {
				t.Fatalf("%d rows, %v", len(catalog.Resources), err)
			}
			var actions []string
			for _, action := range catalog.Actions {
				actions = append(actions, action.ID)
			}
			if strings.Join(actions, " ") != strings.Join(tc.actions, " ") {
				t.Fatalf("actions = %v, want %v", actions, tc.actions)
			}
			if wire, err := CanonicalJSON(catalog); err != nil || strings.Contains(string(wire), `"Groups"`) {
				t.Fatalf("the binding is served: %s, %v", wire, err)
			}
		})
	}
}

// A native member that the host cannot direct to one resource is shown and refused.
// The other actions of the row keep their admission.
func TestSharedNativeMemberIsNotInvokable(t *testing.T) {
	pack := contributionv1.PackRef{ID: "test.pack", Version: "1.0.0"}
	manifest, index := actionManifestAndIndexForPack(pack)
	index.AddNativeMember(manifest.Contributor.NativeContract, "action", "setup")
	native := manifest.Actions[0]
	native.ID, native.NativeMemberID, native.Order = "native", "setup", 1
	native.OperationRef, native.ArgumentRef, native.EffectRef = nil, nil, nil
	manifest.Actions = append(manifest.Actions, native)
	for _, shared := range []bool{false, true} {
		row := actionResource()
		if shared {
			row.SharedNativeMembers = []string{"setup"}
		}
		invoker := &invokeFake{}
		composer := New(index, &sourceFake{domains: []contributionv1.PackRef{pack}, resources: []Resource{row}}, invoker)
		composer.SetRevalidator(&revalidateFake{})
		if err := composer.Publish(manifest); err != nil {
			t.Fatal(err)
		}
		catalog, err := composer.Catalog()
		if err != nil || len(catalog.Actions) != 2 {
			t.Fatalf("actions = %+v, %v", catalog.Actions, err)
		}
		calls := int32(0)
		for _, action := range catalog.Actions {
			refused := shared && action.NativeMemberID == "setup"
			if action.Enabled == refused || (action.Reason == ReasonNativeTargetAmbiguous) != refused {
				t.Errorf("shared=%t: action %+v", shared, action)
			}
			_, err := composer.Invoke(Claims{CatalogRevision: catalog.CatalogRevision, Digest: catalog.Contributions[0].Digest, DriverID: "test.driver", ManifestID: "test.manifest", ManifestVersion: "1.0.0",
				ActionID: action.ID, ResourceID: row.ID, CapabilityID: row.CapabilityID, SnapshotID: row.Source.SnapshotID, Revision: row.Source.Revision, BindingID: row.Source.BindingID,
				SourceEpoch: row.Source.SourceEpoch, DriverGeneration: row.Source.DriverGeneration, IdempotencyKey: action.ID, Deadline: time.Now().Add(time.Minute)})
			if !refused {
				calls++
			}
			if errors.Is(err, ErrUnauthorized) != refused || !refused && err != nil || invoker.calls.Load() != calls {
				t.Errorf("shared=%t: %s gives %v after %d calls", shared, action.ID, err, invoker.calls.Load())
			}
		}
	}
}

// The catalog revision leaves the evaluation clock out. The served rows and
// actions keep the evaluation and its digest, which the Portal demands of every
// row, and the source keeps its own.
func TestServedCatalogKeepsTheEvaluationOfEachResource(t *testing.T) {
	manifest, index := actionManifestAndIndex()
	evaluation := func(second string) string {
		return `{"context":{"evaluated_at":"2026-09-13T00:00:0` + second + `Z"},"facts":[],"evaluation_digest":"inner-` + second + `"}`
	}
	var rows []Resource
	for _, id := range []string{"resource:first", "resource:second"} {
		row := actionResource()
		row.ID, row.State = id, "CURRENT"
		row.Source = Source{AssetID: "asset", SnapshotID: "snapshot", Revision: "revision", BindingID: "binding", SourceEpoch: "epoch", DriverGeneration: 1,
			EvaluationDigest: "digest of " + id, Evaluation: json.RawMessage(evaluation("1"))}
		rows = append(rows, row)
	}
	source := &sourceFake{resources: rows}
	composer := New(index, source, &invokeFake{})
	if err := composer.Publish(manifest); err != nil {
		t.Fatal(err)
	}
	read := func(second string) Catalog {
		t.Helper()
		catalog, err := composer.Catalog()
		if err != nil || len(catalog.Resources) != 2 || len(catalog.Actions) != 2 {
			t.Fatalf("%d rows and %d actions, %v", len(catalog.Resources), len(catalog.Actions), err)
		}
		for i, row := range catalog.Resources {
			for of, served := range map[string]Source{"row": row.Source, "action": catalog.Actions[i].Source, "source": source.resources[i].Source} {
				if served.EvaluationDigest != source.resources[i].Source.EvaluationDigest || served.EvaluationDigest == "" || string(served.Evaluation) != evaluation(second) {
					t.Errorf("the %s of %s has the digest %q and the evaluation %s", of, row.ID, served.EvaluationDigest, served.Evaluation)
				}
			}
		}
		return catalog
	}
	first := read("1")
	for i := range source.resources {
		source.resources[i].Source.EvaluationDigest += " later"
		source.resources[i].Source.Evaluation = json.RawMessage(evaluation("2"))
	}
	if second := read("2"); second.CatalogRevision != first.CatalogRevision || second.CatalogDigest == first.CatalogDigest {
		t.Fatalf("a later evaluation gives the revision %s after %s and the digest %s after %s", second.CatalogRevision, first.CatalogRevision, second.CatalogDigest, first.CatalogDigest)
	}
}
