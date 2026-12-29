package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/portal"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// portalFixtureFact is a fact with one candidate and the given dimensions.
func portalFixtureFact(id string, dimensions ...semreg.Dimension) semreg.FactEnvelope {
	return semreg.FactEnvelope{
		Key:        semreg.FactKey{FactID: semreg.DefinitionID(id), Dimensions: dimensions},
		Candidates: []semreg.FactCandidate{{}},
	}
}

// Mutations caught: the facts of an asset without current resources dropped, and
// a fact of the asset given to one of its resources.
func TestPortalAssetFactsStayOnTheAsset(t *testing.T) {
	for name, current := range map[string][]semreg.Resource{
		"no resource":  nil,
		"one resource": {{ResourceID: "resource:one", State: semreg.ResourceCurrent}},
	} {
		entries, err := portalSnapshotResources(semreg.Snapshot{
			AssetID: "asset:one", Resources: current,
			Facts: []semreg.FactEnvelope{portalFixtureFact("fixture.asset_wide")},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != len(current)+1 {
			t.Fatalf("%s: entries = %+v", name, entries)
		}
		for _, entry := range entries {
			want := 0
			if entry.ResourceID == "" {
				want = 1
			}
			if entry.AssetID != "asset:one" || len(entry.Facts) != want {
				t.Errorf("%s: entry = %+v", name, entry)
			}
		}
	}
}

// Mutations caught: two facts that differ by a typed dimension sharing one name.
func TestPortalTypedDimensionsTellFactsApart(t *testing.T) {
	phase := func(code string) semreg.Dimension {
		symbol := semreg.Symbol{Namespace: "fixture.phase", Token: code, Known: true}
		return semreg.Dimension{ID: "fixture.phase", Value: semreg.Value{Kind: semreg.ValueKind("symbol"), Symbol: &symbol}}
	}
	entries, err := portalSnapshotResources(semreg.Snapshot{
		AssetID: "asset:one",
		Facts: []semreg.FactEnvelope{
			portalFixtureFact("fixture.voltage", phase("fixture.first")),
			portalFixtureFact("fixture.voltage", phase("fixture.second")),
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	facts := entries[0].Facts
	if len(facts) != 2 || slices.Equal(facts[0].Dimensions, facts[1].Dimensions) {
		t.Fatalf("facts = %+v", facts)
	}
}

// Mutations caught: a driver number rounded before two snapshots are compared.
func TestPortalComparisonSeesEveryDigitOfADriverNumber(t *testing.T) {
	counter := "9007199254740992"
	served := portal.NewHandler(portal.Options{ReadInstallation: func(context.Context) (portal.Installation, error) {
		return portal.Installation{Members: []portal.DriverMember{{
			Driver: "fixture", Instance: "one", Name: "counter",
			Value: portalMemberValue([]byte(`{"total":` + counter + `}`)),
		}}}, nil
	}})
	get := func(target string) string {
		t.Helper()
		reply := httptest.NewRecorder()
		served.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, target, nil))
		if reply.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", target, reply.Code, reply.Body)
		}
		return reply.Body.String()
	}
	get("/api/v1/snapshots/capture?label=first")
	counter = "9007199254740993"
	get("/api/v1/snapshots/capture?label=second")
	if diff := get("/api/v1/snapshots/diff?limit=100"); !strings.Contains(diff, "9007199254740993") {
		t.Fatalf("comparison hides the change: %s", diff)
	}
	if got := portalMemberValue([]byte("7")); got != float64(7) {
		t.Fatalf("plain number = %#v", got)
	}
}

// Mutations caught: a fact placed under a resource because a qualifier holds the
// text of its ID.
func TestPortalFactsFollowResourceDimensionsOnly(t *testing.T) {
	text := "resource:one"
	for dimension, want := range map[semreg.DefinitionID]string{
		"storage.dimension.battery": "resource:one",
		"energy.dimension.job":      "",
	} {
		pack, version := semreg.DefinitionID("helianthus.pack.storage"), semreg.SemanticVersion("1.1.0")
		if want == "" {
			pack, version = "helianthus.pack.energy_management", "1.0.0"
		}
		fact := portalFixtureFact("fixture.fact", semreg.Dimension{ID: dimension, Value: semreg.Value{Kind: semreg.ValueKind("text"), Text: &text}})
		fact.Key.PackID, fact.Key.PackVersion = pack, version
		entries, err := portalSnapshotResources(semreg.Snapshot{
			AssetID:   "asset:one",
			Resources: []semreg.Resource{{ResourceID: "resource:one", State: semreg.ResourceCurrent}},
			Facts:     []semreg.FactEnvelope{fact},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if len(entry.Facts) == 0 {
				continue
			}
			if entry.ResourceID != want || (len(entry.Facts[0].Dimensions) == 0) != (want != "") {
				t.Errorf("%s: entry = %+v", dimension, entry)
			}
		}
	}
}

// Mutations caught: a candidate renamed by a restart of its source, and the
// candidates of two sources sharing one name.
func TestPortalCandidateNameOutlivesTheSourceEpoch(t *testing.T) {
	name := func(source semreg.SourceID, epoch semreg.SourceEpochID) string {
		sum := sha256.Sum256([]byte(epoch))
		fact := portalFixtureFact("fixture.level")
		fact.Candidates = []semreg.FactCandidate{{
			CandidateID:   semreg.CandidateID("candidate.level@" + hex.EncodeToString(sum[:4])),
			SourceEpochID: &epoch, Origin: semreg.OriginRef{SourceID: &source},
		}}
		entries, err := portalSnapshotResources(semreg.Snapshot{AssetID: "asset:one", Facts: []semreg.FactEnvelope{fact}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return entries[0].Facts[0].Candidate
	}
	first := name("source:one", "epoch:first")
	if again := name("source:one", "epoch:second"); again != first {
		t.Errorf("name after a restart = %q, was %q", again, first)
	}
	if other := name("source:two", "epoch:first"); other == first {
		t.Errorf("two sources share the name %q", other)
	}
}

// Mutations caught: the assets that a partial cut does not include forgotten, so
// that the Portal takes the cut for a complete one.
func TestPortalGraphCutNamesTheAssetsItDoesNotInclude(t *testing.T) {
	installation, err := portalGraphCut(driver.SemanticCut{Ref: graph.CutRef{
		Completeness: graph.CutPartial,
		NotIncluded:  []graph.NotIncludedAsset{{AssetID: "asset:gone", Reason: graph.NotIncludedSourceUnavailable}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := []portal.OmittedAsset{{AssetID: "asset:gone", Reason: "source_unavailable"}}
	if !slices.Equal(installation.NotIncluded, want) {
		t.Fatalf("not included = %+v, want %+v", installation.NotIncluded, want)
	}
}
