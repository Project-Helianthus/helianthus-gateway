package main

import (
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/modbusadapter"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// The table names every composed family once, in bytewise order. The
// logger-attached PV family, the SunSpec PV class and the storage family
// publish resources, so their entries are on. The accessor returns each entry's value and answers
// off for a family the table does not list.
func TestSemanticFamilyGraphTableSwitchesOnOnlyMigratedFamilies(t *testing.T) {
	want := []semanticFamily{semanticFamilyEVSE, semanticFamilyPV, semanticFamilyLoggerPV, semanticFamilyStorage, semanticFamilyThermal}
	on := map[semanticFamily]bool{semanticFamilyLoggerPV: true, semanticFamilyPV: true, semanticFamilyStorage: true}
	if len(semanticFamilyGraphTable) != len(want) {
		t.Fatalf("table lists %d families, want %d", len(semanticFamilyGraphTable), len(want))
	}
	for index, entry := range semanticFamilyGraphTable {
		if entry.family != want[index] {
			t.Fatalf("entry %d=%q want %q", index, entry.family, want[index])
		}
		if index > 0 && string(semanticFamilyGraphTable[index-1].family) >= string(entry.family) {
			t.Fatalf("entry %d=%q is not in bytewise order", index, entry.family)
		}
		if entry.graph != on[entry.family] {
			t.Fatalf("family %q graph=%v, want %v", entry.family, entry.graph, on[entry.family])
		}
		if semanticFamilyGraph(entry.family) != entry.graph {
			t.Fatalf("accessor for %q differs from the table", entry.family)
		}
	}
	if semanticFamilyGraph("unlisted") {
		t.Fatal("an unlisted family is graph-enforced")
	}
}

// semanticFamilyEnforcement is the hub's enforcement state for the table
// value of family.
func semanticFamilyEnforcement(family semanticFamily) semhub.GraphEnforcement {
	if semanticFamilyGraph(family) {
		return semhub.GraphEnforced
	}
	return semhub.GraphNotEnforced
}

// requireFamilyGraph asserts that the hub reports every asset of driver with
// the enforcement the table names for family, and that at least one exists.
func requireFamilyGraph(t *testing.T, hub *semhub.Hub, family semanticFamily, driver string) {
	t.Helper()
	state, err := hub.GraphState()
	if err != nil {
		t.Fatal(err)
	}
	if state.CatalogDigest != graph.PinnedDigest {
		t.Fatalf("catalog digest=%q want %q", state.CatalogDigest, graph.PinnedDigest)
	}
	found := 0
	for _, asset := range state.Assets {
		if asset.Driver != driver {
			continue
		}
		found++
		if asset.Enforcement != semanticFamilyEnforcement(family) {
			t.Fatalf("family %q asset %q is %q, the table says %q", family, asset.Asset, asset.Enforcement, semanticFamilyEnforcement(family))
		}
	}
	if found == 0 {
		t.Fatalf("family %q declared no asset for driver %q (state %+v)", family, driver, state)
	}
}

// Every declaration path of the hub builds the kernel the table names: the
// SunSpec PV class through its class declaration and thermal through the owned
// publication's declaration.
func TestSemanticFamilyGraphMatchesEveryComposedDeclaration(t *testing.T) {
	t.Run("pv sunspec class", func(t *testing.T) {
		hub := newTestSemanticHub(t)
		class, err := modbusadapter.NewSemanticPVClass(hub, semanticFamilyGraph(semanticFamilyPV))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := class.Declare("asset:synthetic-pv", "source:synthetic-pv"); err != nil {
			t.Fatal(err)
		}
		requireFamilyGraph(t, hub, semanticFamilyPV, "pv_sunspec")
	})
	t.Run("thermal", func(t *testing.T) {
		hub := newTestSemanticHub(t)
		handle, err := hub.AdmitSource(semhub.Admission{Source: "source:synthetic-boiler", Driver: primaryHeatingDriverID})
		if err != nil {
			t.Fatal(err)
		}
		publication := &ownedHeatingPublication{hub: hub, source: handle.Source(), driver: primaryHeatingDriverID}
		if err := publication.declarer(handle)("asset:synthetic-boiler", handle.Source(), []semreg.PackValidator{thermal.New()}, func(semreg.Snapshot) error { return nil }); err != nil {
			t.Fatal(err)
		}
		requireFamilyGraph(t, hub, semanticFamilyThermal, primaryHeatingDriverID)
	})
}

// setSemanticFamilyGraph switches one table entry for the test and restores it.
func setSemanticFamilyGraph(t *testing.T, family semanticFamily, value bool) {
	t.Helper()
	for index := range semanticFamilyGraphTable {
		if semanticFamilyGraphTable[index].family == family {
			previous := semanticFamilyGraphTable[index].graph
			semanticFamilyGraphTable[index].graph = value
			t.Cleanup(func() { semanticFamilyGraphTable[index].graph = previous })
			return
		}
	}
	t.Fatalf("family %q is not in the table", family)
}

// A table entry reaches its family's declaration: the SunSpec PV class
// declares enforced assets while its entry is on and assets that are not
// enforced while it is off, whatever the entries of the other families say.
func TestSemanticFamilyGraphEntryReachesDeclarations(t *testing.T) {
	for _, value := range []bool{false, true} {
		for _, family := range []semanticFamily{semanticFamilyEVSE, semanticFamilyLoggerPV, semanticFamilyStorage, semanticFamilyThermal} {
			setSemanticFamilyGraph(t, family, !value)
		}
		setSemanticFamilyGraph(t, semanticFamilyPV, value)
		hub := newTestSemanticHub(t)
		class, err := modbusadapter.NewSemanticPVClass(hub, semanticFamilyGraph(semanticFamilyPV))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := class.Declare("asset:synthetic-pv", "source:synthetic-pv"); err != nil {
			t.Fatal(err)
		}
		requireFamilyGraph(t, hub, semanticFamilyPV, "pv_sunspec")
		state, err := hub.GraphState()
		if err != nil {
			t.Fatal(err)
		}
		for _, asset := range state.Assets {
			if (asset.Enforcement == semhub.GraphEnforced) != value {
				t.Fatalf("SunSpec asset %q is %q while its entry is %t", asset.Asset, asset.Enforcement, value)
			}
		}
	}
}
