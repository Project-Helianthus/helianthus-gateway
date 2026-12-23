package main

import (
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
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

// Every composed family's declaration path builds the kernel the table names:
// storage and EVSE through the preflight, the SunSpec PV class and the
// logger-attached PV class through their class declarations and thermal
// through the owned publication's declaration.
func TestSemanticFamilyGraphMatchesEveryComposedDeclaration(t *testing.T) {
	t.Run("storage and evse", func(t *testing.T) {
		hub, err := preflightSemanticHub(ebusgateway.Config{ModbusTCPConfig: ebusgateway.ModbusTCPConfig{GrowattBMSRS485: growattProductionConfig(), TeslaGen3HSC: teslaRetainedConfig()}})
		if err != nil {
			t.Fatal(err)
		}
		requireFamilyGraph(t, hub, semanticFamilyStorage, growattStorageDriver)
		requireFamilyGraph(t, hub, semanticFamilyEVSE, teslaEVSEDriver)
	})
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
	t.Run("pv logger class", func(t *testing.T) {
		hub := newTestSemanticHub(t)
		publication, err := newHuaweiPVPublication(hub, "pv.synthetic", "source:synthetic-logger", "alpha", nil, func() bool { return true })
		if err != nil {
			t.Fatal(err)
		}
		if _, err := publication.class.Declare("asset:synthetic-logger-child", publication.handle.Source()); err != nil {
			t.Fatal(err)
		}
		requireFamilyGraph(t, hub, semanticFamilyLoggerPV, "pv.synthetic")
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

// A table entry reaches its family's declarations: switching the storage
// entry off makes the storage spec stop asking for enforcement, switching the
// EVSE entry on makes its spec ask for it, switching the SunSpec PV entry on
// makes its class declare enforced assets, and switching the logger-attached
// PV entry off makes its class declare assets that are not enforced. Each
// family reads its own entry only.
func TestSemanticFamilyGraphEntryReachesDeclarations(t *testing.T) {
	setSemanticFamilyGraph(t, semanticFamilyStorage, false)
	setSemanticFamilyGraph(t, semanticFamilyEVSE, true)
	setSemanticFamilyGraph(t, semanticFamilyPV, true)
	setSemanticFamilyGraph(t, semanticFamilyLoggerPV, false)
	if growattStorageAssetSpec("asset:synthetic-storage", "source:synthetic-storage").Graph {
		t.Fatal("storage spec ignores the table")
	}
	if !teslaEVSEAssetSpec(teslaRetainedConfig()).Graph {
		t.Fatal("EVSE spec ignores the table")
	}
	hub := newTestSemanticHub(t)
	publication, err := newHuaweiPVPublication(hub, "pv.synthetic", "source:synthetic-logger", "alpha", nil, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publication.class.Declare("asset:synthetic-logger-child", publication.handle.Source()); err != nil {
		t.Fatal(err)
	}
	requireFamilyGraph(t, hub, semanticFamilyLoggerPV, "pv.synthetic")
	state, _ := hub.GraphState()
	for _, asset := range state.Assets {
		if asset.Driver == "pv.synthetic" && asset.Enforcement != semhub.GraphNotEnforced {
			t.Fatalf("asset %q enforced although its entry is off", asset.Asset)
		}
	}
	pvHub := newTestSemanticHub(t)
	class, err := modbusadapter.NewSemanticPVClass(pvHub, semanticFamilyGraph(semanticFamilyPV))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := class.Declare("asset:synthetic-pv", "source:synthetic-pv"); err != nil {
		t.Fatal(err)
	}
	requireFamilyGraph(t, pvHub, semanticFamilyPV, "pv_sunspec")
	state, _ = pvHub.GraphState()
	for _, asset := range state.Assets {
		if asset.Driver == "pv_sunspec" && asset.Enforcement != semhub.GraphEnforced {
			t.Fatalf("SunSpec asset %q not enforced although its entry is on", asset.Asset)
		}
	}
}
