package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semgraph"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// The composition keeps the anchor table beside the runtime state file, or in
// memory when no runtime state path is configured; a hub is bound once, and a
// publisher of a hub the composition did not bind gets an in-memory table of
// its own.
func TestSemanticResourceAllocatorComposition(t *testing.T) {
	if _, err := composeSemanticResourceAllocator(nil, ""); err == nil {
		t.Fatal("a nil hub was bound")
	}
	if _, err := semanticResourceAllocatorFor(nil); err == nil {
		t.Fatal("a nil hub got an allocator")
	}

	memoryHub := newTestSemanticHub(t)
	memory, err := composeSemanticResourceAllocator(memoryHub, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := memory.store.(*semgraph.MemoryStore); !ok {
		t.Fatalf("no runtime state path composed %T, want the in-memory table", memory.store)
	}

	dir := t.TempDir()
	fileHub := newTestSemanticHub(t)
	file, err := composeSemanticResourceAllocator(fileHub, filepath.Join(dir, "runtime_state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := file.store.(*semgraph.FileStore); !ok {
		t.Fatalf("a runtime state path composed %T, want the file table", file.store)
	}
	anchor := semgraph.Anchor{Class: semreg.AnchorFunction, Basis: semreg.AnchorOperatorSlot, Source: semgraph.SourceOperatorLabel, Slot: "alpha/1", Evidence: []semreg.EvidenceRef{semanticAnchorProbeEvidence}}
	if _, _, err := file.resolve("resource.pv_system", anchor, "asset:synthetic"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "semgraph-anchors.json")); err != nil {
		t.Fatalf("the anchor table is not kept beside the runtime state: %v", err)
	}
	if _, err := composeSemanticResourceAllocator(fileHub, filepath.Join(dir, "runtime_state.json")); !errors.Is(err, errSemanticResourceAllocatorBound) {
		t.Fatalf("second composition err=%v, want %v", err, errSemanticResourceAllocatorBound)
	}
	if got, err := semanticResourceAllocatorFor(fileHub); err != nil || got != file {
		t.Fatalf("publisher did not get the composed allocator: %v", err)
	}

	unbound := newTestSemanticHub(t)
	first, err := semanticResourceAllocatorFor(unbound)
	if err != nil {
		t.Fatal(err)
	}
	if second, _ := semanticResourceAllocatorFor(unbound); second != first || first == file || first == memory {
		t.Fatal("an unbound hub must keep one in-memory allocator of its own")
	}

	missing := newTestSemanticHub(t)
	if _, err := composeSemanticResourceAllocator(missing, filepath.Join(dir, "absent", "runtime_state.json")); err == nil {
		t.Fatal("an absent runtime state directory was accepted")
	}
}

// The ordinal of a slot is recovered from the anchor table. Every member of
// the slot key is varied: the kind (a slot of another kind is independent),
// the slot base (another base is independent) and the ordinal (an advanced
// slot reopens at the advanced ordinal).
func TestSemanticResourceAllocatorSlotOrdinalRecoveredFromTable(t *testing.T) {
	dir := t.TempDir()
	open := func() *semanticResourceAllocator {
		t.Helper()
		resources, err := openSemanticResourceAllocator(dir)
		if err != nil {
			t.Fatal(err)
		}
		return resources
	}
	resolve := func(resources *semanticResourceAllocator, kind semreg.DefinitionID, base string, ordinal uint64) {
		t.Helper()
		anchor := semgraph.Anchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Source: semgraph.SourceOperatorLabel, Slot: semanticOrdinalSlot(base, ordinal), Evidence: []semreg.EvidenceRef{semanticAnchorProbeEvidence}}
		if _, _, err := resources.resolve(kind, anchor, "asset:synthetic"); err != nil {
			t.Fatal(err)
		}
	}
	ordinal := func(resources *semanticResourceAllocator, kind semreg.DefinitionID, base string, advance bool) uint64 {
		t.Helper()
		got, err := resources.slotOrdinal(kind, semreg.AnchorEquipment, base, advance)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	first := open()
	if got := ordinal(first, "resource.inverter", "alpha/1", false); got != 1 {
		t.Fatalf("empty table ordinal=%d, want 1", got)
	}
	resolve(first, "resource.inverter", "alpha/1", 1)
	next := ordinal(first, "resource.inverter", "alpha/1", true)
	if next != 2 {
		t.Fatalf("advanced ordinal=%d, want 2", next)
	}
	resolve(first, "resource.inverter", "alpha/1", next)

	reopened := open()
	for _, tc := range []struct {
		name string
		kind semreg.DefinitionID
		base string
		want uint64
	}{
		{"advanced slot", "resource.inverter", "alpha/1", 2},
		{"other kind", "resource.equipment", "alpha/1", 1},
		{"other base", "resource.inverter", "alpha/2", 1},
	} {
		if got := ordinal(reopened, tc.kind, tc.base, false); got != tc.want {
			t.Fatalf("%s: ordinal=%d, want %d", tc.name, got, tc.want)
		}
	}
	memory, err := openSemanticResourceAllocator("")
	if err != nil {
		t.Fatal(err)
	}
	if got := ordinal(memory, "resource.inverter", "alpha/1", false); got != 1 {
		t.Fatalf("an in-memory table recovered ordinal %d", got)
	}
}
