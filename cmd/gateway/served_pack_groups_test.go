package main

import (
	"reflect"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs"
)

// The gateway serves the value groups of the shared registry: a home that only
// configuration knows is declared with them, and the Portal catalog lists them
// as its domains.
func TestServedPackGroupsAreTheRegistryPacks(t *testing.T) {
	registry, err := packs.NewMetadataRegistry()
	if err != nil {
		t.Fatal(err)
	}
	want := registry.Packs()

	declared := []semreg.PackRef{}
	for _, validator := range operatorRecordPacks() {
		declared = append(declared, validator.Pack())
	}
	if !reflect.DeepEqual(declared, want) {
		t.Errorf("configuration home packs %v, registry packs %v", declared, want)
	}

	h := newOverlapHost(t, managedChargerID)
	source := h.portal()
	served := []semreg.PackRef{}
	for _, domain := range h.catalog(source, source.contributions).Domains {
		served = append(served, semanticPack(domain.Pack))
	}
	if !reflect.DeepEqual(served, want) {
		t.Errorf("catalog domains %v, registry packs %v", served, want)
	}
}

// A constructor that needs one group takes it from the registry by its name,
// with the version the registry states for it.
func TestRegistryPackIsTheRegistryGroupOfThatName(t *testing.T) {
	registry, err := packs.NewMetadataRegistry()
	if err != nil {
		t.Fatal(err)
	}
	for _, pack := range registry.Packs() {
		want := contributionv1.PackRef{ID: string(pack.ID), Version: string(pack.Version)}
		if got := registryPack(want.ID); got != want {
			t.Errorf("group %q = %v, want %v", want.ID, got, want)
		}
	}
}
