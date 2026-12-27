package main

import (
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

// GraphQL and portal agree: no energy plane before the first accepted
// point, and the never-seen 0/none slot projection from that point on.
func TestSemanticEnergyAdaptersNullUntilFirstAcceptedPoint(t *testing.T) {
	provider := graphql.NewLiveSemanticProvider()

	if got := provider.EnergyTotals(); got != nil {
		t.Fatalf("provider.EnergyTotals() before any point = %+v; want nil", got)
	}
	if got := mapPortalEnergyTotals(provider.EnergyTotals()); got != nil {
		t.Fatalf("portal mapper before any point = %+v; want nil", got)
	}

	if !provider.ApplyEnergyFromRegister(provider.EnergyWindowKey("electricity", "climate", "day", ""), 1.25) {
		t.Fatal("ApplyEnergyFromRegister(electricity climate day) rejected; want accepted")
	}

	graphTotals := provider.EnergyTotals()
	if graphTotals == nil {
		t.Fatal("provider.EnergyTotals() after the first point = nil; want projection")
	}
	if got := graphTotals.Gas.DHW.TodayMeta.FreshnessState; got != graphql.EnergyFreshnessStateNeverSeen {
		t.Fatalf("provider gas.dhw.todayMeta.freshnessState = %q; want never_seen", got)
	}
	if got := graphTotals.Gas.DHW.TodayMeta.Provenance; got != graphql.EnergyProvenanceNone {
		t.Fatalf("provider gas.dhw.todayMeta.provenance = %q; want none", got)
	}

	portalTotals := mapPortalEnergyTotals(provider.EnergyTotals())
	if portalTotals == nil {
		t.Fatal("portal mapper after the first point = nil; want projection")
	}
	if got := portalTotals.Gas.DHW.TodayMeta.FreshnessState; got != "never_seen" {
		t.Fatalf("portal gas.dhw.today_meta.freshness_state = %q; want never_seen", got)
	}
	if got := portalTotals.Gas.DHW.TodayMeta.Provenance; got != "none" {
		t.Fatalf("portal gas.dhw.today_meta.provenance = %q; want none", got)
	}
}
