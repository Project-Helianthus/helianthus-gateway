package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

func TestGraphQLWatchSummaryProviderAdapter_ParityWithMCPAdapter(t *testing.T) {
	now := time.Date(2026, time.March, 13, 9, 0, 0, 0, time.UTC)
	// Every field holds a distinct value, so a swapped or dropped field differs.
	summary := ebusgateway.WatchSummary{
		LastUpdatedAt: &now,
		Inventory: ebusgateway.WatchSummaryInventory{
			TotalEntries: 1, PinnedEntries: 2, EvictableEntries: 3, StaticPinnedFootprint: 4, WriteConfirmPinnedActive: 5,
			StateClasses: watchClassCounts("present", 6, "tombstone", 7),
			PinClasses:   watchClassCounts("static", 8, "evictable", 9),
		},
		ActivationCounts: ebusgateway.WatchSummaryActivationCounts{
			CatalogDescriptors: 10, ActiveKeys: 11, SourceClasses: watchClassCounts("poller", 12),
		},
		FreshnessClasses:              watchClassCounts("state_fast", 13, "config", 14),
		DirectApplyEligibilityClasses: watchClassCounts("state_eligible", 15, "config_eligible", 16),
		Degraded: ebusgateway.WatchSummaryDegraded{
			Active: true, PinnedBudgetDegraded: true, Reasons: []string{"pinned_budget"},
		},
	}
	got := graphQLWatchSummaryToMCPShape(mapGraphQLWatchSummary(summary))
	want := mapMCPWatchSummary(summary)
	if want.Inventory.TotalEntries != 1 || want.Inventory.PinnedEntries != 2 || want.Inventory.EvictableEntries != 3 ||
		want.Inventory.StaticPinnedFootprint != 4 || want.Inventory.WriteConfirmPinnedActive != 5 ||
		want.ActivationCounts.CatalogDescriptors != 10 || want.ActivationCounts.ActiveKeys != 11 {
		t.Fatalf("MCP watch summary counts = %+v", want)
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GraphQL/MCP watch summary parity mismatch\nwant: %#v\ngot:  %#v", want, got)
	}
}

func graphQLWatchSummaryToMCPShape(summary graphql.WatchSummary) mcp.WatchSummary {
	return mcp.WatchSummary{
		LastUpdatedAt: cloneTimePtr(summary.LastUpdatedAt),
		Inventory: mcp.WatchSummaryInventory{
			TotalEntries:             summary.Inventory.TotalEntries,
			PinnedEntries:            summary.Inventory.PinnedEntries,
			EvictableEntries:         summary.Inventory.EvictableEntries,
			StaticPinnedFootprint:    summary.Inventory.StaticPinnedFootprint,
			WriteConfirmPinnedActive: summary.Inventory.WriteConfirmPinnedActive,
			StateClasses:             graphQLWatchClassCountsToMCP(summary.Inventory.StateClasses),
			PinClasses:               graphQLWatchClassCountsToMCP(summary.Inventory.PinClasses),
		},
		ActivationCounts: mcp.WatchSummaryActivationCounts{
			CatalogDescriptors: summary.ActivationCounts.CatalogDescriptors,
			ActiveKeys:         summary.ActivationCounts.ActiveKeys,
			SourceClasses:      graphQLWatchClassCountsToMCP(summary.ActivationCounts.SourceClasses),
		},
		FreshnessClasses:              graphQLWatchClassCountsToMCP(summary.FreshnessClasses),
		DirectApplyEligibilityClasses: graphQLWatchClassCountsToMCP(summary.DirectApplyEligibilityClasses),
		Degraded: mcp.WatchSummaryDegraded{
			Active:               summary.Degraded.Active,
			ShadowingEnabled:     summary.Degraded.ShadowingEnabled,
			PinnedBudgetDegraded: summary.Degraded.PinnedBudgetDegraded,
			CompactorDegraded:    summary.Degraded.CompactorDegraded,
			Reasons:              append([]string(nil), summary.Degraded.Reasons...),
		},
	}
}

func graphQLWatchClassCountsToMCP(items []graphql.WatchSummaryClassCount) []mcp.WatchSummaryClassCount {
	if len(items) == 0 {
		return nil
	}
	out := make([]mcp.WatchSummaryClassCount, len(items))
	for i, item := range items {
		out[i] = mcp.WatchSummaryClassCount{
			Class: item.Class,
			Count: item.Count,
		}
	}
	return out
}
