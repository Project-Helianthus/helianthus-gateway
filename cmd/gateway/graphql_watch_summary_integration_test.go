package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

func TestGraphQLWatchSummaryProviderAdapter_ServesEveryField(t *testing.T) {
	now := time.Date(2026, time.March, 13, 9, 0, 0, 0, time.UTC)
	// Every field holds a distinct value, so a swapped or dropped field differs.
	got := mapGraphQLWatchSummary(ebusgateway.WatchSummary{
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
	})
	want := graphql.WatchSummary{
		LastUpdatedAt: &now,
		Inventory: graphql.WatchSummaryInventory{
			TotalEntries: 1, PinnedEntries: 2, EvictableEntries: 3, StaticPinnedFootprint: 4, WriteConfirmPinnedActive: 5,
			StateClasses: []graphql.WatchSummaryClassCount{{Class: "present", Count: 6}, {Class: "tombstone", Count: 7}},
			PinClasses:   []graphql.WatchSummaryClassCount{{Class: "static", Count: 8}, {Class: "evictable", Count: 9}},
		},
		ActivationCounts: graphql.WatchSummaryActivationCounts{
			CatalogDescriptors: 10, ActiveKeys: 11,
			SourceClasses: []graphql.WatchSummaryClassCount{{Class: "poller", Count: 12}},
		},
		FreshnessClasses: []graphql.WatchSummaryClassCount{{Class: "state_fast", Count: 13}, {Class: "config", Count: 14}},
		DirectApplyEligibilityClasses: []graphql.WatchSummaryClassCount{
			{Class: "state_eligible", Count: 15}, {Class: "config_eligible", Count: 16},
		},
		Degraded: graphql.WatchSummaryDegraded{
			Active: true, PinnedBudgetDegraded: true, Reasons: []string{"pinned_budget"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GraphQL watch summary mismatch\nwant: %#v\ngot:  %#v", want, got)
	}
}

// watchClassCounts builds an ordered class list from class and count pairs.
func watchClassCounts(pairs ...any) []ebusgateway.WatchSummaryClassCount {
	counts := make([]ebusgateway.WatchSummaryClassCount, 0, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		counts = append(counts, ebusgateway.WatchSummaryClassCount{Class: pairs[i].(string), Count: pairs[i+1].(int)})
	}
	return counts
}
