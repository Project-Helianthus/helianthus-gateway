package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

const mcpToolWatchSummaryGet = "ebus_v1_watch_summary_get"

func TestMCPWatchSummaryProviderAdapter_DirectApplyPolicyGolden(t *testing.T) {
	base := time.Date(2026, time.March, 13, 8, 30, 0, 0, time.UTC)
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
	}
	server.SetWatchSummaryProvider(fixedWatchSummary{ebusgateway.WatchSummary{
		LastUpdatedAt: &base,
		Inventory: ebusgateway.WatchSummaryInventory{
			StaticPinnedFootprint: 7,
			StateClasses:          watchClassCounts("present", 0, "invalidated", 0, "tombstone", 0),
			PinClasses:            watchClassCounts("static", 0, "write_confirm", 0, "evictable", 0),
		},
		ActivationCounts: ebusgateway.WatchSummaryActivationCounts{
			CatalogDescriptors: 7, ActiveKeys: 7,
			SourceClasses: watchClassCounts("poller", 7, "write_confirm", 0, "tooling", 0, "operator", 0),
		},
		FreshnessClasses: watchClassCounts("state_fast", 5, "state_slow", 0, "config", 2, "discovery", 0, "debug", 0),
		DirectApplyEligibilityClasses: watchClassCounts("state_eligible", 1, "state_ineligible", 0, "state_master_off", 0,
			"config_eligible", 0, "config_ineligible", 0, "config_master_off", 0, "not_applicable", 6),
		Degraded: ebusgateway.WatchSummaryDegraded{ShadowingEnabled: true},
	}})

	first := mcpCallToolEnvelope(t, server.Handler(), mcpToolWatchSummaryGet, `{}`)
	second := mcpCallToolEnvelope(t, server.Handler(), mcpToolWatchSummaryGet, `{}`)
	firstMeta, ok := first["meta"].(map[string]any)
	if !ok {
		t.Fatalf("first meta type = %T; want map", first["meta"])
	}
	secondMeta, ok := second["meta"].(map[string]any)
	if !ok {
		t.Fatalf("second meta type = %T; want map", second["meta"])
	}
	if firstMeta["data_hash"] != secondMeta["data_hash"] {
		t.Fatalf("data_hash differs across identical watch summaries: %v != %v", firstMeta["data_hash"], secondMeta["data_hash"])
	}
	firstMeta["data_timestamp"] = base.Format(time.RFC3339Nano)
	actual, err := json.Marshal(first)
	if err != nil {
		t.Fatalf("marshal golden envelope: %v", err)
	}
	fixture := filepath.Join("testdata", "watch_summary_direct_apply_policy.golden.json")
	want, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatalf("read watch-summary golden: %v\ngot: %s", err, actual)
	}
	if string(actual) != strings.TrimSpace(string(want)) {
		t.Fatalf("watch-summary golden mismatch\nwant: %s\ngot:  %s", strings.TrimSpace(string(want)), actual)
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

func TestMCPWatchSummaryProviderAdapterServesTheSuppliedSummary(t *testing.T) {
	now := time.Date(2026, time.March, 13, 8, 0, 0, 0, time.UTC)
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
	}
	server.SetWatchSummaryProvider(fixedWatchSummary{ebusgateway.WatchSummary{
		LastUpdatedAt:    &now,
		ActivationCounts: ebusgateway.WatchSummaryActivationCounts{CatalogDescriptors: 1, ActiveKeys: 1},
		Degraded:         ebusgateway.WatchSummaryDegraded{ShadowingEnabled: true},
	}})

	tools := mcpToolsList(t, server.Handler())
	if !mcpToolsContain(tools, mcpToolWatchSummaryGet) {
		t.Fatalf("tools/list missing %q after watch summary wiring", mcpToolWatchSummaryGet)
	}

	envelope := mcpCallToolEnvelope(t, server.Handler(), mcpToolWatchSummaryGet, `{}`)
	data, ok := envelope["data"].(map[string]any)
	if !ok {
		t.Fatalf("watch summary data type = %T; want map", envelope["data"])
	}
	if got, _ := data["last_updated_at"].(string); got != now.Format(time.RFC3339Nano) {
		t.Fatalf("watch summary last_updated_at = %q; want %s", got, now.Format(time.RFC3339Nano))
	}

	activationCounts, ok := data["activation_counts"].(map[string]any)
	if !ok {
		t.Fatalf("watch summary activation_counts type = %T; want map", data["activation_counts"])
	}
	if got, _ := activationCounts["active_keys"].(float64); int(got) != 1 {
		t.Fatalf("watch summary activation_counts.active_keys = %v; want 1", activationCounts["active_keys"])
	}

	degraded, ok := data["degraded"].(map[string]any)
	if !ok {
		t.Fatalf("watch summary degraded type = %T; want map", data["degraded"])
	}
	if got, _ := degraded["shadowing_enabled"].(bool); !got {
		t.Fatalf("watch summary degraded.shadowing_enabled = %v; want true", degraded["shadowing_enabled"])
	}
}

type fixedWatchSummary struct{ summary ebusgateway.WatchSummary }

func (fixed fixedWatchSummary) Snapshot() mcp.WatchSummary {
	return mapMCPWatchSummary(fixed.summary)
}
