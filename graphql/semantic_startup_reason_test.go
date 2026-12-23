package graphql

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// Issue #1526: the startup reason no_supported_heat_source_path is additive.
// It changes neither the phase, the epochs nor the readiness predicate.
func TestLiveSemanticProvider_StartupReasonIsAdditive(t *testing.T) {
	provider := NewLiveSemanticProvider()
	if got := provider.StartupReason(); got != "" {
		t.Fatalf("initial StartupReason() = %q; want empty", got)
	}
	before := provider.StartupUpdatedAt()
	time.Sleep(time.Millisecond)

	if !provider.SetNoSupportedHeatSourcePath(true) {
		t.Fatal("SetNoSupportedHeatSourcePath(true) = false; want a change")
	}
	if provider.SetNoSupportedHeatSourcePath(true) {
		t.Fatal("second SetNoSupportedHeatSourcePath(true) = true; want no change")
	}
	if got := provider.StartupReason(); got != SemanticStartupReasonNoSupportedHeatSourcePath {
		t.Fatalf("StartupReason() = %q; want %q", got, SemanticStartupReasonNoSupportedHeatSourcePath)
	}
	if got := provider.StartupPhase(); got != SemanticStartupPhaseBootInit {
		t.Fatalf("phase with the reason set = %s; want %s", got, SemanticStartupPhaseBootInit)
	}
	if cacheEpoch, liveEpoch := provider.StartupEpochs(); cacheEpoch != 0 || liveEpoch != 0 {
		t.Fatalf("epochs with the reason set = (%d,%d); want (0,0)", cacheEpoch, liveEpoch)
	}
	if !provider.StartupUpdatedAt().After(before) {
		t.Fatal("startup last update did not advance when the reason was set")
	}

	// Live streams still drive the phase exactly as without the reason.
	provider.SetZones([]Zone{{ID: "zone-1", Name: "zone 1"}})
	if got := provider.StartupPhase(); got != SemanticStartupPhaseLiveWarmup {
		t.Fatalf("phase after first live update = %s; want %s", got, SemanticStartupPhaseLiveWarmup)
	}
	provider.SetDHW(&DhwStatus{Config: DhwConfig{OperatingMode: "auto"}})
	if got := provider.StartupPhase(); got != SemanticStartupPhaseLiveReady {
		t.Fatalf("phase after second live update = %s; want %s", got, SemanticStartupPhaseLiveReady)
	}

	if !provider.SetNoSupportedHeatSourcePath(false) {
		t.Fatal("SetNoSupportedHeatSourcePath(false) = false; want a change")
	}
	if got := provider.StartupReason(); got != "" {
		t.Fatalf("StartupReason() after clearing = %q; want empty", got)
	}
	if provider.SetNoSupportedHeatSourcePath(false) {
		t.Fatal("second SetNoSupportedHeatSourcePath(false) = true; want no change")
	}
	var nilProvider *LiveSemanticProvider
	if nilProvider.StartupReason() != "" || nilProvider.SetNoSupportedHeatSourcePath(true) {
		t.Fatal("nil provider reports or accepts a startup reason")
	}
}

// The boot-live timer still ends warm-up with DEGRADED; with the reason set the
// transition carries it, without the reason the transition text is unchanged.
func TestLiveSemanticProvider_BootTimeoutCarriesStartupReason(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reason     bool
		wantReason string
	}{
		{name: "no startup reason", wantReason: "boot_live_timeout elapsed=20ms"},
		{name: "no supported heat-source path", reason: true, wantReason: "boot_live_timeout elapsed=20ms startup_reason=no_supported_heat_source_path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := NewLiveSemanticProvider()
			provider.SetNoSupportedHeatSourcePath(tc.reason)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var mu sync.Mutex
			var lines []string
			provider.StartBootFSM(ctx, 20*time.Millisecond, func(format string, args ...any) {
				mu.Lock()
				defer mu.Unlock()
				lines = append(lines, fmt.Sprintf(format, args...))
			})
			waitForPhase(t, provider, SemanticStartupPhaseDegraded, 2*time.Second)
			deadline := time.Now().Add(2 * time.Second)
			var got []string
			for time.Now().Before(deadline) {
				mu.Lock()
				got = append([]string(nil), lines...)
				mu.Unlock()
				if len(got) > 0 {
					break
				}
				time.Sleep(time.Millisecond)
			}
			want := fmt.Sprintf("semantic_startup_phase_transition from=BOOT_INIT to=DEGRADED reason=%q cache_epoch=0 live_epoch=0", tc.wantReason)
			if len(got) != 1 || got[0] != want {
				t.Fatalf("phase transition log = %q; want [%q]", got, want)
			}
			if wantSet := tc.reason; (provider.StartupReason() != "") != wantSet {
				t.Fatalf("StartupReason() after DEGRADED = %q; want set = %v", provider.StartupReason(), wantSet)
			}
		})
	}
}

// The bus view serves the host's startup reason as a nullable field.
func TestBusViewServesTheStartupReason(t *testing.T) {
	for _, tc := range []struct{ name, reason, want string }{
		{name: "no reason is null", reason: "", want: `null`},
		{name: "reason is served", reason: SemanticStartupReasonNoSupportedHeatSourcePath, want: `"` + SemanticStartupReasonNoSupportedHeatSourcePath + `"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			at := time.Date(2001, time.January, 1, 0, 2, 0, 0, time.UTC)
			f := newViewFixture(t, viewFixtureOnlyNamespace("ebusreg", "one"), func(f *viewFixture, bind map[string]viewBinding) {
				b := bind["ebusreg/one"]
				// The instance does not know the host's startup state.
				summary := f.publish(t, b, "summary", `{"status":{"startup":null}}`)
				text := viewScalar("String", true)
				namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "ebusreg_query", Records: []driver.ViewRecord{
					{Name: "ebusreg_query", Fields: []driver.ViewField{{Name: "bus_summary", Type: viewRecordOf("view_summary", false, true), Member: summary}}},
					{Name: "view_summary", Fields: []driver.ViewField{{Name: "status", Type: viewRecordOf("view_status", false, true), Member: summary}}},
					{Name: "view_status", Fields: []driver.ViewField{{Name: "startup", Type: viewRecordOf("view_startup", false, true), Member: summary}}},
					{Name: "view_startup", Fields: []driver.ViewField{{Name: "phase", Type: text, Member: summary}, {Name: "reason", Type: text, Member: summary}}},
				}}))
			})
			serve := serveBusView(t, f, testBusObservabilityProvider{snapshot: BusObservabilitySnapshot{
				Summary: &BusSummary{
					LastUpdatedAt: &at,
					Status: &BusObservabilityStatus{
						LastUpdatedAt: &at,
						Startup: &BusObservabilityStartup{
							LastUpdatedAt: &at,
							Phase:         string(SemanticStartupPhaseDegraded),
							Reason:        tc.reason,
						},
					},
				},
			}})
			got := serve(`{ ebusreg_view_ebusreg_query(instance:"one") { bus_summary { status { startup { phase reason } } } } }`, nil)
			namespaceWantHTTP(t, string(got), `{"data":{"ebusreg_view_ebusreg_query":{"bus_summary":{"status":{"startup":{"phase":"DEGRADED","reason":`+tc.want+`}}}}}}`)
		})
	}
}
