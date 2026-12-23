package ebusgateway

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

type busReadFixture struct {
	snapshot                                            []byte
	summary, messages, periodicity, specimens, evidence []byte
	metrics                                             string
	err                                                 error
	reads                                               []string
}

func (fixture *busReadFixture) BusSnapshot(key string) ([]byte, error) {
	fixture.reads = append(fixture.reads, "snapshot "+key)
	return fixture.snapshot, fixture.err
}

func (fixture *busReadFixture) BusSummary(key string) ([]byte, error) {
	fixture.reads = append(fixture.reads, "summary "+key)
	return fixture.summary, fixture.err
}

func (fixture *busReadFixture) BusMessages(key string) ([]byte, error) {
	fixture.reads = append(fixture.reads, "messages "+key)
	return fixture.messages, fixture.err
}

func (fixture *busReadFixture) BusPeriodicity(key string) ([]byte, error) {
	fixture.reads = append(fixture.reads, "periodicity "+key)
	return fixture.periodicity, fixture.err
}

func (fixture *busReadFixture) BusProtocolSpecimens(key, family string) ([]byte, error) {
	fixture.reads = append(fixture.reads, "specimens "+key+" "+family)
	return fixture.specimens, fixture.err
}

func (fixture *busReadFixture) BusIdentificationEvidence(key string) ([]byte, error) {
	fixture.reads = append(fixture.reads, "identification "+key)
	return fixture.evidence, fixture.err
}

func (fixture *busReadFixture) BusMetrics(key string) (string, error) {
	fixture.reads = append(fixture.reads, "metrics "+key)
	return fixture.metrics, fixture.err
}

func TestOwnedBusHostComposesAndReadsIndependentEvidence(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SemanticStateInterval = 7 * time.Minute
	at := time.Unix(1, 0).UTC()
	source := &busReadFixture{
		snapshot:    []byte(`{"summary":{"status":{"capability":{"passive_state":"available"}},"messages":{"count":2,"capacity":8},"periodicity":{"count":1,"capacity":4}},"messages":[{"Family":"0704"},{"Family":"0705"}],"periodicity":[{"Family":"0704","SampleCount":1}]}`),
		summary:     []byte(`{"status":{"capability":{"passive_state":"available"}},"messages":{"count":2,"capacity":8},"periodicity":{"count":1,"capacity":4}}`),
		messages:    []byte(`[{"Family":"0704"},{"Family":"0705"}]`),
		periodicity: []byte(`[{"Family":"0704","SampleCount":1}]`),
		specimens:   []byte(`[{"family":"0705","count":1}]`),
		evidence:    []byte(`{"SessionID":"fixture","exchanges":[{"address":8,"sequence":1,"request":"cQgHBAA=","response":"AgEA"}]}`),
		metrics:     "# HELP fixture_bus_count Count of fixture observations.\n# TYPE fixture_bus_count counter\nfixture_bus_count 2\n",
	}
	store := NewOwnedBusObservabilityStore(cfg, source, "first")
	store.now = func() time.Time { return at }
	store.SetStartupSurfaceProvider(func() *BusObservabilityStartup {
		return &BusObservabilityStartup{Phase: "LIVE_READY", LiveEpoch: 5, CacheEpoch: 3, LastUpdatedAt: &at}
	})
	store.SetAdmissionStabilityWindow(NewAdmissionStabilityWindow(0))
	if store.RecordBusAdmissionTransition("active", 0x71, 0x08, "active_probe_passed") ||
		!store.RecordBusAdmissionTransition("active", 0x71, 0x08, "active_probe_passed") {
		t.Fatal("admission stability window did not require a second observation")
	}
	evidence := store.IdentificationEvidence()
	if evidence.SessionID != "fixture" || len(evidence.Exchanges) != 1 ||
		len(source.reads) != 1 || source.reads[0] != "identification first" {
		t.Fatalf("independent identification = %+v from %v", evidence, source.reads)
	}

	store.SetActiveArbitrationHoldProvider(func() string { return "fixture_hold" })
	snapshot := store.Snapshot()
	if len(source.reads) != 2 || source.reads[1] != "snapshot first" {
		t.Fatalf("snapshot did not use a single combined read: %v", source.reads)
	}
	status := snapshot.Summary.Status
	if status.Startup.LiveEpoch != 5 || status.Startup.CacheEpoch != 3 || status.BusAdmission.State != "active" ||
		status.PublisherCadenceSec != 420 || status.PublisherCadenceSource != "config.semantic_state_interval" ||
		status.Capability.PassiveState != "available" || !status.Degraded.Active || strings.Join(status.Degraded.Reasons, ",") != "fixture_hold" ||
		snapshot.Summary.Messages.Count != 2 ||
		snapshot.Summary.Periodicity.Count != 1 || len(snapshot.Messages) != 2 || len(snapshot.Periodicity) != 1 {
		t.Fatalf("composed snapshot = %+v", snapshot)
	}
	snapshot.Summary.Status.BusAdmission.Source = 0
	if store.Snapshot().Summary.Status.BusAdmission.Source != 0x71 {
		t.Fatal("snapshot mutation escaped into admission state")
	}
	if got := store.RecentMessages(1); len(got) != 1 || got[0].Family != "0705" {
		t.Fatalf("limited messages = %+v", got)
	}
	if got := store.ProtocolSpecimens("0705"); len(got) != 1 || got[0].Family != "0705" ||
		source.reads[len(source.reads)-1] != "specimens first 0705" {
		t.Fatalf("filtered specimens = %+v from %v", got, source.reads)
	}
	for _, test := range []struct{ key, family, call string }{
		{"second", "0705", "specimens second 0705"},
		{"first", "0704", "specimens first 0704"},
	} {
		NewOwnedBusObservabilityStore(cfg, source, test.key).ProtocolSpecimens(test.family)
		if source.reads[len(source.reads)-1] != test.call {
			t.Fatalf("specimen read did not forward both arguments: %v", source.reads)
		}
	}

	var refreshed bool
	store.SetEnergyFreshnessMetricsRefresher(func(now time.Time, state string) {
		refreshed = now.Equal(at) && state == "available"
	})
	store.SetSemanticMetricsProvider(func(time.Time) []SemanticMetricsDomain {
		return []SemanticMetricsDomain{semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)}
	})
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	for protocol := range store.transportRuntimeStatus {
		store.SetTransportRuntimeStatus(TransportRuntimeStatus{
			Protocol: protocol, State: TransportRuntimeStateReady,
			Outcome: TransportRuntimeOutcomeAvailable, Reason: TransportRuntimeReasonNone,
		})
	}
	store.SetV8RolloutProvider(func() V8RolloutSnapshot { return V8RolloutSnapshot{Round9AbsorbEntered: 4} })
	if metrics := store.RenderPrometheus(); !refreshed || !strings.Contains(metrics, source.metrics) ||
		!strings.Contains(metrics, "helianthus_round9_absorb_entered_total 4\n") ||
		!strings.Contains(metrics, "# TYPE helianthus_transport_runtime_status gauge\n") ||
		strings.Count(metrics, `helianthus_transport_runtime_status{outcome="available",protocol=`) != 2 ||
		!strings.Contains(metrics, `helianthus_semantic_projection_available{domain="pv"} 1`) {
		t.Fatalf("composed metrics or energy refresh missing, refreshed = %t", refreshed)
	}
}

func TestOwnedBusHostUnavailableReads(t *testing.T) {
	source := &busReadFixture{
		snapshot: []byte(`{"summary":{"status":{"capability":`),
		metrics:  "discard on error",
	}
	store := NewOwnedBusObservabilityStore(DefaultConfig(), source, "fixture")
	if got := store.Snapshot(); got.Summary.LastUpdatedAt != nil || len(source.reads) != 1 {
		t.Fatalf("malformed summary returned a snapshot: %+v from %v", got, source.reads)
	}
	source.snapshot = []byte(`{"summary":{"messages":{"count":1}},"messages":[{"Scope":"partial"},false]}`)
	if got, available := store.ReadSnapshot(); !available || got.Summary.Messages.Count != 1 || got.Messages != nil {
		t.Fatalf("a malformed list replaced a valid summary or returned partial records: %+v", got)
	}
	source.evidence, _ = json.Marshal(IdentificationEvidenceSnapshot{SessionID: "discard"})
	source.err = errors.New("instance is stopped")
	if got := store.IdentificationEvidence(); got.SessionID != "" || got.Exchanges != nil {
		t.Fatalf("unavailable identification = %+v", got)
	}
	if got := store.Snapshot().Summary.Status.Capability.PassiveState; got != "unavailable" {
		t.Errorf("passive state with stopped driver = %q", got)
	}
	store.SetEnergyFreshnessMetricsRefresher(func(_ time.Time, state string) {
		if state != "unavailable" {
			t.Errorf("stopped driver supplied energy freshness with state %q", state)
		}
	})
	if metrics := store.RenderPrometheus(); strings.Contains(metrics, source.metrics) ||
		!strings.Contains(metrics, "# TYPE helianthus_transport_runtime_status gauge\n") {
		t.Fatal("an unavailable driver affected host metrics")
	}
}

func TestOwnedBusHostEmptyCaptureAndChangingStandaloneReads(t *testing.T) {
	source := &busReadFixture{
		snapshot:    []byte(`{"summary":{"messages":{"count":0},"periodicity":{"count":0}}}`),
		summary:     []byte(`{"messages":{"count":0},"periodicity":{"count":0}}`),
		messages:    []byte(`[{"Family":"0704"}]`),
		periodicity: []byte(`[{"Family":"0704","SampleCount":1}]`),
	}
	store := NewOwnedBusObservabilityStore(DefaultConfig(), source, "second")
	got, available := store.ReadSnapshot()
	messages, _ := json.Marshal(got.Messages)
	periodicity, _ := json.Marshal(got.Periodicity)
	if !available || got.Summary.Messages.Count != 0 || got.Summary.Periodicity.Count != 0 ||
		string(messages) != "null" || string(periodicity) != "[]" ||
		strings.Join(source.reads, ",") != "snapshot second" {
		t.Fatalf("empty capture = %+v, available=%t, reads=%v, lists=%s/%s", got, available, source.reads, messages, periodicity)
	}
	if items := store.RecentMessages(0); len(items) != 1 || items[0].Family != "0704" {
		t.Fatalf("standalone messages = %+v", items)
	}
	if items := store.PeriodicitySnapshot(); len(items) != 1 || items[0].SampleCount != 1 {
		t.Fatalf("standalone periodicity = %+v", items)
	}
	for _, invalid := range []string{`{}`, `{"summary":null}`, `{"summary":[]}`} {
		source.snapshot = []byte(invalid)
		if got, available := store.ReadSnapshot(); available {
			t.Fatalf("%s produced an available capture: %+v", invalid, got)
		}
	}
}

func newHostAssertionStore(cfg Config) *BusObservabilityStore {
	source := &busReadFixture{
		snapshot: []byte(`{"summary":{"status":{"last_updated_at":"2026-02-26T12:00:00Z"}}}`),
	}
	return NewOwnedBusObservabilityStore(cfg, source, "fixture")
}

func TestBusObservabilityStoreRecordsSourceSelectionAdmissionStatus(t *testing.T) {
	store := newHostAssertionStore(DefaultConfig())

	if changed := store.RecordBusAdmissionTransition("active", 0x7F, 0x08, "active_probe_passed"); !changed {
		t.Fatal("RecordBusAdmissionTransition changed = false; want true")
	}

	snapshot := store.Snapshot()
	admission := snapshot.Summary.Status.BusAdmission
	if admission == nil {
		t.Fatal("BusAdmission = nil; want active admission")
	}
	if admission.State != "active" || admission.Source != 0x7F || admission.CompanionTarget != 0x08 || admission.Reason != "active_probe_passed" {
		t.Fatalf("BusAdmission = %+v; want active 0x7F/0x08 active_probe_passed", admission)
	}
	selection := admission.SourceSelection
	if selection == nil {
		t.Fatal("BusAdmission.SourceSelection = nil; want nested source-selection status")
	}
	if selection.State != "active" ||
		selection.Outcome != "active_probe_passed" ||
		selection.SelectedSource == nil ||
		*selection.SelectedSource != 0x7F ||
		selection.CompanionTarget == nil ||
		*selection.CompanionTarget != 0x08 ||
		selection.ActiveProbe == nil ||
		selection.ActiveProbe.Target == nil ||
		*selection.ActiveProbe.Target != 0x08 ||
		selection.ActiveProbe.Status != "active_probe_passed" ||
		selection.Retryable ||
		selection.AutomaticRetryScheduled {
		t.Fatalf("SourceSelection = %+v; want active admitted source-selection status", selection)
	}
}

func TestBusObservabilityStoreRefreshesAdmissionMetadataForStableState(t *testing.T) {
	store := newHostAssertionStore(DefaultConfig())
	window := NewAdmissionStabilityWindow(30)
	base := time.Now().UTC()
	window.now = func() time.Time { return base }
	store.SetAdmissionStabilityWindow(window)

	if changed := store.RecordBusAdmissionTransition("pending", 0x00, 0x00, "source_selection_warmup_in_progress"); changed {
		t.Fatal("first pending observation changed = true; want stability window to hold emission")
	}
	if admission := store.Snapshot().Summary.Status.BusAdmission; admission != nil {
		t.Fatalf("BusAdmission = %+v; want nil before pending state is stable", admission)
	}

	window.now = func() time.Time { return base.Add(31 * time.Second) }
	if changed := store.RecordBusAdmissionTransition("pending", 0x00, 0x00, "source_selection_warmup_in_progress"); !changed {
		t.Fatal("stable pending observation changed = false; want emitted pending state")
	}

	window.now = func() time.Time { return base.Add(32 * time.Second) }
	if changed := store.RecordBusAdmissionTransition("pending", 0x7F, 0x08, "active_probe_pending"); !changed {
		t.Fatal("same-state metadata refresh changed = false; want source-selection details refreshed")
	}

	admission := store.Snapshot().Summary.Status.BusAdmission
	if admission == nil || admission.State != "pending" || admission.Source != 0x7F || admission.CompanionTarget != 0x08 || admission.Reason != "active_probe_pending" {
		t.Fatalf("BusAdmission after metadata refresh = %+v; want pending 0x7F/0x08 active_probe_pending", admission)
	}
	selection := admission.SourceSelection
	if selection == nil ||
		selection.State != "pending" ||
		selection.Outcome != "not_started" ||
		selection.SelectedSource == nil ||
		*selection.SelectedSource != 0x7F ||
		selection.CompanionTarget == nil ||
		*selection.CompanionTarget != 0x08 ||
		selection.ActiveProbe == nil ||
		selection.ActiveProbe.Target == nil ||
		*selection.ActiveProbe.Target != 0x08 ||
		selection.ActiveProbe.Status != "active_probe_pending" {
		t.Fatalf("SourceSelection after metadata refresh = %+v; want pending source/companion active probe metadata", selection)
	}
}

func TestBusObservabilityStoreRecordsDegradedSourceSelectionWithoutInventedRetry(t *testing.T) {
	store := newHostAssertionStore(DefaultConfig())

	if changed := store.RecordBusAdmissionTransition("degraded", 0xF7, 0xFC, "active_probe_failed"); !changed {
		t.Fatal("RecordBusAdmissionTransition changed = false; want degraded admission")
	}

	admission := store.Snapshot().Summary.Status.BusAdmission
	if admission == nil || admission.State != "degraded" || admission.Source != 0xF7 || admission.CompanionTarget != 0xFC || admission.Reason != "active_probe_failed" {
		t.Fatalf("BusAdmission = %+v; want degraded 0xF7/0xFC active_probe_failed", admission)
	}
	selection := admission.SourceSelection
	if selection == nil ||
		selection.State != "degraded" ||
		selection.Outcome != "operator_action_required" ||
		selection.FailedSource == nil ||
		*selection.FailedSource != 0xF7 ||
		selection.SelectedSource != nil ||
		selection.CompanionTarget == nil ||
		*selection.CompanionTarget != 0xFC ||
		selection.Retryable ||
		selection.NextAction != "" {
		t.Fatalf("SourceSelection = %+v; want degraded failure without invented retry semantics", selection)
	}
}

func TestBusObservabilityStoreExposesPublisherCadenceFromSemanticStateInterval(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SemanticStateInterval = 7 * time.Minute
	store := newHostAssertionStore(cfg)

	snapshot := store.Snapshot()
	if snapshot.Summary.Status.LastUpdatedAt == nil {
		t.Fatal("Snapshot() missing status timestamp; want populated snapshot")
	}
	if got, want := snapshot.Summary.Status.PublisherCadenceSec, cfg.SemanticStateInterval.Seconds(); got != want {
		t.Fatalf("PublisherCadenceSec = %v; want %v", got, want)
	}
	if got, want := snapshot.Summary.Status.PublisherCadenceSource, busObservabilityPublisherCadenceSource; got != want {
		t.Fatalf("PublisherCadenceSource = %q; want %q", got, want)
	}
}

func TestBusObservabilityStoreIncludesStartupSurfaceInSnapshot(t *testing.T) {
	cfg := DefaultConfig()
	store := newHostAssertionStore(cfg)
	startupUpdatedAt := time.Now().UTC().Truncate(time.Second)
	store.SetStartupSurfaceProvider(func() *BusObservabilityStartup {
		return &BusObservabilityStartup{
			LastUpdatedAt: &startupUpdatedAt,
			Phase:         string(graphql.SemanticStartupPhaseLiveReady),
			CacheEpoch:    2,
			LiveEpoch:     5,
		}
	})

	snapshot := store.Snapshot()
	startup := snapshot.Summary.Status.Startup
	if startup == nil {
		t.Fatal("Snapshot().Summary.Status.Startup = nil; want startup surface")
	}
	if startup.Phase != string(graphql.SemanticStartupPhaseLiveReady) {
		t.Fatalf("Startup.Phase = %q; want LIVE_READY", startup.Phase)
	}
	if startup.CacheEpoch != 2 || startup.LiveEpoch != 5 {
		t.Fatalf("Startup epochs = (%d,%d); want (2,5)", startup.CacheEpoch, startup.LiveEpoch)
	}
	if startup.LastUpdatedAt == nil {
		t.Fatal("Startup.LastUpdatedAt = nil; want provider-owned timestamp")
	}
	if !startup.LastUpdatedAt.Equal(startupUpdatedAt) {
		t.Fatalf("Startup.LastUpdatedAt = %s; want %s", startup.LastUpdatedAt, startupUpdatedAt)
	}
}

func TestBusObservabilityStoreRenderPrometheusOmitsEnergyBroadcastMetricsWithoutData(t *testing.T) {
	store := newHostAssertionStore(DefaultConfig())

	metrics := store.RenderPrometheus()
	if strings.Contains(metrics, `energy_broadcast_selectors`) {
		t.Fatalf("RenderPrometheus emits energy_broadcast_selectors without data:\n%s", metrics)
	}
	if strings.Contains(metrics, `energy_broadcast_freshness_transitions_total`) {
		t.Fatalf("RenderPrometheus emits energy_broadcast_freshness_transitions_total without data:\n%s", metrics)
	}
}

// seedHostEnergyBroadcast supplies the native broadcast fixture to the host scrape test.
func seedHostEnergyBroadcast(t *testing.T, semantic *graphql.LiveSemanticProvider) {
	t.Helper()
	semantic.ApplyBroadcastDocument("energy", map[string]any{
		"wh": float64(1000), "source": "gas", "usage": "heating", "period": "day",
		"year": uint16(2026), "month": uint8(2), "day": uint8(26),
	}, time.Time{})
	if semantic.EnergyTotals() == nil {
		t.Fatal("ApplyBroadcastDocument() did not update the energy totals")
	}
}

func TestBusObservabilityStoreEnergyFreshnessMetricsTrackPassiveAndAgingWithoutNewReads(t *testing.T) {
	source := &busReadFixture{summary: []byte(`{"status":{"capability":{"passive_state":"warming_up"}}}`)}
	store := NewOwnedBusObservabilityStore(DefaultConfig(), source, "fixture")
	base := time.Date(2026, time.February, 26, 12, 0, 0, 0, time.UTC)
	now := base
	store.now = func() time.Time { return now }
	semantic := graphql.NewLiveSemanticProvider()
	semantic.SetEnergyClock(func() time.Time { return now })
	wantPassiveState := "warming_up"
	store.SetEnergyFreshnessMetricsRefresher(func(observedAt time.Time, passiveState string) {
		if !observedAt.Equal(now) || passiveState != wantPassiveState {
			t.Fatalf("energy refresh = %s/%q; want %s/%q", observedAt, passiveState, now, wantPassiveState)
		}
		semantic.RefreshEnergyFreshnessMetrics(observedAt, passiveState)
	})

	seedHostEnergyBroadcast(t, semantic)

	now = now.Add(1 * time.Minute)
	staleAfterWarmBefore := readExpvarNamedMapInt("energy_broadcast_selectors", "stale")
	metricsWarm := store.RenderPrometheus()
	staleAfterWarm := readExpvarNamedMapInt("energy_broadcast_selectors", "stale")
	if staleAfterWarm < staleAfterWarmBefore {
		t.Fatalf("energy_broadcast_selectors[stale] = %d; want >= %d", staleAfterWarm, staleAfterWarmBefore)
	}

	warmToStaleBefore := readExpvarNamedMapInt("energy_broadcast_freshness_transitions_total", "warming_up->stale")

	now = now.Add(9 * time.Minute)
	wantPassiveState = "available"
	source.summary = []byte(`{"status":{"capability":{"passive_state":"available"}}}`)
	metricsAged := store.RenderPrometheus()
	staleAfterAged := readExpvarNamedMapInt("energy_broadcast_selectors", "stale")
	warmToStaleAfter := readExpvarNamedMapInt("energy_broadcast_freshness_transitions_total", "warming_up->stale")

	if staleAfterAged <= staleAfterWarm {
		t.Fatalf("energy_broadcast_selectors[stale] after aging = %d; want > %d", staleAfterAged, staleAfterWarm)
	}
	if warmToStaleAfter <= warmToStaleBefore {
		t.Fatalf("energy_broadcast_freshness_transitions_total[warming_up->stale] = %d; want > %d", warmToStaleAfter, warmToStaleBefore)
	}
	if !strings.Contains(metricsWarm, "energy_broadcast_selectors") || !strings.Contains(metricsAged, "energy_broadcast_selectors") {
		t.Fatalf("RenderPrometheus missing energy freshness selectors metric:\nwarm:\n%s\naged:\n%s", metricsWarm, metricsAged)
	}
	if !strings.Contains(metricsAged, "recomputed at scrape time") {
		t.Fatalf("RenderPrometheus help text does not describe scrape-time recomputation:\n%s", metricsAged)
	}
}

// TestRenderPrometheus_V8RolloutCountersOmittedWhenProviderUnset pins
// the test-only no-provider degradation contract: when no v8 rollout
// provider is wired (e.g. a store constructed directly in a unit
// test that does not exercise the cmd/gateway wiring), RenderPrometheus
// must NOT emit any helianthus_round9_*, helianthus_payload_aa_*, or
// helianthus_v8_* counter.
//
// IMPORTANT: in PRODUCTION the provider is registered unconditionally
// — gateway.Bus exists on every transport, so the four bus counters
// (round-9 + 3 payload_aa_*) report on daemon-backed transports as well as
// adapter-direct. The fifth counter reports 0 via the classifier
// nil-receiver contract when the mux is absent. This test exists
// only to keep test setups free of dangling counter samples that
// would imply a v8 rollout the test was not designed to exercise.
func TestRenderPrometheus_V8RolloutCountersOmittedWhenProviderUnset(t *testing.T) {
	store := newHostAssertionStore(DefaultConfig())
	metrics := store.RenderPrometheus()

	for _, family := range []string{
		"helianthus_round9_absorb_entered_total",
		"helianthus_payload_aa_auto_syn_absorbed_total",
		"helianthus_payload_aa_auto_syn_recovered_total",
		"helianthus_payload_aa_auto_syn_drain_exhausted_total",
		"helianthus_v8_shadow_would_have_dropped_total",
	} {
		if strings.Contains(metrics, family) {
			t.Errorf("metrics unexpectedly contains %q with no provider set; v8 family must degrade cleanly when adapter-direct is not in use", family)
		}
	}
}

// TestRenderPrometheus_V8RolloutCountersEmittedFromProvider pins the
// wiring contract: when SetV8RolloutProvider returns a non-zero
// snapshot, the five counter samples are emitted with the exact
// metric names used by the operator alerts. Every value must match
// its field in V8RolloutSnapshot.
func TestRenderPrometheus_V8RolloutCountersEmittedFromProvider(t *testing.T) {
	store := newHostAssertionStore(DefaultConfig())
	store.SetV8RolloutProvider(func() V8RolloutSnapshot {
		return V8RolloutSnapshot{
			Round9AbsorbEntered:            7,
			PayloadAaAutoSynAbsorbed:       23,
			PayloadAaAutoSynRecovered:      5,
			PayloadAaAutoSynDrainExhausted: 2,
			V8ShadowWouldHaveDroppedTotal:  11,
		}
	})

	metrics := store.RenderPrometheus()

	for name, want := range map[string]string{
		"helianthus_round9_absorb_entered_total":               "7",
		"helianthus_payload_aa_auto_syn_absorbed_total":        "23",
		"helianthus_payload_aa_auto_syn_recovered_total":       "5",
		"helianthus_payload_aa_auto_syn_drain_exhausted_total": "2",
		"helianthus_v8_shadow_would_have_dropped_total":        "11",
	} {
		// Each sample is emitted as a line "<name> <value>\n"
		// without label braces (no label dimensions on these
		// counters). Search for the exact "name value" substring
		// to assert both presence and field mapping.
		line := name + " " + want
		if !strings.Contains(metrics, line) {
			t.Errorf("metrics missing line %q\nfull surface:\n%s", line, metrics)
		}
	}
}

// TestRenderPrometheus_V8RolloutProviderInvokedPerScrape pins that
// the provider is invoked on every RenderPrometheus call (the
// counters are read fresh from atomic.Uint64 underneath). Without
// this, a counter increment between scrapes would be invisible to
// alert rules — defeating the rate-based alerts in prometheus-alerts.md.
func TestRenderPrometheus_V8RolloutProviderInvokedPerScrape(t *testing.T) {
	store := newHostAssertionStore(DefaultConfig())

	calls := 0
	store.SetV8RolloutProvider(func() V8RolloutSnapshot {
		calls++
		return V8RolloutSnapshot{Round9AbsorbEntered: uint64(calls)}
	})

	first := store.RenderPrometheus()
	second := store.RenderPrometheus()
	third := store.RenderPrometheus()

	if calls != 3 {
		t.Errorf("provider invoked %d times across 3 RenderPrometheus calls; want 3 (one per scrape)", calls)
	}
	if !strings.Contains(first, "helianthus_round9_absorb_entered_total 1") {
		t.Errorf("first scrape missing fresh value=1; got:\n%s", first)
	}
	if !strings.Contains(second, "helianthus_round9_absorb_entered_total 2") {
		t.Errorf("second scrape missing fresh value=2; got:\n%s", second)
	}
	if !strings.Contains(third, "helianthus_round9_absorb_entered_total 3") {
		t.Errorf("third scrape missing fresh value=3; got:\n%s", third)
	}
}
