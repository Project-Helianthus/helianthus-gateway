package ebusgateway

import (
	"bytes"
	"expvar"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func (store *BusObservabilityStore) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(store.RenderPrometheus()))
	})
}

func (store *BusObservabilityStore) SetEnergyFreshnessMetricsRefresher(refresher func(now time.Time, passiveState string)) {
	if store == nil {
		return
	}
	store.mu.Lock()
	store.energyFreshnessMetricsRefresher = refresher
	store.mu.Unlock()
}

// SetAdaptermuxDiagProvider registers a snapshot provider callback for
// batch-21 forensic counters. Wired in cmd/gateway/main.go after the
// adaptermux is constructed; the callback closes over the mux and is
// invoked on each /metrics scrape. nil-store and nil-provider are no-
// ops (defensive — keeps test setup that does not exercise adaptermux
// from blowing up).
func (store *BusObservabilityStore) SetAdaptermuxDiagProvider(provider func() AdaptermuxDiagSnapshot) {
	if store == nil {
		return
	}
	store.mu.Lock()
	store.adaptermuxDiagProvider = provider
	store.mu.Unlock()
}

// SetV8RolloutProvider registers a snapshot provider callback for the
// v8 frame-atomic-visibility rollout counters. Wired in cmd/gateway/main.go
// after the gateway's protocol.Bus and the adaptermux's v8 classifier are
// constructed; the callback closes over both. nil-store and nil-provider
// are no-ops so tests that do not exercise the v8 path are unaffected.
func (store *BusObservabilityStore) SetV8RolloutProvider(provider func() V8RolloutSnapshot) {
	if store == nil {
		return
	}
	store.mu.Lock()
	store.v8RolloutProvider = provider
	store.mu.Unlock()
}

// SetSemanticMetricsProvider installs the read-only PV/Storage SemReg view
// supplier used by the existing /metrics renderer. The supplier must neither
// acquire native data nor publish; nil removes the optional semantic section.
func (store *BusObservabilityStore) SetSemanticMetricsProvider(provider func(time.Time) []SemanticMetricsDomain) {
	if store == nil {
		return
	}
	store.mu.Lock()
	store.semanticMetricsProvider = provider
	store.mu.Unlock()
}

func (store *BusObservabilityStore) RenderPrometheus() string {
	if store == nil {
		return ""
	}

	if store.HasOwnedBusSource() {
		return store.renderOwnedPrometheus()
	}

	return store.renderLentPrometheus()
}

func (store *BusObservabilityStore) renderOwnedPrometheus() string {
	store.mu.RLock()
	now := store.now()
	statuses := maps.Clone(store.transportRuntimeStatus)
	semantic := store.semanticMetricsProvider
	adapter := store.adaptermuxDiagProvider
	rollout := store.v8RolloutProvider
	refreshEnergy := store.energyFreshnessMetricsRefresher
	store.mu.RUnlock()

	engine, err := store.owned.source.BusMetrics(store.owned.key)
	if err != nil {
		engine = ""
	}
	if refreshEnergy != nil {
		passiveState := "unavailable"
		if summary := store.owned.summary(); summary != nil && summary.Status.Capability.PassiveState != "" {
			passiveState = summary.Status.Capability.PassiveState
		}
		refreshEnergy(now, passiveState)
	}

	var buffer bytes.Buffer
	writer := newPrometheusWriter(&buffer)
	if semantic != nil {
		writeSemanticMetrics(writer, semantic(now), now)
	}
	writeTransportRuntimeMetrics(writer, statuses, store.busConfigured)
	if adapter != nil {
		writeAdapterDiagnostics(writer, adapter())
	}
	if rollout != nil {
		writeRolloutMetrics(writer, rollout())
	}
	writeEnergyBroadcastMetrics(writer)
	buffer.WriteString(engine)
	return buffer.String()
}

func writeRolloutMetrics(writer *prometheusWriter, v8Rollout V8RolloutSnapshot) {
	writer.writeHelp("helianthus_round9_absorb_entered_total",
		"Count of transactions that entered the legacy pre-v8 round-9 absorb path in helianthus-ebusgo's protocol.Bus. Under the frame-atomic-visibility v8 deployment this counter should stay flat — any growth fires HelianthusRound9FiredUnderProxy and indicates either an upstream regression or a corner case the v8 path does not yet cover (see frame-atomic-visibility-v8 §1.12 / I8).")
	writer.writeType("helianthus_round9_absorb_entered_total", "counter")
	writer.writeCounterSample("helianthus_round9_absorb_entered_total",
		float64(v8Rollout.Round9AbsorbEntered), nil)

	writer.writeHelp("helianthus_payload_aa_auto_syn_absorbed_total",
		"Count of wire SYN bytes the round-9 absorb path consumed during payload-0xAA writes in protocol.Bus. Forensic counter paired with helianthus_round9_absorb_entered_total — ratio gives the per-firing byte cost of the legacy-fallback path.")
	writer.writeType("helianthus_payload_aa_auto_syn_absorbed_total", "counter")
	writer.writeCounterSample("helianthus_payload_aa_auto_syn_absorbed_total",
		float64(v8Rollout.PayloadAaAutoSynAbsorbed), nil)

	writer.writeHelp("helianthus_payload_aa_auto_syn_recovered_total",
		"Count of transactions where the round-9 absorb path's drain successfully recovered to a clean terminator after consuming wire SYNs. Forensic — ratio recovered/entered shows how often the fallback actually rescued the transaction vs hit drain exhaustion.")
	writer.writeType("helianthus_payload_aa_auto_syn_recovered_total", "counter")
	writer.writeCounterSample("helianthus_payload_aa_auto_syn_recovered_total",
		float64(v8Rollout.PayloadAaAutoSynRecovered), nil)

	writer.writeHelp("helianthus_payload_aa_auto_syn_drain_exhausted_total",
		"Count of transactions where the round-9 absorb path exhausted its drain budget without recovering. Forensic — non-zero indicates the round-9 fallback is running but failing to rescue; the transaction will surface as a bus error.")
	writer.writeType("helianthus_payload_aa_auto_syn_drain_exhausted_total", "counter")
	writer.writeCounterSample("helianthus_payload_aa_auto_syn_drain_exhausted_total",
		float64(v8Rollout.PayloadAaAutoSynDrainExhausted), nil)

	writer.writeHelp("helianthus_v8_shadow_would_have_dropped_total",
		"Count of bytes the v8 classifier WOULD have dropped under ModeEnforce but did NOT drop in ModeShadow (frame-atomic-visibility-v8 §4.7 — B3.7 shadow divergence). HelianthusV8ShadowWouldHaveDroppedGrowing alert fires on rate > 0 in shadow mode; operators must assess enforce-mode safety before rolling out. ModeOff and ModeEnforce both report 0 here by design.")
	writer.writeType("helianthus_v8_shadow_would_have_dropped_total", "counter")
	writer.writeCounterSample("helianthus_v8_shadow_would_have_dropped_total",
		float64(v8Rollout.V8ShadowWouldHaveDroppedTotal), nil)
}

func writeEnergyBroadcastMetrics(writer *prometheusWriter) {
	energyStates := []string{"never_seen", "fresh", "warming_up", "stale", "unavailable"}
	// Only emit energy broadcast metrics when at least one broadcast energy
	// value has ever been accepted by the merge store.  Buses without B516
	// energy response broadcasts produce 25 constant-zero series that clutter
	// dashboards.
	energyHasData := readExpvarNamedMapInt("semantic_energy_merges_total", "broadcast") > 0
	if energyHasData {
		writer.writeHelp("energy_broadcast_selectors", "Current energy selector freshness state counts (recomputed at scrape time).")
		writer.writeType("energy_broadcast_selectors", "gauge")
		for _, state := range energyStates {
			writer.writeGaugeSample("energy_broadcast_selectors", float64(readExpvarNamedMapInt("energy_broadcast_selectors", state)), labelMap("state", state))
		}

		writer.writeHelp("energy_broadcast_freshness_transitions_total", "Energy freshness state transitions by selector, including scrape-time recomputation transitions.")
		writer.writeType("energy_broadcast_freshness_transitions_total", "counter")
		for _, from := range energyStates {
			for _, to := range energyStates {
				key := from + "->" + to
				writer.writeCounterSample("energy_broadcast_freshness_transitions_total", float64(readExpvarNamedMapInt("energy_broadcast_freshness_transitions_total", key)), labelMap("from", from, "to", to))
			}
		}
	}
}

func readExpvarInt(value *expvar.Int) int64 {
	if value == nil {
		return 0
	}
	raw, err := strconv.ParseInt(value.String(), 10, 64)
	if err != nil {
		return 0
	}
	return raw
}

func readExpvarMapInt(value *expvar.Map, key string) int64 {
	if value == nil {
		return 0
	}
	var result int64
	value.Do(func(kv expvar.KeyValue) {
		if kv.Key != key {
			return
		}
		raw, err := strconv.ParseInt(kv.Value.String(), 10, 64)
		if err == nil {
			result = raw
		}
	})
	return result
}

func readExpvarNamedMapInt(name, key string) int64 {
	if strings.TrimSpace(name) == "" {
		return 0
	}
	value := expvar.Get(name)
	if value == nil {
		return 0
	}
	mapped, ok := value.(*expvar.Map)
	if !ok {
		return 0
	}
	return readExpvarMapInt(mapped, key)
}
