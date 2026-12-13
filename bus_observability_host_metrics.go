package ebusgateway

import (
	"bytes"
	"maps"
)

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
