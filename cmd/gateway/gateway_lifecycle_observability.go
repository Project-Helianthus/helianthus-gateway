package main

import (
	"context"
	"expvar"
	"fmt"
	"log"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

// The lifecycle composition owns the startup source-selection setup and the
// bus-observability providers through the functions below. runGatewayLifecycle
// calls each of them at the point where its statements are required, so the
// order of logs, metrics, provider installation and artifact emission is the
// order of those calls.

// startupSourceSelectionArtifactPath is the file the startup source-selection
// artifact is written to, once after the startup delay and once at shutdown.
const startupSourceSelectionArtifactPath = "/tmp/helianthus-source-selection-artifact.json"

// startupSourceSelection carries the startup source-selection values that the
// lifecycle and its admitted generations read.
type startupSourceSelection struct {
	admissionPath   gatewaycore.TransportAdmissionPath
	metrics         *gatewaycore.StartupSourceSelectionMetrics
	artifactBuilder *gatewaycore.SourceSelectionArtifactBuilder
	overrideSet     bool
	overrideSource  byte
}

// composeStartupSourceSelection resolves the admission path, records the explicit
// source override and prepares the source-selection artifact builder. The
// owning driver instance logs the selection.
//
// ResolveAdmissionPath centralises the adapter-direct to source-selection
// special case so every classifier call site agrees on the dispatch.
// Adapter-direct multiplexer mode always wraps a source-selection-capable
// underlying transport (ENH/ENS), so the source-address selector runs through
// the shared PassiveTransactionReconstructor regardless of multiplexer
// presence.
func composeStartupSourceSelection(cfg gatewaycore.Config) (startupSourceSelection, error) {
	var selection startupSourceSelection
	admissionPath, _ := gatewaycore.ResolveAdmissionPath(cfg.TransportConfig.Protocol)
	metrics := gatewaycore.GetOrInitStartupSourceSelectionMetrics()
	artifactBuilder := gatewaycore.NewSourceSelectionArtifactBuilder(string(cfg.TransportConfig.Protocol))
	if err := artifactBuilder.SetSourceSelectionMode("degraded_no_events"); err != nil {
		return selection, fmt.Errorf("set startup source-selection mode: %w", err)
	}
	overrideSet := admissionPath == gatewaycore.TransportAdmissionSourceSelectionCapable && cfg.StartupSource.Source != nil
	overrideSource := byte(0x00)
	if overrideSet {
		overrideSource = *cfg.StartupSource.Source
		metrics.SetExplicitSourceActive(true)
		metrics.RecordExplicitValidateOnly()
		artifactBuilder.SetExplicitSource(overrideSource)
		if err := artifactBuilder.SetSourceSelectionMode("explicit_validate_only"); err != nil {
			return selection, fmt.Errorf("set explicit source-selection mode: %w", err)
		}
		// Exact source is configured: state immediately becomes "active" because
		// the explicit source is in use from the first active frame. The selector
		// may still run advisory-only under Validate=true but does not gate.
		artifactBuilder.SetActiveExplicitSource(overrideSource)
	} else {
		metrics.SetExplicitSourceActive(false)
	}
	selection = startupSourceSelection{
		admissionPath:   admissionPath,
		metrics:         metrics,
		artifactBuilder: artifactBuilder,
		overrideSet:     overrideSet,
		overrideSource:  overrideSource,
	}
	return selection, nil
}

// startArtifactEmission writes the artifact once, 60 seconds after startup,
// unless the process context ends first.
func (selection startupSourceSelection) startArtifactEmission(ctx context.Context) {
	artifactBuilder := selection.artifactBuilder
	go func() {
		timer := time.NewTimer(60 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := artifactBuilder.EmitToFile(startupSourceSelectionArtifactPath); err != nil {
				log.Printf("startup source selection artifact emit: %v", err)
			}
		}
	}()
}

// emitFinalArtifact writes the artifact at shutdown.
func (selection startupSourceSelection) emitFinalArtifact() {
	if err := selection.artifactBuilder.EmitToFile(startupSourceSelectionArtifactPath); err != nil {
		log.Printf("startup source selection artifact emit: %v", err)
	}
}

// wireSemanticMetricsProvider installs the SemReg metrics provider before the
// HTTP control plane starts when a Modbus, Growatt or EVSE domain is
// configured. The callback reaches only immutable SemReg current views; it
// cannot invoke the Growatt observe/publish path or any native transport
// operation.
func wireSemanticMetricsProvider(busObservability *gatewaycore.BusObservabilityStore, cfg gatewaycore.Config, bindings *managedSidecarBindings, teslaHSCRetained *teslaHSCRetainedOwner) {
	if busObservability != nil && (cfg.ModbusTCPConfig.Enabled || cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled || cfg.PrometheusEVSEEnabled) {
		busObservability.SetSemanticMetricsProvider(func(at time.Time) []gatewaycore.SemanticMetricsDomain {
			// The Tesla owner supplies only its detached retained publication. It
			// cannot acquire, publish, or execute a native operation from a scrape.
			return bindings.semanticMetrics(cfg, teslaHSCRetained, at)
		})
	}
}

// wireAdaptermuxDiagnosticProviders exposes the adapter multiplexer
// diagnostic snapshot, the arbitration hold and the escape-pair failure
// counters of the instance key through the bus observability Prometheus
// surface. The caller installs them on an adapter-direct transport only;
// without them the ebus_adaptermux_syn_seen_* metrics are absent.
func wireAdaptermuxDiagnosticProviders(busObservability *gatewaycore.BusObservabilityStore, key string) {
	diagnostics := currentOwnedAdapterView(key, heatingFactory().AdapterDiagnostics)
	busObservability.SetActiveArbitrationHoldProvider(func() string {
		if view, ok := diagnostics(); ok {
			return view.ActiveArbitrationHoldReason()
		}
		return ""
	})
	busObservability.SetAdaptermuxDiagProvider(func() gatewaycore.AdaptermuxDiagSnapshot {
		view, ok := diagnostics()
		if !ok {
			return gatewaycore.AdaptermuxDiagSnapshot{InactiveReasonCounts: map[string]uint64{}}
		}
		s := view.CumulativeActiveTxnSnapshot()
		return gatewaycore.AdaptermuxDiagSnapshot{
			SynSuppressedPreEcho:               s.SynSuppressedPreEcho,
			SynSeenDuringGrantWindow:           s.SynSeenDuringGrantWindow,
			SynSeenWhileInterWriteEmpty:        s.SynSeenWhileInterWriteEmpty,
			SynSeenAfterTransportWindowExpired: s.SynSeenAfterTransportWindowExpired,
			SynSuppressedBetweenWrites:         s.SynSuppressedBetweenWrites,
			InactiveReasonCounts:               s.InactiveReasonCounts,
			StaleActiveBytesDiscarded:          s.StaleActiveBytesDiscarded,
			InterWriteDrainTotal:               s.InterWriteDrainTotal,
			ForeignInitiatorReleases:           s.ForeignInitiatorReleases,
			EscapePairLeadFailures:             s.EscapePairLeadFailures,
			EscapePairSuffixFailures:           s.EscapePairSuffixFailures,
			ActiveArbitrationHeld:              view.ActiveArbitrationHoldReason() != "",
		}
	})
	busObservability.SetEscapePairFailureGenerationProvider(func() (uint64, uint64, uint64) {
		if view, ok := diagnostics(); ok {
			return view.LiveEscapePairFailures()
		}
		return 0, 0, 0
	})
}

// A planned key keeps its diagnostics view while its instance is stopped.
func currentOwnedAdapterView[View any](key string, lookup func(string) (View, error)) func() (View, bool) {
	return func() (View, bool) {
		view, err := lookup(key)
		return view, err == nil
	}
}

// wireV8RolloutObservability publishes the four bus rollout counters and the
// classifier shadow-mode counter of the instance key on the Prometheus surface
// and on /debug/vars, and installs its reader for /debug/v8/admin-events. The
// counters are published on every transport; without a planned instance they
// read 0 and the admin-events response stays empty while the HTTP contract is
// preserved.
func wireV8RolloutObservability(busObservability *gatewaycore.BusObservabilityStore, key string) {
	if busObservability == nil {
		return
	}
	diagnostics := currentOwnedAdapterView(key, heatingFactory().AdapterDiagnostics)
	wireV8AdminEvents(key)
	publishV8Rollout(busObservability, func() gatewaycore.V8RolloutSnapshot {
		view, ok := diagnostics()
		if !ok {
			return gatewaycore.V8RolloutSnapshot{}
		}
		totals := view.BusRolloutTotals()
		return gatewaycore.V8RolloutSnapshot{
			Round9AbsorbEntered:            totals.Round9AbsorbEntered,
			PayloadAaAutoSynAbsorbed:       totals.PayloadAaAutoSynAbsorbed,
			PayloadAaAutoSynRecovered:      totals.PayloadAaAutoSynRecovered,
			PayloadAaAutoSynDrainExhausted: totals.PayloadAaAutoSynDrainExhausted,
			V8ShadowWouldHaveDroppedTotal:  view.V8ShadowWouldHaveDroppedTotal(),
		}
	})
}

func publishV8Rollout(busObservability *gatewaycore.BusObservabilityStore, read func() gatewaycore.V8RolloutSnapshot) {
	busObservability.SetV8RolloutProvider(read)
	v8RolloutExpvarCurrent.Store(&v8RolloutExpvarSource{read: read})
	publishV8RolloutExpvarsOnce()
}

// publishV8RolloutExpvarsOnce registers the /debug/vars rollout counters on
// the first call of the process.
func publishV8RolloutExpvarsOnce() {
	v8RolloutExpvarPublishOnce.Do(func() {
		for _, counter := range []struct {
			name  string
			value func(gatewaycore.V8RolloutSnapshot) uint64
		}{
			{"helianthus_round9_absorb_entered_total", func(s gatewaycore.V8RolloutSnapshot) uint64 { return s.Round9AbsorbEntered }},
			{"helianthus_payload_aa_auto_syn_absorbed_total", func(s gatewaycore.V8RolloutSnapshot) uint64 { return s.PayloadAaAutoSynAbsorbed }},
			{"helianthus_payload_aa_auto_syn_recovered_total", func(s gatewaycore.V8RolloutSnapshot) uint64 { return s.PayloadAaAutoSynRecovered }},
			{"helianthus_payload_aa_auto_syn_drain_exhausted_total", func(s gatewaycore.V8RolloutSnapshot) uint64 { return s.PayloadAaAutoSynDrainExhausted }},
			{"helianthus_v8_shadow_would_have_dropped_total", func(s gatewaycore.V8RolloutSnapshot) uint64 { return s.V8ShadowWouldHaveDroppedTotal }},
		} {
			expvar.Publish(counter.name, expvar.Func(func() any {
				if src := v8RolloutExpvarCurrent.Load(); src != nil {
					return counter.value(src.read())
				}
				return uint64(0)
			}))
		}
	})
}

// wireSourceSelectionBaselineEvidence lets the artifact emitter fill
// per_baseline_address_evidence_counts at emit time from the bus
// observability recent messages, counting each baseline address as source or
// target.
func wireSourceSelectionBaselineEvidence(artifactBuilder *gatewaycore.SourceSelectionArtifactBuilder, busObservability *gatewaycore.BusObservabilityStore) {
	if busObservability != nil {
		artifactBuilder.SetBaselineEvidenceProvider(func() map[string]int {
			counts := make(map[string]int)
			for _, addr := range gatewaycore.VaillantBaselineTopologySeed {
				counts[fmt.Sprintf("%02X", addr)] = 0
			}
			// 1024 is the default observe-first capacity, large enough to
			// capture passive traffic to every baseline address on a healthy
			// bus.
			for _, msg := range busObservability.RecentMessages(1024) {
				srcKey := fmt.Sprintf("%02X", msg.Source)
				if _, ok := counts[srcKey]; ok {
					counts[srcKey]++
				}
				tgtKey := fmt.Sprintf("%02X", msg.Target)
				if _, ok := counts[tgtKey]; ok {
					counts[tgtKey]++
				}
			}
			return counts
		})
	}
}

// wireSemanticStartupObservability connects the semantic provider and the bus
// observability store: the startup surface, the energy passive state and the
// energy freshness metrics.
func wireSemanticStartupObservability(busObservability *gatewaycore.BusObservabilityStore, semanticRuntime *graphql.SemanticRuntime) {
	if busObservability != nil && semanticRuntime.Provider() != nil {
		busObservability.SetStartupSurfaceProvider(func() *gatewaycore.BusObservabilityStartup {
			return semanticStartupSurface(semanticRuntime.Provider())
		})
		semanticRuntime.Provider().SetEnergyPassiveStateProvider(func() string {
			snapshot := busObservability.Snapshot()
			return snapshot.Summary.Status.Capability.PassiveState
		})
		busObservability.SetEnergyFreshnessMetricsRefresher(func(now time.Time, passiveState string) {
			semanticRuntime.Provider().RefreshEnergyFreshnessMetrics(now, passiveState)
		})
	}
}
