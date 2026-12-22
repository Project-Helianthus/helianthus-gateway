package main

import (
	"context"
	"maps"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
)

func TestOwnedStartupDiagnosticsRecordObservedSelection(t *testing.T) {
	metrics := gatewaycore.NewStartupSourceSelectionMetrics()
	artifact := gatewaycore.NewSourceSelectionArtifactBuilder("enh")
	cfg := rccOwnedConfig()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := newOwnedHeatingObservability(cfg, &recordedBusDocuments{})
	t.Cleanup(func() { _ = store.Close() })
	diagnostics := newOwnedStartupDiagnostics(
		startupSourceSelection{metrics: metrics, artifactBuilder: artifact},
		store, ctx, 1,
	)
	at := time.Unix(1, 2000000)
	diagnostics.WarmupStarted(1, at)
	diagnostics.SelectionFinished(1, "automatic_warmup", "selected", "agreement", 3, 1400*time.Millisecond, at)
	if metrics.WarmupCyclesTotal.Value() != 1 || metrics.ExplicitSourceConflictDetected.Value() != 0 || metrics.State.Value() != 0 {
		t.Fatal("warmup or matching advisory check changed its metrics")
	}
	diagnostics.transition("active", 0x31, 0x36, "active_probe_passed")
	view, _, err := artifact.Emit()
	if err != nil {
		t.Fatal(err)
	}
	if view.Admission.State != "active" || view.Admission.Source != 0x31 || view.Admission.CompanionTarget != 0x36 ||
		view.Admission.WarmupDurationS != 1.4 || view.Admission.SourceSelection.Mode != "source_selection" ||
		view.Discovery.PromotedSuspectsWithoutIdentity != 3 || metrics.State.Value() != 1 {
		t.Fatalf("active selection artifact: %+v", view)
	}

	diagnostics.WarmupStarted(2, at)
	diagnostics.SelectionFinished(2, "no_candidate", "degraded", "differs", 0, 900*time.Millisecond, at)
	diagnostics.transition("degraded", 0, 0, "source_selection_failed")
	view, _, err = artifact.Emit()
	if err != nil {
		t.Fatal(err)
	}
	if view.Admission.State != "degraded" || view.Admission.ReasonIfDegraded != "source_selection_failed" ||
		view.Admission.SourceSelection.Mode != "degraded_no_events" || view.Discovery.PromotedSuspectsWithoutIdentity != 0 {
		t.Fatalf("degraded selection artifact: %+v", view)
	}
	if metrics.WarmupCyclesTotal.Value() != 2 || metrics.DegradedTotal.Value() != 1 ||
		metrics.DegradedSinceMs.Value() != at.UnixMilli() || metrics.ExplicitSourceConflictDetected.Value() != 1 {
		t.Fatal("degradation was double counted, lost its observed time, or hid the advisory conflict")
	}
}

func TestOwnedStartupDiagnosticsKeepsExplicitSourceOutsideProbeOverlay(t *testing.T) {
	cfg := rccOwnedConfig()
	store := newOwnedHeatingObservability(cfg, &recordedBusDocuments{})
	t.Cleanup(func() { _ = store.Close() })
	metrics := gatewaycore.NewStartupSourceSelectionMetrics()
	artifact := gatewaycore.NewSourceSelectionArtifactBuilder("enh")
	artifact.SetExplicitSource(0x31)
	diagnostics := newOwnedStartupDiagnostics(startupSourceSelection{
		metrics: metrics, artifactBuilder: artifact, overrideSet: true,
	}, store, context.Background(), 1)
	diagnostics.transition("active", 0x31, 0x36, "explicit_validate_only")
	if status := store.Snapshot().Summary.Status.BusAdmission; status != nil {
		t.Fatalf("probe admission overlay for a configured override: %+v", status)
	}
	view, _, err := artifact.Emit()
	if err != nil {
		t.Fatal(err)
	}
	if view.Admission.Source != 0x31 || metrics.State.Value() != 0 {
		t.Fatalf("override diagnostics changed: admission=%+v selection_state=%d", view.Admission, metrics.State.Value())
	}

	at := time.Unix(2, 0)
	diagnostics.WarmupStarted(1, at.Add(-time.Second))
	diagnostics.SelectionFinished(1, "explicit_validation", "unavailable", "unavailable", 0, time.Second, at)
	diagnostics.transition("active", 0x31, 0x36, "explicit_validate_only")
	m06Wait(t, func() bool {
		admission := store.Snapshot().Summary.Status.BusAdmission
		return admission != nil && admission.State == "degraded" && admission.Reason == "source_selection_failed"
	})
	view, _, err = artifact.Emit()
	if err != nil {
		t.Fatal(err)
	}
	if view.Admission.Source != 0x31 || view.Admission.State != "degraded" || metrics.DegradedSinceMs.Value() != at.UnixMilli() {
		t.Fatalf("advisory failure diagnostics changed: admission=%+v degraded_since_ms=%d", view.Admission, metrics.DegradedSinceMs.Value())
	}
}

func TestOwnedStartupArtifactCountsObservedBaselineAddresses(t *testing.T) {
	source := &recordedBusDocuments{}
	store := newOwnedHeatingObservability(rccOwnedConfig(), source)
	t.Cleanup(func() { _ = store.Close() })
	artifact := gatewaycore.NewSourceSelectionArtifactBuilder("enh")
	wireSourceSelectionBaselineEvidence(artifact, store)

	before, _, err := artifact.Emit()
	if err != nil {
		t.Fatal(err)
	}
	empty := map[string]int{"04": 0, "08": 0, "15": 0, "26": 0, "EC": 0, "F6": 0}
	if got := before.Discovery.PerBaselineAddressEvidenceCounts; !maps.Equal(got, empty) {
		t.Fatalf("baseline counts before traffic = %v; want %v", got, empty)
	}

	source.capture.Messages = []gatewaycore.BusMessageRecord{
		{Source: 0x08, Target: 0x15},
		{Source: 0x26, Target: 0x08},
		{Source: 0x20, Target: 0x21},
	}
	after, _, err := artifact.Emit()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"04": 0, "08": 2, "15": 1, "26": 1, "EC": 0, "F6": 0}
	if got := after.Discovery.PerBaselineAddressEvidenceCounts; !maps.Equal(got, want) {
		t.Fatalf("baseline counts after traffic = %v; want %v", got, want)
	}
}
