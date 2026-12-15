package main

import (
	"context"
	"sync"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
)

type ownedStartupDiagnostics struct {
	selection startupSourceSelection
	store     *gatewaycore.BusObservabilityStore
	ctx       context.Context

	mu       sync.Mutex
	elapsed  time.Duration
	refresh  *time.Timer
	revision uint64
	delay    time.Duration
}

func newOwnedStartupDiagnostics(selection startupSourceSelection, store *gatewaycore.BusObservabilityStore, ctx context.Context, stability int) *ownedStartupDiagnostics {
	if stability == 0 {
		stability = gatewaycore.StartupAdmissionStateMinStabilitySecondsDefault
	}
	store.SetAdmissionStabilityWindow(gatewaycore.NewAdmissionStabilityWindow(stability))
	return &ownedStartupDiagnostics{selection: selection, store: store, ctx: ctx, delay: time.Duration(stability) * time.Second}
}

func (d *ownedStartupDiagnostics) WarmupStarted(_ int, _ time.Time) {
	d.selection.metrics.MarkPending()
	d.selection.metrics.StartWarmupCycle()
	d.transition("pending", 0, 0, "source_selection_warmup_in_progress")
}

func (d *ownedStartupDiagnostics) SelectionFinished(_ int, provenance, outcome, conflict string, targets int, elapsed time.Duration, at time.Time) {
	d.mu.Lock()
	d.elapsed = elapsed
	d.mu.Unlock()
	d.selection.artifactBuilder.SetPromotedSuspects(targets)
	if conflict == "differs" {
		d.selection.metrics.SetExplicitSourceConflictDetected()
	}
	advisoryUnavailable := provenance == "explicit_validation" && outcome == "unavailable"
	if provenance == "degraded_selection" || provenance == "no_candidate" || advisoryUnavailable {
		d.selection.metrics.MarkDegraded(at)
		d.selection.artifactBuilder.SetDegraded("source_selection_failed")
		_ = d.selection.artifactBuilder.SetSourceSelectionMode("degraded_no_events")
		if advisoryUnavailable {
			d.transition("degraded", 0, 0, "source_selection_failed")
		}
	} else if provenance == "configured_source" || (outcome == "selected" && (provenance == "automatic_warmup" || provenance == "default_policy")) {
		_ = d.selection.artifactBuilder.SetSourceSelectionMode("source_selection")
	}
}

func (d *ownedStartupDiagnostics) transition(phase string, source, companion byte, reason string) {
	// Synchronous admission of an explicit source is independent of the
	// advisory selector. Its notice leaves that selector's diagnostics intact.
	if phase == "active" && reason == "explicit_validate_only" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.revision++
	revision := d.revision
	if d.refresh != nil {
		d.refresh.Stop()
		d.refresh = nil
	}
	if phase == "withdrawn" {
		return
	}
	if !d.store.RecordBusAdmissionTransition(phase, source, companion, reason) && phase != "pending" {
		d.refresh = time.AfterFunc(d.delay, func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.revision == revision && d.ctx.Err() == nil {
				d.store.RecordBusAdmissionTransition(phase, source, companion, reason)
			}
		})
	}
	switch phase {
	case "active":
		d.selection.metrics.MarkActive()
		d.selection.artifactBuilder.SetSourceSelectionActive()
	case "degraded":
		d.selection.metrics.MarkDegraded(time.Now())
		d.selection.artifactBuilder.SetDegraded(reason)
	}
	if !d.selection.overrideSet && source != 0 && phase != "degraded" {
		d.selection.artifactBuilder.SetSourceSelection(source, companion, d.elapsed)
	}
}
