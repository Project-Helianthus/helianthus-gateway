package main

import (
	"context"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// TestHostServesValuesAfterFortyRestarts: every start of the composed host over
// one state directory begins a new source epoch of the same asset. After each of
// 40 restarts the host serves every value that the instance published in that
// run, under the same asset.
func TestHostServesValuesAfterFortyRestarts(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "runtime.json")
	var asset semreg.AssetID
	var facts int
	for restart := range 41 { // the first start and 40 restarts
		served, count := restartedHostValues(t, statePath, restart)
		if restart == 0 {
			asset, facts = served, count
		} else if served != asset || count != facts {
			t.Fatalf("restart %d serves %d values of asset %q; the first start served %d of %q", restart, count, served, facts, asset)
		}
	}
}

// restartedHostValues opens the composed host, reads the asset and counts the
// available values that were received since this call began, and closes the
// host. The synthetic driver of the hosted settings publishes at each start.
func restartedHostValues(t *testing.T, statePath string, restart int) (semreg.AssetID, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	begun := time.Now().UnixNano()
	settings := &settingsDriver{}
	host, err := openGatewayHost(ctx, statePath, []gatewayHostInstance{
		{Kind: string(settingsDriverKind), Instance: string(settingsInstance), Enabled: true},
	}, settings)
	if err != nil {
		t.Fatalf("restart %d: open: %v", restart, err)
	}
	defer func() {
		if err := host.Close(context.Background()); err != nil {
			t.Fatalf("restart %d: close: %v", restart, err)
		}
	}()
	if err := host.Start(ctx); err != nil {
		t.Fatalf("restart %d: start: %v", restart, err)
	}
	ref := life.Ref{Driver: settingsDriverKind, Instance: settingsInstance}
	if status := waitForGatewayHostSettled(t, ctx, host, ref); status.ObservedState != life.ObservedRunning {
		settings.mu.Lock()
		defer settings.mu.Unlock()
		t.Fatalf("restart %d: the instance is %s: %v", restart, status.ObservedState, settings.failure)
	}

	currents, err := hostSemanticCurrents(ctx, host.site.Tree(), registryPack("helianthus.pack.thermal"), time.Now)
	if err != nil || len(currents) != 1 {
		t.Fatalf("restart %d: %d publications, read error %v", restart, len(currents), err)
	}
	available := map[semreg.CandidateID]bool{}
	for _, fact := range currents[0].Evaluation.Facts {
		available[fact.CandidateID] = fact.EffectiveAvailability == semreg.AvailabilityAvailable
	}
	count := 0
	for _, envelope := range currents[0].Snapshot.Facts {
		for _, candidate := range envelope.Candidates {
			received, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
			if err != nil {
				t.Fatalf("restart %d: %v", restart, err)
			}
			if candidate.Value != nil && available[candidate.CandidateID] && received >= begun {
				count++
			}
		}
	}
	if count == 0 || count != len(currents[0].Snapshot.Facts) {
		t.Fatalf("restart %d: %d of %d values are available and of this run", restart, count, len(currents[0].Snapshot.Facts))
	}
	return currents[0].Snapshot.AssetID, count
}
