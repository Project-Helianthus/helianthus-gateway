package ebusgateway

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func testBusObservabilityRoutes(t *testing.T, run func(*testing.T, *BusObservabilityStore)) {
	t.Helper()
	now := time.Unix(1_700_000_000, 0)
	cfg := DefaultConfig()
	routes := []struct {
		name string
		open func() *BusObservabilityStore
	}{
		{"owned", func() *BusObservabilityStore {
			source := &busReadFixture{
				snapshot: []byte(`{"summary":{"status":{"degraded":{"active":false}}}}`),
			}
			return NewOwnedBusObservabilityStore(cfg, source, "fixture")
		}},
	}
	for _, route := range routes {
		t.Run(route.name, func(t *testing.T) {
			store := route.open()
			store.now = func() time.Time { return now }
			run(t, store)
		})
	}
}

// An empty hold reason leaves the summary and the metrics byte-identical to
// the same store without a hold provider.
func TestBusObservabilityActiveArbitrationHoldEmptyReasonLeavesSummaryUnchanged(t *testing.T) {
	testBusObservabilityRoutes(t, func(t *testing.T, store *BusObservabilityStore) {
		want, err := json.Marshal(store.Snapshot().Summary)
		if err != nil {
			t.Fatal(err)
		}
		wantMetrics := store.RenderPrometheus()
		store.SetActiveArbitrationHoldProvider(func() string { return "" })
		got, err := json.Marshal(store.Snapshot().Summary)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Fatalf("summary changed by an empty hold reason:\n got %s\nwant %s", got, want)
		}
		if store.RenderPrometheus() != wantMetrics {
			t.Fatal("metrics changed by an empty hold reason")
		}
	})
}

// The reason adapter_out_of_step makes the summary degraded with that reason.
func TestBusObservabilityActiveArbitrationHoldReasonDegradesSummary(t *testing.T) {
	testBusObservabilityRoutes(t, func(t *testing.T, store *BusObservabilityStore) {
		before := store.Snapshot().Summary.Status.Degraded.Reasons
		store.SetActiveArbitrationHoldProvider(func() string { return "adapter_out_of_step" })
		degraded := store.Snapshot().Summary.Status.Degraded
		want := append(append([]string(nil), before...), "adapter_out_of_step")
		if !degraded.Active || !reflect.DeepEqual(degraded.Reasons, want) {
			t.Fatalf("degraded = %+v, want active with reasons %v", degraded, want)
		}
	})
}
