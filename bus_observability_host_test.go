package ebusgateway

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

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
	evidence, owned := store.OwnedIdentificationEvidence()
	if !owned || evidence.SessionID != "fixture" || len(evidence.Exchanges) != 1 ||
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
	if got, owned := store.OwnedIdentificationEvidence(); !owned || got.SessionID != "" || got.Exchanges != nil {
		t.Fatalf("unavailable identification = %+v, owned = %t", got, owned)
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
