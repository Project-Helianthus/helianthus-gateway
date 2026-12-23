package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

const busViewField = "ebusreg_view_ebusreg_query"

const busStatusSelection = `status {
	last_updated_at transport_class publisher_cadence_sec publisher_cadence_source
	capability { active_supported broadcast_supported endpoint_state passive_available passive_reason
		passive_state passive_supported tap_connected }
	warmup { blocker completed_transactions completion_mode elapsed_seconds required_transactions state }
	timing_quality { active busy passive periodicity }
	degraded { active reasons }
	startup { phase cache_epoch live_epoch reason last_updated_at }
	bus_admission { source_selection { state mode outcome reason selected_source failed_source companion_target
		active_probe { target opcode status } retryable next_action last_successful_source automatic_retry_scheduled
		rejected_candidates { source reason occupancy_state evidence_provenance } } }
	feature_flags { observe_first_enabled passive_state_direct_apply passive_config_direct_apply
		external_write_policy last_updated_at normalizations }
}`

const busSelections = `
	bus_summary { last_updated_at messages { count capacity } periodicity { count capacity } ` + busStatusSelection + `
		counters { periodicity_budget_overflow_total series_budget_overflow_total }
		reconstructor_invalid_src_class_skipped_total reconstructor_prefix_resync_skipped_total }
	bus_messages%s { count capacity ` + busStatusSelection + `
		items { scope family frame_type outcome observed_at source_address target_address request_len response_len } }
	bus_periodicity%s { count capacity ` + busStatusSelection + `
		items { source_bucket target_bucket primary secondary family state last_seen sample_count
			last_interval mean_interval min_interval max_interval } }
	bus_identification_evidence%s { evidence_class decoded qualification notice session_id count
		items { address sequence session_id captured_at request_hex response_hex } }
`

type referenceBusProvider struct {
	graphqlBusObservabilityProviderAdapter
	busReads, identificationReads atomic.Int32
	omitCadence                   bool
}

type recordedBusDocuments struct {
	gatewaycore.OwnedBusReadSource
	capture gatewaycore.BusObservabilitySnapshot
}

func (docs recordedBusDocuments) BusSnapshot(string) ([]byte, error) {
	return json.Marshal(docs.capture)
}

func (docs recordedBusDocuments) BusSummary(string) ([]byte, error) {
	return json.Marshal(docs.capture.Summary)
}

func (docs recordedBusDocuments) BusMessages(string) ([]byte, error) {
	return json.Marshal(docs.capture.Messages)
}

func (docs recordedBusDocuments) BusPeriodicity(string) ([]byte, error) {
	return json.Marshal(docs.capture.Periodicity)
}

func TestCapturedBusAndEnergyProjections(t *testing.T) {
	cfg := gatewaycore.DefaultConfig()
	cfg.TransportConfig.Protocol = gatewaycore.TransportENS
	cfg.BroadcastListen = true
	legacy := gatewaycore.NewBusObservabilityStore(cfg)
	t.Cleanup(func() { _ = legacy.Close() })
	observed := time.Now().UTC().Truncate(time.Second).Add(-5 * time.Second)
	for i, command := range []byte{0x09, 0x24, 0x09} {
		at := observed.Add(time.Duration(i) * time.Second)
		event := testPassiveTransactionEvent(at, 0x10, 0x08, 0xB5, command)
		event.Timing.RequestStart = at.Add(-time.Duration(i+1) * 10 * time.Millisecond)
		legacy.OnPassiveClassifiedEvent(event)
	}
	recorded := legacy.Snapshot()
	owned := gatewaycore.NewOwnedBusObservabilityStore(cfg, recordedBusDocuments{capture: recorded}, heatingInstanceKey)
	t.Cleanup(func() { _ = owned.Close() })

	for _, store := range []*gatewaycore.BusObservabilityStore{legacy, owned} {
		mcpSnapshot := newMCPBusObservabilityProvider(store).Snapshot()
		graphSnapshot := graphQLSnapshotToMCPShape(t, newGraphQLBusObservabilityProvider(store).Snapshot())
		if !reflect.DeepEqual(mcpSnapshot.Messages, graphSnapshot.Messages) ||
			!reflect.DeepEqual(mcpSnapshot.Periodicity, graphSnapshot.Periodicity) ||
			!reflect.DeepEqual(mcpSnapshot.Summary.Busy, graphSnapshot.Summary.Busy) {
			t.Fatalf("bus projections disagree: MCP %+v, GraphQL %+v", mcpSnapshot, graphSnapshot)
		}
	}
	base := newMCPBusObservabilityProvider(legacy).Snapshot()
	candidate := newMCPBusObservabilityProvider(owned).Snapshot()
	if !reflect.DeepEqual(base.Messages, candidate.Messages) ||
		!reflect.DeepEqual(base.Periodicity, candidate.Periodicity) ||
		!reflect.DeepEqual(base.Summary.Busy, candidate.Summary.Busy) {
		t.Fatalf("recorded bus projections disagree: base %+v, candidate %+v", base, candidate)
	}
	if len(base.Messages) != 3 || base.Messages[0].Family != "B509" || base.Messages[1].Family != "B524" ||
		base.Messages[2].Family != "B509" ||
		len(base.Periodicity) != 2 || base.Periodicity[1].LastInterval != "2s" ||
		base.Summary.Busy == nil || base.Summary.Busy.TotalSeconds != 0.06 {
		t.Fatalf("capture lacks the expected order, interval or busy time: %+v", base)
	}

	legacyEnergy, ownedEnergy := graphql.NewLiveSemanticProvider(), graphql.NewLiveSemanticProvider()
	energyObserved := time.Date(2026, time.March, 12, 12, 0, 0, 0, time.UTC)
	ctx, cancel := context.WithTimeout(context.Background(), scriptBound)
	defer cancel()
	_, gateway := connectedEnergySite(t, ctx)
	publishConnectedEnergyFrame(t, gateway, energyObserved)
	select {
	case event := <-gateway.Router.Events():
		legacyEnergy.SetEnergyClock(func() time.Time { return energyObserved })
		if _, accepted := legacyEnergy.ApplyBroadcast(event); !accepted {
			t.Fatal("legacy energy projection declined the synthetic point")
		}
		values := make(map[string]any, len(event.Values))
		for key, value := range event.Values {
			if value.Valid {
				values[key] = value.Value
			}
		}
		sink := heatingDocumentSink{provider: ownedEnergy}
		sink.EnergyClock(func() time.Time { return energyObserved })
		sink.BroadcastAt(event.Plane, values, energyObserved)
	case <-ctx.Done():
		t.Fatal("missing synthetic energy broadcast")
	}
	for _, provider := range []*graphql.LiveSemanticProvider{legacyEnergy, ownedEnergy} {
		provider.SetEnergyClock(func() time.Time { return energyObserved.Add(15 * time.Second) })
	}
	if !reflect.DeepEqual(legacyEnergy.EnergyTotals(), ownedEnergy.EnergyTotals()) {
		t.Fatalf("GraphQL energy differs: base %+v, candidate %+v", legacyEnergy.EnergyTotals(), ownedEnergy.EnergyTotals())
	}
	want := newMCPSemanticProvider(legacyEnergy).EnergyTotals()
	got := newMCPSemanticProvider(ownedEnergy).EnergyTotals()
	if !reflect.DeepEqual(want, got) || got == nil || got.Gas.Climate.Today != 12.5 || got.Gas.Climate.TodayMeta.AgeSeconds != 15 {
		t.Fatalf("MCP energy differs: base %+v, candidate %+v", want, got)
	}
}

func (provider *referenceBusProvider) Snapshot() graphql.BusObservabilitySnapshot {
	provider.busReads.Add(1)
	snapshot := provider.graphqlBusObservabilityProviderAdapter.Snapshot()
	if provider.omitCadence {
		snapshot.Summary.Status.PublisherCadenceSec = 0
		snapshot.Summary.Status.PublisherCadenceSource = ""
	}
	return snapshot
}

func (provider *referenceBusProvider) IdentificationEvidence() graphql.IdentificationEvidenceSnapshot {
	provider.identificationReads.Add(1)
	return provider.graphqlBusObservabilityProviderAdapter.IdentificationEvidence()
}

// newReferenceCollector chains the gateway's former collector on cfg. It is the
// independent reference for the observations of an owning instance; no
// production composition installs it.
func newReferenceCollector(t *testing.T, cfg *gatewaycore.Config) (*gatewaycore.BusObservabilityStore, *gatewaycore.ActivePassiveDeduplicator) {
	t.Helper()
	observer := &referenceWatchObserver{primary: cfg.WatchObserver}
	observerCfg := *cfg
	observerCfg.WatchObserver = observer
	var deduplicator *gatewaycore.ActivePassiveDeduplicator
	if cfg.BroadcastListen {
		created, err := gatewaycore.NewActivePassiveDeduplicator(*cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = created.Close() })
		deduplicator, observer.fallback, observerCfg.LocalAddressSnapshotter = created, created, created
	}
	store := gatewaycore.NewBusObservabilityStore(observerCfg)
	t.Cleanup(func() { _ = store.Close() })
	evidence := gatewaycore.NewIdentificationEvidenceStore(nil)
	store.SetLentIdentificationEvidence(evidence)
	cfg.BusConfig.Observer = gatewaycore.ChainBusObservers(gatewaycore.ChainBusObservers(cfg.BusConfig.Observer, store), evidence)
	if deduplicator != nil {
		cfg.BusConfig.Observer = gatewaycore.ChainBusObservers(cfg.BusConfig.Observer, deduplicator)
	}
	cfg.WatchObserver, cfg.WatchEfficiencyObserver = observer, store
	return store, deduplicator
}

type referenceWatchObserver struct {
	primary, fallback gatewaycore.WatchObserver
}

func (observer *referenceWatchObserver) Observe(key gatewaycore.WatchKey) gatewaycore.WatchObservation {
	miss := gatewaycore.WatchObservation{State: gatewaycore.WatchObservationStateCatalogMiss}
	if key == nil {
		return miss
	}
	for _, candidate := range []gatewaycore.WatchObserver{observer.primary, observer.fallback} {
		if candidate == nil {
			continue
		}
		if observation := candidate.Observe(key); observation.State != miss.State {
			return observation
		}
	}
	return miss
}

// The status block of the view is the host's own: absent parts stay absent, and
// a stabilized admission is not replaced by one unstable observation.
func TestBusViewAnswersTheHostStatus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	t.Cleanup(cancel)
	site := newOwnedBusSite(t, ctx)
	cfg := gatewaycore.DefaultConfig()
	cfg.TransportConfig.Protocol = gatewaycore.TransportENS
	cfg.BroadcastListen = true
	cfg.SemanticStateInterval = 7 * time.Minute

	store := gatewaycore.NewBusObservabilityStore(cfg)
	t.Cleanup(func() { _ = store.Close() })
	provider := &referenceBusProvider{
		graphqlBusObservabilityProviderAdapter: graphqlBusObservabilityProviderAdapter{store: store},
		omitCadence:                            true,
	}
	handler := newBusViewHandler(t, site.host, provider)
	read := func() map[string]any {
		t.Helper()
		busReads, evidenceReads := provider.busReads.Load(), provider.identificationReads.Load()
		data := queryBusView(t, ctx, handler, fmt.Sprintf(busSelections, "", "", ""))
		// One read of both providers opens the observation and one closes it.
		if buses, identities := provider.busReads.Load()-busReads, provider.identificationReads.Load()-evidenceReads; buses != 2 || identities != 2 {
			t.Fatalf("provider calls per request = (%d, %d), want (2, 2)", buses, identities)
		}
		status := data["bus_summary"].(map[string]any)["status"].(map[string]any)
		for _, list := range []string{"bus_messages", "bus_periodicity"} {
			if got := data[list].(map[string]any)["status"]; !reflect.DeepEqual(got, status) {
				t.Fatalf("%s status %v differs from the summary status %v", list, got, status)
			}
		}
		return status
	}

	status := read()
	if status["publisher_cadence_sec"] != float64(0) || status["publisher_cadence_source"] != "" ||
		status["bus_admission"] != nil || status["startup"] != nil {
		t.Fatalf("missing status fields were synthesized: %v", status)
	}

	at := *store.Snapshot().Summary.LastUpdatedAt
	store.SetAdmissionStabilityWindow(gatewaycore.NewAdmissionStabilityWindow(0))
	if store.RecordBusAdmissionTransition("active", 0x7f, 0x08, "active_probe_passed") ||
		!store.RecordBusAdmissionTransition("active", 0x7f, 0x08, "active_probe_passed") {
		t.Fatal("fixture did not stabilize admission on the second observation")
	}
	store.SetStartupSurfaceProvider(func() *gatewaycore.BusObservabilityStartup {
		return &gatewaycore.BusObservabilityStartup{Phase: "LIVE_READY", CacheEpoch: 17, LiveEpoch: 29, LastUpdatedAt: &at}
	})
	provider.omitCadence = false
	status = read()
	startup := status["startup"].(map[string]any)
	admission := status["bus_admission"].(map[string]any)["source_selection"].(map[string]any)
	if status["publisher_cadence_sec"] != float64(420) || status["publisher_cadence_source"] != "config.semantic_state_interval" ||
		startup["phase"] != "LIVE_READY" || startup["cache_epoch"] != "17" || startup["live_epoch"] != "29" ||
		admission["state"] != "active" || admission["selected_source"] != float64(0x7f) || admission["companion_target"] != float64(0x08) {
		t.Fatalf("host startup, cadence or admission missing: %v", status)
	}

	store.RecordBusAdmissionTransition("degraded", 0x7f, 0x08, "operator_action_required")
	if got := read()["bus_admission"]; !reflect.DeepEqual(got, status["bus_admission"]) {
		t.Fatalf("unstable admission replaced the host's stabilized observation: %v", got)
	}
}

// newBusViewHandler serves GraphQL for the running host. provider is what the
// host observes on the bus.
func newBusViewHandler(t *testing.T, host *gatewayHost, provider graphql.BusObservabilityProvider) http.Handler {
	t.Helper()
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	builder := graphql.NewBuilder(emptyMCPRegistry{}, nil)
	builder.SetBusObservabilityProvider(provider)
	handler, _, _, err := newHTTPControlPlaneGraphQLHandlers(builder, graphql.NewBroadcastHub(nil), func() (mcp.Registry, mcp.Invoker) {
		return emptyMCPRegistry{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

// queryBusView answers the selections from the view of the primary instance.
func queryBusView(t *testing.T, ctx context.Context, handler http.Handler, selections string) map[string]any {
	t.Helper()
	data, issues := runBusQuery(t, ctx, handler, "{ owned: "+busViewField+`(instance: "primary") { `+selections+" } }")
	owned, ok := data["owned"].(map[string]any)
	if len(issues) != 0 || !ok {
		t.Fatalf("view request = %v, errors %s", data, issues)
	}
	return owned
}

func runBusQuery(t *testing.T, ctx context.Context, handler http.Handler, query string) (map[string]any, []json.RawMessage) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"query": query})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var result struct {
		Data   map[string]any
		Errors []json.RawMessage
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("GraphQL status %d, parse error %v, body %s", rec.Code, err, rec.Body.String())
	}
	return result.Data, result.Errors
}

func checkBusListCounts(t *testing.T, data map[string]any, limit, messages, periodicity, identification int) {
	t.Helper()
	for _, list := range []struct {
		name  string
		count int
	}{
		{"bus_messages", messages}, {"bus_periodicity", periodicity}, {"bus_identification_evidence", identification},
	} {
		payload := data[list.name].(map[string]any)
		length := list.count
		if limit > 0 {
			length = min(length, limit)
		}
		if payload["count"] != float64(list.count) || len(payload["items"].([]any)) != length {
			t.Fatalf("%s count or projected rows changed: %v", list.name, payload)
		}
	}
}
