package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
)

const lentBusView = "ebusreg_view_ebusreg_query"

const lentBusStatus = `status {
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

const lentBusSelections = `
	bus_summary { last_updated_at messages { count capacity } periodicity { count capacity } ` + lentBusStatus + `
		counters { periodicity_budget_overflow_total series_budget_overflow_total }
		reconstructor_invalid_src_class_skipped_total reconstructor_prefix_resync_skipped_total }
	bus_messages%s { count capacity ` + lentBusStatus + `
		items { scope family frame_type outcome observed_at source_address target_address request_len response_len } }
	bus_periodicity%s { count capacity ` + lentBusStatus + `
		items { source_bucket target_bucket primary secondary family state last_seen sample_count
			last_interval mean_interval min_interval max_interval } }
	bus_identification_evidence%s { evidence_class decoded qualification notice session_id count
		items { address sequence session_id captured_at request_hex response_hex } }
`

type lentBusParityProvider struct {
	graphqlBusObservabilityProviderAdapter
	busReads, identificationReads atomic.Int32
	lastBus                       atomic.Pointer[graphql.BusObservabilitySnapshot]
	lastIdentification            atomic.Pointer[graphql.IdentificationEvidenceSnapshot]
	omitCadence                   bool
	afterCapture                  func()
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

func (provider *lentBusParityProvider) Snapshot() graphql.BusObservabilitySnapshot {
	provider.busReads.Add(1)
	snapshot := provider.graphqlBusObservabilityProviderAdapter.Snapshot()
	if provider.omitCadence {
		snapshot.Summary.Status.PublisherCadenceSec = 0
		snapshot.Summary.Status.PublisherCadenceSource = ""
	}
	provider.lastBus.Store(&snapshot)
	return snapshot
}

func (provider *lentBusParityProvider) IdentificationEvidence() graphql.IdentificationEvidenceSnapshot {
	provider.identificationReads.Add(1)
	snapshot := provider.graphqlBusObservabilityProviderAdapter.IdentificationEvidence()
	provider.lastIdentification.Store(&snapshot)
	if provider.afterCapture != nil {
		provider.afterCapture()
	}
	return snapshot
}

func TestGatewayLentBusViewParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	t.Cleanup(cancel)
	cfg := gatewaycore.DefaultConfig()
	cfg.Transport = newIssue851BlockingRawTransport()
	cfg.TransportConfig.Protocol = gatewaycore.TransportENS
	cfg.BroadcastListen = true
	cfg.ScanOnStart = false
	cfg.SemanticCachePath = ""
	cfg.SemanticStateInterval = 7 * time.Minute
	cfg.ObserveFirstRecentMessageCapacity = 8
	cfg.ObserveFirstPeriodicityCapacity = 4
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime.json")
	gateway, err := gatewaycore.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gateway.Close() })
	gateway.Start(ctx)

	store := gatewaycore.NewBusObservabilityStore(cfg)
	t.Cleanup(func() { _ = store.Close() })
	emptyEvidence := gatewaycore.NewIdentificationEvidenceStore(nil)
	previousEvidence := currentIdentificationEvidenceStore()
	publishIdentificationEvidenceStore(emptyEvidence)
	t.Cleanup(func() { publishIdentificationEvidenceStore(previousEvidence) })
	builder := graphql.NewBuilder(gateway.Registry, nil)
	provider := &lentBusParityProvider{
		graphqlBusObservabilityProviderAdapter: graphqlBusObservabilityProviderAdapter{store: store},
		omitCadence:                            true,
	}
	builder.SetBusObservabilityProvider(provider)

	hub := graphql.NewBroadcastHub(nil)
	semantic := graphql.WireSemantic(builder, nil, hub)
	connection := newHeatingConnection()
	previousConnection, previousFactory := activeHeatingConnection, activeHeatingFactory
	activeHeatingConnection, activeHeatingFactory = connection, newLentHeatingFactory(connection.lend)
	t.Cleanup(func() { activeHeatingConnection, activeHeatingFactory = previousConnection, previousFactory })
	shell, err := newGatewayProcessShell(ctx, &cfg)
	if err != nil {
		t.Fatal(err)
	}
	shell.sidecars = &managedSidecars{hostInstances: []gatewayHostInstance{heatingHostInstance(cfg, true)}}
	t.Cleanup(func() { _ = shell.runShutdown(nil) })
	if err := shell.acquireSemRegHost(); err != nil {
		t.Fatal(err)
	}
	if err := connection.publish(&gatewayAPIComposition{
		cfg: &cfg, gateway: gateway, semanticRuntime: semantic, hub: hub, builder: builder, busObservability: store,
	}, nil); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, life.ObservedRunning)
	bindGatewayComposedSurfaces(shell.semregHost, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	handler, _, _, err := newHTTPControlPlaneGraphQLHandlers(builder, hub, func() (mcp.Registry, mcp.Invoker) {
		return gateway.Registry, gateway.Router
	})
	if err != nil {
		t.Fatal(err)
	}

	read := func(limit int) map[string]any {
		t.Helper()
		var argument string
		if limit != 0 {
			argument = fmt.Sprintf("(limit: %d)", limit)
		}
		selections := fmt.Sprintf(lentBusSelections, argument, argument, argument)
		query := "{ " + selections + " lent: " + lentBusView + `(instance: "primary") { ` + selections + " } }"
		busReads, evidenceReads := provider.busReads.Load(), provider.identificationReads.Load()
		data, errors := executeLentBusQuery(t, ctx, handler, query)
		if len(errors) != 0 {
			t.Fatalf("mixed query errors: %s", errors)
		}
		lent, ok := data["lent"].(map[string]any)
		if !ok {
			t.Fatalf("primary lent view missing: %v", data)
		}
		for _, root := range []string{"bus_summary", "bus_messages", "bus_periodicity", "bus_identification_evidence"} {
			if !reflect.DeepEqual(lent[root], data[root]) {
				t.Fatalf("%s parity mismatch\n  typed: %v\n  lent:  %v", root, data[root], lent[root])
			}
		}
		if buses, identities := provider.busReads.Load()-busReads, provider.identificationReads.Load()-evidenceReads; buses != 1 || identities != 1 {
			t.Fatalf("provider calls per request = (%d, %d), want (1, 1)", buses, identities)
		}
		return data
	}

	empty := read(0)
	status := empty["bus_summary"].(map[string]any)["status"].(map[string]any)
	if status["publisher_cadence_sec"] != float64(0) || status["publisher_cadence_source"] != "" ||
		status["bus_admission"] != nil || status["startup"] != nil {
		t.Fatalf("missing status fields were synthesized: %v", status)
	}
	checkLentBusListCounts(t, empty, 0, 0, 0, 0)
	graphTree := shell.semregHost.site.Tree()
	checkLentBusCapture(t, ctx, graphTree, provider, 0, 0, 0)

	at := *store.Snapshot().Summary.LastUpdatedAt
	for i, secondary := range []byte{4, 5} {
		for n := 0; n < 2; n++ {
			observedAt := at.Add(time.Duration(i*2+n+1) * time.Second)
			store.OnPassiveClassifiedEvent(testPassiveTransactionEvent(observedAt, 0x10, 0x08, 0x07, secondary))
		}
	}
	identificationEvidenceSharedStore(t)
	evidence := currentIdentificationEvidenceStore()
	retainedEvidence := evidence.Snapshot()
	store.SetAdmissionStabilityWindow(gatewaycore.NewAdmissionStabilityWindow(0))
	if store.RecordBusAdmissionTransition("active", 0x7f, 0x08, "active_probe_passed") ||
		!store.RecordBusAdmissionTransition("active", 0x7f, 0x08, "active_probe_passed") {
		t.Fatal("fixture did not stabilize admission on the second observation")
	}
	store.SetStartupSurfaceProvider(func() *gatewaycore.BusObservabilityStartup {
		return &gatewaycore.BusObservabilityStartup{Phase: "LIVE_READY", CacheEpoch: 17, LiveEpoch: 29, LastUpdatedAt: &at}
	})
	provider.omitCadence = false
	checkLentBusCapture(t, ctx, graphTree, provider, 4, 2, 4)

	// Change the host after it provides the first root's records. All other
	// roots in this operation must use that capture, even across surfaces.
	var changed atomic.Bool
	provider.afterCapture = func() {
		if changed.CompareAndSwap(false, true) {
			store.OnPassiveClassifiedEvent(testPassiveTransactionEvent(at.Add(5*time.Second), 0x10, 0x08, 0x07, 6))
			publishIdentificationEvidenceStore(emptyEvidence)
			store.RecordBusAdmissionTransition("degraded", 0x7f, 0x08, "operator_action_required")
		}
	}
	data := read(1)
	checkLentBusListCounts(t, data, 1, 4, 2, 4)
	status = data["bus_summary"].(map[string]any)["status"].(map[string]any)
	startup := status["startup"].(map[string]any)
	admission := status["bus_admission"].(map[string]any)["source_selection"].(map[string]any)
	if status["publisher_cadence_sec"] != float64(420) || status["publisher_cadence_source"] != "config.semantic_state_interval" ||
		startup["phase"] != "LIVE_READY" || startup["cache_epoch"] != "17" || startup["live_epoch"] != "29" ||
		admission["state"] != "active" || admission["selected_source"] != float64(0x7f) || admission["companion_target"] != float64(0x08) {
		t.Fatalf("host startup, cadence or admission missing: %v", status)
	}
	limitedEvidence := data["bus_identification_evidence"].(map[string]any)["items"].([]any)[0].(map[string]any)
	if limitedEvidence["address"] != float64(8) || limitedEvidence["sequence"] != float64(4) ||
		limitedEvidence["request_hex"] != "7108070400" || limitedEvidence["response_hex"] != "04b5080001" {
		t.Fatalf("identification limit or raw shape drifted: %v", limitedEvidence)
	}
	provider.afterCapture = nil

	before := store.Snapshot()
	next := read(0)
	checkLentBusListCounts(t, next, 0, 5, 3, 0)
	publishIdentificationEvidenceStore(evidence)
	checkLentBusListCounts(t, read(10), 10, 5, 3, 4)
	if got := next["bus_summary"].(map[string]any)["status"].(map[string]any)["bus_admission"]; !reflect.DeepEqual(got, status["bus_admission"]) {
		t.Fatalf("unstable admission replaced the host's stabilized observation: %v", got)
	}
	after := store.Snapshot()
	if !reflect.DeepEqual(before.Messages, after.Messages) || !reflect.DeepEqual(before.Periodicity, after.Periodicity) ||
		!reflect.DeepEqual(retainedEvidence, evidence.Snapshot()) {
		t.Fatal("reading GraphQL changed the host's retained records")
	}
	for _, root := range []string{"bus_messages", "bus_periodicity", "bus_identification_evidence"} {
		for _, limit := range []int{0, -1} {
			selection := fmt.Sprintf("%s(limit: %d) { count }", root, limit)
			for _, query := range []string{
				"{ " + selection + " }",
				`{ ` + lentBusView + `(instance: "primary") { ` + selection + " } }",
			} {
				if _, errors := executeLentBusQuery(t, ctx, handler, query); len(errors) == 0 {
					t.Fatalf("invalid limit accepted: %s", query)
				}
			}
		}
	}
	wrongInstance := `{ lent: ` + lentBusView + `(instance: "other") { bus_summary { last_updated_at } } }`
	if wrong, errors := executeLentBusQuery(t, ctx, handler, wrongInstance); len(errors) == 0 && wrong["lent"] != nil {
		t.Fatalf("another instance returned the primary view: %v", wrong)
	}

	running := waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, life.ObservedRunning)
	if _, err := shell.semregHost.site.SetDesired(ctx, heatingRef, life.MethodStop, running.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, shell.semregHost, heatingRef, life.ObservedStopped)
	for _, root := range []string{"bus_summary", "bus_messages", "bus_periodicity", "bus_identification_evidence"} {
		query := `{ lent: ` + lentBusView + `(instance: "primary") { ` + root + ` { __typename } } }`
		withdrawn, withdrawalErrors := executeLentBusQuery(t, ctx, handler, query)
		lent, _ := withdrawn["lent"].(map[string]any)
		if lent[root] != nil {
			t.Fatalf("withdrawn instance still served %s: %v", root, lent[root])
		}
		viewMissing := false
		for _, issue := range withdrawalErrors {
			message := string(issue)
			if strings.Contains(message, "not JSON") || strings.Contains(message, "invalid_value") {
				t.Fatalf("withdrawal of %s reported a decoding failure for a missing observation: %s", root, issue)
			}
			if strings.Contains(message, "Cannot query field") && strings.Contains(message, lentBusView) {
				viewMissing = true
			}
		}
		switch {
		case viewMissing:
			if len(withdrawalErrors) != 1 {
				t.Fatalf("withdrawn view reported more than the missing field for %s: %s", root, withdrawalErrors)
			}
		case root == "bus_identification_evidence":
			// The attached identification root is non-null: the unavailable member
			// nulls the view and reports why.
			if len(withdrawalErrors) != 1 || !strings.Contains(string(withdrawalErrors[0]), "view member is unavailable for "+root) ||
				!strings.Contains(string(withdrawalErrors[0]), `"unavailable"`) || withdrawn["lent"] != nil {
				t.Fatalf("required %s of a withdrawn view = %v, %s", root, withdrawn, withdrawalErrors)
			}
		default:
			// The other three roots are nullable: null, and no error.
			if len(withdrawalErrors) != 0 || lent == nil {
				t.Fatalf("nullable %s of a withdrawn view = %v, %s", root, withdrawn, withdrawalErrors)
			}
		}
	}
	if err := shell.runShutdown(nil); err != nil {
		t.Fatal(err)
	}
	if connection.busView.Load() != nil {
		t.Fatal("host shutdown kept the lending provider bound")
	}
	legacySelections := fmt.Sprintf(lentBusSelections, "", "", "")
	legacy, errors := executeLentBusQuery(t, ctx, handler, "{"+legacySelections+"}")
	if len(errors) != 0 {
		t.Fatalf("legacy query after withdrawal: %s", errors)
	}
	checkLentBusListCounts(t, legacy, 0, 5, 3, 4)
}

func checkLentBusCapture(t *testing.T, ctx context.Context, graphTree *tree.Tree, provider *lentBusParityProvider, messages, periodicity, identification int) {
	t.Helper()
	busReads, evidenceReads := provider.busReads.Load(), provider.identificationReads.Load()
	cut, err := graphTree.Capture(ctx, tree.CutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cut.Close() }()
	if buses, identities := provider.busReads.Load()-busReads, provider.identificationReads.Load()-evidenceReads; buses != 1 || identities != 1 {
		t.Fatalf("provider calls during native capture = (%d, %d), want (1, 1)", buses, identities)
	}
	bus, evidence := provider.lastBus.Load(), provider.lastIdentification.Load()
	if gotMessages, gotPeriodicity, gotIdentification := len(bus.Messages), len(bus.Periodicity), len(evidence.Exchanges); gotMessages != messages || gotPeriodicity != periodicity || gotIdentification != identification {
		t.Fatalf("native capture read (%d messages, %d periodicity entries, %d identification exchanges), want (%d, %d, %d)",
			gotMessages, gotPeriodicity, gotIdentification, messages, periodicity, identification)
	}
}

func executeLentBusQuery(t *testing.T, ctx context.Context, handler http.Handler, query string) (map[string]any, []json.RawMessage) {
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

func checkLentBusListCounts(t *testing.T, data map[string]any, limit, messages, periodicity, identification int) {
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
