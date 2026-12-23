package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

func TestGatewayOwnedBusObservability(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	cfg := gatewaycore.DefaultConfig()
	cfg.TransportConfig.Protocol = gatewaycore.TransportTCPPlain
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = listener.Addr().String()
	cfg.TransportConfig.ReadTimeout = 30 * time.Second
	cfg.ScanOnStart = false
	cfg.ScanSource = 0x31
	cfg.BroadcastListen = true
	cfg.SemanticCachePath = ""
	cfg.SemanticStateInterval = 7 * time.Minute
	instance := heatingHostInstance(cfg, true)
	instance.Transport = append(bytes.TrimSuffix(instance.Transport, []byte("}")), []byte(`,"scan_source":49}`)...)
	instance.Options = append(bytes.TrimSuffix(instance.Options, []byte("}")), []byte(`,"startup_source_override":49}`)...)
	factory := newOwningHeatingFactory()
	previousFactory := activeHeatingFactory
	activeHeatingFactory = factory
	t.Cleanup(func() { activeHeatingFactory = previousFactory })
	stepped := make(chan connectedRefresh, 1)
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{instance},
		connectedSteppedFactory{Factory: factory, ready: stepped, now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	if err := factory.Admit(heatingInstanceKey, 0x31, 0x36); err != nil {
		t.Fatal(err)
	}
	refresh := <-stepped
	if lent, err := factory.Lent(heatingInstanceKey); err != nil || lent {
		t.Fatalf("factory ownership: lent=%t error=%v", lent, err)
	}

	// The former collector is an independent reference for the same input.
	referenceCfg := cfg
	reference, _ := newReferenceCollector(t, &referenceCfg)
	separateEvidence := identificationEvidenceFixture(t)
	observer := cfg.BusConfig.Observer
	store := newOwnedHeatingObservability(cfg, ownedHeatingBusSource())
	if !store.HasOwnedBusSource() || store.EvidenceBuffer() != nil ||
		cfg.BusConfig.Observer != observer || cfg.WatchEfficiencyObserver != nil || shouldStartPassiveObserveFirst(cfg) {
		t.Fatal("owned composition installed a gateway observer")
	}

	t.Cleanup(func() {
		if t.Failed() {
			snapshot := store.Snapshot()
			t.Logf("owned state %s, endpoint %s, messages %d, families %d", snapshot.Summary.Status.Capability.PassiveState,
				snapshot.Summary.Status.Capability.EndpointState, snapshot.Summary.Messages.Count, snapshot.Summary.SpecimenFamilies)
		}
	})
	if err := listener.SetDeadline(time.Now().Add(scriptBound)); err != nil {
		t.Fatal(err)
	}
	accept := func() *net.TCPConn {
		t.Helper()
		conn, err := listener.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	active, passive := accept(), accept()
	waitOwnedBusRead(t, "passive endpoint", func() bool {
		return store.Snapshot().Summary.Status.Capability.TapConnected
	})
	mcpProvider := newMCPBusObservabilityProvider(store)
	graphProvider := newGraphQLBusObservabilityProvider(store)
	identity := graphProvider.(graphql.IdentificationEvidenceProvider)
	if empty := identity.IdentificationEvidence(); len(empty.Exchanges) != 0 || empty.SessionID == separateEvidence.Snapshot().SessionID {
		t.Fatal("empty owned evidence read used another collector")
	}

	store.RenderPrometheus()
	if err := active.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	var sample [1]byte
	if n, err := active.Read(sample[:]); n != 0 || !isOwnedFixtureTimeout(err) {
		t.Fatalf("observability reads issued an active request: %x, %v", sample, err)
	}

	if err := factory.EnqueueAddressIdentityProbe(heatingInstanceKey, 0x15); err != nil {
		t.Fatal(err)
	}
	drained := make(chan struct{})
	probeCtx, stopProbe := context.WithCancel(ctx)
	defer stopProbe()
	go func() {
		defer close(drained)
		_ = refresh.RunRefreshStep(probeCtx, "drain_tasks")
	}()
	reply := []byte{1, 'F', 'I', 'X', 'T', 'R', 1, 0, 1, 0}
	replyOwnedIdentity(t, active, reply)
	waitOwnedBusRead(t, "independent identification", func() bool {
		return len(identity.IdentificationEvidence().Exchanges) == 1
	})
	stopProbe()
	<-drained
	evidence, _ := store.OwnedIdentificationEvidence()
	expectOwnedBusDocument(t, "identification", evidence, factory.BusIdentificationEvidence)
	exchange := evidence.Exchanges[0]
	if exchange.Address != 0x15 || exchange.SessionID != evidence.SessionID || exchange.Sequence != 1 ||
		!bytes.Equal(exchange.Request, []byte{0x31, 0x15, 7, 4, 0}) ||
		!bytes.Equal(exchange.Response, append([]byte{byte(len(reply))}, reply...)) {
		t.Fatalf("independent identification exchange = %+v", exchange)
	}
	if got := mcpProvider.(mcp.IdentificationEvidenceProvider).IdentificationEvidence(); got.SessionID != evidence.SessionID || len(got.Exchanges) != 1 {
		t.Fatalf("MCP identification = %+v", got)
	}

	writePassive := func(command [2]byte) {
		t.Helper()
		event := testPassiveTransactionEvent(time.Time{}, 0x10, 0x08, command[0], command[1])
		symbols := append([]byte{scriptIdleSymbol}, escapeOwnedFixtureBytes(gatewayWireupFrameBytes(event.Request))...)
		symbols = append(symbols, 0)
		symbols = append(symbols, escapeOwnedFixtureBytes(gatewayWireupResponseSegmentBytes(event.Response.Data))...)
		symbols = append(symbols, 0, scriptIdleSymbol)
		if _, err := passive.Write(symbols); err != nil {
			t.Fatal(err)
		}
		event = testPassiveTransactionEvent(time.Now(), 0x10, 0x08, command[0], command[1])
		reference.OnPassiveClassifiedEvent(event)
	}
	for _, command := range [][2]byte{{7, 4}, {7, 5}, {7, 4}, {0xb5, 9}, {0xb5, 0x16}, {0xb5, 0x24}, {0xb5, 0x55}} {
		writePassive(command)
	}
	waitOwnedBusRead(t, "passive observations", func() bool {
		snapshot := store.Snapshot()
		return countOwnedPassiveMessages(snapshot.Messages) >= 7 && snapshot.Summary.SpecimenFamilies >= 2
	})

	before := store.Snapshot()
	if countOwnedPassiveMessages(before.Messages) != 7 || before.Summary.SpecimenFamilies != 2 || before.Summary.SpecimenCount != 2 {
		t.Fatalf("specimen summary = %+v", before.Summary)
	}
	for _, family := range []string{"B509", "B516", "B524", "B555", "absent"} {
		if got := store.ProtocolSpecimens(family); len(got) != 0 {
			t.Fatalf("ineligible family %s retained %d specimens", family, len(got))
		}
	}
	specimens := store.ProtocolSpecimens("0704")
	if len(specimens) != 1 || specimens[0].Count != 2 || specimens[0].RequestHex != "01" || specimens[0].ResponseHex != "02" {
		t.Fatalf("retained specimens = %+v", specimens)
	}
	expectOwnedBusDocument(t, "specimens", store.ProtocolSpecimens(""), func(string) ([]byte, error) {
		return factory.BusProtocolSpecimens(heatingInstanceKey, "")
	})
	var repeated bool
	for _, series := range before.Periodicity {
		if series.Family == "0704" && series.SampleCount == 1 && series.LastInterval > 0 {
			repeated = true
		}
	}
	if !repeated {
		t.Fatalf("periodicity did not retain the repeated observation: %+v", before.Periodicity)
	}

	expectReferenceObservations(t, reference, store)

	at := time.Unix(1, 0).UTC()
	startup := &gatewaycore.BusObservabilityStartup{Phase: "LIVE_READY", LiveEpoch: 5, CacheEpoch: 3, LastUpdatedAt: &at}
	store.SetStartupSurfaceProvider(func() *gatewaycore.BusObservabilityStartup { return startup })
	store.RecordBusAdmissionTransition("active", 0x31, 0x36, "active_probe_passed")
	snapshot := store.Snapshot()
	status := snapshot.Summary.Status
	if status.Startup == nil || !reflect.DeepEqual(status.Startup, startup) ||
		status.BusAdmission == nil || status.BusAdmission.State != "active" || status.BusAdmission.Source != 0x31 ||
		status.BusAdmission.CompanionTarget != 0x36 || status.PublisherCadenceSec != 420 ||
		status.PublisherCadenceSource != "config.semantic_state_interval" {
		t.Fatalf("composed status = %+v", status)
	}
	expectOwnedBusDocument(t, "messages", snapshot.Messages, factory.BusMessages)
	expectOwnedBusDocument(t, "periodicity", snapshot.Periodicity, factory.BusPeriodicity)
	nativeOnly := snapshot.Summary
	nativeOnly.Status.PublisherCadenceSec, nativeOnly.Status.PublisherCadenceSource = 0, ""
	nativeOnly.Status.BusAdmission, nativeOnly.Status.Startup = nil, nil
	var native gatewaycore.BusObservabilitySummary
	raw, err := factory.BusSummary(heatingInstanceKey)
	if err != nil || json.Unmarshal(raw, &native) != nil {
		t.Fatalf("read native summary: %v", err)
	}
	// The warmup clock advances between the two independent reads.
	nativeOnly.Status.Warmup.ElapsedSeconds = native.Status.Warmup.ElapsedSeconds
	expectOwnedBusDocument(t, "summary", nativeOnly, func(string) ([]byte, error) {
		return json.Marshal(native)
	})

	builder := graphql.NewBuilder(emptyMCPRegistry{}, nil)
	builder.SetBusObservabilityProvider(graphProvider)
	handler, _, _, err := newHTTPControlPlaneGraphQLHandlers(builder, graphql.NewBroadcastHub(nil), func() (mcp.Registry, mcp.Invoker) {
		return emptyMCPRegistry{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	query := "{ " + fmt.Sprintf(busSelections, "(limit: 1)", "(limit: 1)", "(limit: 1)") + " }"
	data, queryErrors := runBusQuery(t, ctx, handler, query)
	if len(queryErrors) != 0 {
		t.Fatalf("owned GraphQL reads: %s", queryErrors)
	}
	checkBusListCounts(t, data, 1, snapshot.Summary.Messages.Count, snapshot.Summary.Periodicity.Count, 1)
	if got := mcpProvider.Snapshot(); len(got.Messages) != len(snapshot.Messages) || len(got.Periodicity) != len(snapshot.Periodicity) ||
		got.Summary.Status.BusAdmission.SourceSelection == nil ||
		got.Summary.Status.BusAdmission.SourceSelection.SelectedSource == nil || *got.Summary.Status.BusAdmission.SourceSelection.SelectedSource != 0x31 || got.Summary.Status.PublisherCadenceSec != 420 {
		t.Fatalf("MCP did not read composed state: %+v", got)
	}

	interleaved := &advancingBusCapture{
		OwnedBusReadSource: factory,
		advance: func() {
			writePassive([2]byte{0xb5, 9})
			waitOwnedBusRead(t, "next passive observation", func() bool {
				return countOwnedPassiveMessages(store.Snapshot().Messages) == 8
			})
		},
	}
	captureStore := gatewaycore.NewOwnedBusObservabilityStore(cfg, interleaved, heatingInstanceKey)
	t.Cleanup(func() { _ = captureStore.Close() })
	captureBuilder := graphql.NewBuilder(emptyMCPRegistry{}, nil)
	captureBuilder.SetBusObservabilityProvider(newGraphQLBusObservabilityProvider(captureStore))
	captureHandler, _, _, err := newHTTPControlPlaneGraphQLHandlers(captureBuilder, graphql.NewBroadcastHub(nil), func() (mcp.Registry, mcp.Invoker) {
		return emptyMCPRegistry{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	unfiltered := "{ " + fmt.Sprintf(busSelections, "", "", "") + " }"
	for _, count := range []int{snapshot.Summary.Messages.Count, snapshot.Summary.Messages.Count + 1} {
		data, queryErrors := runBusQuery(t, ctx, captureHandler, unfiltered)
		if len(queryErrors) != 0 {
			t.Fatalf("unfiltered GraphQL reads: %s", queryErrors)
		}
		checkBusListCounts(t, data, 0, count, snapshot.Summary.Periodicity.Count, 1)
		summary := data["bus_summary"].(map[string]any)
		if summary["messages"].(map[string]any)["count"] != float64(count) {
			t.Fatalf("summary and retained records disagree: %v", summary)
		}
	}

	_, energyGateway := connectedEnergySite(t, ctx)
	semantic := graphql.WireSemantic(nil, energyGateway.Router, nil)
	wireSemanticStartupObservability(store, semantic)
	semantic.Start(ctx)
	publishConnectedEnergyFrame(t, energyGateway, time.Now())
	waitOwnedBusRead(t, "gateway energy publication", func() bool {
		totals := semantic.Provider().EnergyTotals()
		return totals != nil && totals.Gas.Climate.Today == 12.5
	})

	store.SetV8RolloutProvider(func() gatewaycore.V8RolloutSnapshot {
		return gatewaycore.V8RolloutSnapshot{Round9AbsorbEntered: 4}
	})
	store.SetAdaptermuxDiagProvider(func() gatewaycore.AdaptermuxDiagSnapshot { return gatewaycore.AdaptermuxDiagSnapshot{} })
	recorder := httptest.NewRecorder()
	newGatewayMetricsHandler(store, nil).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	nativeMetrics, err := factory.BusMetrics(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	assertOwnedMetricLines(t, recorder.Body.String(), nativeMetrics)
	for _, want := range []string{
		"# HELP helianthus_transport_runtime_status Gateway-owned, detached transport runtime lifecycle status.",
		"# TYPE helianthus_transport_runtime_status gauge",
		"# TYPE helianthus_round9_absorb_entered_total counter",
		"helianthus_round9_absorb_entered_total 4",
		"_adaptermux_active_arbitration_held 0",
		"_baud_observation_available 0",
		"# HELP energy_broadcast_selectors Current energy selector freshness state counts (recomputed at scrape time).",
		"# TYPE energy_broadcast_selectors gauge",
		"# TYPE energy_broadcast_freshness_transitions_total counter",
	} {
		if !strings.Contains(recorder.Body.String(), want+"\n") {
			t.Errorf("missing host-owned metric line %q", want)
		}
	}
	for family, count := range map[string]int{
		"energy_broadcast_selectors{":                   5,
		"energy_broadcast_freshness_transitions_total{": 25,
	} {
		if got := strings.Count(recorder.Body.String(), "\n"+family); got != count {
			t.Errorf("%s emitted %d samples, want %d", family, got, count)
		}
	}
	expectReferenceObservations(t, reference, store)
	checkMixedRequests(t, ctx, host, factory, cfg, store, func() { writePassive([2]byte{0xb5, 9}) })
	expectReferenceObservations(t, reference, store)
	checkOwnedNamespaceAndWithdrawal(t, ctx, host, builder, store)
	t.Logf("matched %d passive observations, %d periodicity entries, %d specimen families and %d independent identification exchange",
		countOwnedPassiveMessages(snapshot.Messages), len(snapshot.Periodicity), snapshot.Summary.SpecimenFamilies, len(evidence.Exchanges))
}

// expectReferenceObservations compares what the owner and the former collector
// retained from the same passive input. Their receipt times differ.
func expectReferenceObservations(t *testing.T, reference, store *gatewaycore.BusObservabilityStore) {
	t.Helper()
	type message struct {
		scope, family, frameType, outcome string
		source, target                    byte
		request, response                 int
	}
	type series struct {
		family  string
		samples int
	}
	read := func(store *gatewaycore.BusObservabilityStore) (messages []message, periodicity map[series]int) {
		snapshot := store.Snapshot()
		for _, m := range snapshot.Messages {
			if m.Scope == "passive" {
				messages = append(messages, message{m.Scope, m.Family, m.FrameType, m.Outcome, m.Source, m.Target, m.RequestLen, m.ResponseLen})
			}
		}
		periodicity = map[series]int{}
		for _, p := range snapshot.Periodicity {
			periodicity[series{p.Family, p.SampleCount}]++
		}
		return messages, periodicity
	}
	wantMessages, wantPeriodicity := read(reference)
	gotMessages, gotPeriodicity := read(store)
	if len(wantMessages) == 0 || !reflect.DeepEqual(gotMessages, wantMessages) || !reflect.DeepEqual(gotPeriodicity, wantPeriodicity) {
		t.Fatalf("owner and reference retained different observations:\n owner %+v %+v\n reference %+v %+v",
			gotMessages, gotPeriodicity, wantMessages, wantPeriodicity)
	}
}

// mixedRequestSource delivers one passive event around the n-th bus read of a
// request.
type mixedRequestSource struct {
	gatewaycore.OwnedBusReadSource
	reads         int
	before, after map[int]func()
}

func (source *mixedRequestSource) BusSnapshot(key string) ([]byte, error) {
	source.reads++
	read := source.reads
	if deliver := source.before[read]; deliver != nil {
		deliver()
	}
	data, err := source.OwnedBusReadSource.BusSnapshot(key)
	if deliver := source.after[read]; deliver != nil {
		deliver()
	}
	return data, err
}

// checkMixedRequests delivers a passive event while one request reads the typed
// roots and the instance view, in both orders. All selections of the request
// must describe one observation and the next request must include the event.
func checkMixedRequests(t *testing.T, ctx context.Context, host *gatewayHost, owner gatewaycore.OwnedBusReadSource, cfg gatewaycore.Config, live *gatewaycore.BusObservabilityStore, write func()) {
	t.Helper()
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	source := &mixedRequestSource{OwnedBusReadSource: owner}
	store := gatewaycore.NewOwnedBusObservabilityStore(cfg, source, heatingInstanceKey)
	t.Cleanup(func() { _ = store.Close() })
	builder := graphql.NewBuilder(emptyMCPRegistry{}, nil)
	builder.SetBusObservabilityProvider(newGraphQLBusObservabilityProvider(store))
	handler, _, _, err := newHTTPControlPlaneGraphQLHandlers(builder, graphql.NewBroadcastHub(nil), func() (mcp.Registry, mcp.Invoker) {
		return emptyMCPRegistry{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// The host state differs from what the instance reports about itself.
	at := time.Unix(1, 0).UTC()
	store.SetStartupSurfaceProvider(func() *gatewaycore.BusObservabilityStartup {
		return &gatewaycore.BusObservabilityStartup{Phase: "LIVE_READY", LiveEpoch: 5, CacheEpoch: 3, LastUpdatedAt: &at}
	})
	store.RecordBusAdmissionTransition("degraded", 0x31, 0x36, "active_probe_failed")
	const hostStatus = `status { startup { live_epoch cache_epoch last_updated_at }
		bus_admission { source_selection { state reason failed_source rejected_candidates { source } } } }`
	const selections = `
		bus_summary { last_updated_at messages { count } periodicity { count } ` + busStatusSelection + ` }
		all: bus_messages { count ` + hostStatus + ` items { family observed_at } }
		one: bus_messages(limit: 1) { count items { family observed_at } }
		some: bus_messages(limit: $limit) { count items { family observed_at } }
		bus_periodicity(limit: 2) { count ` + hostStatus + ` items { family sample_count last_seen } }
		bus_identification_evidence { session_id count items { address sequence } }
	`
	const view = `owned: ` + busViewField + `(instance: $instance) { ... {` + selections + `} }`
	request := func(query string) map[string]any {
		t.Helper()
		source.reads = 0
		data, issues := runBusQuery(t, ctx, handler, `query($limit: Int = 3, $instance: String = "primary") {`+query+`}`)
		if len(issues) != 0 {
			t.Fatalf("mixed request: %s", issues)
		}
		owned, ok := data["owned"].(map[string]any)
		if !ok || len(owned) != 6 {
			t.Fatalf("mixed request has no instance view: %v", data)
		}
		for name, value := range owned {
			if !reflect.DeepEqual(data[name], value) {
				t.Fatalf("%s differs inside one request:\n typed %v\n owned %v", name, data[name], value)
			}
		}
		for _, name := range []string{"bus_summary", "all", "bus_periodicity"} {
			expectHostStatus(t, name, owned[name])
		}
		summary := data["bus_summary"].(map[string]any)["messages"].(map[string]any)["count"]
		for name, length := range map[string]int{"all": int(summary.(float64)), "one": 1, "some": 3} {
			list := data[name].(map[string]any)
			if list["count"] != summary || len(list["items"].([]any)) != length {
				t.Fatalf("%s does not match the summary count %v: %v", name, summary, list)
			}
		}
		return data
	}
	// A request that selects the view alone answers the same status source.
	viewStatus := func() {
		t.Helper()
		source.reads = 0
		data, issues := runBusQuery(t, ctx, handler, `{ owned: `+busViewField+`(instance: "primary") { bus_summary { `+hostStatus+` } } }`)
		if len(issues) != 0 {
			t.Fatalf("view request: %s", issues)
		}
		expectHostStatus(t, "view", data["owned"].(map[string]any)["bus_summary"])
	}
	count := func(data map[string]any) int {
		return int(data["all"].(map[string]any)["count"].(float64))
	}
	for _, order := range []struct{ name, query string }{
		{"typed first", selections + view},
		{"view first", view + selections},
	} {
		for _, moment := range []struct {
			name          string
			before, after int
			// seen reports whether the same request already includes the event.
			seen bool
		}{
			{name: "after the first typed read", after: 1, seen: true},
			{name: "after the view reads", before: 2, seen: true},
			{name: "after the closing typed read", after: 2},
		} {
			t.Run(order.name+" "+moment.name, func(t *testing.T) {
				previous := live.Snapshot().Summary.Messages.Count
				delivered := false
				deliver := func() {
					write()
					waitOwnedBusRead(t, "passive event during the mixed request", func() bool {
						return live.Snapshot().Summary.Messages.Count == previous+1
					})
					delivered = true
				}
				source.before, source.after = map[int]func(){moment.before: deliver}, map[int]func(){moment.after: deliver}
				want := previous
				if moment.seen {
					want++
				}
				if got := count(request(order.query)); !delivered || got != want {
					t.Fatalf("request served %d messages, want %d; event delivered = %t", got, want, delivered)
				}
				source.before, source.after = nil, nil
				if got := count(request(order.query)); got != previous+1 {
					t.Fatalf("next request served %d messages, want %d", got, previous+1)
				}
			})
		}
		t.Run(order.name+" while events never pause", func(t *testing.T) {
			previous := live.Snapshot().Summary.Messages.Count
			delivered := 0
			source.before = map[int]func(){}
			// The request may read the bus three times; an unbounded one would
			// meet an event before each of the further reads too.
			for read := 1; read <= 8; read++ {
				source.before[read] = func() {
					write()
					delivered++
					waitOwnedBusRead(t, "passive event during the mixed request", func() bool {
						return live.Snapshot().Summary.Messages.Count == previous+delivered
					})
				}
			}
			got := count(request(order.query))
			if source.reads != 3 || delivered != 3 || got != previous+3 {
				t.Fatalf("request served %d messages after %d bus reads and %d events; started at %d", got, source.reads, delivered, previous)
			}
			if order.name == "view first" {
				viewStatus()
				if source.reads != 3 || delivered != 6 {
					t.Fatalf("view request made %d bus reads and met %d events", source.reads, delivered-3)
				}
			}
			source.before = nil
			if got := count(request(order.query)); got != previous+delivered {
				t.Fatalf("next request served %d messages, want %d", got, previous+delivered)
			}
		})
	}
}

// expectHostStatus checks the parts of a status block that only the host of
// checkMixedRequests reports.
func expectHostStatus(t *testing.T, name string, value any) {
	t.Helper()
	status, _ := value.(map[string]any)["status"].(map[string]any)
	startup, _ := status["startup"].(map[string]any)
	admission, _ := status["bus_admission"].(map[string]any)
	selection, _ := admission["source_selection"].(map[string]any)
	if startup["last_updated_at"] != "1970-01-01T00:00:01Z" || startup["live_epoch"] != "5" || startup["cache_epoch"] != "3" ||
		selection["state"] != "degraded" || selection["reason"] != "active_probe_failed" || selection["failed_source"] != float64(0x31) ||
		!reflect.DeepEqual(selection["rejected_candidates"], []any{}) {
		t.Fatalf("%s does not answer the host status: %v", name, status)
	}
}

func checkOwnedNamespaceAndWithdrawal(t *testing.T, ctx context.Context, host *gatewayHost, builder *graphql.Builder, store *gatewaycore.BusObservabilityStore) {
	t.Helper()
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	handler, _, _, err := newHTTPControlPlaneGraphQLHandlers(builder, graphql.NewBroadcastHub(nil), func() (mcp.Registry, mcp.Invoker) {
		return emptyMCPRegistry{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	const selections = `
		bus_summary { messages { count capacity } periodicity { count capacity } ` + busStatusSelection + ` }
		bus_messages(limit: 1) { count capacity ` + busStatusSelection + ` items { scope family outcome } }
		bus_periodicity(limit: 1) { count capacity ` + busStatusSelection + ` items { family sample_count } }
		bus_identification_evidence(limit: 1) { session_id count items { address sequence request_hex response_hex } }
	`
	const view = busViewField + `(instance: "primary")`
	data, issues := runBusQuery(t, ctx, handler, "{"+selections+" owned: "+view+"{"+selections+"}}")
	if len(issues) != 0 {
		t.Fatalf("owned combined GraphQL reads: %s", issues)
	}
	owned, ok := data["owned"].(map[string]any)
	if !ok {
		t.Fatalf("the running instance has no namespaced view: %v", data)
	}
	roots := []string{"bus_summary", "bus_messages", "bus_periodicity", "bus_identification_evidence"}
	for _, root := range roots {
		if data[root] == nil || !reflect.DeepEqual(data[root], owned[root]) {
			t.Fatalf("%s differs on stable input: typed=%v owned=%v", root, data[root], owned[root])
		}
	}
	snapshot := store.Snapshot()
	checkBusListCounts(t, owned, 1, snapshot.Summary.Messages.Count, snapshot.Summary.Periodicity.Count, 1)
	for _, root := range roots[1:] {
		for _, limit := range []int{0, -1} {
			field := fmt.Sprintf("%s(limit: %d) { count }", root, limit)
			for _, query := range []string{"{" + field + "}", "{" + view + "{" + field + "}}"} {
				if _, issues := runBusQuery(t, ctx, handler, query); len(issues) == 0 {
					t.Fatalf("invalid limit accepted: %s", query)
				}
			}
		}
	}
	wrongInstance := "{ owned: " + busViewField + `(instance: "other") { bus_summary { __typename } } }`
	if wrong, issues := runBusQuery(t, ctx, handler, wrongInstance); len(issues) == 0 && wrong["owned"] != nil {
		t.Fatalf("another instance returned the primary view: %v", wrong)
	}

	running := waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	if _, err := host.site.SetDesired(ctx, heatingRef, life.MethodStop, running.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedStopped)
	if evidence, owned := store.OwnedIdentificationEvidence(); !owned || evidence.SessionID != "" || len(evidence.Exchanges) != 0 {
		t.Fatalf("typed view retained the stopped instance evidence: %+v", evidence)
	}
	for _, root := range roots {
		query := "{ owned: " + view + " { " + root + " { __typename } } }"
		data, issues := runBusQuery(t, ctx, handler, query)
		owned, _ := data["owned"].(map[string]any)
		if owned[root] != nil {
			t.Fatalf("stopped owner still served %s: %v", root, data)
		}
		switch {
		case len(issues) == 1 && strings.Contains(string(issues[0]), "Cannot query field") && strings.Contains(string(issues[0]), busViewField):
			// The withdrawn view may already be absent from the request schema.
		case root == "bus_identification_evidence":
			if len(issues) != 1 || !strings.Contains(string(issues[0]), "view member is unavailable for "+root) ||
				!strings.Contains(string(issues[0]), `"unavailable"`) || owned != nil {
				t.Fatalf("required %s of a stopped owner = %v, %s", root, data, issues)
			}
		default:
			if len(issues) != 0 || owned == nil {
				t.Fatalf("nullable %s of a stopped owner = %v, %s", root, data, issues)
			}
		}
	}
}

type advancingBusCapture struct {
	gatewaycore.OwnedBusReadSource
	advance func()
}

func (source *advancingBusCapture) BusSnapshot(key string) ([]byte, error) {
	data, err := source.OwnedBusReadSource.BusSnapshot(key)
	source.advanceOnce()
	return data, err
}

func (source *advancingBusCapture) BusSummary(key string) ([]byte, error) {
	data, err := source.OwnedBusReadSource.BusSummary(key)
	source.advanceOnce()
	return data, err
}

func (source *advancingBusCapture) advanceOnce() {
	if advance := source.advance; advance != nil {
		source.advance = nil
		advance()
	}
}

func countOwnedPassiveMessages(messages []gatewaycore.BusMessageRecord) int {
	count := 0
	for _, message := range messages {
		if message.Scope == "passive" {
			count++
		}
	}
	return count
}

func isOwnedFixtureTimeout(err error) bool {
	timeout, ok := err.(net.Error)
	return ok && timeout.Timeout()
}

func escapeOwnedFixtureBytes(symbols []byte) []byte {
	var escaped []byte
	for _, symbol := range symbols {
		switch symbol {
		case 0xa9:
			escaped = append(escaped, 0xa9, 0)
		case 0xaa:
			escaped = append(escaped, 0xa9, 1)
		default:
			escaped = append(escaped, symbol)
		}
	}
	return escaped
}

func replyOwnedIdentity(t *testing.T, conn net.Conn, reply []byte) {
	t.Helper()
	request := testPassiveTransactionEvent(time.Time{}, 0x31, 0x15, 7, 4).Request
	request.Data = nil
	wire := escapeOwnedFixtureBytes(gatewayWireupFrameBytes(request))
	write := func(symbols ...byte) {
		t.Helper()
		if _, err := conn.Write(symbols); err != nil {
			t.Fatal(err)
		}
	}
	read := func(want byte) {
		t.Helper()
		var value [1]byte
		if _, err := io.ReadFull(conn, value[:]); err != nil || value[0] != want {
			t.Fatalf("fixture request symbol = %02x, %v; want %02x", value[0], err, want)
		}
	}
	if err := conn.SetReadDeadline(time.Now().Add(scriptBound)); err != nil {
		t.Fatal(err)
	}
	read(wire[0])
	write(wire[0])
	for _, symbol := range wire[1:] {
		read(symbol)
		write(symbol)
	}
	write(append([]byte{0}, escapeOwnedFixtureBytes(gatewayWireupResponseSegmentBytes(reply))...)...)
	for _, symbol := range []byte{0, scriptIdleSymbol} {
		read(symbol)
		write(symbol)
	}
}

func waitOwnedBusRead(t *testing.T, name string, ready func() bool) {
	t.Helper()
	for deadline := time.Now().Add(scriptBound); time.Now().Before(deadline); {
		if ready() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", name)
}

func expectOwnedBusDocument(t *testing.T, name string, value any, read func(string) ([]byte, error)) {
	t.Helper()
	got, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	want, err := read(heatingInstanceKey)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("%s JSON mismatch, error=%v\n got %s\nwant %s", name, err, got, want)
	}
}

func assertOwnedMetricLines(t *testing.T, exposition, native string) {
	t.Helper()
	lines := make(map[string]int)
	samples := make(map[string]int)
	for _, line := range strings.Split(strings.TrimSpace(exposition), "\n") {
		lines[line]++
		if name, ok := ownedSampleKey(line); ok {
			samples[name]++
		}
	}
	for _, line := range strings.Split(strings.TrimSpace(native), "\n") {
		name, isSample := ownedSampleKey(line)
		if isSample && (strings.Contains(name, "_warmup_elapsed_seconds") || strings.Contains(name, "_bus_busy_ratio")) {
			if samples[name] != 1 {
				t.Errorf("clock-dependent sample %q occurs %d times in gateway exposition", name, samples[name])
			}
			continue
		}
		if lines[line] != 1 {
			t.Errorf("native metric line %q occurs %d times in gateway exposition", line, lines[line])
		}
	}
}

func ownedSampleKey(line string) (string, bool) {
	index := strings.LastIndexByte(line, ' ')
	if index < 0 || strings.HasPrefix(line, "#") {
		return "", false
	}
	return line[:index], true
}
