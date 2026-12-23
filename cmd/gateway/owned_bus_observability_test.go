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
	previousFactory, previousConnection := activeHeatingFactory, activeHeatingConnection
	activeHeatingFactory, activeHeatingConnection = factory, nil
	t.Cleanup(func() { activeHeatingFactory, activeHeatingConnection = previousFactory, previousConnection })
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

	lentEvidence := identificationEvidenceFixture(t)
	lentStore := gatewaycore.NewBusObservabilityStore(cfg)
	t.Cleanup(func() { _ = lentStore.Close() })
	lentStore.SetLentIdentificationEvidence(lentEvidence)
	retainedLentEvidence := lentStore.IdentificationEvidence()
	observer := cfg.BusConfig.Observer
	store, dedup, err := wireObserveFirstObservers(&cfg)
	if err != nil || !store.HasOwnedBusSource() || dedup != nil || store.EvidenceBuffer() != nil ||
		cfg.BusConfig.Observer != observer || cfg.WatchEfficiencyObserver != nil ||
		!reflect.DeepEqual(lentStore.IdentificationEvidence(), retainedLentEvidence) || shouldStartPassiveObserveFirst(cfg) {
		t.Fatalf("owned composition installed a gateway observer: deduplicator=%v error=%v", dedup, err)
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
	if empty := identity.IdentificationEvidence(); len(empty.Exchanges) != 0 || empty.SessionID == lentEvidence.Snapshot().SessionID {
		t.Fatal("empty owned evidence read used the lent collector")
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
	query := "{ " + fmt.Sprintf(lentBusSelections, "(limit: 1)", "(limit: 1)", "(limit: 1)") + " }"
	data, queryErrors := executeLentBusQuery(t, ctx, handler, query)
	if len(queryErrors) != 0 {
		t.Fatalf("owned GraphQL reads: %s", queryErrors)
	}
	checkLentBusListCounts(t, data, 1, snapshot.Summary.Messages.Count, snapshot.Summary.Periodicity.Count, 1)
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
	unfiltered := "{ " + fmt.Sprintf(lentBusSelections, "", "", "") + " }"
	for _, count := range []int{snapshot.Summary.Messages.Count, snapshot.Summary.Messages.Count + 1} {
		data, queryErrors := executeLentBusQuery(t, ctx, captureHandler, unfiltered)
		if len(queryErrors) != 0 {
			t.Fatalf("unfiltered GraphQL reads: %s", queryErrors)
		}
		checkLentBusListCounts(t, data, 0, count, snapshot.Summary.Periodicity.Count, 1)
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
	t.Logf("matched %d passive observations, %d periodicity entries, %d specimen families and %d independent identification exchange",
		countOwnedPassiveMessages(snapshot.Messages), len(snapshot.Periodicity), snapshot.Summary.SpecimenFamilies, len(evidence.Exchanges))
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
