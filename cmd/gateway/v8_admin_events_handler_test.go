package main

import (
	"context"
	"encoding/json"
	"expvar"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// v8_admin_events_handler_test.go pins the HTTP contract for the
// /debug/v8/admin-events endpoint added by F-NEW-26 (2026-05-21).

func isolateV8AdminReader(t *testing.T) {
	t.Helper()
	originalReader := v8AdminEventsCurrentReader.Load()
	originalRollout := v8RolloutExpvarCurrent.Load()
	v8AdminEventsCurrentReader.Store(nil)
	t.Cleanup(func() {
		v8AdminEventsCurrentReader.Store(originalReader)
		v8RolloutExpvarCurrent.Store(originalRollout)
	})
}

// installV8AdminEvents installs a reader over one buffered event. A drain
// empties the buffer; a peek keeps it.
func installV8AdminEvents(event v8AdminEventJSON) {
	buffered := []v8AdminEventJSON{event}
	reader := v8AdminEventsReader(func(peek bool) (v8AdminEventsResponse, bool) {
		resp := v8AdminEventsResponse{Events: append([]v8AdminEventJSON{}, buffered...)}
		if !peek {
			buffered = nil
		}
		return resp, true
	})
	v8AdminEventsCurrentReader.Store(&reader)
}

// TestHandleV8AdminEvents_NilReader_ReturnsEmptyResponse pins
// the nil-safe degradation contract: when no reader is
// installed in v8AdminEventsCurrentReader (run() not yet
// completed), the handler returns
// `{"events": [], "dropped": 0}` with HTTP 200. Tooling that
// probes this endpoint unconditionally must NOT see a 404.
func TestHandleV8AdminEvents_NilReader_ReturnsEmptyResponse(t *testing.T) {
	isolateV8AdminReader(t)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/debug/v8/admin-events", nil)
	handleV8AdminEvents(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 (a missing reader must not 404)", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q; want application/json", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q; want no-store (drain is destructive)", cc)
	}

	var resp struct {
		Events  []map[string]any `json:"events"`
		Dropped uint64           `json:"dropped"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid JSON: %v\nbody=%s", err, rec.Body.String())
	}
	if len(resp.Events) != 0 {
		t.Errorf("events length = %d; want 0 (no reader)", len(resp.Events))
	}
	if resp.Dropped != 0 {
		t.Errorf("dropped = %d; want 0", resp.Dropped)
	}
}

// TestHandleV8AdminEvents_DrainsReaderEvents pins the
// happy-path contract: an installed reader with buffered
// admin events returns those events JSON-encoded, drains the
// buffer, and a subsequent GET returns the empty envelope.
func TestHandleV8AdminEvents_DrainsReaderEvents(t *testing.T) {
	isolateV8AdminReader(t)
	now := time.Date(2026, 5, 21, 9, 30, 0, 0, time.UTC)
	installV8AdminEvents(v8AdminEventJSON{At: now, Kind: "aa_injection_drop", FSMState: "PASSIVE_TRACKING", Byte: "0xAA"})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/debug/v8/admin-events", nil)
	handleV8AdminEvents(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}

	var resp struct {
		Events []struct {
			At         time.Time `json:"at"`
			Kind       string    `json:"kind"`
			FSMState   string    `json:"fsm_state"`
			Byte       string    `json:"byte"`
			WasEscaped bool      `json:"was_escaped"`
		} `json:"events"`
		Dropped uint64 `json:"dropped"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid JSON: %v\nbody=%s", err, rec.Body.String())
	}
	if len(resp.Events) != 1 {
		t.Fatalf("events length = %d; want 1 (drop did not emit admin event)", len(resp.Events))
	}
	ev := resp.Events[0]
	if ev.Kind != "aa_injection_drop" {
		t.Errorf("event kind = %q; want %q", ev.Kind, "aa_injection_drop")
	}
	if ev.Byte != "0xAA" {
		t.Errorf("event byte = %q; want %q", ev.Byte, "0xAA")
	}
	if ev.WasEscaped {
		t.Errorf("event was_escaped = true; want false (raw wire 0xAA)")
	}
	if !ev.At.Equal(now) {
		t.Errorf("event at = %v; want %v (timestamp must round-trip JSON)", ev.At, now)
	}

	// Second GET must return empty — the first drained.
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/debug/v8/admin-events", nil)
	handleV8AdminEvents(rec2, req2)

	var resp2 struct {
		Events  []map[string]any `json:"events"`
		Dropped uint64           `json:"dropped"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("second GET invalid JSON: %v", err)
	}
	if len(resp2.Events) != 0 {
		t.Errorf("second GET events length = %d; want 0 (first GET should have drained)", len(resp2.Events))
	}
}

// TestHandleV8AdminEvents_OnlyGetAllowed pins that POST/PUT/etc
// respond 405 — the drain is state-mutating; only GET is the
// documented action.
func TestHandleV8AdminEvents_OnlyGetAllowed(t *testing.T) {
	isolateV8AdminReader(t)
	for _, method := range []string{
		http.MethodPost,
		http.MethodPut,
		http.MethodDelete,
		http.MethodPatch,
	} {
		t.Run(method, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(method, "/debug/v8/admin-events", nil)
			handleV8AdminEvents(rec, req)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s: status = %d; want 405", method, rec.Code)
			}
			if allow := rec.Header().Get("Allow"); allow != "GET" {
				t.Errorf("%s: Allow = %q; want %q", method, allow, "GET")
			}
		})
	}
}

// TestHandleV8AdminEvents_PeekDoesNotDrain pins the
// `?peek=true` non-destructive contract added to close
// Codex round-1 LOW on PR #657 (GET-drain footgun). Two
// successive peek requests return the same events; a
// subsequent drain (no query param) still observes them.
// Cache-Control header switches from `no-store` (drain) to
// `max-age=1` (peek) so caching proxies treat the two modes
// correctly.
func TestHandleV8AdminEvents_PeekDoesNotDrain(t *testing.T) {
	isolateV8AdminReader(t)
	now := time.Date(2026, 5, 21, 10, 0, 0, 0, time.UTC)
	installV8AdminEvents(v8AdminEventJSON{At: now, Kind: "aa_injection_drop", FSMState: "PASSIVE_TRACKING", Byte: "0xAA"})

	// First peek.
	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodGet, "/debug/v8/admin-events?peek=true", nil)
	handleV8AdminEvents(rec1, req1)

	if rec1.Code != http.StatusOK {
		t.Fatalf("peek status = %d; want 200", rec1.Code)
	}
	if cc := rec1.Header().Get("Cache-Control"); cc != "private, max-age=1" {
		t.Errorf("peek Cache-Control = %q; want %q (peek idempotent; private prevents shared-cache leak)",
			cc, "private, max-age=1")
	}

	var resp1 struct {
		Events []struct {
			Kind string `json:"kind"`
			Byte string `json:"byte"`
		} `json:"events"`
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("first peek invalid JSON: %v", err)
	}
	if len(resp1.Events) != 1 {
		t.Fatalf("first peek events = %d; want 1", len(resp1.Events))
	}

	// Second peek returns the SAME event.
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/debug/v8/admin-events?peek=true", nil)
	handleV8AdminEvents(rec2, req2)

	var resp2 struct {
		Events []struct {
			Kind string `json:"kind"`
			Byte string `json:"byte"`
		} `json:"events"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("second peek invalid JSON: %v", err)
	}
	if len(resp2.Events) != 1 {
		t.Fatalf("second peek events = %d; want 1 (peek must NOT drain)", len(resp2.Events))
	}

	// Drain (no peek param) finally consumes.
	rec3 := httptest.NewRecorder()
	req3 := httptest.NewRequest(http.MethodGet, "/debug/v8/admin-events", nil)
	handleV8AdminEvents(rec3, req3)
	if cc := rec3.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("drain Cache-Control = %q; want %q (drain is destructive)", cc, "no-store")
	}

	// Post-drain peek sees empty.
	rec4 := httptest.NewRecorder()
	req4 := httptest.NewRequest(http.MethodGet, "/debug/v8/admin-events?peek=true", nil)
	handleV8AdminEvents(rec4, req4)
	var resp4 struct {
		Events []struct{} `json:"events"`
	}
	if err := json.Unmarshal(rec4.Body.Bytes(), &resp4); err != nil {
		t.Fatalf("post-drain peek invalid JSON: %v", err)
	}
	if len(resp4.Events) != 0 {
		t.Errorf("post-drain peek events = %d; want 0 (drain failed)", len(resp4.Events))
	}
}

// A planned key with no instance reads the zero totals and the empty event
// list of the driver.
func TestAdapterDiagnosticsWiringReadsPlannedInstance(t *testing.T) {
	isolateV8AdminReader(t)
	factory := newOwningHeatingFactory()
	previousFactory := activeHeatingFactory
	activeHeatingFactory = nil
	t.Cleanup(func() { activeHeatingFactory = previousFactory })
	plans, err := factory.Plan(driver.Config{
		Instance: heatingInstanceKey, Enabled: true,
		Transport: []byte(`{"protocol":"adapter-direct","address":"127.0.0.1:9"}`),
		Options:   []byte(`{"scan":false}`),
	})
	if err != nil || len(plans) != 1 {
		t.Fatalf("plan = %v, %v", plans, err)
	}
	store := newOwnedHeatingObservability(gatewaycore.DefaultConfig(), factory)
	wireAdaptermuxDiagnosticProviders(store, heatingInstanceKey)
	wireV8RolloutObservability(store, heatingInstanceKey)
	if got := expvar.Get("helianthus_v8_shadow_would_have_dropped_total").String(); got != "0" {
		t.Fatalf("planned key shadow total = %s, want 0", got)
	}
	if got := store.RenderPrometheus(); !strings.Contains(got, "_adaptermux_stale_active_bytes_discarded_total 0\n") {
		t.Fatal("planned key did not supply its zero stale-byte total")
	}
	if got := fetchDiagnosticsAdminEvents(t, "?peek=true", "private, max-age=1"); len(got.Events) != 0 || got.Dropped != 0 {
		t.Fatalf("planned key admin response: %+v", got)
	}
	// Every line of the driver's text is served, and its six bus families are
	// there with nothing counted.
	native, err := factory.BusMetrics(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	assertOwnedMetricLines(t, readGatewayMetrics(store), native)
	assertAdapterBusSamples(t, store, native, map[string][]string{
		"_session_discontinuities_total": {`{session="gateway"} 0`, `{session="passive"} 0`},
		"_upstream_reconnects_total":     {" 0"},
		"_contended_selections_total":    {`{winner="external"} 0`, `{winner="gateway"} 0`},
		"_retained_bids_total":           {`{result="granted"} 0`, `{result="not_granted"} 0`},
		"_start_handoffs_total":          nil,
		"_responder_events_total": {
			`{event="competing"} 0`, `{event="late"} 0`, `{event="nack"} 0`, `{event="retransmit"} 0`,
			`{event="stage_discard"} 0`, `{event="stale"} 0`, `{event="window_send"} 0`,
		},
	})
}

func readGatewayMetrics(store *gatewaycore.BusObservabilityStore) string {
	recorder := httptest.NewRecorder()
	newGatewayMetricsHandler(store, nil).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return recorder.Body.String()
}

// assertAdapterBusSamples reads /metrics and requires, for each family, the
// HELP and TYPE lines of the driver's text and exactly the given samples,
// written without the name. The exact name is the one of the metrics inventory
// that ends as given, not one taken from the text under test.
func assertAdapterBusSamples(t *testing.T, store *gatewaycore.BusObservabilityStore, driverText string, want map[string][]string) {
	t.Helper()
	exposition := readGatewayMetrics(store)
	raw, err := os.ReadFile("../../docs/metrics-inventory.json")
	if err != nil {
		t.Fatal(err)
	}
	var inventory struct {
		Families []struct{ Name string } `json:"families"`
	}
	if err := json.Unmarshal(raw, &inventory); err != nil {
		t.Fatal(err)
	}
	for suffix, samples := range want {
		var names, help []string
		for _, family := range inventory.Families {
			if strings.HasSuffix(family.Name, suffix) {
				names = append(names, family.Name)
			}
		}
		if len(names) != 1 {
			t.Errorf("inventory lists %q for %q, want one family", names, suffix)
			continue
		}
		name := names[0]
		for _, line := range strings.Split(driverText, "\n") {
			if strings.HasPrefix(line, "# HELP "+name+" ") {
				help = append(help, line)
			}
		}
		if len(help) != 1 || strings.Count(exposition, help[0]+"\n") != 1 ||
			strings.Count(exposition, "# TYPE "+name+" counter\n") != 1 {
			t.Errorf("%s: HELP or TYPE line missing", name)
		}
		var got []string
		for _, line := range strings.Split(exposition, "\n") {
			if rest, ok := strings.CutPrefix(line, name); ok {
				got = append(got, rest)
			}
		}
		if !slices.Equal(got, samples) {
			t.Errorf("%s samples = %q, want %q", name, got, samples)
		}
	}
}

func fetchDiagnosticsAdminEvents(t *testing.T, query, cache string) v8AdminEventsResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	handleV8AdminEvents(rec, httptest.NewRequest(http.MethodGet, "/debug/v8/admin-events"+query, nil))
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != cache ||
		rec.Header().Get("Content-Type") != "application/json; charset=utf-8" {
		t.Fatalf("admin status and headers = %d, %v", rec.Code, rec.Header())
	}
	var got v8AdminEventsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Events == nil {
		t.Fatal("admin response omitted the event array")
	}
	return got
}

func TestOwnedAdapterDiagnosticsThroughHostReplacement(t *testing.T) {
	isolateV8AdminReader(t)
	t.Setenv("HELIANTHUS_V8_CLASSIFIER_MODE", "shadow")
	endpoint, sessions := newDiagnosticsScriptedEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Protocol = processClasses[0].protocol
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.ScanOnStart = false
	cfg.BroadcastListen = false
	cfg.ObserveFirstEnabled = false
	cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	factory := newOwningHeatingFactory()
	previous := activeHeatingFactory
	activeHeatingFactory = factory
	t.Cleanup(func() { activeHeatingFactory = previous })
	step := connectedSteppedFactory{Factory: factory, ready: make(chan connectedRefresh, 2), now: time.Now}
	lines := newRecoveryLines(&driverInstanceView{id: "fixture.primary"}, heatingRef, t.Logf)
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{heatingHostInstance(cfg, true)},
		recoveryLogFactory{Factory: step, lines: lines, bind: factory.AwaitAdmission})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(lines.context(ctx)); err != nil {
		t.Fatal(err)
	}
	first := waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	key := heatingInstanceKey

	store := newOwnedHeatingObservability(cfg, factory)
	if store == nil {
		t.Fatal("process did not compose the instance collector")
	}
	wireAdaptermuxDiagnosticProviders(store, key)
	wireV8RolloutObservability(store, key)

	const peek, peekCache, drainCache = "?peek=true", "private, max-age=1", "no-store"
	checkTotals := func(resets, shadow int) {
		t.Helper()
		const shadowName = "helianthus_v8_shadow_would_have_dropped_total"
		exposition := store.RenderPrometheus()
		for _, sample := range []string{
			fmt.Sprintf(`_adaptermux_transaction_endings_total{reason="reset"} %d`, resets),
			fmt.Sprintf("%s %d", shadowName, shadow),
		} {
			if !strings.Contains(exposition, sample+"\n") {
				t.Errorf("missing metric sample %q", sample)
			}
		}
		if got := expvar.Get(shadowName).String(); got != fmt.Sprint(shadow) {
			t.Errorf("expvar shadow total = %s, want %d", got, shadow)
		}
		t.Logf("gateway metrics: reset=%d shadow=%d", resets, shadow)
	}
	// checkBusTotals compares /metrics with the totals the driver reports now.
	checkBusTotals := func() (sessions map[string]uint64, reconnects, handoffs31 uint64) {
		t.Helper()
		diagnostics, err := factory.AdapterDiagnostics(key)
		if err != nil {
			t.Fatal(err)
		}
		totals := diagnostics.CumulativeActiveTxnSnapshot()
		native, err := factory.BusMetrics(key)
		if err != nil {
			t.Fatal(err)
		}
		samples := func(label string, counts map[string]uint64) []string {
			var out []string
			for _, value := range slices.Sorted(maps.Keys(counts)) {
				out = append(out, fmt.Sprintf(`{%s="%s"} %d`, label, value, counts[value]))
			}
			return out
		}
		// The two fixed sessions have a sample before anything is counted.
		delivered := map[string]uint64{"gateway": 0, "passive": 0}
		maps.Copy(delivered, totals.SessionDiscontinuities)
		handoffs := make(map[string]uint64, len(totals.StartHandoffs))
		for initiator, count := range totals.StartHandoffs {
			handoffs[fmt.Sprintf("0x%02x", initiator)] = count
		}
		assertAdapterBusSamples(t, store, native, map[string][]string{
			"_session_discontinuities_total": samples("session", delivered),
			"_upstream_reconnects_total":     {fmt.Sprintf(" %d", totals.UpstreamReconnects)},
			"_contended_selections_total":    samples("winner", totals.ContendedSelections),
			"_retained_bids_total":           samples("result", totals.RetainedBids),
			"_start_handoffs_total":          samples("initiator", handoffs),
			"_responder_events_total":        samples("event", totals.ResponderEvents),
		})
		return delivered, totals.UpstreamReconnects, totals.StartHandoffs[49]
	}
	if before, _, _ := checkBusTotals(); before["gateway"] != 0 ||
		!strings.Contains(store.RenderPrometheus(), "_session_discontinuities_total{session=\"gateway\"} 0\n") {
		t.Errorf("session without a discontinuity: %v", before)
	}
	checkEvents := func(count int, earliest time.Time) v8AdminEventsResponse {
		t.Helper()
		var got v8AdminEventsResponse
		for deadline := time.Now().Add(scriptBound); time.Now().Before(deadline); {
			got = fetchDiagnosticsAdminEvents(t, peek, peekCache)
			if len(got.Events)+int(got.Dropped) >= count {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if len(got.Events)+int(got.Dropped) != count || (got.Dropped > 0) != (count == 300) {
			diagnostics, _ := factory.AdapterDiagnostics(key)
			events, dropped := diagnostics.V8AdminEvents(true)
			t.Fatalf("admin events = %d, dropped = %d, want %d total (driver events=%d, dropped=%d, total=%d, resets=%d)",
				len(got.Events), got.Dropped, count, len(events), dropped, diagnostics.V8ShadowWouldHaveDroppedTotal(),
				diagnostics.CumulativeActiveTxnSnapshot().InactiveReasonCounts["reset"])
		}
		for _, event := range got.Events {
			if event.At.Before(earliest) || event.Kind != "aa_injection_drop" || event.FSMState != "PASSIVE_TRACKING" ||
				event.Byte != "0xAA" || event.WasEscaped {
				t.Fatalf("unexpected admin event: %+v", event)
			}
		}
		return got
	}
	emitShadow := func(session *diagnosticsScriptedSession, count int) v8AdminEventsResponse {
		t.Helper()
		earliest := time.Now()
		stimulus := [][2]byte{
			scriptEncode(byte(transport.ENHResFailed), 0x71),
			scriptEncode(scriptReplyReceived, scriptIdleSymbol),
			scriptEncode(scriptReplyReset, 1),
		}
		for i := 0; i < count; i++ {
			if err := session.write(stimulus...); err != nil {
				t.Fatal(err)
			}
		}
		return checkEvents(count, earliest)
	}
	exercise := func(resets uint64) *diagnosticsScriptedSession {
		t.Helper()
		if err := factory.Admit(heatingInstanceKey, 49, 0); err != nil {
			t.Fatal(err)
		}
		t.Log("generation admitted")
		var session *diagnosticsScriptedSession
		select {
		case session = <-sessions:
		case <-time.After(scriptBound):
			t.Fatal("no driver session")
		}
		probeCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		probeDone := make(chan struct{})
		go func() {
			defer close(probeDone)
			_, _ = factory.ConfirmB524Coherent(heatingInstanceKey, probeCtx, 0x08)
		}()
		session.resetActiveTransaction(t)
		diagnostics, err := factory.AdapterDiagnostics(key)
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(scriptBound)
		for {
			if got := diagnostics.CumulativeActiveTxnSnapshot().InactiveReasonCounts["reset"]; got == resets {
				break
			} else if time.Now().After(deadline) {
				t.Fatalf("driver reset count = %d, want %d", got, resets)
			}
			time.Sleep(time.Millisecond)
		}
		cancel()
		select {
		case <-probeDone:
		case <-time.After(scriptBound):
			t.Fatal("probe did not finish")
		}
		return session
	}

	firstSession := exercise(1)
	firstEvents := emitShadow(firstSession, 300)
	checkTotals(1, 300)
	other, err := factory.AdapterDiagnostics("other")
	if err == nil {
		t.Fatalf("undeclared key inherited the primary classifier total: %d", other.V8ShadowWouldHaveDroppedTotal())
	}
	if drained := fetchDiagnosticsAdminEvents(t, "", drainCache); !reflect.DeepEqual(drained, firstEvents) {
		t.Fatal("overflowed buffer drain differed from peek")
	}
	// Leave an event buffered and its shadow increment unscraped.
	emitShadow(firstSession, 1)
	requireRecoveryFixtureDecision(t, ctx, host.site, heatingRef, life.MethodStop, first.DesiredRevision)
	stopped := waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedStopped)
	checkEvents(0, time.Time{})
	checkTotals(1, 301)
	requireRecoveryFixtureDecision(t, ctx, host.site, heatingRef, life.MethodStart, stopped.DesiredRevision)
	replacement := waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	if replacement.Epoch == first.Epoch {
		t.Fatal("host reused the first epoch")
	}
	checkTotals(1, 301)
	// Request the new generation's events before its first metrics scrape.
	secondSession := exercise(2)
	nextEvents := emitShadow(secondSession, 2)
	if drained := fetchDiagnosticsAdminEvents(t, "", drainCache); !reflect.DeepEqual(drained, nextEvents) {
		t.Fatal("replacement drain differed from peek")
	}
	checkEvents(0, time.Time{})
	checkTotals(2, 303)
	// The adapter connection is lost and the replacement generation connects
	// again. The fixture's construction signals are drained to make room.
	for len(step.ready) > 0 {
		<-step.ready
	}
	if err := secondSession.conn.Close(); err != nil {
		t.Fatal(err)
	}
	diagnostics, err := factory.AdapterDiagnostics(key)
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(scriptBound); diagnostics.CumulativeActiveTxnSnapshot().UpstreamReconnects == 0; {
		if time.Now().After(deadline) {
			t.Fatal("driver counted no reconnect")
		}
		time.Sleep(time.Millisecond)
	}
	boundaries, reconnects, handoffs := checkBusTotals()
	if boundaries["gateway"] == 0 || reconnects == 0 || handoffs == 0 {
		t.Errorf("replaced generation reported no bus totals: sessions=%v reconnects=%d handoffs=%d", boundaries, reconnects, handoffs)
	}
	t.Logf("bus totals: sessions=%v reconnects=%d handoffs=%d", boundaries, reconnects, handoffs)
}

type diagnosticsScriptedSession struct {
	*scriptedSession
	requests chan [2]byte
}

type diagnosticsScriptedConn struct {
	net.Conn
	first    byte
	requests chan [2]byte
	closing  <-chan struct{}
}

// The shared endpoint reads one byte at a time. Observe its requests while
// leaving the handshake and connection lifecycle with the shared fixture.
func (conn *diagnosticsScriptedConn) Read(p []byte) (int, error) {
	n, err := conn.Conn.Read(p)
	if n == 1 {
		if command, data, ok := scriptDecode(conn.first, p[0]); ok {
			if command == byte(transport.ENHReqStart) || command == byte(transport.ENHReqSend) {
				select {
				case conn.requests <- [2]byte{command, data}:
				case <-conn.closing:
				}
			}
		}
		conn.first = p[0]
	}
	return n, err
}

func newDiagnosticsScriptedEndpoint(t *testing.T) (*scriptedEndpoint, <-chan *diagnosticsScriptedSession) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := &scriptedEndpoint{address: listener.Addr().String(), sessions: make(map[*scriptedSession]struct{})}
	sessions := make(chan *diagnosticsScriptedSession, 2)
	closing, accepted := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(accepted)
		for i := 1; ; i++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			requests := make(chan [2]byte, 32)
			session := &scriptedSession{conn: &diagnosticsScriptedConn{Conn: conn, requests: requests, closing: closing}, index: i}
			endpoint.mu.Lock()
			endpoint.sessions[session] = struct{}{}
			endpoint.mu.Unlock()
			endpoint.wg.Add(1)
			go endpoint.serve(session)
			select {
			case sessions <- &diagnosticsScriptedSession{scriptedSession: session, requests: requests}:
			case <-closing:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(closing)
		_ = listener.Close()
		<-accepted
		endpoint.drop()
		endpoint.wg.Wait()
	})
	return endpoint, sessions
}

func (session *diagnosticsScriptedSession) resetActiveTransaction(t *testing.T) {
	t.Helper()
	idle := time.NewTicker(5 * time.Millisecond)
	defer idle.Stop()
	timeout := time.After(scriptBound)
	for {
		select {
		case request := <-session.requests:
			if request != [2]byte{byte(transport.ENHReqStart), 49} {
				t.Fatalf("start request = %x", request)
			}
			if err := session.write(scriptEncode(byte(transport.ENHResStarted), request[1])); err != nil {
				t.Fatal(err)
			}
		case <-idle.C:
			if err := session.write(scriptEncode(scriptReplyReceived, scriptIdleSymbol)); err != nil {
				t.Fatal(err)
			}
			continue
		case <-timeout:
			t.Fatal("probe did not request arbitration")
		}
		break
	}
	select {
	case request := <-session.requests:
		if request != [2]byte{byte(transport.ENHReqSend), 0x08} {
			t.Fatalf("first send request = %x", request)
		}
		if err := session.write(scriptEncode(scriptReplyReset, 1)); err != nil {
			t.Fatal(err)
		}
	case <-timeout:
		t.Fatal("probe did not send its first byte")
	}
}
