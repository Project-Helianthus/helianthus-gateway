package portal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestHandlerIndex(t *testing.T) {
	h := NewHandler(Options{GraphQLPath: "/graphql"})
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want %d", rec.Code, http.StatusOK)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "<portal-shell") {
		t.Fatalf("index missing portal shell content")
	}
	if !strings.Contains(body, "/graphql") {
		t.Fatalf("index missing graphql path")
	}
}

func TestHandlerAssets(t *testing.T) {
	h := NewHandler(Options{})
	req := httptest.NewRequest(http.MethodGet, "/assets/app.css", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want %d", rec.Code, http.StatusOK)
	}
	if !strings.Contains(rec.Body.String(), "--bg") {
		t.Fatalf("app.css missing expected content")
	}
	if got := rec.Header().Get("Cache-Control"); got == "" {
		t.Fatalf("cache-control missing")
	}
	if got := rec.Header().Get("ETag"); got == "" {
		t.Fatalf("etag missing")
	}
}

func TestHandlerAssets_NoMilestonePlaceholders(t *testing.T) {
	h := NewHandler(Options{})
	req := httptest.NewRequest(http.MethodGet, "/assets/app.js", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want %d", rec.Code, http.StatusOK)
	}
	body := rec.Body.String()
	for _, banned := range []string{
		"Coming Soon",
		"M0 skeleton",
		"(M1)",
		"(M2)",
		"(M3)",
		"(M5)",
	} {
		if strings.Contains(body, banned) {
			t.Fatalf("asset app.js still contains banned placeholder text %q", banned)
		}
	}
}

func TestHandlerAssetsNotModified(t *testing.T) {
	h := NewHandler(Options{})

	firstReq := httptest.NewRequest(http.MethodGet, "/assets/app.js", nil)
	firstRec := httptest.NewRecorder()
	h.ServeHTTP(firstRec, firstReq)
	if firstRec.Code != http.StatusOK {
		t.Fatalf("first status = %d; want %d", firstRec.Code, http.StatusOK)
	}
	etag := firstRec.Header().Get("ETag")
	if etag == "" {
		t.Fatalf("etag missing on initial response")
	}

	req := httptest.NewRequest(http.MethodGet, "/assets/app.js", nil)
	req.Header.Set("If-None-Match", etag)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotModified {
		t.Fatalf("status = %d; want %d", rec.Code, http.StatusNotModified)
	}
}

func TestHealthEndpoint(t *testing.T) {
	h := NewHandler(Options{GatewayVersion: "test-v", BuildID: "test-b"})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/health", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want %d", rec.Code, http.StatusOK)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if payload["status"] != "ok" {
		t.Fatalf("status=%v; want ok", payload["status"])
	}
	if payload["gateway_version"] != "test-v" {
		t.Fatalf("gateway_version=%v; want test-v", payload["gateway_version"])
	}
	if payload["build_id"] != "test-b" {
		t.Fatalf("build_id=%v; want test-b", payload["build_id"])
	}
	if _, err := time.Parse(time.RFC3339, payload["time_utc"].(string)); err != nil {
		t.Fatalf("time_utc not RFC3339: %v", err)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control=%q; want no-store", got)
	}
}

// Mutations the cases catch: a changed field order, a driver state written
// without a key, a reason written when empty, and a reason key that does not
// follow the driver's key.
func TestHealthReadinessWritesTheDriverUnderItsOwnKey(t *testing.T) {
	const host = `{"process_readiness":"READY","http_readiness":"STARTING","proxy_readiness":"DISABLED"`
	for _, test := range []struct {
		name   string
		driver DriverReadiness
		want   string
	}{
		{"no driver", DriverReadiness{State: "READY", DegradedReason: "UNUSED"}, host + `}`},
		{"ready", DriverReadiness{Key: "fixture_readiness", State: "READY"}, host + `,"fixture_readiness":"READY"}`},
		{"degraded", DriverReadiness{Key: "other_readiness", State: "DEGRADED", DegradedReason: "CONFIGURATION_INVALID"},
			host + `,"other_readiness":"DEGRADED","other_degraded_reason":"CONFIGURATION_INVALID"}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler := NewHandler(Options{Readiness: func() RuntimeReadiness {
				return RuntimeReadiness{ProcessReadiness: "READY", HTTPReadiness: "STARTING", ProxyReadiness: "DISABLED", Driver: test.driver}
			}})
			health := httptest.NewRecorder()
			handler.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
			var payload struct {
				Status    string          `json:"status"`
				Readiness json.RawMessage `json:"readiness"`
			}
			if health.Code != http.StatusOK || json.Unmarshal(health.Body.Bytes(), &payload) != nil {
				t.Fatalf("health status=%d body=%s", health.Code, health.Body.String())
			}
			if payload.Status != "ok" || string(payload.Readiness) != test.want {
				t.Fatalf("health status=%q readiness=%s; want ok %s", payload.Status, payload.Readiness, test.want)
			}
		})
	}
}

func TestBootstrapEndpoint(t *testing.T) {
	h := NewHandler(Options{
		GraphQLPath:      "/graphql",
		SnapshotPath:     "/snapshot",
		SubscriptionPath: "/graphql/subscriptions",
		MCPPath:          "/mcp",
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
		GetBusObservability: func() any {
			return map[string]any{
				"status": map[string]any{
					"transport_class": "ens",
					"warmup": map[string]any{
						"state": "available",
					},
					"degraded": map[string]any{
						"active": false,
					},
				},
			}
		},
	})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want %d", rec.Code, http.StatusOK)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if payload["ui_version"] != "m0" {
		t.Fatalf("ui_version=%v; want m0", payload["ui_version"])
	}
	endpoints := payload["endpoints"].(map[string]any)
	if endpoints["graphql"] != "/graphql" {
		t.Fatalf("graphql endpoint=%v; want /graphql", endpoints["graphql"])
	}
	if endpoints["portal_catalog"] != "/graphql/portal/v1" {
		t.Fatalf("portal_catalog endpoint=%v; want /graphql/portal/v1", endpoints["portal_catalog"])
	}
	if endpoints["search"] != "/portal/api/v1/search" {
		t.Fatalf("search endpoint=%v; want /portal/api/v1/search", endpoints["search"])
	}
	if endpoints["bus_observability"] != "/portal/api/v1/bus/observability" {
		t.Fatalf("bus_observability endpoint=%v; want /portal/api/v1/bus/observability", endpoints["bus_observability"])
	}
	if endpoints["timeline"] != "/portal/api/v1/timeline/events" {
		t.Fatalf("timeline endpoint=%v; want /portal/api/v1/timeline/events", endpoints["timeline"])
	}
	if endpoints["provenance"] != "/portal/api/v1/provenance/events" {
		t.Fatalf("provenance endpoint=%v; want /portal/api/v1/provenance/events", endpoints["provenance"])
	}
	if endpoints["snapshots"] != "/portal/api/v1/snapshots" {
		t.Fatalf("snapshots endpoint=%v; want /portal/api/v1/snapshots", endpoints["snapshots"])
	}
	if endpoints["capture"] != "/portal/api/v1/snapshots/capture" {
		t.Fatalf("capture endpoint=%v; want /portal/api/v1/snapshots/capture", endpoints["capture"])
	}
	if endpoints["retention"] != "/portal/api/v1/snapshots/retention" {
		t.Fatalf("retention endpoint=%v; want /portal/api/v1/snapshots/retention", endpoints["retention"])
	}
	if endpoints["snapshot_diff"] != "/portal/api/v1/snapshots/diff" {
		t.Fatalf("snapshot_diff endpoint=%v; want /portal/api/v1/snapshots/diff", endpoints["snapshot_diff"])
	}
	if endpoints["sessions"] != "/portal/api/v1/sessions" {
		t.Fatalf("sessions endpoint=%v; want /portal/api/v1/sessions", endpoints["sessions"])
	}
	if endpoints["session_save"] != "/portal/api/v1/sessions/save" {
		t.Fatalf("session_save endpoint=%v; want /portal/api/v1/sessions/save", endpoints["session_save"])
	}
	if endpoints["session_load"] != "/portal/api/v1/sessions/load" {
		t.Fatalf("session_load endpoint=%v; want /portal/api/v1/sessions/load", endpoints["session_load"])
	}
	if endpoints["issue_draft"] != "/portal/api/v1/issues/draft" {
		t.Fatalf("issue_draft endpoint=%v; want /portal/api/v1/issues/draft", endpoints["issue_draft"])
	}
	if endpoints["issue_export"] != "/portal/api/v1/issues/export" {
		t.Fatalf("issue_export endpoint=%v; want /portal/api/v1/issues/export", endpoints["issue_export"])
	}
	capabilities := payload["capabilities"].(map[string]any)
	if capabilities["registry"] != true {
		t.Fatalf("capabilities.registry=%v; want true", capabilities["registry"])
	}
	if capabilities["semantic"] != true {
		t.Fatalf("capabilities.semantic=%v; want true", capabilities["semantic"])
	}
	if capabilities["bus_observability"] != true {
		t.Fatalf("capabilities.bus_observability=%v; want true", capabilities["bus_observability"])
	}
	if capabilities["projection"] != true {
		t.Fatalf("capabilities.projection=%v; want true", capabilities["projection"])
	}
	if capabilities["search"] != true {
		t.Fatalf("capabilities.search=%v; want true", capabilities["search"])
	}
	if capabilities["stream"] != true {
		t.Fatalf("capabilities.stream=%v; want true", capabilities["stream"])
	}
	if capabilities["timeline"] != true {
		t.Fatalf("capabilities.timeline=%v; want true", capabilities["timeline"])
	}
	if capabilities["provenance"] != true {
		t.Fatalf("capabilities.provenance=%v; want true", capabilities["provenance"])
	}
	if capabilities["snapshots"] != true {
		t.Fatalf("capabilities.snapshots=%v; want true", capabilities["snapshots"])
	}
	if capabilities["snapshot_diff"] != true {
		t.Fatalf("capabilities.snapshot_diff=%v; want true", capabilities["snapshot_diff"])
	}
	if capabilities["sessions"] != true {
		t.Fatalf("capabilities.sessions=%v; want true", capabilities["sessions"])
	}
	if capabilities["issue_builder"] != true {
		t.Fatalf("capabilities.issue_builder=%v; want true", capabilities["issue_builder"])
	}
	if capabilities["migration"] != false {
		t.Fatalf("capabilities.migration=%v; want false", capabilities["migration"])
	}
}

func TestAPIMethodNotAllowed(t *testing.T) {
	h := NewHandler(Options{})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/health", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d; want %d", rec.Code, http.StatusMethodNotAllowed)
	}
	if got := rec.Header().Get("Allow"); got != http.MethodGet {
		t.Fatalf("Allow=%q; want GET", got)
	}
}

func TestBusObservabilityEndpointUnavailable(t *testing.T) {
	h := NewHandler(Options{})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/bus/observability", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusServiceUnavailable)
	}
}

func TestBusObservabilityEndpoint(t *testing.T) {
	h := NewHandler(Options{
		GetBusObservability: func() any {
			return map[string]any{
				"status": map[string]any{
					"transport_class": "ebusd-tcp",
					"warmup": map[string]any{
						"state": "warming_up",
					},
					"degraded": map[string]any{
						"active": true,
						"reasons": []string{
							"unsupported_or_misconfigured",
						},
					},
				},
			}
		},
	})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/bus/observability", nil)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusOK)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	status, ok := payload["status"].(map[string]any)
	if !ok {
		t.Fatalf("status missing or invalid")
	}
	if status["transport_class"] != "ebusd-tcp" {
		t.Fatalf("status.transport_class=%v; want ebusd-tcp", status["transport_class"])
	}
}

func TestMountedPortalEndpoints(t *testing.T) {
	portalPath := "/portal"
	portalHandler := NewHandler(Options{})
	mux := http.NewServeMux()
	mux.Handle(portalPath+"/", http.StripPrefix(portalPath, portalHandler))
	mux.HandleFunc(portalPath, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, portalPath+"/", http.StatusMovedPermanently)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/portal", nil)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusMovedPermanently {
		t.Fatalf("redirect status=%d; want %d", rec.Code, http.StatusMovedPermanently)
	}
	if rec.Header().Get("Location") != "/portal/" {
		t.Fatalf("redirect location=%q; want /portal/", rec.Header().Get("Location"))
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/portal/api/v1/bootstrap", nil)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("bootstrap status=%d; want %d", rec.Code, http.StatusOK)
	}
	var bootstrap map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &bootstrap); err != nil {
		t.Fatalf("bootstrap unmarshal: %v", err)
	}
	if bootstrap["ui_version"] != "m0" {
		t.Fatalf("ui_version=%v; want m0", bootstrap["ui_version"])
	}
}

func TestStreamEndpoint(t *testing.T) {
	h := NewHandler(Options{
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
	})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/stream?layers=registry&interval_ms=10&max_events_per_second=10&max_events=1", nil)
	ctx, cancel := context.WithTimeout(req.Context(), time.Second)
	defer cancel()
	req = req.WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusOK)
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/event-stream") {
		t.Fatalf("Content-Type=%q; want text/event-stream", got)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "event: update") {
		t.Fatalf("stream body missing update event: %q", body)
	}
	if !strings.Contains(body, "\"layer\":\"composite\"") {
		t.Fatalf("stream payload missing composite layer: %q", body)
	}
	if !strings.Contains(body, "\"registry\":{") {
		t.Fatalf("stream composite payload missing registry section: %q", body)
	}
}

func TestStreamEndpoint_UnavailableWithoutProviders(t *testing.T) {
	h := NewHandler(Options{})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/stream", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusServiceUnavailable)
	}
}

type installationStreamRecorder struct {
	*httptest.ResponseRecorder
	frames []string
	offset int
}

func (w *installationStreamRecorder) Flush() {
	w.ResponseRecorder.Flush()
	w.frames = append(w.frames, w.Body.String()[w.offset:])
	w.offset = w.Body.Len()
}

func TestStreamEndpointReportsInstallationLossAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const keepAlive = ": keep-alive\n\n"
		const outage = "event: installation\ndata: {\"status\":\"unavailable\"}\n\n"
		rec := &installationStreamRecorder{ResponseRecorder: httptest.NewRecorder()}
		h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) {
			// Lose the source after the first snapshot flush. Recover only
			// after the client could observe an actual heartbeat comment.
			if len(rec.frames) > 0 && !strings.Contains(rec.Body.String(), keepAlive) {
				return deviceInstallation("fixture-failed-device"), errors.New("fixture reader detail")
			}
			return deviceInstallation("fixture-unit"), nil
		}})
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/stream?layers=registry&interval_ms=200&max_events_per_second=30&max_events=2", nil)
		h.ServeHTTP(rec, req.WithContext(ctx))
		if rec.Code != http.StatusOK || len(rec.frames) < 4 {
			t.Fatalf("stream status=%d frames=%q; want success, loss, heartbeat and recovery on the same connection", rec.Code, rec.frames)
		}
		last := len(rec.frames) - 1
		for _, i := range []int{0, last} {
			data, ok := strings.CutPrefix(rec.frames[i], "event: update\ndata: ")
			var event StreamEventEnvelope
			if !ok || json.Unmarshal([]byte(data), &event) != nil || event.Type != "snapshot" || event.Layer != "composite" ||
				!strings.Contains(data, `"registry":{"device_count":1}`) {
				t.Errorf("frame %d = %q; want the ordinary snapshot update", i, rec.frames[i])
			}
		}
		if rec.frames[1] != outage {
			t.Errorf("first loss frame = %q; want %q", rec.frames[1], outage)
		}
		for _, frame := range rec.frames[1:last] {
			if frame != outage && frame != keepAlive {
				t.Errorf("unexpected frame during loss: %q", frame)
			}
		}
		events := h.(*handler).timeline.query(20, "", "", time.Time{})
		if len(events) != 2 || events[0].Type != "snapshot" || events[1].Type != "snapshot" {
			t.Errorf("timeline=%+v; want the two successful observations", events)
		}
	})
}

func TestTimelineEventsEndpoint(t *testing.T) {
	h := NewHandler(Options{
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
	})

	streamReq := httptest.NewRequest(http.MethodGet, "/api/v1/stream?layers=registry&interval_ms=10&max_events_per_second=10&max_events=1", nil)
	ctx, cancel := context.WithTimeout(streamReq.Context(), time.Second)
	defer cancel()
	streamReq = streamReq.WithContext(ctx)
	streamRec := httptest.NewRecorder()
	h.ServeHTTP(streamRec, streamReq)
	if streamRec.Code != http.StatusOK {
		t.Fatalf("stream status=%d; want %d", streamRec.Code, http.StatusOK)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/timeline/events?limit=10&layer=composite", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusOK)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if int(payload["count"].(float64)) < 1 {
		t.Fatalf("count=%v; want >=1", payload["count"])
	}
	items := payload["items"].([]any)
	first := items[0].(map[string]any)
	if first["layer"] != "composite" {
		t.Fatalf("layer=%v; want composite", first["layer"])
	}

	correlation := first["correlation_id"].(string)
	req = httptest.NewRequest(http.MethodGet, "/api/v1/timeline/events?correlation_id="+correlation, nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("correlation status=%d; want %d", rec.Code, http.StatusOK)
	}
	var filtered map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &filtered); err != nil {
		t.Fatalf("filtered unmarshal: %v", err)
	}
	if int(filtered["count"].(float64)) < 1 {
		t.Fatalf("filtered count=%v; want >=1", filtered["count"])
	}
}

func TestTimelineEventsEndpoint_InvalidSince(t *testing.T) {
	h := NewHandler(Options{
		ReadInstallation: readFixture(Installation{}),
	})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/timeline/events?since=invalid", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestProvenanceEventsEndpoint(t *testing.T) {
	h := NewHandler(Options{
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
	})

	streamReq := httptest.NewRequest(http.MethodGet, "/api/v1/stream?layers=registry&interval_ms=10&max_events_per_second=10&max_events=1", nil)
	ctx, cancel := context.WithTimeout(streamReq.Context(), time.Second)
	defer cancel()
	streamReq = streamReq.WithContext(ctx)
	streamRec := httptest.NewRecorder()
	h.ServeHTTP(streamRec, streamReq)
	if streamRec.Code != http.StatusOK {
		t.Fatalf("stream status=%d; want %d", streamRec.Code, http.StatusOK)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/provenance/events?limit=5&layer=composite", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusOK)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if int(payload["count"].(float64)) < 1 {
		t.Fatalf("count=%v; want >=1", payload["count"])
	}
	items := payload["items"].([]any)
	first := items[0].(map[string]any)
	if first["layer"] != "composite" {
		t.Fatalf("layer=%v; want composite", first["layer"])
	}
	if first["source"] == "" {
		t.Fatalf("source missing")
	}
	if first["confidence"] == nil {
		t.Fatalf("confidence missing")
	}
}

func TestSnapshotsCaptureAndRetention(t *testing.T) {
	h := NewHandler(Options{
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/retention?max_snapshots=2", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("retention status=%d; want %d", rec.Code, http.StatusOK)
	}

	for _, label := range []string{"a", "b", "c"} {
		req = httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/capture?label="+label, nil)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("capture status=%d; want %d", rec.Code, http.StatusOK)
		}
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/snapshots?limit=10", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status=%d; want %d", rec.Code, http.StatusOK)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if int(payload["stored_count"].(float64)) != 2 {
		t.Fatalf("stored_count=%v; want 2", payload["stored_count"])
	}
	items := payload["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("len(items)=%d; want 2", len(items))
	}
	first := items[0].(map[string]any)
	if first["label"] != "c" {
		t.Fatalf("first.label=%v; want c newest first", first["label"])
	}
}

func TestSnapshotsCaptureUnavailableWithoutProviders(t *testing.T) {
	h := NewHandler(Options{})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/capture", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusServiceUnavailable)
	}
}

func TestSnapshotsDiff_DefaultLatestPair(t *testing.T) {
	h := NewHandler(Options{
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/capture?label=first", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("first capture status=%d; want %d", rec.Code, http.StatusOK)
	}

	// Change upstream payload to ensure a detectable diff.
	h.(*handler).opts.ReadInstallation = readFixture(deviceInstallation("fixture-unit-b"))
	req = httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/capture?label=second", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("second capture status=%d; want %d", rec.Code, http.StatusOK)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/diff", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("diff status=%d; want %d", rec.Code, http.StatusOK)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if int(payload["change_count"].(float64)) < 1 {
		t.Fatalf("change_count=%v; want >=1", payload["change_count"])
	}
	items := payload["items"].([]any)
	if len(items) < 1 {
		t.Fatalf("len(items)=%d; want >=1", len(items))
	}
}

func TestSnapshotsDiff_WithExplicitIDs(t *testing.T) {
	h := NewHandler(Options{
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/capture?label=a", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var aPayload map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &aPayload)
	aID := aPayload["snapshot"].(map[string]any)["id"].(string)

	h.(*handler).opts.ReadInstallation = readFixture(deviceInstallation("fixture-unit-x"))
	req = httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/capture?label=b", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var bPayload map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &bPayload)
	bID := bPayload["snapshot"].(map[string]any)["id"].(string)

	req = httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/diff?from_id="+aID+"&to_id="+bID+"&limit=5", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusOK)
	}
}

func TestSnapshotsDiff_ValidationErrors(t *testing.T) {
	h := NewHandler(Options{
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/diff", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d; want %d when snapshots missing", rec.Code, http.StatusNotFound)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/capture?label=only-one", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	req = httptest.NewRequest(http.MethodGet, "/api/v1/snapshots/diff?from_id=snap-1", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d; want %d for partial id params", rec.Code, http.StatusBadRequest)
	}
}

func TestSessionsSaveLoadAndList(t *testing.T) {
	h := NewHandler(Options{})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/save?name=investigation-a&search_query=service&timeline_correlation=reg-1&snapshot_from_id=snap-1&snapshot_to_id=snap-2", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("save status=%d; want %d", rec.Code, http.StatusOK)
	}
	var savePayload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &savePayload); err != nil {
		t.Fatalf("save unmarshal: %v", err)
	}
	session := savePayload["session"].(map[string]any)
	id := session["id"].(string)
	if id == "" {
		t.Fatalf("saved session id missing")
	}
	if session["name"] != "investigation-a" {
		t.Fatalf("session.name=%v; want investigation-a", session["name"])
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/sessions?limit=10", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status=%d; want %d", rec.Code, http.StatusOK)
	}
	var listPayload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &listPayload); err != nil {
		t.Fatalf("list unmarshal: %v", err)
	}
	if int(listPayload["count"].(float64)) < 1 {
		t.Fatalf("list count=%v; want >=1", listPayload["count"])
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/sessions/load?id="+id, nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("load status=%d; want %d", rec.Code, http.StatusOK)
	}
	var loadPayload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &loadPayload); err != nil {
		t.Fatalf("load unmarshal: %v", err)
	}
	loaded := loadPayload["session"].(map[string]any)
	if loaded["id"] != id {
		t.Fatalf("loaded id=%v; want %s", loaded["id"], id)
	}
}

func TestSessionsLoadValidation(t *testing.T) {
	h := NewHandler(Options{})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/sessions/load", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d; want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestIssueDraftAndExportEndpoints(t *testing.T) {
	h := NewHandler(Options{
		GatewayVersion:   "test-v",
		BuildID:          "test-b",
		ReadInstallation: readFixture(deviceInstallation("fixture-unit")),
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/issues/draft?title=Draft+Title&observation=Obs", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("draft status=%d; want %d", rec.Code, http.StatusOK)
	}
	var draft map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &draft); err != nil {
		t.Fatalf("draft unmarshal: %v", err)
	}
	if draft["title"] != "Draft Title" {
		t.Fatalf("title=%v; want Draft Title", draft["title"])
	}
	if !strings.Contains(draft["markdown"].(string), "## 1) Context") {
		t.Fatalf("markdown missing context section")
	}
	if _, ok := draft["evidence"].(map[string]any); !ok {
		t.Fatalf("evidence missing or invalid")
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/issues/export?title=Draft+Title", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("export status=%d; want %d", rec.Code, http.StatusOK)
	}
	var bundle map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &bundle); err != nil {
		t.Fatalf("export unmarshal: %v", err)
	}
	if bundle["format_version"] != "helianthus-issue-bundle/v1" {
		t.Fatalf("format_version=%v", bundle["format_version"])
	}
	if bundle["filename_hint"] == "" {
		t.Fatalf("filename_hint missing")
	}
}

func TestIssueEvidenceDistinguishesFailedInstallationFromEmpty(t *testing.T) {
	for _, failed := range []bool{false, true} {
		name := "empty"
		if failed {
			name = "unavailable"
		}
		t.Run(name, func(t *testing.T) {
			h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) {
				if failed {
					return deviceInstallation("fixture-failed-device"), errors.New("fixture reader detail")
				}
				return Installation{}, nil
			}}).(*handler)
			h.snapshots.capture("retained-snapshot", map[string]any{})
			h.timeline.add(StreamEventEnvelope{CorrelationID: "retained-event"})

			type issue struct {
				Markdown string
				Evidence map[string]json.RawMessage
			}
			for _, route := range []string{"draft", "export"} {
				req := httptest.NewRequest(http.MethodGet, "/api/v1/issues/"+route, nil)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				var report issue
				if err := json.Unmarshal(rec.Body.Bytes(), &report); rec.Code != http.StatusOK || err != nil {
					t.Fatalf("%s: status=%d decode=%v", route, rec.Code, err)
				}
				status := string(report.Evidence["installation_status"])
				devices := string(report.Evidence["registry_devices"])
				members := string(report.Evidence["driver_members"])
				if failed {
					if status != `"unavailable"` || devices != "" || members != "" ||
						!strings.Contains(report.Markdown, `"installation_status": "unavailable"`) {
						t.Errorf("%s: missing failure disclosure or unexpected installation data: %s", route, rec.Body)
					}
					for _, private := range []string{"fixture-failed-device", "fixture reader detail"} {
						if strings.Contains(rec.Body.String(), private) {
							t.Errorf("%s: disclosed %q", route, private)
						}
					}
				} else if status != "" || devices != "[]" || members != "[]" {
					t.Errorf("%s: successful empty read = status %q, devices %q, members %q", route, status, devices, members)
				}
				for key, retained := range map[string]string{
					"snapshots": "retained-snapshot", "timeline": "retained-event", "provenance": "retained-event",
				} {
					if !strings.Contains(string(report.Evidence[key]), retained) || !strings.Contains(report.Markdown, retained) {
						t.Errorf("%s: %s lost %q", route, key, retained)
					}
				}
			}
		})
	}
}

func TestVRCExplorerDeprecationEndpointRemoved(t *testing.T) {
	h := NewHandler(Options{})
	req := httptest.NewRequest(http.MethodGet, "/api/v1/deprecation/vrc-explorer", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d; want %d (endpoint should be removed)", rec.Code, http.StatusNotFound)
	}
}
