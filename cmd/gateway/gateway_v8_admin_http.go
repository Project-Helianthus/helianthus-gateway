package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mdns"
)

var (
	buildVersion        = "dev"
	buildID             = "unknown"
	startHTTPServerFn   func(context.Context, ebusgateway.Config, *graphql.Builder, *graphql.BroadcastHub, graphql.SemanticProvider, mcp.ScheduleWriter, mcp.ConfigWriter, *ebusgateway.BusObservabilityStore) (*http.Server, mdns.Advertiser, error)
	instanceGUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

	// Expvar callbacks resolve the same counter reader as the metrics
	// endpoint. Registration stays process-wide; each run supplies its reader.
	v8RolloutExpvarPublishOnce sync.Once
	v8RolloutExpvarCurrent     atomic.Pointer[v8RolloutExpvarSource]

	// v8AdminEventsCurrentReader is the indirection layer for the
	// /debug/v8/admin-events HTTP surface. Same rationale as
	// v8RolloutExpvarCurrent: the handler is registered ONCE at
	// startHTTPServer and dereferences this atomic.Pointer at
	// request time. run() updates the pointer on each invocation
	// (test re-entry safe). Without a readable instance the handler
	// returns an empty events array + dropped=0, so the contract
	// degrades cleanly without 404-ing.
	v8AdminEventsCurrentReader atomic.Pointer[v8AdminEventsReader]
)

// v8RolloutExpvarSource reads the same counters as the metrics endpoint.
type v8RolloutExpvarSource struct {
	read func() ebusgateway.V8RolloutSnapshot
}

// v8AdminEventsReader reads the admin events of the driver instance, and
// reports false when the instance has no diagnostics.
type v8AdminEventsReader func(peek bool) (v8AdminEventsResponse, bool)

func wireV8AdminEvents(key string) {
	diagnostics := currentOwnedAdapterView(key, heatingFactory().AdapterDiagnostics)
	reader := v8AdminEventsReader(func(peek bool) (v8AdminEventsResponse, bool) {
		view, ok := diagnostics()
		if !ok {
			return v8AdminEventsResponse{}, false
		}
		events, dropped := view.V8AdminEvents(peek)
		resp := v8AdminEventsResponse{
			Events:  make([]v8AdminEventJSON, len(events)),
			Dropped: dropped,
		}
		for i, event := range events {
			resp.Events[i] = v8AdminEventJSON{
				At:         event.At,
				Kind:       event.Kind,
				FSMState:   event.FSMState,
				Byte:       fmt.Sprintf("0x%02X", event.Byte),
				WasEscaped: event.WasEscaped,
			}
		}
		return resp, true
	})
	v8AdminEventsCurrentReader.Store(&reader)
}

type v8AdminEventsResponse struct {
	Events  []v8AdminEventJSON `json:"events"`
	Dropped uint64             `json:"dropped"`
}

// v8AdminEventJSON is the per-event wire shape returned by
// /debug/v8/admin-events. Mirrors v8classifier.ClassifierAdminEvent
// but encodes the enums as stable string labels.
type v8AdminEventJSON struct {
	// At is the monotonic-clock observation time of the event.
	// Encoded as RFC3339Nano for human-readable parsing without
	// loss of resolution.
	At time.Time `json:"at"`

	// Kind is the v8classifier.AdminEventKind label (e.g.
	// "protocol_fault", "aa_injection_drop").
	Kind string `json:"kind"`

	// FSMState is the telegram_fsm.State label at the time of
	// the event (e.g. "MASTER_HEADER", "MASTER_PAYLOAD").
	FSMState string `json:"fsm_state"`

	// Byte is the wire byte that triggered the event, encoded
	// as a 0x-prefixed two-digit hex string for human
	// readability (e.g. "0xAA"). Zero-valued for non-byte
	// events (queue overflow, echo timeouts).
	Byte string `json:"byte"`

	// WasEscaped reports whether the byte arrived as an
	// escape-decoded payload (true) or as a raw wire byte
	// (false). The shadow→enforce promotion gate uses this to
	// distinguish true-positive AA-injection (raw wire 0xAA
	// mid-frame) from data-byte 0xAA that arrived legitimately
	// via the ENS 0xA9 escape sequence.
	WasEscaped bool `json:"was_escaped"`
}

// handleV8AdminEvents returns the active v8 classifier's admin
// event ring buffer as JSON.
//
// **Default GET drains the ring** (destructive). Each successful
// GET returns the events accumulated since the last drain and
// EMPTIES the buffer. This is the documented contract for
// long-running poller tooling. Operators MUST poll at a steady
// cadence (every few seconds in production); a stuck consumer
// drops the OLDEST events FIFO and the `dropped` field surfaces
// the saturation.
//
// **`?peek=true` returns events WITHOUT draining** (non-
// destructive). For ad-hoc operator inspection (`curl | jq`,
// browser visit, dashboards, health checks) that should NOT
// consume the long-running poller's evidence stream. The full
// ring contents are returned every time — the operator is
// responsible for de-duplicating against prior peeks. Codex
// round-1 LOW on PR #657 — the GET-drain footgun when
// concurrent consumers share the HTTP surface.
//
// Nil-safe: when no classifier is registered (non-adapter-direct
// transport, or run() not yet completed), returns
// `{"events": [], "dropped": 0}` so probing tooling sees a
// well-formed response on every transport rather than 404-ing.
//
// Only GET is accepted — POST/etc respond 405 to avoid surprising
// side effects.
func handleV8AdminEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	peekOnly := r.URL.Query().Get("peek") == "true"

	resp := readV8AdminEvents(peekOnly)

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if peekOnly {
		// Peek is idempotent. `private` keeps shared
		// intermediary caches (CDNs, reverse proxies) from
		// storing the response on behalf of unrelated
		// operators — this is a debug surface, not public
		// content. `max-age=1` keeps tooling that polls every
		// few seconds from seeing stale data while still
		// allowing the browser's own cache to debounce
		// duplicate-refresh storms. Codex round-2 LOW on
		// PR #657.
		w.Header().Set("Cache-Control", "private, max-age=1")
	} else {
		// Drain is destructive, the same response is never
		// valid twice. Tools that cache the response would
		// silently mask new events.
		w.Header().Set("Cache-Control", "no-store")
	}
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		log.Printf("/debug/v8/admin-events: encode error: %v", err)
	}
}

func readV8AdminEvents(peekOnly bool) v8AdminEventsResponse {
	if read := v8AdminEventsCurrentReader.Load(); read != nil {
		if resp, ok := (*read)(peekOnly); ok {
			return resp
		}
	}
	return v8AdminEventsResponse{Events: []v8AdminEventJSON{}}
}
