package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-ebusreg/router"
)

// This #1020 slice maps the bus members of the driver's view to the query
// members that the driver tools read.
// The MCP envelope (contract, consistency, timestamp, hash, error), protocol
// specimens (no GraphQL counterpart), and bus summary aggregates (counters,
// errors, frames, busy, reconstructor, specimen counts) are outside this mapping.
// Status mapping is limited to retained age, transport and passive availability;
// publisher cadence, other capability flags, endpoint/tap state, warmup, timing
// quality, degraded reasons, admission, startup and feature flags are separate slices.
// Notice prose uses each surface's field spelling and is checked separately.
const busParityStatusQuery = `last_updated_at: last_updated_at transport_class: transport_class
 capability { passive_available: passive_available passive_state: passive_state passive_reason: passive_reason }`

const busParityQuery = `query($limit: Int) { owned: ` + busViewField + `(instance: "primary") {
 summary: bus_summary { last_updated_at: last_updated_at messages { count capacity } periodicity { count capacity }
 status { ` + busParityStatusQuery + ` } }
 messages: bus_messages(limit: $limit) { count capacity status { ` + busParityStatusQuery + ` }
 items { scope family frame_type: frame_type outcome observed_at: observed_at source_address: source_address
 target_address: target_address request_len: request_len response_len: response_len } }
 periodicity: bus_periodicity(limit: $limit) { count capacity status { ` + busParityStatusQuery + ` }
 items { source_bucket: source_bucket target_bucket: target_bucket primary secondary family state last_seen: last_seen
 sample_count: sample_count last_interval: last_interval mean_interval: mean_interval min_interval: min_interval max_interval: max_interval } }
 identification: bus_identification_evidence(limit: $limit) { evidence_class: evidence_class decoded qualification notice
 session_id: session_id count items { address sequence session_id: session_id captured_at: captured_at request_hex: request_hex response_hex: response_hex } }
} }`

func busParityJSON(t *testing.T, handler http.Handler, limit int) map[string]any {
	t.Helper()
	body, err := json.Marshal(map[string]any{"query": busParityQuery, "variables": map[string]any{"limit": limit}})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var result map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusOK || result["errors"] != nil {
		t.Fatalf("GraphQL response: %s", rec.Body.String())
	}
	return result["data"].(map[string]any)["owned"].(map[string]any)
}

// Explicit selection preserves only the declared mapping. Missing optional member
// keys map to GraphQL null; omitted MCP items map to the GraphQL empty list.
func busParitySelect(value any, fields ...string) map[string]any {
	source, _ := value.(map[string]any)
	out := make(map[string]any, len(fields))
	for _, key := range fields {
		out[key] = source[key]
	}
	return out
}
func busParityStatus(value any) any {
	if value == nil {
		return nil
	}
	out := busParitySelect(value, "last_updated_at", "transport_class", "capability")
	out["capability"] = busParitySelect(out["capability"], "passive_available", "passive_state", "passive_reason")
	return out
}
func busParityMapped(name string, value any) any {
	if name == "summary" {
		if value == nil {
			return nil
		}
		out := busParitySelect(value, "last_updated_at", "messages", "periodicity", "status")
		out["status"] = busParityStatus(out["status"])
		return out
	}
	source := value.(map[string]any)
	out := busParitySelect(source, "count", "capacity", "status", "items")
	if name == "identification" {
		out = busParitySelect(source, "evidence_class", "decoded", "qualification", "session_id", "count", "items")
	} else {
		out["status"] = busParityStatus(out["status"])
	}
	items := []any{}
	if list, ok := source["items"].([]any); ok {
		for _, raw := range list {
			switch name {
			case "periodicity":
				item := busParitySelect(raw, "source_bucket", "target_bucket", "primary", "secondary", "family", "state", "last_seen", "sample_count",
					"last_interval", "mean_interval", "min_interval", "max_interval")
				item["last_seen"] = busParityTime(item["last_seen"])
				items = append(items, item)
			case "messages":
				item := maps.Clone(raw.(map[string]any))
				item["observed_at"] = busParityTime(item["observed_at"])
				items = append(items, item)
			default:
				items = append(items, raw)
			}
		}
	}
	out["items"] = items
	return out
}
func busParityCompare(name string, mcpValue, graphqlValue any) error {
	left, right := busParityMapped(name, mcpValue), busParityMapped(name, graphqlValue)
	if !reflect.DeepEqual(left, right) {
		return fmt.Errorf("%s parity: MCP=%v GraphQL=%v", name, left, right)
	}
	return nil
}

func TestBusGraphQLParityRetainedEvidence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	site := newOwnedBusSite(t, ctx)
	store := site.store
	handler := newBusViewHandler(t, site.host, newGraphQLBusObservabilityProvider(store))
	tools := driverTools(t)
	member := func(t *testing.T, local string) map[string]any {
		t.Helper()
		return driverDocument[map[string]any](t, driverAttribute(t, tools, local))
	}

	for _, state := range []string{"empty", "populated", "refused_identification"} {
		t.Run(state, func(t *testing.T) {
			switch state {
			case "populated":
				// Identify out of address order; the instance owns ordering and provenance.
				site.identify(t, ctx, ownedFixtureIdentity, 0x15, 0x08)
				// Two retained periodicity series with repeated observations.
				for _, secondary := range []byte{4, 5} {
					for range 2 {
						site.writePassive(t, [2]byte{7, secondary})
					}
				}
				waitOwnedBusRead(t, "passive observations", func() bool {
					return countOwnedPassiveMessages(store.Snapshot().Messages) == 4
				})
			case "refused_identification":
				// A failed attempt must not replace successful exchanges or their capture times.
				retained := store.IdentificationEvidence()
				site.identify(t, ctx, func(byte) []byte { return nil }, 0x50)
				if held := store.IdentificationEvidence(); !reflect.DeepEqual(retained, held) {
					t.Fatal("failed acquisition replaced retained evidence")
				}
			}
			busBefore := store.Snapshot()
			evidenceBefore := store.IdentificationEvidence()
			wantMessages, wantSeries, wantEvidence := 0, 0, 0
			if state != "empty" {
				wantMessages, wantSeries, wantEvidence = 4, 2, 2
			}
			if countOwnedPassiveMessages(busBefore.Messages) != wantMessages || len(busBefore.Periodicity) != wantSeries || len(evidenceBefore.Exchanges) != wantEvidence {
				t.Fatalf("the instance did not retain the expected rows: %+v %+v", busBefore, evidenceBefore)
			}
			// Compare retained rows and age; warmup elapsed time and busy ratios
			// are derived from the runtime clock and outside this parity slice.
			before, _ := json.Marshal([]any{busBefore.Messages, busBefore.Periodicity, busBefore.Summary.LastUpdatedAt, evidenceBefore})
			for _, limit := range []int{1, 10} {
				graph := busParityJSON(t, handler, limit)
				for _, surface := range []struct{ name, local string }{
					{"summary", "query.bus_summary"}, {"messages", "query.bus_messages"},
					{"periodicity", "query.bus_periodicity"}, {"identification", "query.bus_identification_evidence"}} {
					// The member holds every retained row; the view honours its limit.
					// The view takes the last rows of the message and periodicity
					// lists, and the newest exchanges, which the identification
					// member orders by address.
					data := member(t, surface.local)
					if surface.name != "identification" {
						data = busParityLimited(data, limit)
					}
					if surface.name != "identification" || limit == 10 {
						if err := busParityCompare(surface.name, data, graph[surface.name]); err != nil {
							t.Fatal(err)
						}
					}
					if surface.name == "identification" {
						other := graph[surface.name].(map[string]any)
						if data["notice"] != busParityNotice || other["notice"] != busParityNotice {
							t.Fatal("evidence notice drift")
						}
						if data["evidence_class"] != "raw" || data["qualification"] != "none" || data["decoded"] != false {
							t.Fatal("raw evidence meaning changed")
						}
						if state != "empty" {
							items := other["items"].([]any)
							last := items[len(items)-1].(map[string]any)
							wantSequence := float64(1)
							if limit == 1 {
								wantSequence = 2
							}
							held := evidenceBefore.Exchanges[len(evidenceBefore.Exchanges)-1]
							for _, exchange := range evidenceBefore.Exchanges {
								if float64(exchange.Sequence) == wantSequence {
									held = exchange
								}
							}
							if other["count"] != float64(2) || last["session_id"] != evidenceBefore.SessionID || last["sequence"] != wantSequence || busParityTime(last["captured_at"]) != held.CapturedAt.UTC().Format(time.RFC3339Nano) {
								t.Fatalf("retained provenance/age changed: %v, want %+v", last, held)
							}
						}
					}
					// A one-sided projection fault must be rejected by the same oracle used
					// above, for every surface and state (including empty retained state).
					damaged := busParitySelect(graph[surface.name])
					for key, value := range graph[surface.name].(map[string]any) {
						damaged[key] = value
					}
					if surface.name == "summary" {
						damaged["last_updated_at"] = "corrupted"
					} else {
						damaged["count"] = float64(-1)
					}
					if busParityCompare(surface.name, graph[surface.name], damaged) == nil {
						t.Fatalf("%s fault was not detected", surface.name)
					}
				}
				if state != "empty" {
					summary := graph["summary"].(map[string]any)
					if summary["last_updated_at"] != busBefore.Summary.LastUpdatedAt.Format(time.RFC3339Nano) {
						t.Fatal("last-known-good age lost")
					}
				}
			}
			busAfter := store.Snapshot()
			evidenceAfter := store.IdentificationEvidence()
			after, _ := json.Marshal([]any{busAfter.Messages, busAfter.Periodicity, busAfter.Summary.LastUpdatedAt, evidenceAfter})
			if string(before) != string(after) {
				t.Fatal("read changed retained native evidence")
			}
		})
	}

	// Losing the passive connection withdraws the view of the instance and the
	// values of its members. The host keeps the rows it retained.
	retainedMessages, retainedEvidence := store.Snapshot().Messages, store.IdentificationEvidence()
	_ = site.listener.Close()
	_ = site.passive.Close()
	waitOwnedBusRead(t, "withdrawn view", func() bool {
		_, issues := runBusQuery(t, ctx, handler, "{ owned: "+busViewField+`(instance: "primary") { bus_identification_evidence { count } } }`)
		return len(issues) == 1 && strings.Contains(string(issues[0]), `"unavailable"`)
	})
	for _, local := range []string{"query.bus_summary", "query.bus_messages", "query.bus_periodicity", "query.bus_identification_evidence"} {
		if value := driverAttribute(t, tools, local); len(value) != 0 {
			t.Fatalf("%s is served without a running instance: %s", local, value)
		}
	}
	if !reflect.DeepEqual(store.Snapshot().Messages, retainedMessages) || !reflect.DeepEqual(store.IdentificationEvidence(), retainedEvidence) {
		t.Fatal("the lost connection changed the retained rows of the host")
	}
}

// busParityLimited keeps the newest rows of a member, as the view does for its
// limit argument.
func busParityLimited(data map[string]any, limit int) map[string]any {
	if items, ok := data["items"].([]any); ok && len(items) > limit {
		data["items"] = items[len(items)-limit:]
	}
	return data
}

// busParityTime spells a timestamp in UTC. The members keep the zone of the
// observation and the view does not.
func busParityTime(value any) any {
	text, _ := value.(string)
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return value
	}
	return at.UTC().Format(time.RFC3339Nano)
}

const busParityNotice = "Raw bytes of the directed 07 04 identification exchange as seen by the gateway bus observer. " +
	"request_hex is QQ ZZ PB SB NN [data]; response_hex is NN [data]; CRC and ACK bytes are not retained. " +
	"Nothing is decoded, normalised or qualified."

// siteRouting holds the device registry and broadcast router of one synthetic
// site.
type siteRouting struct {
	Registry *registry.DeviceRegistry
	Router   *router.BusEventRouter
}

func newSiteRouting(providers []registry.PlaneProvider) *siteRouting {
	return &siteRouting{Registry: registry.NewDeviceRegistry(providers), Router: router.NewBusEventRouter(nil)}
}

// refreshPlanes routes broadcasts to the planes of every registered device.
func (site *siteRouting) refreshPlanes() int {
	var planes []router.Plane
	site.Registry.Iterate(func(entry registry.DeviceEntry) bool {
		for _, plane := range entry.Planes() {
			if routed, ok := plane.(router.Plane); ok {
				planes = append(planes, routed)
			}
		}
		return true
	})
	site.Router.SetPlanes(planes)
	return len(planes)
}
