package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

// This #1020 slice maps the bus members of the driver's view to the MCP bus
// tools. It does not graduate tools.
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

func busParityMCP(t *testing.T, server *mcp.Server, name string, limit int) map[string]any {
	t.Helper()
	args := fmt.Sprintf(`{"name":%q,"arguments":{"limit":%d}}`, name, limit)
	if name == "ebus_v1_bus_summary_get" {
		args = fmt.Sprintf(`{"name":%q,"arguments":{}}`, name)
	}
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":` + args + `}`
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	var response struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error any `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil || response.Error != nil || len(response.Result.Content) != 1 {
		t.Fatalf("MCP dispatch: err=%v body=%s", err, rec.Body.String())
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(response.Result.Content[0].Text), &env); err != nil {
		t.Fatal(err)
	}
	if env["error"] != nil {
		t.Fatalf("MCP %s error: %v", name, env["error"])
	}
	meta := env["meta"].(map[string]any)
	var rawEnvelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal([]byte(response.Result.Content[0].Text), &rawEnvelope); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(rawEnvelope.Data)
	if meta["data_hash"] != hex.EncodeToString(sum[:]) {
		t.Fatalf("%s: data hash does not match payload", name)
	}
	return env
}

// Explicit selection preserves only the declared mapping. Missing optional MCP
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

// The bus owner rejects response-less attempts. Use a provider snapshot to
// exercise retained rows with absent response bytes at the dispatch boundary.
type busParityMCPIdentificationFixture struct {
	mcp.IdentificationEvidenceSnapshot
}

func (f busParityMCPIdentificationFixture) IdentificationEvidence() mcp.IdentificationEvidenceSnapshot {
	return f.IdentificationEvidenceSnapshot
}

func TestBusMCPServesAnAbsentIdentificationResponse(t *testing.T) {
	invoker := &busParityInvoker{}
	server, err := mcp.NewServer(registry.NewDeviceRegistry(nil), invoker)
	if err != nil {
		t.Fatal(err)
	}
	server.SetIdentificationEvidenceProvider(busParityMCPIdentificationFixture{mcp.IdentificationEvidenceSnapshot{
		SessionID: "synthetic", Exchanges: []mcp.IdentificationEvidenceExchange{{
			Address: 0x15, Sequence: 1, SessionID: "synthetic", CapturedAt: time.Unix(100, 123).UTC(), Request: []byte{0x71, 0x15, 0x07, 0x04, 0x00},
		}},
	}})
	list := busParityMCP(t, server, "ebus_v1_bus_identification_evidence_list", 1)["data"].(map[string]any)
	items := list["items"].([]any)
	if list["count"] != float64(1) || len(items) != 1 {
		t.Fatalf("missing retained row: %v", list)
	}
	item := items[0].(map[string]any)
	if item["request_hex"] != "7115070400" || item["response_hex"] != "" {
		t.Fatalf("absent response must be an empty string: %v", item)
	}
	if invoker.calls != 0 {
		t.Fatal("read invoked native method")
	}
}

func TestBusGraphQLParityRetainedEvidence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	site := newOwnedBusSite(t, ctx)
	store := site.store
	invoker := &busParityInvoker{}
	server, err := mcp.NewServer(registry.NewDeviceRegistry(nil), invoker)
	if err != nil {
		t.Fatal(err)
	}
	server.SetBusObservabilityProvider(newMCPBusObservabilityProvider(store))
	handler := newBusViewHandler(t, site.host, newGraphQLBusObservabilityProvider(store))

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
				for _, surface := range []struct{ name, tool string }{
					{"summary", "ebus_v1_bus_summary_get"}, {"messages", "ebus_v1_bus_messages_list"},
					{"periodicity", "ebus_v1_bus_periodicity_list"}, {"identification", "ebus_v1_bus_identification_evidence_list"}} {
					env := busParityMCP(t, server, surface.tool, limit)
					if err := busParityCompare(surface.name, env["data"], graph[surface.name]); err != nil {
						t.Fatal(err)
					}
					if surface.name == "identification" {
						data := env["data"].(map[string]any)
						other := graph[surface.name].(map[string]any)
						if data["notice"] != busParityNotice || other["notice"] != busParityNotice {
							t.Fatal("evidence notice drift")
						}
						if data["evidence_class"] != "raw" || data["qualification"] != "none" || data["decoded"] != false {
							t.Fatal("raw evidence meaning changed")
						}
						if state != "empty" {
							items := data["items"].([]any)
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
							if data["count"] != float64(2) || last["session_id"] != evidenceBefore.SessionID || last["sequence"] != wantSequence || last["captured_at"] != held.CapturedAt.UTC().Format(time.RFC3339Nano) {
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
					if busParityCompare(surface.name, env["data"], damaged) == nil {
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
			if invoker.calls != 0 {
				t.Fatal("read invoked native method")
			}
		})
	}

	// Losing the passive connection withdraws the view of the instance, while
	// the MCP tools keep the retained rows.
	rows := func() any {
		return []any{
			busParityMapped("messages", busParityMCP(t, server, "ebus_v1_bus_messages_list", 10)["data"]).(map[string]any)["items"],
			busParityMapped("periodicity", busParityMCP(t, server, "ebus_v1_bus_periodicity_list", 10)["data"]).(map[string]any)["count"],
			busParityMCP(t, server, "ebus_v1_bus_identification_evidence_list", 10)["data"].(map[string]any)["items"],
		}
	}
	retained := rows()
	_ = site.listener.Close()
	_ = site.passive.Close()
	waitOwnedBusRead(t, "retained rows of the lost passive connection", func() bool {
		capability := store.Snapshot().Summary.Status.Capability
		return !capability.PassiveAvailable && capability.PassiveState == "unavailable" &&
			capability.PassiveReason == "socket_loss" && reflect.DeepEqual(rows(), retained)
	})
	waitOwnedBusRead(t, "withdrawn view", func() bool {
		_, issues := runBusQuery(t, ctx, handler, "{ owned: "+busViewField+`(instance: "primary") { bus_identification_evidence { count } } }`)
		return len(issues) == 1 && strings.Contains(string(issues[0]), `"unavailable"`)
	})
}

// busParityTime spells a timestamp in UTC. The tools keep the zone of the
// observation and the view does not.
func busParityTime(value any) any {
	text, _ := value.(string)
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return value
	}
	return at.UTC().Format(time.RFC3339Nano)
}

// Keep the native invoker observable independently of provider snapshot reads.
type busParityInvoker struct{ calls int }

func (i *busParityInvoker) Invoke(context.Context, router.Plane, string, map[string]any) (any, error) {
	i.calls++
	return nil, fmt.Errorf("unexpected native acquisition")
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
