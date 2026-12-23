package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

type normalisedEvidence struct {
	Class, Qualification, Notice, SessionID string
	Decoded                                 bool
	Count                                   int
	Items                                   []string
}

func identificationEvidenceFixture(t *testing.T) *ebusgateway.IdentificationEvidenceStore {
	t.Helper()
	clock := time.Date(2026, 10, 14, 8, 0, 0, 0, time.UTC)
	store := ebusgateway.NewIdentificationEvidenceStore(func() time.Time { clock = clock.Add(time.Second); return clock })
	for _, target := range []byte{0x15, 0x08, 0x26, 0x08} {
		if err := store.OnBusEvent(protocol.BusEvent{
			Kind: protocol.BusEventAttemptComplete, Outcome: protocol.BusOutcomeSuccess, HasRequest: true, HasResponse: true,
			Request:  protocol.Frame{Source: 0x71, Target: target, Primary: 0x07, Secondary: 0x04},
			Response: protocol.Frame{Data: []byte{0xB5, target, 0x00, 0x01}},
		}); err != nil {
			t.Fatalf("OnBusEvent: %v", err)
		}
	}
	return store
}

func mcpIdentificationEvidence(t *testing.T, store *ebusgateway.BusObservabilityStore, limitArg string) (*normalisedEvidence, bool) {
	t.Helper()
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	server.SetBusObservabilityProvider(newMCPBusObservabilityProvider(store))
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ebus_v1_bus_identification_evidence_list","arguments":` + limitArg + `}}`
	response := mcpRPC(t, server.Handler(), body)
	content, _ := response.Result["content"].([]any)
	if response.Error != nil || len(content) != 1 {
		return nil, true
	}
	var envelope map[string]any
	_ = json.Unmarshal([]byte(content[0].(map[string]any)["text"].(string)), &envelope)
	if envelope["error"] != nil {
		return nil, true
	}
	data := envelope["data"].(map[string]any)
	out := &normalisedEvidence{
		Class: data["evidence_class"].(string), Qualification: data["qualification"].(string),
		Notice: data["notice"].(string), SessionID: data["session_id"].(string),
		Decoded: data["decoded"].(bool), Count: int(data["count"].(float64)),
	}
	for _, raw := range data["items"].([]any) {
		item := raw.(map[string]any)
		out.Items = append(out.Items, strings.Join([]string{
			formatNum(item["address"]), formatNum(item["sequence"]), item["session_id"].(string),
			item["captured_at"].(string), item["request_hex"].(string), item["response_hex"].(string),
		}, "|"))
	}
	return out, false
}

func formatNum(v any) string { b, _ := json.Marshal(v); return string(b) }

func graphqlIdentificationEvidence(t *testing.T, handler http.Handler, limitArg string) (*normalisedEvidence, bool) {
	t.Helper()
	args := ""
	if limitArg != "" {
		args = "(limit: " + limitArg + ")"
	}
	query, _ := json.Marshal(map[string]string{"query": "{ owned: " + busViewField + `(instance: "primary") { bus_identification_evidence` + args + " { evidence_class decoded qualification notice session_id count items { address sequence session_id captured_at request_hex response_hex } } } }"})
	req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(string(query)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var out struct {
		Data struct {
			Owned *struct {
				E struct {
					EvidenceClass         string `json:"evidence_class"`
					Qualification, Notice string
					SessionID             string `json:"session_id"`
					Decoded               bool
					Count                 int
					Items                 []struct {
						Address, Sequence int
						SessionID         string `json:"session_id"`
						CapturedAt        string `json:"captured_at"`
						RequestHex        string `json:"request_hex"`
						ResponseHex       string `json:"response_hex"`
					}
				} `json:"bus_identification_evidence"`
			}
		} `json:"data"`
		Errors []any `json:"errors"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("graphql body: %v %s", err, rec.Body.String())
	}
	if len(out.Errors) > 0 || out.Data.Owned == nil {
		return nil, true
	}
	e := out.Data.Owned.E
	n := &normalisedEvidence{
		Class: e.EvidenceClass, Qualification: e.Qualification, Notice: e.Notice, SessionID: e.SessionID, Decoded: e.Decoded, Count: e.Count,
	}
	for _, it := range e.Items {
		n.Items = append(n.Items, strings.Join([]string{
			formatNum(it.Address), formatNum(it.Sequence), it.SessionID, it.CapturedAt, it.RequestHex, it.ResponseHex,
		}, "|"))
	}
	return n, false
}

// TestIdentificationEvidenceMCPAndGraphQLAgreeOnSharedStore executes the MCP
// tool and the view of the same running instance and requires identical
// normalised payloads (ordering, timestamps, session identity, count, limit)
// and identical accept/reject behaviour for invalid limits.
func TestIdentificationEvidenceMCPAndGraphQLAgreeOnSharedStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	site := newOwnedBusSite(t, ctx)
	site.identify(t, ctx, func(target byte) []byte {
		return []byte{1, 'F', 'I', 'X', 'T', 'R', target, 0, 1, 0}
	}, 0x15, 0x08, 0x26, 0x04)
	handler := newBusViewHandler(t, site.host, newGraphQLBusObservabilityProvider(site.store))
	cases := []struct {
		name, mcpArgs, gqlLimit string
		wantErr                 bool
		wantItems               int
	}{
		{"no_limit", `{}`, "", false, 4},
		{"limit_1", `{"limit":1}`, "1", false, 1},
		{"limit_3", `{"limit":3}`, "3", false, 3},
		{"limit_above_count", `{"limit":99}`, "99", false, 4},
		{"limit_zero", `{"limit":0}`, "0", true, 0},
		{"limit_negative", `{"limit":-1}`, "-1", true, 0},
		{"limit_string", `{"limit":"x"}`, `"x"`, true, 0},
		{"unknown_argument", `{"limit":1,"unexpected":true}`, "1, unexpected: true", true, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, mErr := mcpIdentificationEvidence(t, site.store, tc.mcpArgs)
			g, gErr := graphqlIdentificationEvidence(t, handler, tc.gqlLimit)
			if mErr != tc.wantErr || gErr != tc.wantErr {
				t.Fatalf("error mismatch: mcp=%v graphql=%v want=%v", mErr, gErr, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if len(m.Items) != tc.wantItems {
				t.Fatalf("items = %d, want %d", len(m.Items), tc.wantItems)
			}
			if !reflect.DeepEqual(m, g) {
				t.Fatalf("surface drift\nmcp:     %+v\ngraphql: %+v", m, g)
			}
		})
	}
}

type identificationReadFixture struct {
	ebusgateway.OwnedBusReadSource
	capture, evidence       []byte
	captureErr, evidenceErr error
}

func (source identificationReadFixture) BusSnapshot(string) ([]byte, error) {
	return source.capture, source.captureErr
}

func (source identificationReadFixture) BusIdentificationEvidence(string) ([]byte, error) {
	return source.evidence, source.evidenceErr
}

// The MCP tool and the provider that completes the GraphQL view read the same
// evidence, and a failed read of the bus or of the evidence leaves the other.
func TestOwnedIdentificationEvidenceSurfaceParityAcrossIndependentFailures(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	lent := ebusgateway.NewBusObservabilityStore(cfg)
	t.Cleanup(func() { _ = lent.Close() })
	evidence := identificationEvidenceFixture(t)
	lent.SetLentIdentificationEvidence(evidence)
	want, failed := mcpIdentificationEvidence(t, lent, `{}`)
	if failed || want.Count != 4 || len(want.Items) != 4 || want.SessionID == "" {
		t.Fatal("lending route did not serve the reference evidence")
	}
	document, err := json.Marshal(evidence.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	capture := []byte(`{"summary":{"messages":{"count":3}}}`)
	readErr := errors.New("fixture read unavailable")
	for _, tc := range []struct {
		name                            string
		source                          identificationReadFixture
		busAvailable, evidenceAvailable bool
	}{
		{"both available", identificationReadFixture{capture: capture, evidence: document}, true, true},
		{"bus read fails", identificationReadFixture{capture: capture, captureErr: readErr, evidence: document}, false, true},
		{"evidence read fails", identificationReadFixture{capture: capture, evidence: document, evidenceErr: readErr}, true, false},
		{"evidence document fails", identificationReadFixture{capture: capture, evidence: []byte(`{"SessionID":"partial","exchanges":[false]}`)}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owned := ebusgateway.NewOwnedBusObservabilityStore(cfg, tc.source, "fixture")
			if snapshot, available := owned.ReadSnapshot(); available != tc.busAvailable ||
				(available && snapshot.Summary.Messages.Count != 3) {
				t.Fatal("availability or contents of the bus snapshot changed")
			}
			m, mErr := mcpIdentificationEvidence(t, owned, `{}`)
			if mErr {
				t.Fatal("the MCP tool failed")
			}
			held := newGraphQLBusObservabilityProvider(owned).(graphql.IdentificationEvidenceProvider).IdentificationEvidence()
			var rows []string
			for _, exchange := range held.Exchanges {
				rows = append(rows, strings.Join([]string{
					formatNum(exchange.Address), formatNum(exchange.Sequence), exchange.SessionID,
					exchange.CapturedAt.UTC().Format(time.RFC3339Nano), hex.EncodeToString(exchange.Request), hex.EncodeToString(exchange.Response),
				}, "|"))
			}
			slices.Sort(rows)
			served := slices.Sorted(slices.Values(m.Items))
			if held.SessionID != m.SessionID || !slices.Equal(rows, served) {
				t.Fatalf("owned evidence differs between surfaces: MCP %v, GraphQL provider %v", served, rows)
			}
			if tc.evidenceAvailable {
				if !reflect.DeepEqual(m, want) {
					t.Fatal("owned evidence disagrees with the lending reference")
				}
			} else if m.Count != 0 || len(m.Items) != 0 || m.SessionID != "" ||
				m.Class != want.Class || m.Qualification != want.Qualification ||
				m.Notice != want.Notice || m.Decoded != want.Decoded {
				t.Fatal("failed owned read did not return the empty raw evidence envelope")
			}
		})
	}
}
