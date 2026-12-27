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

	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

type normalisedEvidence struct {
	Class, Qualification, Notice, SessionID string
	Decoded                                 bool
	Count                                   int
	Items                                   []string
}

func identificationEvidenceFixture(t *testing.T) ebusgateway.IdentificationEvidenceSnapshot {
	t.Helper()
	clock := time.Date(2026, 10, 14, 8, 0, 0, 0, time.UTC)
	bus := &syntheticBus{}
	for _, target := range []byte{0x15, 0x08, 0x26, 0x08} {
		clock = clock.Add(time.Second)
		bus.identify(clock, 0x71, target, 0xB5, target, 0x00, 0x01)
	}
	return bus.evidence
}

// driverIdentificationEvidence reads the retained exchanges of the running
// instance through the driver tools.
func driverIdentificationEvidence(t *testing.T, tools http.Handler) *normalisedEvidence {
	t.Helper()
	data := driverDocument[map[string]any](t, driverAttribute(t, tools, "query.bus_identification_evidence"))
	out := &normalisedEvidence{
		Class: data["evidence_class"].(string), Qualification: data["qualification"].(string),
		Notice: data["notice"].(string), SessionID: data["session_id"].(string),
		Decoded: data["decoded"].(bool), Count: int(data["count"].(float64)),
	}
	for _, raw := range data["items"].([]any) {
		item := raw.(map[string]any)
		out.Items = append(out.Items, strings.Join([]string{
			formatNum(item["address"]), formatNum(item["sequence"]), item["session_id"].(string),
			busParityTime(item["captured_at"]).(string), item["request_hex"].(string), item["response_hex"].(string),
		}, "|"))
	}
	return out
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
			formatNum(it.Address), formatNum(it.Sequence), it.SessionID, busParityTime(it.CapturedAt).(string), it.RequestHex, it.ResponseHex,
		}, "|"))
	}
	return n, false
}

// TestIdentificationEvidenceMCPAndGraphQLAgreeOnSharedStore reads the member of
// the running instance through the driver tools and the view of the same
// instance, requires identical normalised payloads (ordering, timestamps,
// session identity, count) and checks the limit argument of the view.
func TestIdentificationEvidenceMCPAndGraphQLAgreeOnSharedStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	site := newOwnedBusSite(t, ctx)
	site.identify(t, ctx, func(target byte) []byte {
		return []byte{1, 'F', 'I', 'X', 'T', 'R', target, 0, 1, 0}
	}, 0x15, 0x08, 0x26, 0x04)
	handler := newBusViewHandler(t, site.host, newGraphQLBusObservabilityProvider(site.store))
	tools := driverTools(t)
	cases := []struct {
		name, gqlLimit string
		wantErr        bool
		wantItems      int
	}{
		{"no_limit", "", false, 4},
		{"limit_1", "1", false, 1},
		{"limit_3", "3", false, 3},
		{"limit_above_count", "99", false, 4},
		{"limit_zero", "0", true, 0},
		{"limit_negative", "-1", true, 0},
		{"limit_string", `"x"`, true, 0},
		{"unknown_argument", "1, unexpected: true", true, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g, gErr := graphqlIdentificationEvidence(t, handler, tc.gqlLimit)
			if gErr != tc.wantErr {
				t.Fatalf("error mismatch: graphql=%v want=%v", gErr, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if len(g.Items) != tc.wantItems {
				t.Fatalf("items = %d, want %d", len(g.Items), tc.wantItems)
			}
			if tc.gqlLimit == "" {
				if m := driverIdentificationEvidence(t, tools); !reflect.DeepEqual(m, g) {
					t.Fatalf("surface drift\nmcp:     %+v\ngraphql: %+v", m, g)
				}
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

// The provider that completes the GraphQL view reads the owned evidence, and a
// failed read of the bus or of the evidence leaves the other.
func TestOwnedIdentificationEvidenceAcrossIndependentFailures(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	evidence := identificationEvidenceFixture(t)
	reference, bus := newSyntheticBusStore(cfg)
	bus.setIdentification(evidence)
	held := func(store *ebusgateway.BusObservabilityStore) (string, []string) {
		t.Helper()
		snapshot := newGraphQLBusObservabilityProvider(store).(graphql.IdentificationEvidenceProvider).IdentificationEvidence()
		var rows []string
		for _, exchange := range snapshot.Exchanges {
			rows = append(rows, strings.Join([]string{
				formatNum(exchange.Address), formatNum(exchange.Sequence), exchange.SessionID,
				exchange.CapturedAt.UTC().Format(time.RFC3339Nano), hex.EncodeToString(exchange.Request), hex.EncodeToString(exchange.Response),
			}, "|"))
		}
		slices.Sort(rows)
		return snapshot.SessionID, rows
	}
	wantSession, wantRows := held(reference)
	if len(wantRows) != 4 || wantSession == "" {
		t.Fatal("synthetic bus did not serve the reference evidence")
	}
	document, err := json.Marshal(evidence)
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
			session, rows := held(owned)
			if tc.evidenceAvailable {
				if session != wantSession || !slices.Equal(rows, wantRows) {
					t.Fatal("owned evidence disagrees with the synthetic reference")
				}
			} else if session != "" || len(rows) != 0 {
				t.Fatalf("failed owned read did not return the empty evidence: %q %v", session, rows)
			}
		})
	}
}
