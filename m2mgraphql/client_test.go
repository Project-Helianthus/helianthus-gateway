package m2mgraphql

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

type graphTestTransport func(*http.Request) (*http.Response, error)

func (transport graphTestTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func TestClientTraversalCatalogReferences(t *testing.T) {
	schema, ctx, cuts := graphFixture(t, true)
	handler := newGraphHandler(t, schema, ctx)
	client := &Client{
		url: route,
		http: &http.Client{Transport: graphTestTransport(func(request *http.Request) (*http.Response, error) {
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			return recorder.Result(), nil
		})},
	}
	view := cuts.view
	for _, tc := range []struct {
		ref     semreg.ElementRef
		request GraphElementRef
	}{
		{semreg.CoreElement("relation.relays", "1.0.0"), GraphElementRef{ID: "relation.relays", Version: "1.0.0", Owner: GraphElementOwner{Kind: "core", Contract: "helianthus.semantic.kernel/v1"}}},
		{semreg.PackElement(semreg.DefinitionRef{Pack: semreg.PackRef{ID: "helianthus.pack.pv", Version: "1.0.0"}, ID: "pv.relation.system_inverter", Version: "1.0.0"}), GraphElementRef{ID: "pv.relation.system_inverter", Version: "1.0.0", Owner: GraphElementOwner{Kind: "pack", Pack: &GraphPackRef{ID: "helianthus.pack.pv", Version: "1.0.0"}}}},
	} {
		t.Run(string(tc.ref.Owner.Kind), func(t *testing.T) {
			want, err := graph.Traverse(view.Cut, view.Members, view.Catalog, graph.TraversalRequest{
				Entry:     graph.EntryPoint{Kind: graph.EntryResource, Resource: "resource:inverter"},
				Direction: graph.DirectionIncoming, Depth: 1, PageSize: 4, Planes: []graph.PlaneID{"energy", "provenance"}, Definitions: []semreg.ElementRef{tc.ref},
			})
			graphMust(t, err)
			if len(want.Relations) != 1 || want.Relations[0].Definition != tc.ref {
				t.Fatalf("fixture did not select %s: %+v", tc.ref, want.Relations)
			}
			response, err := client.SemanticTraversal(WithRateLimitKey(context.Background(), t.Name()), SemanticTraversalRequest{
				GraphPage: GraphPage{PageSize: 4}, Entry: GraphEntry{Kind: "resource", Resource: "resource:inverter"},
				Direction: "incoming", Depth: 1, Planes: []string{"energy", "provenance"}, Definitions: []GraphElementRef{tc.request},
			})
			graphMust(t, err)
			var body graphResponse
			graphMust(t, json.Unmarshal(response.Body, &body))
			got, _ := body.Data["semantic_traversal"].(string)
			if len(body.Errors) != 0 || got == "" {
				t.Fatalf("traversal response: %s", response.Body)
			}
			var page graph.TraversalPage
			graphMust(t, json.Unmarshal([]byte(got), &page))
			if !reflect.DeepEqual(page, want) {
				t.Fatalf("got %+v, want SemReg traversal %+v", page, want)
			}
		})
	}
}

// The client posts each read's fixed document to a handler and the answer is
// the one the local schema gives for the same request.
func TestClientGraphReadsMatchLocalSchema(t *testing.T) {
	schema, ctx, cuts := newGraphFixture(t)
	handler := newGraphHandler(t, schema, ctx)
	var seen []map[string]any
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var envelope map[string]any
		graphMust(t, json.Unmarshal(body, &envelope))
		seen = append(seen, envelope)
		r.Body = io.NopCloser(bytes.NewReader(body))
		handler.ServeHTTP(w, r.WithContext(WithRateLimitKey(r.Context(), "client-"+envelope["operationName"].(string))))
	}))
	defer server.Close()
	client := &Client{url: server.URL + route, asset: "asset:unused", http: server.Client()}

	decode := func(t *testing.T, response Response, err error) string {
		t.Helper()
		graphMust(t, err)
		var body graphResponse
		graphMust(t, json.Unmarshal(response.Body, &body))
		if len(body.Errors) != 0 {
			t.Fatalf("errors: %+v", body.Errors)
		}
		for _, value := range body.Data {
			return value.(string)
		}
		t.Fatal("no data")
		return ""
	}
	local := func(t *testing.T, query string, variables map[string]any) string {
		t.Helper()
		raw, err := localRead(schema, ctx, query, variables)
		graphMust(t, err)
		return string(raw)
	}
	entry := GraphEntry{Kind: "resource", Resource: "resource:site"}
	definitions := []GraphElementRef{{ID: "infrastructure.relation.site_grid_connection", Version: "1.0.0", Owner: GraphElementOwner{Kind: "pack", Pack: &GraphPackRef{ID: "helianthus.pack.infrastructure", Version: "1.0.0"}}}}
	pin := string(cuts.view.Ref.CutID)

	t.Run("resources", func(t *testing.T) {
		response, err := client.SemanticResources(context.Background(), SemanticResourcesRequest{GraphPage: GraphPage{PageSize: 2, CutID: pin}, Kind: "resource.site", Plane: "physical"})
		got := decode(t, response, err)
		want := local(t, semanticResourcesFixedQuery, map[string]any{"page_size": 2, "cut_id": pin, "kind": "resource.site", "plane": "physical"})
		if got != want {
			t.Fatalf("got %s want %s", got, want)
		}
	})
	t.Run("traversal", func(t *testing.T) {
		response, err := client.SemanticTraversal(context.Background(), SemanticTraversalRequest{GraphPage: GraphPage{PageSize: 2}, Entry: entry, Direction: "outgoing", Depth: 1, Planes: []string{"energy"}, Definitions: definitions})
		got := decode(t, response, err)
		want := local(t, semanticTraversalFixedQuery, map[string]any{"page_size": 2, "direction": "outgoing", "depth": 1, "planes": []any{"energy"},
			"entry":       map[string]any{"kind": "resource", "resource": "resource:site"},
			"definitions": []any{map[string]any{"id": definitions[0].ID, "version": "1.0.0", "owner": map[string]any{"kind": "pack", "pack": map[string]any{"id": definitions[0].Owner.Pack.ID, "version": "1.0.0"}}}}})
		if got != want {
			t.Fatalf("got %s want %s", got, want)
		}
	})
	t.Run("lens", func(t *testing.T) {
		lensEntry := GraphEntry{Kind: "lens_roots", Lens: "lens.energy_flow"}
		response, err := client.SemanticLens(context.Background(), SemanticLensRequest{GraphPage: GraphPage{PageSize: 2}, Entry: lensEntry, Direction: "both", Depth: 1, Lens: "lens.energy_flow"})
		got := decode(t, response, err)
		want := local(t, semanticLensFixedQuery, map[string]any{"page_size": 2, "direction": "both", "depth": 1, "lens": "lens.energy_flow",
			"entry": map[string]any{"kind": "lens_roots", "lens": "lens.energy_flow"}})
		if got != want {
			t.Fatalf("got %s want %s", got, want)
		}
	})
	t.Run("catalog", func(t *testing.T) {
		response, err := client.SemanticElementCatalog(context.Background())
		got := decode(t, response, err)
		if want := local(t, semanticElementCatalogFixedQuery, nil); got != want {
			t.Fatalf("got %s want %s", got, want)
		}
	})
	t.Run("sends_fixed_documents", func(t *testing.T) {
		want := []string{semanticResourcesFixedQuery, semanticTraversalFixedQuery, semanticLensFixedQuery, semanticElementCatalogFixedQuery}
		var got []string
		for _, envelope := range seen {
			got = append(got, envelope["query"].(string))
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("documents sent: %v", got)
		}
	})
	t.Run("unavailable_client", func(t *testing.T) {
		var missing *Client
		if _, err := missing.SemanticElementCatalog(context.Background()); err == nil {
			t.Fatal("nil client answered")
		}
	})
}
