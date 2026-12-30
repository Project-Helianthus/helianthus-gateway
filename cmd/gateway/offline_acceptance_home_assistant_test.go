package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// The consumer contract replayed here is the graph consumer of the Home
// Assistant integration, documented in docs/semantic-graph-consumer.md of
// helianthus-ha-integration, at integration manifest version 0.7.0. One read is
// the resources of one cut, the element catalog, every declared lens from its
// own roots at that cut (composition first), the electrical lens from each
// listed battery pack that those reads miss, the detail of every member and,
// for a cut with heating resources, the native records that name resources.
// The entry has no single-asset M2M consumer configured.
const haCatalogQuery = `query SemanticElementCatalog { semantic_element_catalog }`

const haNativeResourcesQuery = `query NativeResources { ` + busViewField + `(instance: "primary") {
  zones { id resource_id } circuits { index resource_id } cylinders { index resource_id }
  dhw { resource_id } system { resource_id } boiler_status { resource_id } } }`

const haSnapshotQuery = `query HelianthusSemanticSnapshot($asset_ids: [ID!]!) { semantic_snapshot(asset_ids: $asset_ids) { assets { asset_id snapshot { contract snapshot_id asset_id revisions { semantic identity facts services capabilities } evaluated_at { unix_nanoseconds clock_id uncertainty_ns } evaluate_monotonic { clock_epoch_id nanoseconds } sources { source_id source_epoch_id protocol_id profile_id profile_version registry_evidence { owner kind digest contract access redaction } started_at { unix_nanoseconds clock_id uncertainty_ns } state revision } bindings { binding_id asset_id source_id source_epoch_id driver_generation native_resource { owner kind digest contract access redaction } state revision } identity_links { asset_id binding_id state basis { owner kind digest contract access redaction } revision } facts { asset_id key { pack_id pack_version fact_id dimensions { id value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } } } candidates { candidate_id key { pack_id pack_version fact_id dimensions { id value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } } } value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } quality { assertion qualification promotion validity availability freshness reasons } times { phenomenon_at { unix_nanoseconds clock_id uncertainty_ns } source_at { unix_nanoseconds clock_id uncertainty_ns } received_at { unix_nanoseconds clock_id uncertainty_ns } receipt_monotonic { clock_epoch_id nanoseconds } evaluated_at { unix_nanoseconds clock_id uncertainty_ns } evaluate_monotonic { clock_epoch_id nanoseconds } } freshness_policy { policy_id version fresh_for_ns retain_for_ns max_wall_uncertainty_ns } binding_id source_epoch_id driver_generation origin { origin_id kind source_id source_epoch_id binding_id evidence { owner kind digest contract access redaction } } causal { origin { origin_id kind source_id source_epoch_id binding_id evidence { owner kind digest contract access redaction } } correlation_id parent_correlation_id hop_count max_hops first_seen_at { unix_nanoseconds clock_id uncertainty_ns } expires_at { unix_nanoseconds clock_id uncertainty_ns } path } evidence { owner kind digest contract access redaction } derivation { algorithm version inputs { candidate_id candidate_revision source_paths { binding_id source_id source_epoch_id driver_generation } } evidence { owner kind digest contract access redaction } } revision } conflicts { conflict_id kind candidates evidence { owner kind digest contract access redaction } state } revision } retained_observations { contract candidate { candidate_id key { pack_id pack_version fact_id dimensions { id value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } } } value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } quality { assertion qualification promotion validity availability freshness reasons } times { phenomenon_at { unix_nanoseconds clock_id uncertainty_ns } source_at { unix_nanoseconds clock_id uncertainty_ns } received_at { unix_nanoseconds clock_id uncertainty_ns } receipt_monotonic { clock_epoch_id nanoseconds } evaluated_at { unix_nanoseconds clock_id uncertainty_ns } evaluate_monotonic { clock_epoch_id nanoseconds } } freshness_policy { policy_id version fresh_for_ns retain_for_ns max_wall_uncertainty_ns } binding_id source_epoch_id driver_generation origin { origin_id kind source_id source_epoch_id binding_id evidence { owner kind digest contract access redaction } } causal { origin { origin_id kind source_id source_epoch_id binding_id evidence { owner kind digest contract access redaction } } correlation_id parent_correlation_id hop_count max_hops first_seen_at { unix_nanoseconds clock_id uncertainty_ns } expires_at { unix_nanoseconds clock_id uncertainty_ns } path } evidence { owner kind digest contract access redaction } derivation { algorithm version inputs { candidate_id candidate_revision source_paths { binding_id source_id source_epoch_id driver_generation } } evidence { owner kind digest contract access redaction } } revision } removal } services { instance_id asset_id definition { pack { id version } id version } binding_id source_epoch_id driver_generation qualification availability revision } capabilities { instance_id asset_id service_instance definition { pack { id version } id version } binding_id source_epoch_id driver_generation qualification availability constraints { id value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } } activation_evidence { owner kind digest contract access redaction } revision } fences { source_id source_epoch_id driver_generation reason evidence { owner kind digest contract access redaction } revision } cursors { source_id source_epoch_id driver_generation last_sequence last_batch_digest fenced } } evaluation { contract snapshot_id revisions { semantic identity facts services capabilities } context { evaluated_at { unix_nanoseconds clock_id uncertainty_ns } evaluate_monotonic { clock_epoch_id nanoseconds } } facts { candidate_id candidate_revision freshness effective_availability } retained_observations { observation { contract candidate { candidate_id key { pack_id pack_version fact_id dimensions { id value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } } } value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } quality { assertion qualification promotion validity availability freshness reasons } times { phenomenon_at { unix_nanoseconds clock_id uncertainty_ns } source_at { unix_nanoseconds clock_id uncertainty_ns } received_at { unix_nanoseconds clock_id uncertainty_ns } receipt_monotonic { clock_epoch_id nanoseconds } evaluated_at { unix_nanoseconds clock_id uncertainty_ns } evaluate_monotonic { clock_epoch_id nanoseconds } } freshness_policy { policy_id version fresh_for_ns retain_for_ns max_wall_uncertainty_ns } binding_id source_epoch_id driver_generation origin { origin_id kind source_id source_epoch_id binding_id evidence { owner kind digest contract access redaction } } causal { origin { origin_id kind source_id source_epoch_id binding_id evidence { owner kind digest contract access redaction } } correlation_id parent_correlation_id hop_count max_hops first_seen_at { unix_nanoseconds clock_id uncertainty_ns } expires_at { unix_nanoseconds clock_id uncertainty_ns } path } evidence { owner kind digest contract access redaction } derivation { algorithm version inputs { candidate_id candidate_revision source_paths { binding_id source_id source_epoch_id driver_generation } } evidence { owner kind digest contract access redaction } } revision } removal } freshness } evaluation_digest } projection { contract manifest { target_id target_version kernel_version pack_versions { id version } mapping_revision } snapshot_id revisions { semantic identity facts services capabilities } requested { item_id kind } dispositions { kind item_id outcome source_keys { pack_id pack_version fact_id dimensions { id value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } } } loss { kind source_items description reversible } reason } causal { origin { origin_id kind source_id source_epoch_id binding_id evidence { owner kind digest contract access redaction } } correlation_id parent_correlation_id hop_count max_hops first_seen_at { unix_nanoseconds clock_id uncertainty_ns } expires_at { unix_nanoseconds clock_id uncertainty_ns } path } } selections { contract snapshot_id revisions { semantic identity facts services capabilities } evaluation_digest context { evaluated_at { unix_nanoseconds clock_id uncertainty_ns } evaluate_monotonic { clock_epoch_id nanoseconds } } key { pack_id pack_version fact_id dimensions { id value { kind quantity { number { coefficient exponent10 } unit } boolean text symbol { namespace token known } symbols { namespace token known } time { unix_nanoseconds clock_id uncertainty_ns } } } } policy_id policy_version selected_candidate candidate_revision presentation_only } unavailable_reason } } }`

var haHeatingKinds = []string{
	"resource.thermal_system", "resource.heat_generator", "resource.zone", "resource.terminal_unit",
	"resource.thermal_circuit", "resource.thermal_store", "resource.domestic_hot_water",
}

type haDimension struct {
	ID    string
	Value struct {
		Kind string
		Text *string
	}
}

type haKey struct {
	PackID      string `json:"pack_id"`
	PackVersion string `json:"pack_version"`
	FactID      string `json:"fact_id"`
	Dimensions  []haDimension
}

// element identifies a fact key by its element and qualifiers, in any order.
// Every fact read here has textual qualifiers; another kind fails the read.
func (k haKey) element(t *testing.T) string {
	t.Helper()
	parts := []string{k.FactID}
	dimensions := slices.Clone(k.Dimensions)
	slices.SortFunc(dimensions, func(a, b haDimension) int { return strings.Compare(a.ID, b.ID) })
	for _, dimension := range dimensions {
		if dimension.Value.Kind != "text" || dimension.Value.Text == nil {
			t.Fatalf("%s: dimension %s is not textual", k.FactID, dimension.ID)
		}
		var value bytes.Buffer
		encoder := json.NewEncoder(&value)
		encoder.SetEscapeHTML(false)
		if err := encoder.Encode(map[string]string{"kind": "text", "text": *dimension.Value.Text}); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, dimension.ID, strings.TrimSuffix(value.String(), "\n"))
	}
	return haEscapedKey(parts...)
}

func haEscapedKey(parts ...string) string {
	for i := range parts {
		parts[i] = strings.ReplaceAll(url.QueryEscape(parts[i]), "+", "%20")
	}
	return strings.Join(parts, "|")
}

type haResource struct {
	ResourceID string `json:"resource_id"`
	Kind       string
	AssetID    semreg.AssetID `json:"asset_id"`
	Planes     []string
}

type haComposed struct {
	Kind   string
	ID     string `json:"resource_id"`
	State  string
	Anchor struct {
		Class, Parent, Slot string
	}
}

type haRelation struct {
	From, To, State, Coherence, Orientation string
	CoreType                                string `json:"core_type"`
	InPlane                                 bool   `json:"in_plane"`
}

type haCandidate struct {
	CandidateID string          `json:"candidate_id"`
	Revision    json.RawMessage `json:"revision"`
	Value       *struct {
		Kind     string
		Quantity *struct {
			Number struct {
				Coefficient json.RawMessage
				Exponent10  json.RawMessage
			}
			Unit string
		}
		Symbol *struct {
			Namespace, Token string
			Known            bool
		}
	}
	Origin struct {
		Kind          string
		BindingID     string `json:"binding_id"`
		SourceID      string `json:"source_id"`
		SourceEpochID string `json:"source_epoch_id"`
		Evidence      []json.RawMessage
	}
	Evidence []json.RawMessage
	Quality  struct {
		Assertion, Qualification, Promotion, Validity, Availability string
	}
	BindingID        string          `json:"binding_id"`
	SourceEpochID    string          `json:"source_epoch_id"`
	DriverGeneration json.RawMessage `json:"driver_generation"`
}

type haFact struct {
	Key        haKey
	Candidates []haCandidate
	Conflicts  []json.RawMessage
}

type haAssetDetail struct {
	AssetID           semreg.AssetID `json:"asset_id"`
	UnavailableReason *string        `json:"unavailable_reason"`
	Snapshot          *struct {
		SnapshotID string `json:"snapshot_id"`
		Sources    []struct {
			SourceID      string `json:"source_id"`
			SourceEpochID string `json:"source_epoch_id"`
			State         string
		}
		Bindings []struct {
			BindingID        string          `json:"binding_id"`
			SourceID         string          `json:"source_id"`
			SourceEpochID    string          `json:"source_epoch_id"`
			DriverGeneration json.RawMessage `json:"driver_generation"`
			State            string
		}
		IdentityLinks []struct {
			BindingID string `json:"binding_id"`
			State     string
			Basis     []json.RawMessage
		} `json:"identity_links"`
		Facts []haFact
	}
	Evaluation *struct {
		Facts []struct {
			CandidateID       string          `json:"candidate_id"`
			CandidateRevision json.RawMessage `json:"candidate_revision"`
			Freshness         string
			Effective         string `json:"effective_availability"`
		}
	}
}

type haCatalogRef struct {
	ID    string
	Owner struct {
		Pack struct{ ID, Version string }
	}
}

type haLensFact struct {
	asset   semreg.AssetID
	element string
}

// haField is the served declaration of one element: its wire unit, bounds and
// symbol vocabulary. An empty unit or vocabulary is not declared.
type haField struct {
	unit             string
	symbols          []string
	minimum, maximum haBound
}

type haBound struct {
	State     string
	Inclusive bool
	Value     *struct {
		Coefficient json.RawMessage
		Exponent10  json.RawMessage
	}
}

// haRead is what one update of the consumer holds.
type haRead struct {
	resources   map[string]haResource
	members     []semreg.AssetID
	notIncluded map[semreg.AssetID]string
	classes     map[string]string
	subjects    map[string]string
	fields      map[string]haField
	planes      map[string][]string
	composed    map[string]haComposed
	relations   []haRelation
	carried     map[haLensFact]bool
	readable    map[haLensFact]bool
	assets      map[semreg.AssetID]haAssetDetail
	native      map[string]bool
}

// haClient keeps what the consumer keeps between reads: the catalog, which it
// reads again only when a listing names another digest.
type haClient struct {
	t             *testing.T
	route         http.Handler
	nativeHeating bool
	digest        string
	catalog       string
}

func (c *haClient) execute(query string, variables map[string]any, field string) json.RawMessage {
	c.t.Helper()
	body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		c.t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	c.route.ServeHTTP(response, request)
	var envelope struct {
		Data   map[string]json.RawMessage
		Errors []json.RawMessage
	}
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil || response.Code != http.StatusOK || len(envelope.Errors) != 0 {
		c.t.Fatalf("%s: HTTP %d: %v: %.600s", field, response.Code, err, response.Body.Bytes())
	}
	data, ok := envelope.Data[field]
	if !ok || string(data) == "null" {
		c.t.Fatalf("%s: no data: %.600s", field, response.Body.Bytes())
	}
	return data
}

// text reads one JSON-scalar document.
func (c *haClient) text(query string, variables map[string]any, field string) string {
	c.t.Helper()
	var text string
	if err := json.Unmarshal(c.execute(query, variables, field), &text); err != nil {
		c.t.Fatalf("%s: %v", field, err)
	}
	return text
}

// decode reads a JSON-scalar document. closed refuses a member the consumer's
// record does not name, as its decoder does.
func (c *haClient) decode(text, field string, closed bool, into any) {
	c.t.Helper()
	decoder := json.NewDecoder(strings.NewReader(text))
	if closed {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(into); err != nil {
		c.t.Fatalf("%s: %v", field, err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		c.t.Fatalf("%s: trailing content", field)
	}
}

// haEntry is the entry a lens answer names.
type haEntry struct {
	Kind, Resource, Lens string
}

type haLens struct {
	Contract, Lens, Catalog string
	Cut                     struct {
		CutID        string `json:"cut_id"`
		Completeness string
		Members      []json.RawMessage
		Excluded     []json.RawMessage
		NotIncluded  []json.RawMessage `json:"not_included"`
	}
	Entry       haEntry
	EntryStatus json.RawMessage `json:"entry_status"`
	Resources   []struct {
		AssetID  string `json:"asset_id"`
		Depth    int
		Planes   []string
		Resource struct {
			ResourceID string `json:"resource_id"`
			Kind       string
			State      string
			Revision   json.RawMessage
			Origin     json.RawMessage
			Anchor     struct {
				Class    string
				Basis    json.RawMessage
				Parent   string
				Slot     string
				Evidence []json.RawMessage
			}
		}
	}
	Relations []struct {
		AssetID     string `json:"asset_id"`
		Definition  json.RawMessage
		From        string
		To          string
		State       string
		Coherence   string
		InPlane     bool   `json:"in_plane"`
		CoreType    string `json:"core_type"`
		Orientation string
	}
	Facts []struct {
		AssetID    semreg.AssetID `json:"asset_id"`
		Definition json.RawMessage
		Key        haKey
		Subject    string
		Candidates []json.RawMessage
		Conflicts  []json.RawMessage
		Revision   json.RawMessage
		Evaluation []struct {
			CandidateID       string          `json:"candidate_id"`
			CandidateRevision json.RawMessage `json:"candidate_revision"`
			Freshness         string
			Effective         string `json:"effective_availability"`
			Reasons           []string
		}
		Aggregation   string
		Direction     string
		SignReference json.RawMessage `json:"sign_reference"`
	}
	Absences     []json.RawMessage
	Services     []json.RawMessage
	Capabilities []json.RawMessage
	Findings     []json.RawMessage
	Frontier     json.RawMessage
	NextPage     *string `json:"next_page"`
}

// lens reads one lens at the cut of the listing.
func (c *haClient) lens(lens string, entry map[string]any, depth int, cutID, catalog string) haLens {
	c.t.Helper()
	var result haLens
	c.decode(c.text(surfaceLensQuery, map[string]any{
		"lens": lens, "entry": entry, "direction": "both", "depth": depth, "cut_id": cutID, "page_size": 4096,
	}, "semantic_lens"), "semantic_lens", true, &result)
	if result.Contract != "helianthus.semantic.lens-result/v1" || result.Lens != lens ||
		result.Catalog != catalog || result.Cut.CutID != cutID || result.NextPage != nil {
		c.t.Fatalf("%s: documents come from different cuts or pages: %+v", lens, result.Cut)
	}
	return result
}

// admit records the facts that one lens answer carries, and those it shows.
func (r haRead) admit(t *testing.T, result haLens) {
	t.Helper()
	for _, fact := range result.Facts {
		id := haLensFact{fact.AssetID, fact.Key.element(t)}
		r.carried[id] = true
		if len(fact.Conflicts) == 0 && len(fact.Evaluation) == 1 &&
			fact.Evaluation[0].Freshness == "fresh" && fact.Evaluation[0].Effective == "available" {
			r.readable[id] = true
		}
	}
}

func (c *haClient) read() haRead {
	t := c.t
	t.Helper()
	var listing struct {
		CutID        string `json:"cut_id"`
		Completeness string
		Catalog      string
		Members      []struct {
			AssetID    semreg.AssetID `json:"asset_id"`
			SnapshotID string         `json:"snapshot_id"`
		}
		Resources   []haResource
		Excluded    []json.RawMessage
		NotIncluded []struct {
			AssetID semreg.AssetID `json:"asset_id"`
			Reason  string
		} `json:"not_included"`
		NextPage *string `json:"next_page"`
	}
	c.decode(c.text(surfaceResourcesQuery, map[string]any{"page_size": 4096}, "semantic_resources"),
		"semantic_resources", true, &listing)
	if listing.NextPage != nil {
		t.Fatal("the fixture listing needs a second page")
	}
	read := haRead{
		resources: map[string]haResource{}, notIncluded: map[semreg.AssetID]string{}, classes: map[string]string{},
		subjects: map[string]string{}, fields: map[string]haField{}, planes: map[string][]string{}, composed: map[string]haComposed{}, carried: map[haLensFact]bool{},
		readable: map[haLensFact]bool{}, assets: map[semreg.AssetID]haAssetDetail{}, native: map[string]bool{},
	}
	for _, resource := range listing.Resources {
		read.resources[resource.ResourceID] = resource
	}
	for _, omitted := range listing.NotIncluded {
		read.notIncluded[omitted.AssetID] = omitted.Reason
	}

	var catalog struct {
		Digest        string
		FieldMetadata []struct {
			Definition struct {
				ID   string
				Pack struct{ ID, Version string }
			}
			Unit struct {
				Ref *struct{ ID string }
			}
			Minimum, Maximum haBound
			Symbols          struct {
				Values []struct{ Token string }
			}
		} `json:"field_metadata"`
		Lenses []struct {
			ID       string
			MaxDepth int
		}
		Entries []struct {
			Ref          haCatalogRef
			ElementKind  string
			Planes       []string
			ResourceKind *struct{ AnchorClass string }
			Fact         *struct {
				Subject struct{ Dimension *haCatalogRef }
			}
		}
	}
	if c.digest != listing.Catalog {
		c.catalog = c.text(haCatalogQuery, nil, "semantic_element_catalog")
		c.digest = listing.Catalog
	}
	c.decode(c.catalog, "semantic_element_catalog", false, &catalog)
	if catalog.Digest != listing.Catalog {
		t.Fatalf("catalog %s, listing %s", catalog.Digest, listing.Catalog)
	}
	for _, entry := range catalog.Entries {
		switch {
		case entry.ElementKind == "resource_kind" && entry.ResourceKind != nil:
			read.classes[entry.Ref.ID] = entry.ResourceKind.AnchorClass
		case entry.ElementKind == "fact" && entry.Fact != nil && entry.Fact.Subject.Dimension != nil:
			id := entry.Ref.Owner.Pack.ID + "/" + entry.Ref.Owner.Pack.Version + "/" + entry.Ref.ID
			read.subjects[id], read.planes[id] = entry.Fact.Subject.Dimension.ID, entry.Planes
		}
	}

	for _, declared := range catalog.FieldMetadata {
		field := haField{minimum: declared.Minimum, maximum: declared.Maximum}
		if declared.Unit.Ref != nil {
			field.unit = declared.Unit.Ref.ID
		}
		for _, symbol := range declared.Symbols.Values {
			field.symbols = append(field.symbols, symbol.Token)
		}
		definition := declared.Definition
		read.fields[definition.Pack.ID+"/"+definition.Pack.Version+"/"+definition.ID] = field
	}

	const composition = "lens.equipment_composition"
	depths := map[string]int{}
	lenses := []string{composition}
	for _, lens := range catalog.Lenses {
		depths[lens.ID] = lens.MaxDepth
		if lens.ID != composition {
			lenses = append(lenses, lens.ID)
		}
	}
	if _, ok := depths[composition]; !ok {
		t.Fatal("the catalog declares no composition lens")
	}
	listed := map[semreg.AssetID]string{}
	for _, member := range listing.Members {
		read.members = append(read.members, member.AssetID)
		listed[member.AssetID] = member.SnapshotID
	}
	const electrical = "lens.electrical"
	reached := map[string]bool{}
	for _, lens := range lenses {
		depth := depths[lens]
		if depth == 0 {
			depth = 32
		}
		result := c.lens(lens, map[string]any{"kind": "lens_roots", "lens": lens}, depth, listing.CutID, listing.Catalog)
		for _, item := range result.Resources {
			if lens == electrical || slices.Contains(item.Planes, "energy") {
				reached[item.Resource.ResourceID] = true
			}
		}
		if lens == composition {
			for _, item := range result.Resources {
				resource := haComposed{Kind: item.Resource.Kind, ID: item.Resource.ResourceID, State: item.Resource.State}
				resource.Anchor.Class, resource.Anchor.Parent, resource.Anchor.Slot =
					item.Resource.Anchor.Class, item.Resource.Anchor.Parent, item.Resource.Anchor.Slot
				if resource.State == "current" {
					read.composed[resource.ID] = resource
				}
			}
			for _, edge := range result.Relations {
				read.relations = append(read.relations, haRelation{From: edge.From, To: edge.To, State: edge.State,
					Coherence: edge.Coherence, Orientation: edge.Orientation, CoreType: edge.CoreType, InPlane: edge.InPlane})
			}
		}
		read.admit(t, result)
	}
	// A listed pack that the rooted energy reads miss is read from itself. The
	// consumer drops an answer that names another entry or resource; a receipt
	// does not accept one.
	for _, pack := range listing.Resources {
		_, declared := depths[electrical]
		_, member := listed[pack.AssetID]
		if !declared || !member || pack.Kind != "resource.battery_pack" ||
			!slices.Contains(pack.Planes, "energy") || reached[pack.ResourceID] {
			continue
		}
		result := c.lens(electrical, map[string]any{"kind": "resource", "resource": pack.ResourceID}, 0, listing.CutID, listing.Catalog)
		if result.Entry != (haEntry{Kind: "resource", Resource: pack.ResourceID}) || len(result.Resources) > 1 {
			t.Fatalf("pack %s: entry %+v with %d resources", pack.ResourceID, result.Entry, len(result.Resources))
		}
		for _, item := range result.Resources {
			if item.Resource.ResourceID != pack.ResourceID || item.Resource.Kind != pack.Kind ||
				item.AssetID != string(pack.AssetID) || item.Resource.State != "current" || item.Depth != 0 {
				t.Fatalf("pack %s: unexpected resource %+v", pack.ResourceID, item)
			}
		}
		for _, fact := range result.Facts {
			if len(result.Resources) == 0 || fact.Subject != pack.ResourceID {
				t.Fatalf("pack %s: fact of %s without its resource", pack.ResourceID, fact.Subject)
			}
		}
		read.admit(t, result)
	}

	for ids := range slices.Chunk(read.members, 32) {
		var view struct{ Assets []haAssetDetail }
		if err := json.Unmarshal(c.execute(haSnapshotQuery, map[string]any{"asset_ids": ids}, "semantic_snapshot"), &view); err != nil {
			t.Fatal(err)
		}
		for _, asset := range view.Assets {
			// The consumer reads an asset that published during the read
			// again; the next poll here does the same.
			if asset.Snapshot == nil || asset.Snapshot.SnapshotID == listed[asset.AssetID] {
				read.assets[asset.AssetID] = asset
			}
		}
	}

	if c.nativeHeating && slices.ContainsFunc(listing.Resources, func(r haResource) bool { return slices.Contains(haHeatingKinds, r.Kind) }) {
		var view map[string]any
		if err := json.Unmarshal(c.execute(haNativeResourcesQuery, nil, busViewField), &view); err != nil {
			t.Fatal(err)
		}
		for _, record := range view {
			rows, ok := record.([]any)
			if !ok {
				rows = []any{record}
			}
			for _, row := range rows {
				if named, ok := row.(map[string]any); ok {
					if id, ok := named["resource_id"].(string); ok && id != "" {
						read.native[id] = true
					}
				}
			}
		}
	}
	return read
}

// device binds a subject to the Home Assistant device that shows it: a
// component belongs to its equipment, and equipment the composition lens does
// not reach is its own device. parent is the via_device, or "".
func (r haRead) device(subject haResource) (owner, parent string, err error) {
	parents := map[string]map[string]bool{}
	for _, edge := range r.relations {
		if !edge.InPlane || edge.State != "qualified" || edge.Coherence != "coherent" || edge.CoreType != "contains" {
			continue
		}
		from, to := edge.From, edge.To
		if edge.Orientation == "inverse" {
			from, to = to, from
		} else if edge.Orientation != "as_core" {
			continue
		}
		if parents[to] == nil {
			parents[to] = map[string]bool{}
		}
		parents[to][from] = true
	}
	present := func(child haComposed) (haComposed, bool) {
		if len(parents[child.ID]) != 1 {
			return haComposed{}, false
		}
		for id := range parents[child.ID] {
			if id != child.ID && (child.Anchor.Parent == "" || child.Anchor.Parent == id) {
				found, ok := r.composed[id]
				return found, ok
			}
		}
		return haComposed{}, false
	}
	current, ok := r.composed[subject.ResourceID]
	if !ok {
		if r.classes[subject.Kind] == "component" {
			return "", "", fmt.Errorf("component %s has no equipment", subject.Kind)
		}
		return subject.ResourceID, "", nil
	}
	for seen := map[string]bool{}; current.Anchor.Class == "component"; {
		next, ok := present(current)
		if seen[current.ID] || !ok || current.Anchor.Parent == "" {
			return "", "", fmt.Errorf("component %s has no equipment", current.Kind)
		}
		seen[current.ID], current = true, next
	}
	if up, ok := present(current); ok && up.Anchor.Class == "equipment" {
		parent = up.ID
	}
	return current.ID, parent, nil
}

// state is the admitted display value of one fact of the resource's home
// asset; ok is false where the consumer shows the entity as unavailable.
func (r haRead) state(t *testing.T, asset semreg.AssetID, element string) (value, unit string, ok bool) {
	t.Helper()
	detail := r.assets[asset]
	if !r.readable[haLensFact{asset, element}] || detail.Snapshot == nil || detail.Evaluation == nil {
		return "", "", false
	}
	snapshot := detail.Snapshot
	for _, fact := range snapshot.Facts {
		if fact.Key.element(t) != element {
			continue
		}
		if len(fact.Conflicts) != 0 || len(fact.Candidates) != 1 {
			return "", "", false
		}
		candidate := fact.Candidates[0]
		quality, origin := candidate.Quality, candidate.Origin
		if candidate.Value == nil || origin.Kind != "native_observation" || len(origin.Evidence) == 0 ||
			len(candidate.Evidence) == 0 || quality.Assertion != "observed" ||
			(quality.Qualification != "qualified" && quality.Qualification != "candidate") ||
			quality.Promotion != "promoted" || quality.Validity != "good" || quality.Availability != "available" {
			return "", "", false
		}
		admitted := 0
		for _, binding := range snapshot.Bindings {
			if binding.BindingID != candidate.BindingID {
				continue
			}
			if binding.State != "current" || binding.SourceEpochID != candidate.SourceEpochID ||
				!bytes.Equal(binding.DriverGeneration, candidate.DriverGeneration) || origin.BindingID != binding.BindingID ||
				origin.SourceID != binding.SourceID || origin.SourceEpochID != binding.SourceEpochID {
				return "", "", false
			}
			sources, links := 0, 0
			for _, source := range snapshot.Sources {
				if source.SourceID == binding.SourceID && source.SourceEpochID == binding.SourceEpochID && source.State == "current" {
					sources++
				}
			}
			for _, link := range snapshot.IdentityLinks {
				if link.BindingID == binding.BindingID && link.State == "qualified" && len(link.Basis) > 0 {
					links++
				}
			}
			if sources != 1 || links != 1 {
				return "", "", false
			}
			admitted++
		}
		evaluations := 0
		for _, evaluated := range detail.Evaluation.Facts {
			if evaluated.CandidateID == candidate.CandidateID && bytes.Equal(evaluated.CandidateRevision, candidate.Revision) {
				if evaluated.Freshness != "fresh" || evaluated.Effective != "available" {
					return "", "", false
				}
				evaluations++
			}
		}
		if admitted != 1 || evaluations != 1 {
			return "", "", false
		}
		field, declared := r.fields[fact.Key.PackID+"/"+fact.Key.PackVersion+"/"+fact.Key.FactID]
		if !declared {
			return "", "", false
		}
		switch candidate.Value.Kind {
		case "quantity":
			quantity := candidate.Value.Quantity
			number := haNumber(t, quantity.Number.Coefficient, quantity.Number.Exponent10)
			if (field.unit != "" && quantity.Unit != field.unit) || !field.within(t, number) {
				return "", "", false
			}
			return haDisplay(t, number, quantity.Unit)
		case "symbol":
			symbol := candidate.Value.Symbol
			return symbol.Token, "", symbol.Known && symbol.Namespace == fact.Key.FactID &&
				(len(field.symbols) == 0 || slices.Contains(field.symbols, symbol.Token))
		default:
			t.Fatalf("%s: no display rule for a %s value", fact.Key.FactID, candidate.Value.Kind)
		}
	}
	return "", "", false
}

func haNumber(t *testing.T, coefficient, exponent json.RawMessage) *big.Rat {
	t.Helper()
	text := strings.Trim(string(coefficient), `"`) + "e" + strings.Trim(string(exponent), `"`)
	number, ok := new(big.Rat).SetString(text)
	if !ok {
		t.Fatalf("quantity %s", text)
	}
	return number
}

func (f haField) within(t *testing.T, number *big.Rat) bool {
	t.Helper()
	for side, bound := range map[int]haBound{-1: f.minimum, 1: f.maximum} {
		if bound.State != "declared" || bound.Value == nil {
			continue
		}
		order := number.Cmp(haNumber(t, bound.Value.Coefficient, bound.Value.Exponent10))
		if order == side || (order == 0 && !bound.Inclusive) {
			return false
		}
	}
	return true
}

// haDisplay applies the consumer's exact wire-to-display conversions for the
// units of the elements asserted here.
func haDisplay(t *testing.T, number *big.Rat, wire string) (string, string, bool) {
	t.Helper()
	number = new(big.Rat).Set(number)
	unit, known := map[string]string{
		"unit.ampere": "A", "unit.volt": "V", "unit.watt": "W", "unit.hertz": "Hz", "unit.second": "s",
		"unit.joule": "kWh", "unit.kelvin": "°C", "unit.pascal": "bar", "unit.ratio": "%",
		// The consumer shows the number of a dimensionless quantity without a unit.
		"unit.one": "",
	}[wire]
	if !known {
		return "", "", false
	}
	switch wire {
	case "unit.joule":
		number.Quo(number, big.NewRat(3_600_000, 1))
	case "unit.kelvin":
		number.Sub(number, big.NewRat(27_315, 100))
	case "unit.pascal":
		number.Quo(number, big.NewRat(100_000, 1))
	case "unit.ratio":
		number.Mul(number, big.NewRat(100, 1))
	}
	text := number.FloatString(6)
	return strings.TrimSuffix(strings.TrimRight(text, "0"), "."), unit, true
}

// haEntity is one graph sensor: its identity, device and state.
type haEntity struct {
	asset         semreg.AssetID
	element, fact string
	uniqueID      string
	planes        []string
	resource      haResource
	owner, parent string
	value, unit   string
	available     bool
}

// entities returns the sensors this read creates: a promoted fact that a lens
// carries, on the listed resource its catalog subject names.
func (r haRead) entities(t *testing.T) map[string]haEntity {
	t.Helper()
	entities := map[string]haEntity{}
	for _, observer := range r.members {
		detail := r.assets[observer]
		if detail.Snapshot == nil {
			continue
		}
		for _, fact := range detail.Snapshot.Facts {
			dimension := r.subjects[fact.Key.PackID+"/"+fact.Key.PackVersion+"/"+fact.Key.FactID]
			var subject haResource
			for _, qualifier := range fact.Key.Dimensions {
				if qualifier.ID == dimension && qualifier.Value.Text != nil {
					subject = r.resources[*qualifier.Value.Text]
				}
			}
			if subject.ResourceID == "" {
				continue
			}
			element := fact.Key.element(t)
			promoted := slices.ContainsFunc(fact.Candidates, func(c haCandidate) bool {
				return (c.Quality.Qualification == "qualified" || c.Quality.Qualification == "candidate") &&
					c.Quality.Promotion == "promoted"
			})
			if !promoted || !r.carried[haLensFact{subject.AssetID, element}] {
				continue
			}
			owner, parent, err := r.device(subject)
			if err != nil {
				continue // the consumer withholds an element without a device
			}
			id := haEscapedKey("synthetic-entry", subject.ResourceID) + "|" + element
			entity := haEntity{asset: subject.AssetID, element: element, fact: fact.Key.FactID, uniqueID: id,
				planes: r.planes[fact.Key.PackID+"/"+fact.Key.PackVersion+"/"+fact.Key.FactID], resource: subject, owner: owner, parent: parent}
			entities[id] = entity
		}
	}
	return entities
}

// haShownByNative are the asserted elements that an existing heating entity
// shows instead of a graph sensor. That entity shows the admitted graph value
// of the resource whose ID its native record names.
var haShownByNative = []string{
	"thermal.setpoint.dhw_temperature_setpoint",
	"thermal.limit.heat_generator_heating_flow_temperature_maximum",
	"thermal.limit.heat_generator_dhw_charging_flow_temperature_maximum",
}

// haWant is one element a family must show: on each of len(states) distinct
// resources of kind, on as many devices as devices says, each of kind owner
// under a device of kind parent ("" for none), in the display unit unit.
type haWant struct {
	fact, kind, owner, parent, unit string
	devices                         int
	states                          []string
}

func (r haRead) kind(resource string) string { return r.resources[resource].Kind }

// match returns the entities of want when the read shows exactly them.
func (r haRead) match(t *testing.T, entities map[string]haEntity, want haWant) ([]haEntity, error) {
	t.Helper()
	var matched []haEntity
	var states []string
	resources, devices := map[string]bool{}, map[string]bool{}
	for _, entity := range entities {
		if entity.fact != want.fact || entity.resource.Kind != want.kind {
			continue
		}
		entity.value, entity.unit, entity.available = r.state(t, entity.asset, entity.element)
		if !entity.available || entity.unit != want.unit {
			return nil, fmt.Errorf("%s on %s: available=%t state=%q unit=%q", want.fact, want.kind, entity.available, entity.value, entity.unit)
		}
		if r.kind(entity.owner) != want.owner || r.kind(entity.parent) != want.parent {
			return nil, fmt.Errorf("%s on %s: device %q under %q", want.fact, want.kind, r.kind(entity.owner), r.kind(entity.parent))
		}
		if slices.Contains(haShownByNative, want.fact) && !r.native[entity.resource.ResourceID] {
			return nil, fmt.Errorf("%s: no native record names %s", want.fact, entity.resource.ResourceID)
		}
		resources[entity.resource.ResourceID], devices[entity.owner] = true, true
		matched, states = append(matched, entity), append(states, entity.value)
	}
	slices.Sort(states)
	expected := slices.Clone(want.states)
	slices.Sort(expected)
	if !slices.Equal(states, expected) || len(resources) != len(states) || len(devices) != want.devices {
		return nil, fmt.Errorf("%s on %s: states %q on %d resources and %d devices, want %q on %d devices",
			want.fact, want.kind, states, len(resources), len(devices), expected, want.devices)
	}
	return matched, nil
}

type haReadOptions struct {
	settled, nativeHeating bool
	assertEntities         func(haRead, map[string]haEntity, []haEntity)
	// beforeRead makes a source that pushes its readings push them again.
	beforeRead func()
}

// haConsume waits for the family's acquired values on the consumer's read,
// withdraws one source and checks the state the next read gives the same
// entities: those of a withdrawn asset are unavailable, the others keep their
// value. sibling requires a second source that stays readable.
func haConsume(t *testing.T, route http.Handler, sibling bool, wants []haWant, withdraw func() []semreg.AssetID, options ...haReadOptions) {
	t.Helper()
	var opts haReadOptions
	if len(options) != 0 {
		opts = options[0]
	}
	client := &haClient{t: t, route: route, nativeHeating: opts.nativeHeating}
	var matched []haEntity
	// One read takes tens of seconds under the race detector, and a read
	// during which an asset publishes is repeated.
	deadline := time.Now().Add(3 * time.Minute)
	for {
		if opts.beforeRead != nil {
			opts.beforeRead()
		}
		read := client.read()
		entities := read.entities(t)
		matched = matched[:0]
		var failure error
		for _, want := range wants {
			found, err := read.match(t, entities, want)
			if err != nil {
				failure = err
				break
			}
			matched = append(matched, found...)
		}
		if failure == nil {
			if opts.assertEntities != nil {
				opts.assertEntities(read, entities, matched)
			}
			break
		}
		if opts.settled || time.Now().After(deadline) {
			t.Fatalf("acquired values did not reach the consumer: %v", failure)
		}
		time.Sleep(100 * time.Millisecond)
	}

	withdrawn := withdraw()
	after := client.read()
	remaining := after.entities(t)
	lost, kept := 0, 0
	for _, entity := range matched {
		value, _, available := after.state(t, entity.asset, entity.element)
		if slices.Contains(withdrawn, entity.asset) {
			lost++
			if available {
				t.Errorf("%s of %s still shows %q after its source was withdrawn", entity.fact, entity.asset, value)
			}
			continue
		}
		kept++
		current, ok := remaining[entity.uniqueID]
		if !ok || current.owner != entity.owner || current.parent != entity.parent {
			t.Errorf("the healthy entity %s changed device after withdrawal", entity.uniqueID)
		}
		if !available || value != entity.value {
			t.Errorf("%s of the healthy %s: available=%t state=%q, want %q", entity.fact, entity.asset, available, value, entity.value)
		}
	}
	if lost == 0 || (kept > 0) != sibling {
		t.Fatalf("withdrawal of %v left %d entities unavailable and %d readable", withdrawn, lost, kept)
	}
}

// haStop withdraws one configured instance through its lifecycle and returns
// the asset the host assigned to it.
func haStop(t *testing.T, host *gatewayHost, ref life.Ref) []semreg.AssetID {
	t.Helper()
	haStopInstance(t, host, ref)
	surface := gatewayComposedSurfaceState.Load()
	if surface == nil || surface.declarations == nil {
		t.Fatal("the gateway composed no configured instances")
	}
	return []semreg.AssetID{surface.declarations.assets.of(ref)}
}

// haStopInstance stops one configured instance through its lifecycle.
func haStopInstance(t *testing.T, host *gatewayHost, ref life.Ref) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	status, err := host.site.Snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := host.site.SetDesired(ctx, ref, life.MethodStop, status.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, host, ref, life.ObservedStopped)
}

func haHeating(t *testing.T, controller bool, wants []haWant) {
	t.Helper()
	fixture := newComposedHeatingEndpoint(t, controller, false, false)
	started := time.Now()
	process, h := startComposedHeating(t, fixture, nil, func(cfg *gatewaycore.Config) {
		cfg.SemanticStateInterval = composedHeatingReadInterval
		cfg.SemanticConfigInterval = time.Hour
		cfg.ScanRequestTimeout = composedHeatingHeldTimeout
		cfg.SemanticRequestTimeout = composedHeatingHeldTimeout
	})
	ctx, cancel := context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
	t.Cleanup(cancel)
	h.waitFamily(t, ctx, controller, 1.5, 20.5)
	asset := composedHeatingAssetID(t, heatingInstanceKey)
	published := h.waitSemantic(t, ctx, asset, controller, composedHeatingFacts(t, controller, "348.15", "293.65"), started)
	awaitConnectedCondition(t, ctx, "publication of the asserted facts", func() bool {
		served, err := h.semantic(ctx, "graphql", asset)
		if err != nil || served.Snapshot == nil {
			return false
		}
		return !slices.ContainsFunc(wants, func(want haWant) bool {
			count := 0
			for _, fact := range served.Snapshot.Facts {
				if fact.Key.Fact == want.fact {
					count++
				}
			}
			return count < len(want.states)
		})
	})
	// An asset that publishes during a read is not admitted by that read, and a
	// read under the race detector outlasts the interval of the wire reads.
	// Holding one reply stops acquisition while the consumer reads: the bus
	// carries one exchange at a time.
	t.Cleanup(fixture.releaseReply)
	fixture.holdNext.Store(true)
	select {
	case <-fixture.entered:
	case <-ctx.Done():
		t.Fatalf("no scheduled exchange reached the wire: %v", ctx.Err())
	}
	base, err := url.Parse(h.base)
	if err != nil {
		t.Fatal(err)
	}
	haConsume(t, httputil.NewSingleHostReverseProxy(base), false, wants, func() []semreg.AssetID {
		fixture.releaseReply()
		process.decide(runtimecontrol.MethodStop)
		process.waitObservedWithin(drivermanager.ObservedStopped, pf02PhaseTimeout)
		h.waitSemanticRetired(t, ctx, asset, published)
		return []semreg.AssetID{asset}
	}, haReadOptions{nativeHeating: true})
}

// haPacks asserts the shown readings of two standalone battery packs, given by
// pack resource and element: each value on the pack that acquired it, under that
// pack's own entity and device. A pack carries the withheld elements as entities
// without a reading, and the unpromoted ones without an entity. Stopping the
// first pack's source leaves the second readable.
func haPacks(t *testing.T, route http.Handler, readings map[string]map[string]string, withheld, unpromoted []string, withdraw func() []semreg.AssetID) {
	t.Helper()
	element := func(fact, pack string) string {
		return haEscapedKey(fact, "storage.dimension.pack", `{"kind":"text","text":"`+pack+`"}`)
	}
	units := map[string]string{
		"storage.pack.current": "A", "storage.pack.voltage": "V", "storage.state.soc": "%", "storage.state.soh": "%",
		"storage.state.cycle_count": "",
	}
	states, want := map[string][]string{}, map[string]string{}
	for pack, values := range readings {
		for fact, value := range values {
			states[fact] = append(states[fact], value)
			want[haEscapedKey("synthetic-entry", pack)+"|"+element(fact, pack)] = value
		}
	}
	var wants []haWant
	for fact, values := range states {
		wants = append(wants, haWant{fact, "resource.battery_pack", "resource.battery_pack", "", units[fact], len(values), values})
	}
	haConsume(t, route, true, wants, withdraw, haReadOptions{settled: true, assertEntities: func(read haRead, entities map[string]haEntity, matched []haEntity) {
		got := map[string]string{}
		for _, entity := range matched {
			got[entity.uniqueID] = entity.value
			if entity.owner != entity.resource.ResourceID || slices.Contains(entity.planes, "diagnostic") {
				t.Errorf("unexpected pack entity device or visibility: %+v", entity)
			}
		}
		if !maps.Equal(got, want) {
			t.Errorf("pack entities %q, want %q", got, want)
		}
		for pack := range readings {
			asset := read.resources[pack].AssetID
			for _, fact := range withheld {
				_, listed := entities[haEscapedKey("synthetic-entry", pack)+"|"+element(fact, pack)]
				if value, _, shown := read.state(t, asset, element(fact, pack)); !listed || shown {
					t.Errorf("%s of %s: entity=%t shown=%t state=%q, want an entity without a reading", fact, pack, listed, shown, value)
				}
			}
			for _, fact := range unpromoted {
				_, listed := entities[haEscapedKey("synthetic-entry", pack)+"|"+element(fact, pack)]
				if listed || !read.carried[haLensFact{asset, element(fact, pack)}] {
					t.Errorf("%s of %s: entity=%t, want a carried fact without an entity", fact, pack, listed)
				}
			}
		}
	}})
}

// haClock is the installation clock of a host whose readings expire within one
// second. Held, the host and its reads stay at one instant: the consumer's read
// takes longer than that second under the race detector.
type haClock struct {
	start time.Time
	mu    sync.Mutex
	held  time.Time
}

func (c *haClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.held.IsZero() {
		return c.held
	}
	return time.Now()
}

func (c *haClock) hold(held bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held = time.Time{}
	if held {
		c.held = time.Now()
	}
}

func (c *haClock) Sample() (uint64, error) { return uint64(c.Now().Sub(c.start)), nil }

func (*haClock) Anchor(sample uint64) ([]byte, error) {
	return strconv.AppendUint(nil, sample, 10), nil
}

func (*haClock) Elapsed(anchor []byte, sample uint64) (uint64, error) {
	previous, err := strconv.ParseUint(string(anchor), 10, 64)
	if err != nil || previous > sample {
		return 0, errors.New("invalid synthetic clock anchor")
	}
	return sample - previous, nil
}

// haEnergyManager composes the configured synthetic energy peer on a host with
// the gateway's host configuration and a held clock. The installation grants the
// peer's home, and the operator declares the station of each acquired EVSE in the
// Portal operator-record section; the shell's operator publication puts them into
// the host. The peer notifies its readings before each read.
func haEnergyManager(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)
	var fixture energyPeerFixture
	raw, err := os.ReadFile("testdata/offline_acceptance/energy_peer.json")
	energyPeerRequire(t, err)
	energyPeerRequire(t, json.Unmarshal(raw, &fixture))
	watts := [2]int{3711, 4857}
	wire := startEnergyPeerWire(t, &fixture, "synthetic-energy-peer", watts, watts)
	usePeerFlags(t, energyPeerOptions(t, wire)...)
	cfg, flags := parseGatewayFlagSet(t)
	commandLine := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = commandLine })
	root := t.TempDir()
	cfg.PortalConfigRoot = root
	cfg.RuntimeStatePath = filepath.Join(energyPeerDir(t), "runtime-state.json")
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	hub, err := preflightSemanticHub(cfg, true)
	energyPeerRequire(t, err)
	sidecars := prepareManagedSidecars(ctx, cfg, hub, rctlGUID, nil)
	home := configuredInstanceAssets(sidecars.hostInstances).of(peerRef)
	writeStationGrants(t, root, operatorHomeGrant{owner: peerRef, home: home})
	bindGatewayTrustedHost(root)
	t.Cleanup(clearGatewayTrustedHost)

	publisher, err := operatorPublisherFor(hub)
	energyPeerRequire(t, err)
	homes := instanceHomes(sidecars.hostInstances)
	trusted, err := trustedOperatorHomes(homes)
	energyPeerRequire(t, err)
	publisher.trustDriverHomes(homes, trusted)
	grants := hostPublicationGrants("", sidecars.hostInstances, publisher.hostHomes())
	clock := &haClock{start: time.Now()}
	factories := gatewayDriverFactories()
	hostConfig := gatewayHostConfig(cfg.RuntimeStatePath, sidecars.hostInstances)
	hostConfig.Clock, hostConfig.HostPublicationGrants = clock, grants
	applyStartupRequirements(&hostConfig, factories)
	energyPeerRequire(t, gatewayTrustedHostConfig(&hostConfig))
	site, err := host.Open(ctx, hostConfig, factories...)
	energyPeerRequire(t, err)
	opened := &gatewayHost{site: site, stateDir: hostConfig.StateDir,
		driverHomes: soleDriverHomes(sidecars.hostInstances, site.Runtime().Plan().Instances)}
	t.Cleanup(func() {
		clock.hold(false)
		publisher.releaseHost()
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := opened.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	energyPeerRequire(t, opened.Start(ctx))
	energyPeerRequire(t, site.WaitInitial(ctx))
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg, semanticHub: hub}
	energyPeerRequire(t, shell.publishThroughHost(opened, publisher, "", grants, nil))
	energyPeerRequire(t, publisher.composeUnhostedStartup())
	store, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	energyPeerRequire(t, err)
	portalRuntime := &gatewayPortalConfigRuntime{store: store}
	records := portalRuntime.callbacks(cfg, &gatewayRuntimeControl{hub: hub}).OperatorRecords
	t.Cleanup(func() {
		portalRuntime.operators.close()
		energyPeerRequire(t, store.Close())
	})
	bindGatewayComposedSurfaces(opened, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	builder, broadcast := composedSurfaceHTTPParts()
	snapshots := newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: hub})
	snapshots.now = clock.Now
	query, snapshot, subscription, mcpServer, err := newHTTPControlPlaneSemanticHandlers(builder, broadcast, snapshots)
	energyPeerRequire(t, err)
	energyPeerRequire(t, attachGatewaySemanticGraph(mcpServer))
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), nil, query, snapshot, subscription, mcpServer)

	// The first measurement read of the first entity is answered here. Its
	// reply also gives the two addresses that a notification needs.
	connected := make(chan *energyPeerLink, 1)
	go func() {
		for ctx.Err() == nil {
			if link := wire.link(0); link != nil {
				link.hold.Store(true)
				connected <- link
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	pairPeerTestPartner(t, ctx, opened.site, wire.ski)
	var link *energyPeerLink
	var reply string
	select {
	case link = <-connected:
	case <-ctx.Done():
		t.Fatal("the peer received no connection")
	}
	select {
	case reply = <-link.held:
	case <-ctx.Done():
		t.Fatal("the peer received no measurement read")
	}
	haPeerSend(t, link, reply)

	var station semreg.ResourceID
	var evses [2]semreg.ResourceID
	awaitConnectedCondition(t, ctx, "the acquired station and both EVSEs", func() bool {
		station, evses = "", [2]semreg.ResourceID{}
		served := hostHomeSnapshot(t, ctx, opened.site, home)
		for _, resource := range served.Resources {
			if resource.Kind == "resource.charging_station" && resource.State == semreg.ResourceCurrent {
				station = resource.ResourceID
			}
		}
		for index := range evses {
			slot := fmt.Sprintf(fixture.ResourceSlot, wire.name, index+1)
			for _, resource := range served.Resources {
				if resource.Kind == "resource.evse" && resource.State == semreg.ResourceCurrent &&
					resource.Anchor.Slot != nil && *resource.Anchor.Slot == slot &&
					resource.Anchor.Parent != nil && *resource.Anchor.Parent == station {
					evses[index] = resource.ResourceID
				}
			}
		}
		return station != "" && evses[0] != "" && evses[1] != ""
	})

	counter := 1000
	notify := func() {
		clock.hold(false)
		since := time.Now()
		clock.hold(true)
		for index, value := range watts {
			counter++
			haPeerSend(t, link, haNotification(t, reply, counter, index+1, watts[0], value))
		}
		awaitConnectedCondition(t, ctx, "publication of the notified readings", func() bool {
			notified := 0
			for _, fact := range hostHomeSnapshot(t, ctx, opened.site, home).Facts {
				if fact.Key.FactID != "evse.ac.total_active_power" {
					continue
				}
				for _, candidate := range fact.Candidates {
					at, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
					if err == nil && at >= since.UnixNano() {
						notified++
					}
				}
			}
			return notified == len(watts)
		})
	}

	// Without the declaration the EVSE readings have no device.
	client := &haClient{t: t, route: mux}
	notify()
	before := client.read()
	for _, entity := range before.entities(t) {
		if entity.fact == "evse.ac.total_active_power" {
			t.Fatalf("an EVSE reading has a device without the declared station: %+v", entity)
		}
	}
	for _, evse := range evses {
		if _, _, err := before.device(before.resources[string(evse)]); err == nil || before.resources[string(evse)].AssetID != home {
			t.Fatalf("EVSE %s before the declaration: %+v, %v", evse, before.resources[string(evse)], err)
		}
	}

	held, err := records.Read(ctx)
	energyPeerRequire(t, err)
	saved, err := records.Replace(ctx, hostShellSection(held.Revision,
		stationRelation(home, station, evses[0]), stationRelation(home, station, evses[1])))
	energyPeerRequire(t, err)
	opr27Await(t, records, saved, []string{"published:", "published:"})
	if _, err := hub.Inspect(home); !errors.Is(err, semhub.ErrUnknownAsset) {
		t.Fatalf("the semantic hub holds the driver's home: %v", err)
	}

	haConsume(t, mux, false, []haWant{
		{"evse.ac.total_active_power", "resource.evse", "resource.charging_station", "", "W", 1, []string{"3711", "4857"}},
	}, func() []semreg.AssetID {
		// The clock stays at the instant of the notified readings, so the stop
		// and not their expiry is what the next read shows.
		notify()
		haStopInstance(t, opened, peerRef)
		// The withdrawal retires the driver's source and bindings and takes its
		// readings out; the declared relations stay.
		served := hostHomeSnapshot(t, ctx, opened.site, home)
		for _, source := range served.Sources {
			if source.SourceID != operatorRecordSource && source.State == semreg.SourceCurrent {
				t.Errorf("source %s is current after the stop", source.SourceID)
			}
		}
		for _, binding := range served.Bindings {
			if binding.State == semreg.BindingCurrent {
				t.Errorf("binding %s is current after the stop", binding.BindingID)
			}
		}
		if len(served.Facts) != 0 || len(served.Relations) != 2 {
			t.Errorf("after the stop: %d facts and %d relations", len(served.Facts), len(served.Relations))
		}
		return []semreg.AssetID{home}
	}, haReadOptions{beforeRead: notify, assertEntities: func(_ haRead, _ map[string]haEntity, matched []haEntity) {
		want := map[string]string{}
		for index, value := range []string{"3711", "4857"} {
			id := string(evses[index])
			want[haEscapedKey("synthetic-entry", id)+"|"+haEscapedKey("evse.ac.total_active_power", "evse.dimension.evse", `{"kind":"text","text":"`+id+`"}`)] = value
		}
		for _, entity := range matched {
			if want[entity.uniqueID] != entity.value || entity.owner != string(station) || slices.Contains(entity.planes, "diagnostic") {
				t.Errorf("unexpected EVSE entity identity, device or value: %+v", entity)
			}
		}
	}})
}

// haPeerSend writes one data message of the synthetic peer as a single frame,
// beside the peer's own replies.
func haPeerSend(t *testing.T, link *energyPeerLink, message string) {
	t.Helper()
	payload := append([]byte{2}, message...)
	if len(payload) < 126 || len(payload) > 0xffff {
		t.Fatalf("peer message has %d bytes", len(payload))
	}
	conn := link.conn.UnderlyingConn()
	energyPeerRequire(t, conn.SetWriteDeadline(time.Now().Add(5*time.Second)))
	_, err := conn.Write(append(binary.BigEndian.AppendUint16([]byte{0x82, 126}, uint16(len(payload))), payload...))
	energyPeerRequire(t, err)
}

var haReplyReference = regexp.MustCompile(`\{"msgCounterReference":[0-9]+\},`)
var haReplyCounter = regexp.MustCompile(`\{"msgCounter":[0-9]+\}`)

// haNotification turns the peer's measurement reply of the first entity into the
// notification of one entity's reading.
func haNotification(t *testing.T, reply string, counter, entity, first, watts int) string {
	t.Helper()
	message := haReplyReference.ReplaceAllString(reply, "")
	message = haReplyCounter.ReplaceAllString(message, fmt.Sprintf(`{"msgCounter":%d}`, counter))
	for _, change := range [][2]string{
		{`{"cmdClassifier":"reply"}`, `{"cmdClassifier":"notify"}`},
		{`{"entity":[1]}`, fmt.Sprintf(`{"entity":[%d]}`, entity)},
		{fmt.Sprintf(`{"number":%d}`, first), fmt.Sprintf(`{"number":%d}`, watts)},
	} {
		if !strings.Contains(message, change[0]) {
			t.Fatalf("measurement reply has no %s: %s", change[0], message)
		}
		message = strings.Replace(message, change[0], change[1], 1)
	}
	return message
}

// TestComposedHomeAssistantFamilies has one subtest per family whose acquired
// values the graph consumer turns into entities. A fact that no lens carries,
// or that its driver does not promote, creates none. One read of a large graph
// takes tens of seconds under the race detector, so a subtest on a running clock
// asserts values whose freshness window outlasts it; the energy manager's readings
// expire after one second and its subtest holds the clock.
func TestComposedHomeAssistantFamilies(t *testing.T) {
	for _, family := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"wall_connector", func(t *testing.T) {
			fixture, endpoint, frames := wallConnectorFixture(t)
			synctest.Test(t, func(t *testing.T) {
				opened, _, surface, _ := startWallConnector(t, endpoint, fixture.flags(t, nil), map[string][][]byte{fixture.Primary.Path: frames}, "")
				time.Sleep(time.Second)
				synctest.Wait()
				haConsume(t, surface.mux, false, []haWant{
					{"evse.energy.station_lifetime_charged", "resource.charging_station", "resource.charging_station", "", "kWh", 1, []string{"12.5"}},
					{"evse.limit.allocated_current", "resource.connector", "resource.charging_station", "", "A", 1, []string{"12"}},
					{"evse.status.connection", "resource.connector", "resource.charging_station", "", "", 1, []string{"connected"}},
				}, func() []semreg.AssetID {
					return haStop(t, opened, life.Ref{Driver: fixture.Primary.Driver, Instance: fixture.Primary.Instance})
				})
			})
		}},
		{"variable_refrigerant_zones", func(t *testing.T) {
			runZones(t, func(t *testing.T, ctx context.Context) {
				fixture := loadZonesFixture(t)
				host, _, _, _, _ := startPublishedZones(t, ctx, fixture, 1)
				synctest.Wait()
				haConsume(t, host.query, true, []haWant{
					{"thermal.measurement.air_temperature", "resource.zone", "resource.zone", "", "°C", 2, []string{"23", "19"}},
				}, func() []semreg.AssetID {
					return haStop(t, host.host, life.Ref{Driver: fixture.Primary.Kind, Instance: fixture.Primary.Instance})
				}, haReadOptions{settled: true, assertEntities: func(_ haRead, entities map[string]haEntity, matched []haEntity) {
					want := map[string]string{
						"synthetic-entry|can%2Fzones-a%2Fthermal-system%2Fsupply-room|thermal.measurement.air_temperature|thermal.dimension.zone|%7B%22kind%22%3A%22text%22%2C%22text%22%3A%22can%2Fzones-a%2Fthermal-system%2Fsupply-room%22%7D": "23",
						"synthetic-entry|can%2Fzones-b%2Fthermal-system%2Fsupply-room|thermal.measurement.air_temperature|thermal.dimension.zone|%7B%22kind%22%3A%22text%22%2C%22text%22%3A%22can%2Fzones-b%2Fthermal-system%2Fsupply-room%22%7D": "19",
					}
					for _, entity := range matched {
						// Air temperature is mapped by the integration and is visible
						// by default when it has an available, non-diagnostic reading.
						if want[entity.uniqueID] != entity.value || slices.Contains(entity.planes, "diagnostic") ||
							entity.owner != entity.resource.ResourceID {
							t.Errorf("unexpected zone entity identity or visibility: %+v", entity)
						}
					}
					for _, entity := range entities {
						if entity.fact == "thermal.mode.terminal_unit" {
							t.Errorf("unpromoted terminal mode appeared as %s", entity.uniqueID)
						}
					}
				}})
			})
		}},
		{"heating_with_controller", func(t *testing.T) {
			haHeating(t, true, []haWant{
				{"thermal.limit.heat_generator_heating_flow_temperature_maximum", "resource.heat_generator", "resource.heat_generator", "", "°C", 1, []string{"75"}},
				{"thermal.setpoint.dhw_temperature_setpoint", "resource.domestic_hot_water", "resource.domestic_hot_water", "", "°C", 1, []string{"50"}},
				{"thermal.measurement.outdoor_air_temperature_average", "resource.thermal_system", "resource.thermal_system", "", "°C", 1, []string{"6.5"}},
				{"thermal.measurement.dew_point", "resource.thermal_circuit", "resource.thermal_circuit", "", "°C", 2, []string{"9.5", "9.5"}},
				{"thermal.measurement.pump_running_time", "resource.pump", "resource.thermal_circuit", "", "s", 2, []string{"4320000", "4323600"}},
			})
		}},
		{"heat_source_only", func(t *testing.T) {
			haHeating(t, false, []haWant{
				{"thermal.limit.heat_generator_heating_flow_temperature_maximum", "resource.heat_generator", "resource.heat_generator", "", "°C", 1, []string{"75"}},
				{"thermal.limit.heat_generator_dhw_charging_flow_temperature_maximum", "resource.heat_generator", "resource.heat_generator", "", "°C", 1, []string{"56"}},
			})
		}},
		{"solar_inverter", func(t *testing.T) {
			fixture := loadInverterFixture(t)
			first, second := h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0")
			// Each synthetic image adds its own lifetime energy in watt-hours
			// (inverter model offset 30) to the shared fixture's measurements.
			setInverterImage(first, h08Words(map[int]float32{20: 4_321.5, 22: 50, 30: 7_200}))
			fixture.Images["sibling"].Measurements[30] = 3_600
			setInverterImage(second, fixture.image(t, "sibling"))
			cfg := fixture.configured(t, "native_mcp", "tcp://"+first.address, "tcp://"+second.address)
			bindings, _ := h08OpenBindings(t, cfg, nil)
			t.Cleanup(resetGatewayComposedSurfaces)
			bindGatewayComposedSurfaces(bindings.host, nil)
			builder, broadcast := composedSurfaceHTTPParts()
			providers, err := newHTTPControlPlaneProviders(cfg, builder, broadcast, nil, nil, nil,
				gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, &gatewayRuntimeControl{hub: newTestSemanticHub(t)})
			if err != nil {
				t.Fatal(err)
			}
			if err := attachGatewaySemanticGraph(providers.mcpServer); err != nil {
				t.Fatal(err)
			}
			haConsume(t, providers.queryHandler, true, []haWant{
				{"pv.energy.generated", "resource.pv_system", "resource.pv_system", "", "kWh", 2, []string{"7.2", "3.6"}},
			}, func() []semreg.AssetID {
				return haStop(t, bindings.host, bindings.declarations().refs[runtimecontrol.DriverID(fixture.Instances[0])])
			})
		}},
		{"plant_logger", func(t *testing.T) {
			scenario := loadPlantLoggerScenario(t)
			peer := scenario.serve(t, "127.0.0.1:0", scenario.shortListing(t, nil))
			reads := scenario.open(t, map[string]string{"array": peer.listener.Addr().String()})
			plantLoggerRequireState(t, reads, "array", life.ObservedRunning)
			haConsume(t, reads.graphql, false, []haWant{
				{"pv.nameplate.production_nominal_maximum", "resource.inverter", "resource.inverter", "", "W", 2, []string{"8800", "8800"}},
				{"pv.energy.generated", "resource.pv_system", "resource.pv_system", "", "kWh", 2, []string{"42000", "43500"}},
				{"pv.string.voltage", "resource.pv_string", "resource.inverter", "", "V", 2, []string{"485", "485", "592.4", "592.4", "605.9", "605.9", "610", "610", "612.8", "612.8", "614", "614", "614.9", "614.9", "620.4", "620.4"}},
			}, func() []semreg.AssetID {
				ref := reads.bindings.declarations().refs[scenario.InstanceIDs["array"]]
				return haStop(t, reads.bindings.host, ref)
			})
		}},
		{"inverter_dongle", func(t *testing.T) {
			scenario := loadInverterDongleScenario(t)
			peer := scenario.serve(t, "127.0.0.1:0", nil)
			host := scenario.open(t, map[string]string{"roof": peer.listener.Addr().String()}, 3*scenario.acquisition())
			host.await(t, "roof", life.ObservedRunning)
			haConsume(t, host.graphql, false, []haWant{
				{"pv.ac.aggregate_active_power", "resource.inverter", "resource.inverter", "", "W", 1, []string{"466"}},
				{"pv.string.voltage", "resource.pv_string", "resource.inverter", "", "V", 1, []string{"655"}},
				{"storage.state.soc", "resource.battery_pack", "resource.battery_pack", "resource.battery", "%", 1, []string{"60"}},
			}, func() []semreg.AssetID {
				ref := host.bindings.declarations().refs[scenario.InstanceIDs["roof"]]
				return haStop(t, host.bindings.host, ref)
			})
		}},
		{"inverter_registers", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := startInverterRegisters(t)
				synctest.Wait()
				haConsume(t, fixture.surface.mux, true, []haWant{
					{"pv.temperature.inverter", "resource.inverter", "resource.inverter", "", "°C", 2, []string{"25.5", "25.5"}},
					{"pv.energy.generated", "resource.pv_system", "resource.pv_system", "", "kWh", 2, []string{"2.5", "2.5"}},
				}, func() []semreg.AssetID {
					return haStop(t, fixture.host, fixture.primary)
				})
			})
		}},
		{"battery_serial", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := startBatterySerialFixture(t, false)
				fixture.line(t, fixture.primaryPath, 1)
				synctest.Wait()
				haConsume(t, fixture.surface.mux, true, []haWant{
					{"storage.temperature.pack", "resource.battery_pack", "resource.battery_pack", "", "°C", 2, []string{"25", "25"}},
					{"storage.status.operating", "resource.battery_pack", "resource.battery_pack", "", "", 2, []string{"active", "active"}},
				}, func() []semreg.AssetID {
					return haStop(t, fixture.host, fixture.primary)
				})
			})
		}},
		{"battery_modules", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := startBatteryModules(t, false, false)
				fixture.deliver(t, fixture.input, "initial")
				fixture.deliver(t, fixture.peer, "peer")
				synctest.Wait()
				// The pack power is inferred from current and voltage.
				haPacks(t, fixture.surface.mux, map[string]map[string]string{
					fixture.ResourcePrefix + string(fixture.primary.Instance) + "/battery": {"storage.pack.current": "-12.5", "storage.pack.voltage": "50", "storage.state.soc": "80", "storage.state.soh": "95"},
					fixture.ResourcePrefix + string(fixture.sibling.Instance) + "/battery": {"storage.pack.current": "-12.5", "storage.pack.voltage": "50", "storage.state.soc": "41", "storage.state.soh": "95"},
				}, []string{"storage.pack.power"}, nil, func() []semreg.AssetID {
					return haStop(t, fixture.host, fixture.primary)
				})
			})
		}},
		{"battery_conversion", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := startPowerConversionFixture(t, powerConversionSetup{})
				fixture.acquire(t)
				synctest.Wait()
				haPacks(t, fixture.graph, map[string]map[string]string{
					fixture.data.Observations["primary"].Resource: {"storage.pack.current": "-1", "storage.state.soc": "75", "storage.state.soh": "98"},
					fixture.data.Observations["sibling"].Resource: {"storage.pack.current": "2.5", "storage.pack.voltage": "48", "storage.state.soc": "41", "storage.state.soh": "90"},
				}, nil, nil, func() []semreg.AssetID {
					return haStop(t, fixture.host, fixture.ref)
				})
			})
		}},
		{"battery_link", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fixture := startBatteryLink(t, false, false)
				fixture.deliver(t, fixture.input, fixture.fixture.Initial)
				fixture.deliver(t, fixture.sibling, fixture.fixture.Sibling)
				synctest.Wait()
				haPacks(t, fixture.surface.mux, map[string]map[string]string{
					fixture.fixture.PrimaryPack: {"storage.state.cycle_count": "2.5"},
					batteryLinkPeerPack:         {"storage.state.cycle_count": "2.8"},
				}, nil, []string{"storage.capacity.full_charge", "storage.capacity.remaining"}, func() []semreg.AssetID {
					return haStop(t, fixture.host, fixture.primary)
				})
			})
		}},
		{"energy_manager", haEnergyManager},
	} {
		t.Run(family.name, family.run)
	}
}
