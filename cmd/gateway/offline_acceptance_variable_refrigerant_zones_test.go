package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// The fixture states the configured instances, the opaque records and the
// expected values independently of anything the gateway serves.
type zonesFixture struct {
	CacheAge           time.Duration `json:"cache_age_ns"`
	Namespace          string
	Source             zonesSource
	FrameEvidenceKind  string `json:"frame_evidence_kind"`
	Primary            zonesDeclaration
	Sibling            zonesDeclaration
	FlagHeld           zonesDeclaration `json:"flag_held"`
	Duplicate          zonesDeclaration
	CoordinateConflict zonesDeclaration `json:"coordinate_conflict"`
	DuplicateRefusal   string           `json:"duplicate_refusal"`
	CoordinateRefusal  string           `json:"coordinate_refusal"`
	SendRefusal        string           `json:"send_refusal"`
	CommandGroups      []string         `json:"command_groups"`
	Records            map[string]string
	Publication        []string
	Successor          []string
	SiblingPublication []string `json:"sibling_publication"`
	SiblingNext        string   `json:"sibling_next"`
	Late               string
	Resources          []zonesResource
	Relations          []zonesRelation
	Facts              []zonesFact
	SuccessorFacts     []zonesFact `json:"successor_facts"`
	SiblingFacts       []zonesFact `json:"sibling_facts"`
	SiblingNextFacts   []zonesFact `json:"sibling_next_facts"`
	Points             []zonesPoint
	AbsentPoint        string `json:"absent_point"`
	HumidityPoint      string `json:"humidity_point"`
	Diagnostics        map[string]string
	UnitsSeenMember    string `json:"units_seen_member"`
	UnitsSeen          []int  `json:"units_seen"`
}

type zonesDeclaration struct {
	Kind      driver.DriverKind  `json:"kind"`
	Instance  driver.InstanceKey `json:"instance"`
	Transport zonesTransport     `json:"transport"`
	Options   json.RawMessage    `json:"options"`
}

type zonesTransport struct {
	Interface string `json:"interface"`
}

func (d zonesDeclaration) ref() life.Ref { return life.Ref{Driver: d.Kind, Instance: d.Instance} }

func (d zonesDeclaration) asset() semreg.AssetID {
	return gatewayInstanceAsset(d.Kind, d.Instance)
}

type zonesSource struct {
	ProtocolID string `json:"protocol_id"`
	ProfileID  string `json:"profile_id"`
}

type zonesResource struct{ ID, Kind, Slot string }

type zonesRelation struct{ From, To string }

type zonesFact struct {
	Fact, Dimension, Subject, Symbol, Coefficient, Unit, Origin, Record string
	Exponent                                                            int
}

type zonesPoint struct {
	Local       string
	DeviceClass string `json:"device_class"`
	Raw         []int
	Value       string
	Unit        string
	Enumeration string
	Record      string
}

// loadZonesFixture reads the fixture. The replacements restate its expected
// resource identities for an instance with another key.
func loadZonesFixture(t *testing.T, replacements ...string) zonesFixture {
	t.Helper()
	body, err := os.ReadFile("testdata/offline_acceptance/variable_refrigerant_zones.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture zonesFixture
	if err := json.Unmarshal([]byte(strings.NewReplacer(replacements...).Replace(string(body))), &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

// zonesDelivery is what the test knows about a record it handed to an input.
type zonesDelivery struct {
	raw    []byte
	offset time.Duration
}

type zonesHost struct {
	t       *testing.T
	ctx     context.Context
	fixture zonesFixture
	origin  time.Time
	sources *recordedFieldbusSources
	// inputs holds the inputs per interface in the order their opens use them.
	inputs   map[string][]*recordedFieldbusInput
	host     *gatewayHost
	sidecars *managedSidecars
	surface  managedReplaySurface
	query    http.Handler
	sequence uint64
}

var errZonesInterfaceFailed = errors.New("recorded interface failed")

// startZonesHost composes the configured instances through the managed setup
// and the registered recorded-input factory. Flagged instances come from the
// driver's own startup flag, the others from the host list. Each entry of opens is the number
// of inputs the interface can hand out; a record without bytes makes its
// receive fail, which is how a test faults one running interface.
func startZonesHost(t *testing.T, ctx context.Context, fixture zonesFixture, opens map[string]int, flagged []zonesDeclaration, declarations ...zonesDeclaration) *zonesHost {
	t.Helper()
	encoded, err := json.Marshal(declarations)
	if err != nil {
		t.Fatal(err)
	}
	arguments := []string{"-host-instances=" + string(encoded)}
	if len(flagged) != 0 {
		type entry struct {
			Interface string          `json:"interface"`
			Options   json.RawMessage `json:"options"`
		}
		var entries []entry
		for _, declaration := range flagged {
			entries = append(entries, entry{declaration.Transport.Interface, declaration.Options})
		}
		listed, err := json.Marshal(entries)
		if err != nil {
			t.Fatal(err)
		}
		arguments = append(arguments, "-fieldbus-instances="+string(listed))
	}
	cfg, flags := parseGatewayFlagSet(t, arguments...)
	previous := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = previous })
	hub := newTestSemanticHub(t)
	h := &zonesHost{
		t: t, ctx: ctx, fixture: fixture, origin: time.Now().Add(-time.Second),
		inputs:   make(map[string][]*recordedFieldbusInput),
		sidecars: prepareManagedSidecars(ctx, cfg, hub, rctlGUID, nil),
	}
	index := 5
	for _, name := range slices.Sorted(maps.Keys(opens)) {
		for range opens[name] {
			h.inputs[name] = append(h.inputs[name], newRecordedFieldbusInput(index))
		}
		index++
	}
	h.sources = &recordedFieldbusSources{inputs: h.inputs, opens: make(map[string]int)}

	kind := declarations[0].Kind
	factories := gatewayDriverFactories()
	position := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, kind)
	})
	if position < 0 {
		t.Fatalf("no registered factory for %s", kind)
	}
	factory, err := newRecordedFieldbusFactory(h.origin, func(name string) (int, func(context.Context) ([]byte, uint64, time.Duration, error), func() error, error) {
		index, receive, closeInput, err := h.sources.open(name)
		if err != nil {
			return 0, nil, nil, err
		}
		return index, func(ctx context.Context) ([]byte, uint64, time.Duration, error) {
			raw, sequence, offset, err := receive(ctx)
			if err == nil && raw == nil {
				err = errZonesInterfaceFailed
			}
			return raw, sequence, offset, err
		}, closeInput, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	factories[position] = factory
	h.host, err = openGatewayHost(ctx, t.TempDir()+"/runtime_state.json", h.sidecars.hostInstances, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := h.host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := h.host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.host.site.WaitInitial(ctx); err != nil {
		t.Fatal(err)
	}

	bindGatewayComposedSurfaces(h.host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	builder, broadcast := composedSurfaceHTTPParts()
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	providers, err := newHTTPControlPlaneProviders(cfg, builder, broadcast, nil, nil, nil,
		gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, &gatewayRuntimeControl{hub: hub})
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(providers.mcpServer); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), nil,
		providers.queryHandler, providers.snapshotHandler, providers.subscriptionHandler, providers.mcpServer)
	h.surface, h.query = managedReplaySurface{t: t, mux: mux}, mux
	return h
}

// opened returns the input of the given open of an interface once the driver
// waits on it.
func (h *zonesHost) opened(declaration zonesDeclaration, ordinal int) *recordedFieldbusInput {
	h.t.Helper()
	input := h.inputs[declaration.Transport.Interface][ordinal-1]
	waitRecordedFieldbusEvent(h.t, h.ctx, input.waiting, "source receive")
	return input
}

func (h *zonesHost) record(name string) (recordedFieldbusRecord, zonesDelivery) {
	h.t.Helper()
	raw, err := hex.DecodeString(h.fixture.Records[name])
	if err != nil || len(raw) == 0 {
		h.t.Fatalf("fixture record %q: %v", name, err)
	}
	h.sequence++
	offset := time.Since(h.origin)
	return recordedFieldbusRecord{raw: raw, sequence: h.sequence, offset: offset}, zonesDelivery{raw: raw, offset: offset}
}

// deliver hands the named records to an input, all at the current instant, and
// returns when the driver has processed the last of them.
func (h *zonesHost) deliver(input *recordedFieldbusInput, names ...string) map[string]zonesDelivery {
	h.t.Helper()
	out := make(map[string]zonesDelivery, len(names))
	for _, name := range names {
		record, delivery := h.record(name)
		input.deliver(h.t, h.ctx, record)
		out[name] = delivery
	}
	synctest.Wait()
	return out
}

func (h *zonesHost) status(declaration zonesDeclaration) life.Status {
	h.t.Helper()
	status, err := h.host.site.Snapshot(declaration.ref())
	if err != nil {
		h.t.Fatal(err)
	}
	return status
}

func (h *zonesHost) decide(declaration zonesDeclaration, method life.Method) {
	h.t.Helper()
	requireRecoveryFixtureDecision(h.t, h.ctx, h.host.site, declaration.ref(), method, h.status(declaration).DesiredRevision)
}

type zonesView struct {
	ID       semreg.AssetID `json:"asset_id"`
	Reason   string         `json:"unavailable_reason"`
	Snapshot *struct {
		Sources []struct {
			ID       string `json:"source_id"`
			Epoch    string `json:"source_epoch_id"`
			Protocol string `json:"protocol_id"`
			Profile  string `json:"profile_id"`
			State    string
		}
		Resources []struct {
			ID     string `json:"resource_id"`
			Kind   string
			State  string
			Anchor struct{ Slot string }
		}
		Relations    []zonesRelation
		Services     []zonesSupport
		Capabilities []zonesSupport
		Facts        []struct {
			Key struct {
				ID         string `json:"fact_id"`
				Dimensions []struct {
					ID    string
					Value struct{ Text string }
				}
			}
			Candidates []zonesCandidate
		}
	}
	Evaluation *struct {
		Facts []struct {
			ID           string `json:"candidate_id"`
			Freshness    string
			Availability string `json:"effective_availability"`
		}
	}
	Projection *struct {
		Dispositions []zonesDisposition
	}
}

// zonesSupport is a published service, or a capability and its service.
type zonesSupport struct {
	ID            string `json:"instance_id"`
	Definition    semreg.DefinitionRef
	Resource      string
	Service       string `json:"service_instance"`
	Binding       string `json:"binding_id"`
	Epoch         string `json:"source_epoch_id"`
	Qualification string
	Availability  string
}

type zonesDisposition struct {
	Item       string `json:"item_id"`
	Kind       string
	Outcome    string
	Reason     string
	SourceKeys []struct {
		ID string `json:"fact_id"`
	} `json:"source_keys"`
}

type zonesCandidate struct {
	ID      string `json:"candidate_id"`
	Binding string `json:"binding_id"`
	Origin  struct {
		Kind     string
		Source   string `json:"source_id"`
		Epoch    string `json:"source_epoch_id"`
		Evidence []struct{ Kind, Digest string }
	}
	Quality struct{ Validity, Availability, Qualification, Promotion string }
	Times   struct {
		Received struct {
			Nanos string `json:"unix_nanoseconds"`
		} `json:"received_at"`
	}
	Value *struct {
		Quantity *struct {
			Number struct {
				Coefficient string
				Exponent    int `json:"exponent10"`
			}
			Unit string
		}
		Symbol *struct{ Token string }
	}
}

const zonesGraphQLSelection = `asset_id unavailable_reason
 snapshot {
  sources { source_id source_epoch_id protocol_id profile_id state }
  resources { resource_id kind state anchor { slot } }
  relations { from to }
  services { instance_id definition { id version pack { id version } } resource binding_id source_epoch_id qualification availability }
  capabilities { instance_id definition { id version pack { id version } } service_instance binding_id source_epoch_id qualification availability }
  facts { key { fact_id dimensions { id value { text } } } candidates {
   candidate_id binding_id
   origin { kind source_id source_epoch_id evidence { kind digest } }
   quality { validity availability qualification promotion }
   times { received_at { unix_nanoseconds } }
   value { quantity { number { coefficient exponent10 } unit } symbol { token } }
  } }
 }
 evaluation { facts { candidate_id freshness effective_availability } }
 projection { dispositions { item_id kind outcome reason source_keys { fact_id } } }`

// view reads one instance asset from semantic MCP or GraphQL.
func (h *zonesHost) view(graph bool, declaration zonesDeclaration) zonesView {
	h.t.Helper()
	id := declaration.asset()
	var assets []zonesView
	if graph {
		result := m11GraphQL(h.t, h.query, fmt.Sprintf(`{ semantic_snapshot(asset_ids:[%q]) { assets { %s } } }`, id, zonesGraphQLSelection))
		if result["errors"] != nil {
			h.t.Fatalf("semantic_snapshot: %v", result["errors"])
		}
		raw, err := json.Marshal(result["data"])
		if err != nil {
			h.t.Fatal(err)
		}
		var data struct {
			Read struct{ Assets []zonesView } `json:"semantic_snapshot"`
		}
		if err := json.Unmarshal(raw, &data); err != nil {
			h.t.Fatal(err)
		}
		assets = data.Read.Assets
	} else {
		raw, failed := h.surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{id}})
		var data struct{ Assets []zonesView }
		if err := json.Unmarshal(raw, &data); err != nil || failed {
			h.t.Fatalf("semantic MCP: %v %s", err, raw)
		}
		assets = data.Assets
	}
	if len(assets) != 1 || assets[0].ID != id {
		h.t.Fatalf("response does not have the scope of %s: %d assets", id, len(assets))
	}
	return assets[0]
}

type zonesEpoch struct{ source, epoch string }

// requirePublication demands exactly the expected facts: their subjects,
// values, origin, receipt of the record that carried them and freshness. It
// returns the current source.
func (h *zonesHost) requirePublication(view zonesView, want []zonesFact, delivered map[string]zonesDelivery, freshness, availability string) zonesEpoch {
	h.t.Helper()
	if view.Reason != "" || view.Snapshot == nil || view.Evaluation == nil {
		h.t.Fatalf("%s has no publication: %q", view.ID, view.Reason)
	}
	var current zonesEpoch
	for _, source := range view.Snapshot.Sources {
		if source.State != "current" {
			continue
		}
		if current.source != "" || source.Protocol != h.fixture.Source.ProtocolID || source.Profile != h.fixture.Source.ProfileID ||
			source.ID == "" || source.Epoch == "" {
			h.t.Fatalf("unexpected current sources: %+v", view.Snapshot.Sources)
		}
		current = zonesEpoch{source.ID, source.Epoch}
	}
	if current.source == "" {
		h.t.Fatalf("no current source: %+v", view.Snapshot.Sources)
	}
	found := make(map[string]bool, len(want))
	evaluated := 0
	for _, fact := range view.Snapshot.Facts {
		if len(fact.Candidates) != 1 || len(fact.Key.Dimensions) != 1 {
			h.t.Fatalf("ambiguous fact: %+v", fact)
		}
		subject, dimension := fact.Key.Dimensions[0].Value.Text, fact.Key.Dimensions[0].ID
		position := slices.IndexFunc(want, func(w zonesFact) bool {
			return w.Fact == fact.Key.ID && w.Subject == subject && w.Dimension == dimension
		})
		if position < 0 {
			h.t.Fatalf("unexpected fact %s on %s/%s", fact.Key.ID, dimension, subject)
		}
		expected, candidate := want[position], fact.Candidates[0]
		label := expected.Fact + " on " + expected.Subject
		if found[label] {
			h.t.Fatalf("%s is served twice", label)
		}
		found[label] = true
		requireZonesValue(h.t, label, candidate, expected)

		delivery, ok := delivered[expected.Record]
		if !ok {
			h.t.Fatalf("%s: record %q was not delivered", label, expected.Record)
		}
		received := strconv.FormatInt(h.origin.Add(delivery.offset).UnixNano(), 10)
		if candidate.Times.Received.Nanos != received {
			h.t.Fatalf("%s received at %s, want %s", label, candidate.Times.Received.Nanos, received)
		}
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(delivery.raw))
		if !slices.ContainsFunc(candidate.Origin.Evidence, func(e struct{ Kind, Digest string }) bool {
			return e.Kind == h.fixture.FrameEvidenceKind && e.Digest == digest
		}) {
			h.t.Fatalf("%s does not cite record %q: %+v", label, expected.Record, candidate.Origin.Evidence)
		}
		var promotion string
		switch expected.Fact {
		case "thermal.measurement.air_temperature", "thermal.measurement.humidity",
			"thermal.status.heat_generator_operation", "thermal.measurement.refrigerant_high_side_pressure":
			promotion = "promoted"
		case "thermal.mode.terminal_unit", "thermal.status.terminal_unit_operation", "thermal.status.terminal_unit_fault":
			promotion = "unpromoted"
		default:
			h.t.Fatalf("%s has no quality expectation", label)
		}
		if candidate.Origin.Kind != expected.Origin || candidate.Quality.Validity != "good" ||
			candidate.Quality.Availability != "available" || candidate.Quality.Qualification != "qualified" || candidate.Quality.Promotion != promotion {
			h.t.Fatalf("%s origin or quality, want %s and qualified/%s: %+v %+v", label, expected.Origin, promotion, candidate.Origin, candidate.Quality)
		}
		// A declared candidate has no source path in the served contract; a
		// native observation names the current source.
		if expected.Origin == "native_observation" {
			if candidate.Origin.Source != current.source || candidate.Origin.Epoch != current.epoch || candidate.Binding == "" {
				h.t.Fatalf("%s is not tied to the current source %+v: %+v", label, current, candidate.Origin)
			}
		} else if candidate.Origin.Source != "" || candidate.Binding != "" {
			h.t.Fatalf("%s is declared and names a source path: %+v", label, candidate.Origin)
		}
		for _, row := range view.Evaluation.Facts {
			if row.ID != candidate.ID {
				continue
			}
			evaluated++
			if row.Freshness != freshness || row.Availability != availability {
				h.t.Fatalf("%s reads %s/%s, want %s/%s", label, row.Freshness, row.Availability, freshness, availability)
			}
		}
	}
	if len(found) != len(want) || evaluated != len(want) {
		h.t.Fatalf("%s serves %d facts with %d evaluations, want %d", view.ID, len(found), evaluated, len(want))
	}
	return current
}

func requireZonesValue(t *testing.T, label string, candidate zonesCandidate, want zonesFact) {
	t.Helper()
	value := candidate.Value
	switch {
	case value == nil:
		t.Fatalf("%s has no value", label)
	case want.Symbol != "":
		if value.Symbol == nil || value.Symbol.Token != want.Symbol || value.Quantity != nil {
			t.Fatalf("%s symbol = %+v, want %s", label, value.Symbol, want.Symbol)
		}
	default:
		q := value.Quantity
		if q == nil || value.Symbol != nil || q.Number.Coefficient != want.Coefficient ||
			q.Number.Exponent != want.Exponent || q.Unit != want.Unit {
			t.Fatalf("%s quantity = %+v, want %se%d %s", label, q, want.Coefficient, want.Exponent, want.Unit)
		}
	}
}

// requireTopology demands the configured and decoded resources only. A unit
// without a declared circuit contributes none, even though it reports the
// circuit reading natively.
func (h *zonesHost) requireTopology(view zonesView) {
	h.t.Helper()
	var resources []zonesResource
	for _, resource := range view.Snapshot.Resources {
		if resource.State != "current" {
			h.t.Fatalf("resource %s is %s", resource.ID, resource.State)
		}
		resources = append(resources, zonesResource{resource.ID, resource.Kind, resource.Anchor.Slot})
	}
	slices.SortFunc(resources, func(a, b zonesResource) int { return strings.Compare(a.ID, b.ID) })
	want := slices.Clone(h.fixture.Resources)
	slices.SortFunc(want, func(a, b zonesResource) int { return strings.Compare(a.ID, b.ID) })
	if !slices.Equal(resources, want) {
		h.t.Fatalf("resources = %+v, want %+v", resources, want)
	}
	if !slices.Equal(view.Snapshot.Relations, h.fixture.Relations) {
		h.t.Fatalf("relations = %+v, want %+v", view.Snapshot.Relations, h.fixture.Relations)
	}
}

// requireZonesSupport demands one available service with one capability on every
// resource that has a fact, and none on another resource.
func requireZonesSupport(t *testing.T, view zonesView, facts []zonesFact) {
	t.Helper()
	want := make(map[string]bool)
	for _, fact := range facts {
		want[fact.Subject] = true
	}
	services := make(map[string]string)
	for _, service := range view.Snapshot.Services {
		if !want[service.Resource] || service.Availability != "available" || service.Qualification != "qualified" {
			t.Fatalf("unexpected service %+v", service)
		}
		delete(want, service.Resource)
		services[service.ID] = service.Binding
	}
	if len(want) != 0 {
		t.Fatalf("resources without a service: %v", want)
	}
	for _, capability := range view.Snapshot.Capabilities {
		if binding, ok := services[capability.Service]; !ok || binding != capability.Binding ||
			capability.Availability != "available" || capability.Qualification != "qualified" {
			t.Fatalf("unexpected capability %+v", capability)
		}
		delete(services, capability.Service)
	}
	if len(services) != 0 {
		t.Fatalf("services without a capability: %v", services)
	}
}

func requireZonesUnpublished(t *testing.T, view, published zonesView) {
	t.Helper()
	if err := zonesUnpublished(view, published); err != nil {
		t.Fatal(err)
	}
}

// zonesUnpublished reports what of a publication the view still serves. A
// snapshot may keep the configured resources and relations and the published
// services and capabilities, but only withdrawn, under a retired source and
// without any fact or evaluation. The projection then holds exactly the rows
// that the packs of those records give without a value. An instance that never
// published has a zero published view and keeps no such record and no row. Only
// such an instance may be absent, because a session that ended leaves its records.
func zonesUnpublished(view, published zonesView) error {
	if view.Snapshot == nil {
		if published.Snapshot != nil {
			return fmt.Errorf("%s has no snapshot of its withdrawn records: %q", view.ID, view.Reason)
		}
		if view.Reason == "" {
			return fmt.Errorf("%s is absent without a reason", view.ID)
		}
		return nil
	}
	for _, source := range view.Snapshot.Sources {
		if source.State != "retired" {
			return fmt.Errorf("%s still serves source %s as %q", view.ID, source.ID, source.State)
		}
	}
	if len(view.Snapshot.Facts) != 0 {
		return fmt.Errorf("%s still serves %d facts", view.ID, len(view.Snapshot.Facts))
	}
	if view.Evaluation != nil && len(view.Evaluation.Facts) != 0 {
		return fmt.Errorf("%s still evaluates %d facts", view.ID, len(view.Evaluation.Facts))
	}
	var services, capabilities []zonesSupport
	if published.Snapshot != nil {
		services, capabilities = published.Snapshot.Services, published.Snapshot.Capabilities
	}
	if err := zonesWithdrawn("service", view.Snapshot.Services, services); err != nil {
		return err
	}
	if err := zonesWithdrawn("capability", view.Snapshot.Capabilities, capabilities); err != nil {
		return err
	}
	want, err := zonesResidualRows(view.Snapshot.Services, view.Snapshot.Capabilities)
	if err != nil {
		return err
	}
	if view.Projection != nil {
		for _, row := range view.Projection.Dispositions {
			key := [2]string{row.Kind, row.Item}
			expected, ok := want[key]
			if !ok {
				return fmt.Errorf("%s projects an unexpected row %s %s", view.ID, row.Kind, row.Item)
			}
			if got := [2]string{row.Outcome, row.Reason}; got != expected {
				return fmt.Errorf("%s projects %s %s as %v, want %v", view.ID, row.Kind, row.Item, got, expected)
			}
			if len(row.SourceKeys) != 0 {
				return fmt.Errorf("%s still cites a fact for %s %s", view.ID, row.Kind, row.Item)
			}
			delete(want, key)
		}
	}
	if len(want) != 0 {
		return fmt.Errorf("%s projects no row for %d items", view.ID, len(want))
	}
	return nil
}

// zonesWithdrawn demands the published records, each unchanged but withdrawn.
func zonesWithdrawn(kind string, got, published []zonesSupport) error {
	if len(got) != len(published) {
		return fmt.Errorf("%d records of kind %s remain of %d", len(got), kind, len(published))
	}
	for i, want := range published {
		want.Availability = "withdrawn"
		if got[i] != want {
			return fmt.Errorf("the remaining %s is %+v, want %+v", kind, got[i], want)
		}
	}
	return nil
}

// zonesResidualRows gives outcome and reason of each row that withdrawn records
// leave: every field and capability of their packs is unknown, and a withdrawn
// capability is withheld as unavailable.
func zonesResidualRows(services, capabilities []zonesSupport) (map[[2]string][2]string, error) {
	const reason = "semantic.read.reason."
	packs := make(map[semreg.PackRef]bool)
	for _, record := range slices.Concat(services, capabilities) {
		packs[record.Definition.Pack] = true
	}
	rows := make(map[[2]string][2]string)
	for _, source := range semanticview.PackSources() {
		if !packs[source.Metadata.Pack] {
			continue
		}
		delete(packs, source.Metadata.Pack)
		for _, field := range source.Metadata.Fields {
			rows[[2]string{"fact", string(field.Ref.ID)}] = [2]string{"unknown", reason + "value_unknown"}
		}
		for _, capability := range source.Metadata.Capabilities {
			rows[[2]string{"capability", string(capability.Ref.ID)}] = [2]string{"unknown", reason + "capability_unknown"}
		}
	}
	if len(packs) != 0 {
		return nil, fmt.Errorf("no metadata for the packs %v", packs)
	}
	for _, capability := range capabilities {
		key := [2]string{"capability", string(capability.Definition.ID)}
		if _, ok := rows[key]; !ok {
			return nil, fmt.Errorf("the pack has no capability %s", capability.Definition.ID)
		}
		rows[key] = [2]string{"withheld", reason + "capability_unavailable"}
	}
	return rows, nil
}

// requireZonesSurvivorsRefused alters one element of a withdrawn view at a time
// and demands that zonesUnpublished names it.
func (h *zonesHost) requireZonesSurvivorsRefused(graph bool, declaration zonesDeclaration, published zonesView) {
	h.t.Helper()
	row := func(view zonesView, kind, outcome string) *zonesDisposition {
		rows := view.Projection.Dispositions
		position := slices.IndexFunc(rows, func(row zonesDisposition) bool { return row.Kind == kind && row.Outcome == outcome })
		if position < 0 {
			h.t.Fatalf("no %s row is %s", kind, outcome)
		}
		return &rows[position]
	}
	for _, survivor := range []struct {
		name, want string
		alter      func(*zonesView)
	}{
		{"current source", "still serves source", func(v *zonesView) { v.Snapshot.Sources[0].State = "current" }},
		{"fact", "still serves 1 facts", func(v *zonesView) { v.Snapshot.Facts = published.Snapshot.Facts[:1] }},
		{"evaluation", "still evaluates", func(v *zonesView) { v.Evaluation = published.Evaluation }},
		{"available service", "remaining service", func(v *zonesView) { v.Snapshot.Services[0].Availability = "available" }},
		{"available capability", "remaining capability", func(v *zonesView) { v.Snapshot.Capabilities[0].Availability = "available" }},
		{"service of another resource", "remaining service", func(v *zonesView) { v.Snapshot.Services[0].Resource = v.Snapshot.Services[1].Resource }},
		{"capability of another service", "remaining capability", func(v *zonesView) { v.Snapshot.Capabilities[0].Service = v.Snapshot.Capabilities[1].Service }},
		{"service of another epoch", "remaining service", func(v *zonesView) { v.Snapshot.Services[0].Epoch += ".next" }},
		{"additional service", "records of kind service", func(v *zonesView) {
			v.Snapshot.Services = append(v.Snapshot.Services, v.Snapshot.Services[0])
		}},
		{"published projection", " as [exact ]", func(v *zonesView) {
			v.Projection.Dispositions = []zonesDisposition{*row(published, "capability", "exact")}
		}},
		{"exact fact", " as [exact ]", func(v *zonesView) {
			r := row(*v, "fact", "unknown")
			r.Outcome, r.Reason = "exact", ""
		}},
		{"transformed fact", " as [transformed ]", func(v *zonesView) {
			r := row(*v, "fact", "unknown")
			r.Outcome, r.Reason = "transformed", ""
		}},
		{"withheld fact", " as [withheld ", func(v *zonesView) {
			r := row(*v, "fact", "unknown")
			r.Outcome, r.Reason = "withheld", "semantic.read.reason.fact_unavailable"
		}},
		{"unknown fact with another reason", "capability_unknown], want", func(v *zonesView) {
			row(*v, "fact", "unknown").Reason = "semantic.read.reason.capability_unknown"
		}},
		{"withheld capability with another reason", "capability_unqualified], want", func(v *zonesView) {
			row(*v, "capability", "withheld").Reason = "semantic.read.reason.capability_unqualified"
		}},
		{"withdrawn capability as unknown", " as [unknown ", func(v *zonesView) {
			r := row(*v, "capability", "withheld")
			r.Outcome, r.Reason = "unknown", "semantic.read.reason.capability_unknown"
		}},
		{"capability that was not published as withheld", " as [withheld ", func(v *zonesView) {
			r := row(*v, "capability", "unknown")
			r.Outcome, r.Reason = "withheld", "semantic.read.reason.capability_unavailable"
		}},
		{"row of another kind", "unexpected row service", func(v *zonesView) { row(*v, "fact", "unknown").Kind = "service" }},
		{"row of another item", "unexpected row fact", func(v *zonesView) { row(*v, "fact", "unknown").Item = "fixture.unknown_item" }},
		{"repeated row", "unexpected row", func(v *zonesView) {
			v.Projection.Dispositions = append(v.Projection.Dispositions, v.Projection.Dispositions[0])
		}},
		{"cited fact", "still cites a fact", func(v *zonesView) {
			row(*v, "fact", "unknown").SourceKeys = row(published, "fact", "exact").SourceKeys
		}},
		{"missing row", "no row for 1 items", func(v *zonesView) { v.Projection.Dispositions = v.Projection.Dispositions[1:] }},
		{"missing projection", "projects no row", func(v *zonesView) { v.Projection = nil }},
		{"absent snapshot with a reason", "no snapshot of its withdrawn records", func(v *zonesView) {
			*v = zonesView{ID: v.ID, Reason: "semantic.read.reason.snapshot_unavailable"}
		}},
	} {
		view := h.view(graph, declaration)
		survivor.alter(&view)
		if err := zonesUnpublished(view, published); err == nil || !strings.Contains(err.Error(), survivor.want) {
			h.t.Fatalf("%s, graph = %t: error %v, want %q", survivor.name, graph, err, survivor.want)
		}
	}
}

type zonesMembers struct {
	attributes map[string]managedReplayMemberKey
	methods    []managedReplayMemberKey
}

// members walks every node the instance publishes in its native namespace.
func (h *zonesHost) members(declaration zonesDeclaration) (zonesMembers, bool) {
	h.t.Helper()
	data, failed := h.surface.call("driver_namespaces_list", map[string]any{})
	var roster struct{ Root string }
	if err := json.Unmarshal(data, &roster); err != nil || failed {
		h.t.Fatalf("namespaces: %v %s", err, data)
	}
	out := zonesMembers{attributes: make(map[string]managedReplayMemberKey)}
	queue, seen := []string{roster.Root}, map[string]bool{roster.Root: true}
	listed := false
	for len(queue) != 0 {
		node := queue[0]
		queue = queue[1:]
		members, ok := h.surface.list(h.fixture.Namespace, string(declaration.Instance), node)
		if !ok {
			continue
		}
		listed = true
		for _, member := range members {
			switch {
			case member.Kind == "node" && member.Node != "" && !seen[member.Node]:
				seen[member.Node] = true
				queue = append(queue, member.Node)
			case member.Key == nil:
			case member.Key.Instance != string(declaration.Instance) || member.Key.Namespace != h.fixture.Namespace:
				h.t.Fatalf("member of another scope listed for %s: %+v", declaration.Instance, member.Key)
			case member.Kind == "method":
				out.methods = append(out.methods, *member.Key)
			default:
				out.attributes[member.Key.Local] = *member.Key
			}
		}
	}
	return out, listed
}

// member reads one native attribute and returns its decoded payload.
func (h *zonesHost) member(declaration zonesDeclaration, key managedReplayMemberKey, into any) {
	h.t.Helper()
	data, failed := h.surface.call("driver_member_get", map[string]any{"key": key})
	var answer struct {
		Descriptor struct {
			Local    string
			Instance struct{ Driver, Instance string }
		}
		Value struct{ Encoded []byte }
	}
	if err := json.Unmarshal(data, &answer); err != nil || failed {
		h.t.Fatalf("member %s: %v %s", key.Local, err, data)
	}
	if answer.Descriptor.Local != key.Local || answer.Descriptor.Instance.Driver != string(declaration.Kind) ||
		answer.Descriptor.Instance.Instance != string(declaration.Instance) {
		h.t.Fatalf("member %s answered for %+v", key.Local, answer.Descriptor)
	}
	if err := json.Unmarshal(answer.Value.Encoded, into); err != nil {
		h.t.Fatalf("member %s payload %q: %v", key.Local, answer.Value.Encoded, err)
	}
}

func (h *zonesHost) requirePoint(declaration zonesDeclaration, members zonesMembers, want zonesPoint, delivered map[string]zonesDelivery) {
	h.t.Helper()
	key, ok := members.attributes[want.Local]
	if !ok {
		h.t.Fatalf("no native point %s for %s", want.Local, declaration.Instance)
	}
	var got struct {
		DeviceClass string `json:"device_class"`
		Raw         []int
		Value       string
		Unit        string
		Enumeration string
		Validity    string
		ReceivedAt  string `json:"received_at"`
	}
	h.member(declaration, key, &got)
	delivery, ok := delivered[want.Record]
	if !ok {
		h.t.Fatalf("%s: record %q was not delivered", want.Local, want.Record)
	}
	// A native point states its receipt as the offset on the input's clock.
	received := strconv.FormatInt(delivery.offset.Nanoseconds(), 10)
	if got.DeviceClass != want.DeviceClass || !slices.Equal(got.Raw, want.Raw) || got.Value != want.Value || got.Unit != want.Unit ||
		got.Enumeration != want.Enumeration || got.Validity != "good" || got.ReceivedAt != received {
		h.t.Fatalf("%s = %+v, want %+v received %s", want.Local, got, want, received)
	}
}

// traffic is everything the recorded inputs have been asked to do. A receive
// call signals the input it waits on, and the driver has no other wire access.
type zonesTraffic struct {
	opens           map[string]int
	closes, waiting map[string][]int
}

func (h *zonesHost) traffic() zonesTraffic {
	h.sources.mu.Lock()
	defer h.sources.mu.Unlock()
	out := zonesTraffic{opens: maps.Clone(h.sources.opens), closes: map[string][]int{}, waiting: map[string][]int{}}
	for name, inputs := range h.inputs {
		for _, input := range inputs {
			out.closes[name] = append(out.closes[name], int(input.closes.Load()))
			out.waiting[name] = append(out.waiting[name], len(input.waiting))
		}
	}
	return out
}

// quiet runs reads and fails when they touched a recorded input.
func (h *zonesHost) quiet(reads func()) {
	h.t.Helper()
	before := h.traffic()
	reads()
	synctest.Wait()
	if after := h.traffic(); !reflect.DeepEqual(before, after) {
		h.t.Fatalf("reads touched the recorded inputs: %+v to %+v", before, after)
	}
}

// startPublishedZones starts the primary and the sibling, each on its own
// interface, and publishes the configured records of both.
func startPublishedZones(t *testing.T, ctx context.Context, fixture zonesFixture, primaryOpens int) (*zonesHost, *recordedFieldbusInput, *recordedFieldbusInput, map[string]zonesDelivery, map[string]zonesDelivery) {
	t.Helper()
	h := startZonesHost(t, ctx, fixture, map[string]int{
		fixture.Primary.Transport.Interface: primaryOpens,
		fixture.Sibling.Transport.Interface: 1,
	}, nil, fixture.Primary, fixture.Sibling)
	primary, sibling := h.opened(fixture.Primary, 1), h.opened(fixture.Sibling, 1)
	delivered := h.deliver(primary, fixture.Publication...)
	siblingDelivered := h.deliver(sibling, fixture.SiblingPublication...)
	return h, primary, sibling, delivered, siblingDelivered
}

func runZones(t *testing.T, test func(*testing.T, context.Context)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		// The bound is on the fake clock and covers the longest wait of a case.
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		test(t, ctx)
	})
}

func TestComposedVariableRefrigerantZoneReads(t *testing.T) {
	fixture := loadZonesFixture(t)
	t.Run("native_mcp", func(t *testing.T) {
		runZones(t, func(t *testing.T, ctx context.Context) {
			h, _, _, delivered, siblingDelivered := startPublishedZones(t, ctx, fixture, 1)
			h.quiet(func() {
				members, listed := h.members(fixture.Primary)
				sibling, siblingListed := h.members(fixture.Sibling)
				if !listed || !siblingListed {
					t.Fatal("an instance has no native namespace")
				}
				for _, point := range fixture.Points {
					h.requirePoint(fixture.Primary, members, point, delivered)
				}
				if _, ok := members.attributes[fixture.AbsentPoint]; ok {
					t.Fatal("an unconfigured unit has a native point")
				}

				// Received, refused and wrongly associated frames are told apart.
				for local, want := range fixture.Diagnostics {
					var got struct{ Value, Validity string }
					h.member(fixture.Primary, members.attributes[local], &got)
					if got.Value != want || got.Validity != "good" {
						t.Fatalf("%s = %+v, want %s", local, got, want)
					}
				}
				var units []int
				h.member(fixture.Primary, members.attributes[fixture.UnitsSeenMember], &units)
				if !slices.Equal(units, fixture.UnitsSeen) {
					t.Fatalf("units seen = %v, want %v", units, fixture.UnitsSeen)
				}

				// The sibling's point of the same name holds its own reading.
				h.requirePoint(fixture.Sibling, sibling, zonesPoint{
					Local: fixture.HumidityPoint, DeviceClass: "indoor", Raw: []int{135}, Value: "35", Unit: "%", Record: "wired_humidity_sibling",
				}, siblingDelivered)
				crossed := members.attributes[fixture.HumidityPoint]
				crossed.Instance = sibling.attributes[fixture.HumidityPoint].Instance
				if data, failed := h.surface.call("driver_member_get", map[string]any{"key": crossed}); !failed {
					t.Fatalf("a key with another instance's node was answered: %s", data)
				}

				// No command of either path has a way to transmit. One command of
				// each group stands for the group, which shares its path.
				for _, methods := range [][]managedReplayMemberKey{members.methods, sibling.methods} {
					chosen := make(map[string]managedReplayMemberKey)
					for _, key := range methods {
						group, _, _ := strings.Cut(key.Local, ".")
						if held, ok := chosen[group]; !ok || key.Local < held.Local {
							chosen[group] = key
						}
					}
					if got := slices.Sorted(maps.Keys(chosen)); !slices.Equal(got, fixture.CommandGroups) {
						t.Fatalf("command groups = %v, want %v", got, fixture.CommandGroups)
					}
					for _, group := range fixture.CommandGroups {
						key := chosen[group]
						data, _ := h.surface.call("driver_method_call", map[string]any{"key": key, "input": []byte("{}")})
						var outcome struct {
							Error  string
							Native []byte
						}
						if err := json.Unmarshal(data, &outcome); err != nil || outcome.Error != fixture.SendRefusal || len(outcome.Native) != 0 {
							t.Fatalf("command %s/%s was not refused: %v %s", key.Instance, key.Local, err, data)
						}
					}
				}
			})
		})
	})
	for _, surface := range []struct {
		name  string
		graph bool
	}{{"semantic_mcp", false}, {"graphql", true}} {
		t.Run(surface.name, func(t *testing.T) {
			runZones(t, func(t *testing.T, ctx context.Context) {
				h, _, _, delivered, siblingDelivered := startPublishedZones(t, ctx, fixture, 1)
				h.quiet(func() {
					view := h.view(surface.graph, fixture.Primary)
					source := h.requirePublication(view, fixture.Facts, delivered, "fresh", "available")
					h.requireTopology(view)
					requireZonesSupport(t, view, fixture.Facts)
					sibling := h.requirePublication(h.view(surface.graph, fixture.Sibling), fixture.SiblingFacts, siblingDelivered, "fresh", "available")
					if sibling.source == source.source || sibling.epoch == source.epoch {
						t.Fatalf("the instances share a source: %+v %+v", source, sibling)
					}
				})
			})
		})
	}
}

func TestComposedVariableRefrigerantZoneLifecycle(t *testing.T) {
	fixture := loadZonesFixture(t)

	t.Run("degraded", func(t *testing.T) {
		runZones(t, func(t *testing.T, ctx context.Context) {
			h, _, _, delivered, _ := startPublishedZones(t, ctx, fixture, 1)
			fresh := h.view(false, fixture.Primary)
			h.requirePublication(fresh, fixture.Facts, delivered, "fresh", "available")
			requireZonesReason(t, fresh, fixture.Facts, false)

			h.quiet(func() {
				// Every record of the publication has the same receipt instant.
				time.Sleep(fixture.CacheAge - time.Since(h.origin.Add(delivered["air"].offset)))
				for _, graph := range []bool{false, true} {
					stale := h.view(graph, fixture.Primary)
					h.requirePublication(stale, fixture.Facts, delivered, "stale", "degraded")
				}
				time.Sleep(time.Nanosecond)
				for _, graph := range []bool{false, true} {
					// The retained values stay as received; the projection
					// withholds them and names the reason.
					expired := h.view(graph, fixture.Primary)
					h.requirePublication(expired, fixture.Facts, delivered, "expired", "unavailable")
					requireZonesReason(t, expired, fixture.Facts, true)
				}
			})
		})
	})

	t.Run("reset", func(t *testing.T) {
		runZones(t, func(t *testing.T, ctx context.Context) {
			h, old, _, delivered, _ := startPublishedZones(t, ctx, fixture, 2)
			published := h.view(false, fixture.Primary)
			source := h.requirePublication(published, fixture.Facts, delivered, "fresh", "available")
			requireZonesSupport(t, published, fixture.Facts)
			before := h.status(fixture.Primary)

			replacement := h.restart(fixture.Primary, old)
			after := waitForGatewayHostState(t, ctx, h.host, fixture.Primary.ref(), life.ObservedRunning)
			if after.Epoch == before.Epoch && after.Generation == before.Generation {
				t.Fatalf("restart kept the generation: %+v", after)
			}
			for _, graph := range []bool{false, true} {
				requireZonesUnpublished(t, h.view(graph, fixture.Primary), published)
			}

			time.Sleep(time.Second)
			successor := h.deliver(replacement, fixture.Successor...)
			for _, graph := range []bool{false, true} {
				got := h.requirePublication(h.view(graph, fixture.Primary), fixture.SuccessorFacts, successor, "fresh", "available")
				if got.epoch == source.epoch {
					t.Fatalf("restart kept the source epoch %s", got.epoch)
				}
			}
		})
	})

	t.Run("partial_failure", func(t *testing.T) {
		runZones(t, func(t *testing.T, ctx context.Context) {
			h, primary, sibling, delivered, siblingDelivered := startPublishedZones(t, ctx, fixture, 1)
			published := h.view(false, fixture.Primary)
			h.requirePublication(published, fixture.Facts, delivered, "fresh", "available")
			requireZonesSupport(t, published, fixture.Facts)
			siblingSource := h.requirePublication(h.view(false, fixture.Sibling), fixture.SiblingFacts, siblingDelivered, "fresh", "available")

			// The interface fails and cannot be opened again.
			primary.enqueue(t, ctx, recordedFieldbusRecord{})
			waitRecordedFieldbusEvent(t, ctx, primary.closed, "failed input close")
			faulted := waitForGatewayHostState(t, ctx, h.host, fixture.Primary.ref(), life.ObservedBackoff)
			if faulted.Reason == life.ReasonNone {
				t.Fatalf("failure has no reason: %+v", faulted)
			}
			time.Sleep(time.Second)
			next := h.deliver(sibling, fixture.SiblingNext)
			maps.Copy(siblingDelivered, next)

			for _, graph := range []bool{false, true} {
				requireZonesUnpublished(t, h.view(graph, fixture.Primary), published)
				got := h.requirePublication(h.view(graph, fixture.Sibling), fixture.SiblingNextFacts, siblingDelivered, "fresh", "available")
				if got != siblingSource {
					t.Fatalf("the failure replaced the sibling's source: %+v to %+v", siblingSource, got)
				}
			}
			if status := h.status(fixture.Sibling); status.ObservedState != life.ObservedRunning || sibling.closes.Load() != 0 {
				t.Fatalf("the failure touched the sibling: %+v, %d closes", status, sibling.closes.Load())
			}
		})
	})

	t.Run("stale_generation", func(t *testing.T) {
		runZones(t, func(t *testing.T, ctx context.Context) {
			h, old, _, delivered, _ := startPublishedZones(t, ctx, fixture, 2)
			source := h.requirePublication(h.view(false, fixture.Primary), fixture.Facts, delivered, "fresh", "available")
			replacement := h.restart(fixture.Primary, old)
			waitForGatewayHostState(t, ctx, h.host, fixture.Primary.ref(), life.ObservedRunning)
			time.Sleep(time.Second)
			successor := h.deliver(replacement, fixture.Successor...)
			current := h.requirePublication(h.view(false, fixture.Primary), fixture.SuccessorFacts, successor, "fresh", "available")
			if current.epoch == source.epoch {
				t.Fatalf("restart kept the source epoch %s", current.epoch)
			}
			published := h.view(false, fixture.Primary)

			late, _ := h.record(fixture.Late)
			old.enqueue(t, ctx, late)
			synctest.Wait()
			if len(old.records) != 1 {
				t.Fatal("the retired input was read again")
			}
			waitRecordedFieldbusEvent(t, ctx, old.canceled, "retired receive cancellation")
			waitRecordedFieldbusEvent(t, ctx, old.closed, "retired input close")

			for _, graph := range []bool{false, true} {
				view := h.view(graph, fixture.Primary)
				if got := h.requirePublication(view, fixture.SuccessorFacts, successor, "fresh", "available"); got != current {
					t.Fatalf("the late record changed the source: %+v to %+v", current, got)
				}
				if !reflect.DeepEqual(view.Snapshot, published.Snapshot) {
					t.Fatal("the late record changed the publication")
				}
			}
			members, _ := h.members(fixture.Primary)
			h.requirePoint(fixture.Primary, members, zonesPoint{
				Local: fixture.HumidityPoint, DeviceClass: "indoor", Raw: []int{163}, Value: "63", Unit: "%", Record: "wired_humidity_successor",
			}, successor)

			// The retired input stays closed across the host's retry delays.
			time.Sleep(10 * time.Minute)
			synctest.Wait()
			traffic := h.traffic()
			name := fixture.Primary.Transport.Interface
			if traffic.opens[name] != 2 || !slices.Equal(traffic.closes[name], []int{1, 0}) || len(old.records) != 1 {
				t.Fatalf("retired input reopened or replacement closed: %+v", traffic)
			}
		})
	})

	t.Run("identity_conflict", func(t *testing.T) {
		// The holder of the contested key is configured by the driver's own
		// flag, so its instance key is the profile name.
		held := loadZonesFixture(t, "/"+string(fixture.Primary.Instance)+"/", "/"+string(fixture.FlagHeld.Instance)+"/")
		runZones(t, func(t *testing.T, ctx context.Context) {
			h := startZonesHost(t, ctx, held, map[string]int{
				held.FlagHeld.Transport.Interface:           1,
				held.Duplicate.Transport.Interface:          1,
				held.CoordinateConflict.Transport.Interface: 1,
			}, []zonesDeclaration{held.FlagHeld}, held.Duplicate, held.CoordinateConflict)
			if held.Duplicate.ref() != held.FlagHeld.ref() {
				t.Fatalf("the duplicate does not contest the holder's key: %+v", held.Duplicate.ref())
			}
			for declaration, cause := range map[*zonesDeclaration]string{
				&held.Duplicate:          held.DuplicateRefusal,
				&held.CoordinateConflict: held.CoordinateRefusal,
			} {
				refusals := 0
				for _, entry := range h.sidecars.entries {
					var refusal *managedSidecarStartError
					if entry.descriptor.DriverID != declaredHostStatusID(declaration.ref()) || !errors.As(entry.withheld, &refusal) {
						continue
					}
					if refusal.reason != drivermanager.ReasonConfigInvalid || !strings.Contains(refusal.cause, cause) {
						t.Fatalf("%s refused for %v: %s", declaration.Instance, refusal.reason, refusal.cause)
					}
					refusals++
				}
				if refusals != 1 {
					t.Fatalf("%s has %d refusals, want one saying %q", declaration.Instance, refusals, cause)
				}
			}

			delivered := h.deliver(h.opened(held.FlagHeld, 1), held.Publication...)
			for _, graph := range []bool{false, true} {
				view := h.view(graph, held.FlagHeld)
				h.requirePublication(view, held.Facts, delivered, "fresh", "available")
				h.requireTopology(view)
				requireZonesUnpublished(t, h.view(graph, held.CoordinateConflict), zonesView{})
			}
			want := map[string]int{held.FlagHeld.Transport.Interface: 1}
			if got := h.traffic().opens; !maps.Equal(got, want) {
				t.Fatalf("opens = %v, want %v", got, want)
			}
		})
	})

	t.Run("cleanup", func(t *testing.T) {
		runZones(t, func(t *testing.T, ctx context.Context) {
			h, primary, sibling, delivered, siblingDelivered := startPublishedZones(t, ctx, fixture, 1)
			published := h.view(false, fixture.Primary)
			h.requirePublication(published, fixture.Facts, delivered, "fresh", "available")
			requireZonesSupport(t, published, fixture.Facts)
			siblingSource := h.requirePublication(h.view(false, fixture.Sibling), fixture.SiblingFacts, siblingDelivered, "fresh", "available")
			members, _ := h.members(fixture.Primary)

			// Removing the facts alone does not retract a live publication.
			for _, graph := range []bool{false, true} {
				live := h.view(graph, fixture.Primary)
				live.Snapshot.Facts, live.Evaluation, live.Projection = nil, nil, nil
				if zonesUnpublished(live, published) == nil {
					t.Fatal("a current source without facts counts as retracted")
				}
				for index := range live.Snapshot.Sources {
					live.Snapshot.Sources[index].State = "retired"
				}
				if zonesUnpublished(live, published) == nil {
					t.Fatal("an available read service counts as retracted")
				}
			}

			h.decide(fixture.Primary, life.MethodStop)
			waitRecordedFieldbusEvent(t, ctx, primary.canceled, "stopped receive cancellation")
			waitRecordedFieldbusEvent(t, ctx, primary.closed, "stopped input close")
			waitForGatewayHostState(t, ctx, h.host, fixture.Primary.ref(), life.ObservedStopped)

			for _, graph := range []bool{false, true} {
				requireZonesUnpublished(t, h.view(graph, fixture.Primary), published)
				h.requireZonesSurvivorsRefused(graph, fixture.Primary, published)
			}
			// The native point stays addressable and reads as retracted.
			data, failed := h.surface.call("driver_member_get", map[string]any{"key": members.attributes[fixture.HumidityPoint]})
			var retracted struct {
				Value struct {
					Status   string
					Encoded  []byte
					Raw      []byte
					Instance struct{ Name string }
				}
			}
			if err := json.Unmarshal(data, &retracted); err != nil || failed || retracted.Value.Status != "unavailable" ||
				retracted.Value.Instance.Name != "STOPPED" || len(retracted.Value.Encoded) != 0 || len(retracted.Value.Raw) != 0 {
				t.Fatalf("the stopped instance's native point is not retracted: %v %s", err, data)
			}
			time.Sleep(time.Second)
			maps.Copy(siblingDelivered, h.deliver(sibling, fixture.SiblingNext))
			for _, graph := range []bool{false, true} {
				got := h.requirePublication(h.view(graph, fixture.Sibling), fixture.SiblingNextFacts, siblingDelivered, "fresh", "available")
				if got != siblingSource {
					t.Fatalf("cleanup replaced the sibling's source: %+v to %+v", siblingSource, got)
				}
			}
			traffic := h.traffic()
			name, other := fixture.Primary.Transport.Interface, fixture.Sibling.Transport.Interface
			if traffic.opens[name] != 1 || traffic.opens[other] != 1 ||
				!slices.Equal(traffic.closes[name], []int{1}) || !slices.Equal(traffic.closes[other], []int{0}) {
				t.Fatalf("inputs after cleanup: %+v", traffic)
			}
		})
	})
}

// restart restarts one instance and returns the input of its second open.
func (h *zonesHost) restart(declaration zonesDeclaration, old *recordedFieldbusInput) *recordedFieldbusInput {
	h.t.Helper()
	h.decide(declaration, life.MethodRestart)
	waitRecordedFieldbusEvent(h.t, h.ctx, old.canceled, "retired receive cancellation")
	waitRecordedFieldbusEvent(h.t, h.ctx, old.closed, "retired input close")
	return h.opened(declaration, 2)
}

// requireZonesReason checks whether the projection withholds every expected
// fact because it is unavailable.
func requireZonesReason(t *testing.T, view zonesView, facts []zonesFact, withheld bool) {
	t.Helper()
	if view.Projection == nil {
		t.Fatal("no projection report")
	}
	for _, fact := range facts {
		rows := 0
		for _, row := range view.Projection.Dispositions {
			if row.Kind != "fact" || row.Item != fact.Fact {
				continue
			}
			rows++
			named := row.Outcome == "withheld" && row.Reason == "semantic.read.reason.fact_unavailable"
			if named != withheld {
				t.Fatalf("%s disposition %s/%s, unavailable = %t", fact.Fact, row.Outcome, row.Reason, withheld)
			}
		}
		if rows == 0 {
			t.Fatalf("%s has no disposition", fact.Fact)
		}
	}
}
