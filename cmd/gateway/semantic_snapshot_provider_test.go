package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
)

type m11CaptureSource struct {
	hub    *semhub.Hub
	calls  atomic.Int64
	before func()
	after  func()
	mutate func(*semhub.CoherentCapture)
	err    error
}

func (s *m11CaptureSource) Capture(ctx context.Context, ids []semreg.AssetID, now func() time.Time) (semhub.CoherentCapture, error) {
	s.calls.Add(1)
	if s.err != nil {
		return semhub.CoherentCapture{}, s.err
	}
	if s.before != nil {
		s.before()
	}
	c, err := s.hub.Capture(ctx, ids, now)
	if err == nil && s.mutate != nil {
		s.mutate(&c)
		for i := range c.Assets {
			if e := c.Assets[i].Evaluation; e != nil {
				digest, digestErr := e.EvaluationDigestValue()
				if digestErr != nil {
					return semhub.CoherentCapture{}, digestErr
				}
				e.EvaluationDigest = digest
			}
		}
	}
	if err == nil && s.after != nil {
		s.after()
	}
	return c, err
}

// identifyConnectedDevices gives each device of the synthetic installation a
// serial number. The driver publishes settings only for identified devices.
func identifyConnectedDevices(t *testing.T, devices *registry.DeviceRegistry) {
	t.Helper()
	for n, address := range []byte{connectedSiteAddresses.heatSource, connectedSiteAddresses.controller} {
		entry, ok := devices.LookupEntrySnapshot(address)
		if !ok {
			t.Fatalf("synthetic device %d is not registered", n)
		}
		devices.Register(registry.DeviceInfo{Address: address, Manufacturer: entry.Manufacturer, DeviceID: entry.DeviceID, SerialNumber: fmt.Sprintf("SYNTHETIC-%d", n)})
	}
}

func m11Handlers(t *testing.T, p *hubSemanticSnapshotProvider) (http.Handler, http.Handler) {
	t.Helper()
	query, _, _, server, err := newHTTPControlPlaneSemanticHandlers(graphql.NewBuilder(registry.NewDeviceRegistry(nil), nil), graphql.NewBroadcastHub(nil), p)
	if err != nil {
		t.Fatal(err)
	}
	return query, server.Handler()
}
func m11GraphQL(t *testing.T, handler http.Handler, query string) map[string]any {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"query": query})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(raw))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var result map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode GraphQL: %v: %s", err, response.Body.String())
	}
	return result
}
func m11MCP(t *testing.T, handler http.Handler) map[string]any {
	t.Helper()
	response := mcpRPC(t, handler, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"semantic_v1_snapshot_get","arguments":{"asset_ids":["asset:synthetic-boiler"]}}}`)
	if response.Error != nil {
		t.Fatalf("MCP error: %+v", response.Error)
	}
	content := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
	var envelope map[string]any
	if err := json.Unmarshal([]byte(content), &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope
}
func m11Normalize(v any) any {
	switch x := v.(type) {
	case map[string]any:
		result := map[string]any{}
		for k, value := range x {
			if value != nil {
				result[k] = m11Normalize(value)
			}
		}
		return result
	case []any:
		result := make([]any, len(x))
		for i, value := range x {
			result[i] = m11Normalize(value)
		}
		return result
	}
	return v
}
func m11Selection(typ reflect.Type) string {
	// SemReg FieldRecord supports up to three record list levels.
	return m11SelectionWithRecords(typ, 3)
}

func m11SelectionWithRecords(typ reflect.Type, recordLevels int) string {
	for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice {
		typ = typ.Elem()
	}
	if typ == reflect.TypeOf(semreg.ElementOwner{}) {
		return " { kind pack { id version } contract repository }"
	}
	if typ.Kind() != reflect.Struct {
		return ""
	}
	fields := []string{}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		tag := strings.Split(field.Tag.Get("json"), ",")[0]
		if tag == "" || tag == "-" {
			continue
		}
		nestedLevels := recordLevels
		if typ == reflect.TypeOf(semreg.Value{}) && tag == "records" {
			if nestedLevels == 0 {
				continue
			}
			nestedLevels--
		}
		fields = append(fields, tag+m11SelectionWithRecords(field.Type, nestedLevels))
	}
	return " { " + strings.Join(fields, " ") + " }"
}
func m11Query() string {
	selection := m11Selection(reflect.TypeOf(semanticview.View{}))
	return `{ a: semantic_snapshot(asset_ids:["asset:synthetic-boiler"])` + selection + ` b: semantic_snapshot(asset_ids:["asset:synthetic-boiler"])` + selection + ` }`
}

// m11Publication publishes one synthetic flow temperature through the hub's
// declaration and transaction boundary. Its clock reads the tick.
type m11Publication struct {
	hub    *semhub.Hub
	handle *semhub.Handle
	asset  semreg.AssetID
	tick   int64
}

// newM11Publication returns a publication that holds 323.15 K at tick zero.
func newM11Publication(t *testing.T) *m11Publication {
	t.Helper()
	hub := newTestSemanticHub(t)
	handle, err := hub.AdmitSource(semhub.Admission{Source: "source:synthetic-boiler", Driver: primaryHeatingDriverID})
	if err != nil {
		t.Fatal(err)
	}
	p := &m11Publication{hub: hub, handle: handle, asset: "asset:synthetic-boiler"}
	if _, err := hub.Declare(semhub.AssetSpec{AssetID: p.asset, SourceID: handle.Source(), Driver: primaryHeatingDriverID, Validators: []semreg.PackValidator{thermal.New()}, Graph: semanticFamilyGraph(semanticFamilyThermal)}); err != nil {
		t.Fatal(err)
	}
	if err := p.publish("32315"); err != nil {
		t.Fatal(err)
	}
	return p
}

// publish commits the flow temperature in hundredths of a kelvin.
func (p *m11Publication) publish(centikelvin string) error {
	tx, err := p.hub.Begin(p.handle, p.asset)
	if err != nil {
		return err
	}
	defer tx.Abort()
	current, published := tx.Current()
	source, epoch, generation := p.handle.Source(), p.handle.Epoch(), p.handle.GenerationID()
	wall := semreg.TimePoint{UnixNanoseconds: semreg.Int64(strconv.FormatInt(1800000000000000000+p.tick, 10)), ClockID: "clock.utc", UncertaintyNS: "0"}
	mono := semreg.MonotonicPoint{ClockEpochID: "clock:synthetic-boiler", Nanoseconds: semreg.Uint64(strconv.FormatInt(p.tick, 10))}
	digest := sha256.Sum256([]byte(string(epoch) + centikelvin))
	evidence := semreg.EvidenceRef{Owner: "helianthus.gateway.runtime", Kind: "boiler.native.observation", Digest: semreg.Digest(fmt.Sprintf("sha256:%x", digest)), Contract: semreg.ContractKernelV1, Access: semreg.EvidenceAccessAuthorized, Redaction: semreg.RedactionMetadataOnly}
	const fieldID = semreg.DefinitionID("thermal.measurement.heat_generator_flow_temperature")
	field, ok := thermalPlacement(fieldID)
	if !ok {
		return errors.New("thermal pack lacks the flow temperature")
	}
	identity, binding, pack := "temperature:boiler_flow", semreg.NativeBindingID("binding:synthetic-boiler"), thermal.New().Pack()
	fact := semreg.FactCandidate{
		CandidateID: "candidate:synthetic-flow",
		Key:         semreg.FactKey{PackID: pack.ID, PackVersion: pack.Version, FactID: fieldID, Dimensions: []semreg.Dimension{{ID: field.Dimension.ID, Value: semreg.Value{Kind: semreg.ValueText, Text: &identity}}}},
		Value:       &semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: centikelvin, Exponent10: -2}, Unit: thermalKelvin}},
		Quality:     semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted, Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
		Times:       semreg.Times{ReceivedAt: wall, ReceiptMonotonic: mono, EvaluatedAt: wall, EvaluateMonotonic: mono}, FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy:synthetic-boiler", Version: "1.0.0", FreshForNS: "100", RetainForNS: "200", MaxWallUncertaintyNS: "0"},
		BindingID: &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
		Origin:   semreg.OriginRef{OriginID: "origin:synthetic-flow", Kind: semreg.OriginNativeObservation, SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: []semreg.EvidenceRef{evidence}},
		Evidence: []semreg.EvidenceRef{evidence}, Revision: tx.NextSequence(),
	}
	batch := semreg.PublicationBatch{Contract: semreg.ContractKernelV1, BatchID: semreg.BatchID("batch:synthetic-flow:" + string(tx.NextSequence())), AssetID: p.asset, SourceID: source, SourceEpochID: epoch, DriverGeneration: generation, Sequence: tx.NextSequence(), ExpectedSemanticRevision: "0", ObservedAt: wall, FactUpserts: []semreg.FactCandidate{fact},
		SourceUpserts: []semreg.SourceDescriptor{}, SourceRetirements: tx.SourceRetirements(), BindingUpserts: []semreg.NativeBinding{}, IdentityLinkUpserts: []semreg.IdentityLink{}, FactWithdrawals: []semreg.CandidateID{}, ServiceUpserts: []semreg.ServiceInstance{}, ServiceWithdrawals: []semreg.ServiceInstanceID{}, CapabilityUpserts: []semreg.CapabilityInstance{}, CapabilityWithdrawals: []semreg.CapabilityInstanceID{}, GenerationFences: []semreg.GenerationFence{}}
	if published {
		batch.ExpectedSemanticRevision = current.Revisions.Semantic
	} else {
		batch.SourceUpserts = []semreg.SourceDescriptor{{SourceID: source, SourceEpochID: epoch, ProtocolID: "synthetic.native", ProfileID: "boiler.synthetic", ProfileVersion: "1", RegistryEvidence: evidence, StartedAt: wall, State: semreg.SourceCurrent, Revision: "1"}}
		batch.BindingUpserts = []semreg.NativeBinding{{BindingID: binding, AssetID: p.asset, SourceID: source, SourceEpochID: epoch, DriverGeneration: generation, NativeResource: evidence, State: semreg.BindingCurrent, Revision: "1"}}
		batch.IdentityLinkUpserts = []semreg.IdentityLink{{AssetID: p.asset, BindingID: binding, State: semreg.LinkQualified, Basis: []semreg.EvidenceRef{evidence}, Revision: "1"}}
	}
	batch.BatchDigest, err = batch.ComputedDigest()
	if err != nil {
		return err
	}
	if _, _, err := tx.Apply(batch, mono); err != nil {
		return err
	}
	_, err = tx.Commit(nil)
	return err
}

func m11AssertParity(t *testing.T, gql, envelope map[string]any) map[string]any {
	t.Helper()
	if gql["errors"] != nil || envelope["error"] != nil {
		t.Fatalf("read failed: GraphQL=%v MCP=%v", gql["errors"], envelope["error"])
	}
	data := gql["data"].(map[string]any)
	if !reflect.DeepEqual(m11Normalize(data["a"]), m11Normalize(data["b"])) || !reflect.DeepEqual(m11Normalize(data["a"]), m11Normalize(envelope["data"])) {
		t.Fatalf("GraphQL/MCP snapshot, revision, value or loss differs:\n%v\n%v", data, envelope["data"])
	}
	asset := envelope["data"].(map[string]any)["assets"].([]any)[0].(map[string]any)
	snapshot := asset["snapshot"].(map[string]any)
	projection := asset["projection"].(map[string]any)
	evaluation := asset["evaluation"].(map[string]any)
	if snapshot["snapshot_id"] != projection["snapshot_id"] || snapshot["snapshot_id"] != evaluation["snapshot_id"] || !reflect.DeepEqual(snapshot["revisions"], projection["revisions"]) || !reflect.DeepEqual(snapshot["revisions"], evaluation["revisions"]) {
		t.Fatal("mixed tuple inside response")
	}
	if len(snapshot["facts"].([]any)) == 0 || len(projection["dispositions"].([]any)) == 0 {
		t.Fatal("empty parity fixture")
	}
	return snapshot
}

func TestM11HandlersShareHubAndAllowPublishBetweenRequests(t *testing.T) {
	publication := newM11Publication(t)
	control := &gatewayRuntimeControl{hub: publication.hub}
	provider := newGatewaySemanticSnapshotProvider(control)
	if provider.hub != semanticHubCapture(publication.hub) {
		t.Fatal("provider did not bind the composed hub")
	}
	provider.now = func() time.Time { return time.Unix(0, 1800000000000000020) }
	source := &m11CaptureSource{hub: publication.hub}
	provider.hub = source
	gql, rpc := m11Handlers(t, provider)
	before := m11AssertParity(t, m11GraphQL(t, gql, m11Query()), m11MCP(t, rpc))
	if source.calls.Load() != 2 {
		t.Fatalf("capture calls=%d; want one per request", source.calls.Load())
	}
	if err := publication.publish("32415"); err != nil {
		t.Fatal(err)
	}
	after := m11AssertParity(t, m11GraphQL(t, gql, m11Query()), m11MCP(t, rpc))
	if before["snapshot_id"] == after["snapshot_id"] || reflect.DeepEqual(before["facts"], after["facts"]) {
		t.Fatal("new publication not visible")
	}
}

func TestM11PublishDuringRequestKeepsCapturedRevision(t *testing.T) {
	for _, surface := range []string{"GraphQL", "MCP"} {
		t.Run(surface, func(t *testing.T) {
			publication := newM11Publication(t)
			prior, _ := publication.hub.Inspect(publication.asset)
			source := &m11CaptureSource{hub: publication.hub}
			source.after = func() {
				if err := publication.publish("32415"); err != nil {
					source.err = err
				}
			}
			p := &hubSemanticSnapshotProvider{hub: source, now: func() time.Time { return time.Unix(0, 1800000000000000020) }}
			gql, rpc := m11Handlers(t, p)
			var data any
			if surface == "GraphQL" {
				response := m11GraphQL(t, gql, m11Query())
				if response["errors"] != nil {
					t.Fatal(response["errors"])
				}
				aliases := response["data"].(map[string]any)
				if !reflect.DeepEqual(aliases["a"], aliases["b"]) {
					t.Fatal("aliases mixed revisions")
				}
				data = aliases["a"]
			} else {
				response := m11MCP(t, rpc)
				if response["error"] != nil {
					t.Fatal(response["error"])
				}
				data = response["data"]
			}
			asset := m11Normalize(data).(map[string]any)["assets"].([]any)[0].(map[string]any)
			if asset["snapshot"].(map[string]any)["snapshot_id"] != string(prior.Snapshot.SnapshotID) || source.calls.Load() != 1 {
				t.Fatal("request recaptured a newer revision")
			}
			next, _ := publication.hub.Inspect(publication.asset)
			if source.err != nil {
				t.Fatal(source.err)
			}
			if next.Snapshot.SnapshotID == prior.Snapshot.SnapshotID {
				t.Fatal("fixture did not publish during request")
			}
		})
	}
}

func TestM11MixedRevisionRejectedByBothHandlers(t *testing.T) {
	mutations := map[string]func(*semreg.EvaluationView){
		"snapshot": func(e *semreg.EvaluationView) {
			digest := sha256.Sum256([]byte("synthetic different publication"))
			e.SnapshotID = semreg.SnapshotID(fmt.Sprintf("sha256:%x", digest))
		},
		"semantic":     func(e *semreg.EvaluationView) { e.Revisions.Semantic = "999" },
		"identity":     func(e *semreg.EvaluationView) { e.Revisions.Identity = "999" },
		"facts":        func(e *semreg.EvaluationView) { e.Revisions.Facts = "999" },
		"services":     func(e *semreg.EvaluationView) { e.Revisions.Services = "999" },
		"capabilities": func(e *semreg.EvaluationView) { e.Revisions.Capabilities = "999" },
	}
	for field, mutate := range mutations {
		t.Run(field, func(t *testing.T) {
			publication := newM11Publication(t)
			source := &m11CaptureSource{hub: publication.hub, mutate: func(c *semhub.CoherentCapture) { mutate(c.Assets[0].Evaluation) }}
			gql, rpc := m11Handlers(t, &hubSemanticSnapshotProvider{hub: source, now: func() time.Time { return time.Unix(0, 1800000000000000020) }})
			response := m11GraphQL(t, gql, m11Query())
			if response["errors"] == nil {
				t.Fatal("GraphQL admitted mixed revision")
			}
			for _, raw := range response["errors"].([]any) {
				if raw.(map[string]any)["extensions"].(map[string]any)["code"] != "CONFLICT" {
					t.Fatal(raw)
				}
			}
			if got := m11MCP(t, rpc)["error"].(map[string]any)["code"]; got != "CONFLICT" {
				t.Fatalf("MCP error=%v", got)
			}
		})
	}
}

func TestM11UnavailableProviderKeepsShellResponsive(t *testing.T) {
	for name, provider := range map[string]*hubSemanticSnapshotProvider{
		"nil control":    newGatewaySemanticSnapshotProvider(nil),
		"no process hub": newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{}),
		"failed capture": {hub: &m11CaptureSource{err: errors.New("synthetic failed driver")}, now: time.Now},
	} {
		t.Run(name, func(t *testing.T) {
			gql, rpc := m11Handlers(t, provider)
			if m11GraphQL(t, gql, m11Query())["errors"] == nil {
				t.Fatal("missing provider appeared available")
			}
			if got := m11MCP(t, rpc)["error"].(map[string]any)["code"]; got != "UNAVAILABLE" {
				t.Fatalf("error=%v", got)
			}
			result := mcpRPC(t, rpc, `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`)
			if result.Error != nil {
				t.Fatal(result.Error)
			}
			found := false
			for _, tool := range result.Result["tools"].([]any) {
				if tool.(map[string]any)["name"] == mcp.SemanticSnapshotTool {
					found = true
				}
			}
			if !found {
				t.Fatal("unavailable tool disappeared")
			}
			if got := m11GraphQL(t, gql, `{ __typename }`); got["errors"] != nil || got["data"] == nil {
				t.Fatal("shell GraphQL unavailable")
			}
		})
	}
}

func TestM11FencedDriverUnavailableAndRetainsNativeEvidence(t *testing.T) {
	publication := newM11Publication(t)
	id := publication.asset
	before, err := publication.hub.Inspect(id)
	if err != nil {
		t.Fatal(err)
	}
	provider := newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: publication.hub})
	provider.now = func() time.Time { return time.Unix(0, 1800000000000000020) }
	gql, rpc := m11Handlers(t, provider)
	if _, err := publication.hub.Fence(semhub.FenceRequest{Source: publication.handle.Source(), Epoch: publication.handle.Epoch(), Generation: publication.handle.Generation(), Reason: "lifecycle.driver_failed", Evidence: []semreg.EvidenceRef{before.Snapshot.Sources[0].RegistryEvidence}, ObservedAt: before.Snapshot.EvaluatedAt, Monotonic: before.Snapshot.EvaluateMonotonic}); err != nil {
		t.Fatal(err)
	}
	response, envelope := m11GraphQL(t, gql, m11Query()), m11MCP(t, rpc)
	if response["errors"] != nil || envelope["error"] != nil {
		t.Fatalf("shell unavailable: %v %v", response, envelope)
	}
	for _, value := range []any{response["data"].(map[string]any)["a"], envelope["data"]} {
		asset := m11Normalize(value).(map[string]any)["assets"].([]any)[0].(map[string]any)
		if asset["unavailable_reason"] != "semantic.read.reason.source_unavailable" || asset["snapshot"] != nil {
			t.Fatalf("fenced publication exposed: %v", asset)
		}
	}
	after, err := publication.hub.Inspect(id)
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Snapshot.Retained) != 1 || !reflect.DeepEqual(after.Snapshot.Retained[0].Candidate.Evidence, before.Snapshot.Facts[0].Candidates[0].Evidence) {
		t.Fatal("native evidence was lost")
	}
}

func TestM11PortalProductionOptionsSharedView(t *testing.T) {
	publication := newM11Publication(t)
	provider := newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: publication.hub})
	provider.now = func() time.Time { return time.Unix(0, 1800000000000000020) }
	source := &m11CaptureSource{hub: publication.hub}
	provider.hub = source
	opts := portal.Options{GraphQLPath: "/graphql"}
	configureGatewayPortalSemanticRead(&opts, provider)
	response := httptest.NewRecorder()
	portal.NewHandler(opts).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("bootstrap status=%d: %s", response.Code, response.Body.String())
	}
	var bootstrap struct {
		Read struct {
			Unavailable []string `json:"unavailable_operations"`
		} `json:"portal_read"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &bootstrap); err != nil {
		t.Fatal(err)
	}
	for _, operation := range bootstrap.Read.Unavailable {
		if operation == "semantic_snapshot" {
			t.Fatal("production bootstrap withholds semantic_snapshot")
		}
	}
	if source.calls.Load() != 0 {
		t.Fatal("bootstrap captured data")
	}
	if opts.SharedSemanticView == nil {
		t.Fatal("production shared view callback missing")
	}
	before, err := publication.hub.Inspect(publication.asset)
	if err != nil {
		t.Fatal(err)
	}
	got, err := opts.SharedSemanticView(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if source.calls.Load() != 1 {
		t.Fatalf("Portal captures=%d; want one", source.calls.Load())
	}
	metadata, inputs, err := provider.Capture(context.Background(), []semreg.AssetID{publication.asset})
	if err != nil {
		t.Fatal(err)
	}
	want, err := semanticview.Build(metadata, inputs)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Portal differs from shared provider: got=%+v want=%+v", got, want)
	}
	if len(got.Assets) != 1 || got.Assets[0].Snapshot == nil {
		t.Fatal("admitted publication missing")
	}
	after, err := publication.hub.Inspect(publication.asset)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("Portal read mutated hub")
	}
}

func TestM11PortalProductionOptionsUnavailable(t *testing.T) {
	opts := portal.Options{GraphQLPath: "/graphql"}
	configureGatewayPortalSemanticRead(&opts, newGatewaySemanticSnapshotProvider(nil))
	// Mount the same options as production even when its shared provider has no hub.
	handler := portal.NewHandler(opts)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("bootstrap status=%d", response.Code)
	}
	if opts.SharedSemanticView == nil {
		t.Fatal("unavailable provider lost callback")
	}
	view, err := opts.SharedSemanticView(context.Background())
	if !errors.Is(err, semhub.ErrCaptureUnavailable) || !reflect.DeepEqual(view, semanticview.View{}) {
		t.Fatalf("unavailable read fabricated view: %+v, %v", view, err)
	}
}

func (s *m11CaptureSource) AssetIDs() []semreg.AssetID { return s.hub.AssetIDs() }

func TestM11PublicationBeforeCaptureLockUsesCurrentTime(t *testing.T) {
	publication := newM11Publication(t)
	before, err := publication.hub.Inspect(publication.asset)
	if err != nil {
		t.Fatal(err)
	}
	source := &m11CaptureSource{hub: publication.hub}
	source.before = func() {
		publication.tick = 10
		if err := publication.publish("32415"); err != nil {
			t.Fatal(err)
		}
	}
	provider := &hubSemanticSnapshotProvider{hub: source, now: func() time.Time { return time.Unix(0, 1800000000000000000+publication.tick) }}
	_, inputs, err := provider.Capture(context.Background(), []semreg.AssetID{publication.asset})
	if err != nil {
		t.Fatal(err)
	}
	current, err := publication.hub.Inspect(publication.asset)
	if err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 1 || inputs[0].Snapshot == nil || inputs[0].Evaluation == nil {
		t.Fatalf("missing captured publication: %+v", inputs)
	}
	if current.Snapshot.SnapshotID == before.Snapshot.SnapshotID || inputs[0].Snapshot.SnapshotID != current.Snapshot.SnapshotID {
		t.Fatal("capture did not include intervening publication")
	}
	if inputs[0].Evaluation.Context.EvaluatedAt != current.Snapshot.EvaluatedAt {
		t.Fatal("evaluation time was sampled before publication")
	}
}

// m11SidecarPublication uses the same hub admission and transaction boundary as
// managed publishers, with a source owned independently of ebus.primary.
func m11SidecarPublication(t *testing.T) (*semhub.Hub, semreg.AssetID) {
	t.Helper()
	template := newM11Publication(t)
	view, err := template.hub.Inspect(template.asset)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := view.Snapshot
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	source := snapshot.Sources[0]
	handle, err := hub.AdmitSource(semhub.Admission{Source: source.SourceID, Driver: "synthetic.sidecar"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	raw = bytes.ReplaceAll(raw, []byte(source.SourceEpochID), []byte(handle.Epoch()))
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.Declare(semhub.AssetSpec{AssetID: snapshot.AssetID, SourceID: handle.Source(), Driver: "synthetic.sidecar", Validators: []semreg.PackValidator{thermal.New()}}); err != nil {
		t.Fatal(err)
	}
	tx, err := hub.Begin(handle, snapshot.AssetID)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Abort()
	batch := semreg.PublicationBatch{Contract: semreg.ContractKernelV1, BatchID: "batch:sidecar", AssetID: snapshot.AssetID, SourceID: handle.Source(), SourceEpochID: handle.Epoch(), DriverGeneration: handle.GenerationID(), Sequence: tx.NextSequence(), ExpectedSemanticRevision: "0", ObservedAt: snapshot.EvaluatedAt,
		SourceUpserts: snapshot.Sources, SourceRetirements: []semreg.SourceEpochID{}, BindingUpserts: snapshot.Bindings, IdentityLinkUpserts: snapshot.IdentityLinks, FactUpserts: []semreg.FactCandidate{snapshot.Facts[0].Candidates[0]}, FactWithdrawals: []semreg.CandidateID{}, ServiceUpserts: snapshot.Services, ServiceWithdrawals: []semreg.ServiceInstanceID{}, CapabilityUpserts: snapshot.Capabilities, CapabilityWithdrawals: []semreg.CapabilityInstanceID{}, GenerationFences: []semreg.GenerationFence{}}
	batch.BatchDigest, err = batch.ComputedDigest()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Apply(batch, snapshot.EvaluateMonotonic); err != nil {
		t.Fatal(err)
	}
	if outcome, err := tx.Commit(nil); err != nil || outcome != semhub.Accepted {
		t.Fatalf("publish=%v, %v", outcome, err)
	}
	return hub, snapshot.AssetID
}

func TestM11WithheldEBusKeepsProcessHubReadable(t *testing.T) {
	hub, id := m11SidecarPublication(t)
	control := &gatewayRuntimeControl{hub: hub}
	provider := newGatewaySemanticSnapshotProvider(control)
	if provider.hub != semanticHubCapture(hub) {
		t.Fatal("provider did not bind process hub")
	}
	provider.now = func() time.Time { return time.Unix(0, 1800000000000000020) }
	metadata, inputs, err := provider.Capture(context.Background(), []semreg.AssetID{id})
	if err != nil {
		t.Fatal(err)
	}
	if metadata == nil || len(inputs) != 1 || inputs[0].Snapshot == nil || inputs[0].Evaluation == nil {
		t.Fatal("sidecar publication missing")
	}
	opts := portal.Options{}
	configureGatewayPortalSemanticRead(&opts, provider)
	got, err := opts.SharedSemanticView(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want, err := semanticview.Build(metadata, inputs)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("Portal differs from process hub provider")
	}
}

// Publish one storage value, then read only through the production shared
// provider with an injected clock.
func TestM11StorageProviderAging(t *testing.T) {
	hub := newTestSemanticHub(t)
	publication := m57StoragePublication()
	handle, err := hub.AdmitSource(semhub.Admission{Source: "source:aging-storage", Driver: string(managedGrowattID)})
	if err != nil {
		t.Fatal(err)
	}
	if err := publication.declare(hub, handle, managedGrowattID); err != nil {
		t.Fatal(err)
	}
	if err := publication.publish(hub, handle, m57StorageFacts(1, false)); err != nil {
		t.Fatal(err)
	}
	provider := newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: hub})
	before, err := hub.Inspect(publication.asset)
	if err != nil {
		t.Fatal(err)
	}
	receivedNS, err := strconv.ParseInt(string(before.Snapshot.Facts[0].Candidates[0].Times.ReceivedAt.UnixNanoseconds), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	received := time.Unix(0, receivedNS)
	for _, tc := range []struct {
		name         string
		elapsed      time.Duration
		freshness    semreg.Freshness
		availability semreg.Availability
	}{
		{"fresh", time.Hour - time.Second, semreg.FreshnessFresh, semreg.AvailabilityAvailable},
		{"fresh-boundary", time.Hour, semreg.FreshnessStale, semreg.AvailabilityDegraded},
		{"degraded", 2*time.Hour - time.Second, semreg.FreshnessStale, semreg.AvailabilityDegraded},
		{"retention-boundary", 2 * time.Hour, semreg.FreshnessExpired, semreg.AvailabilityUnavailable},
		{"expired", 2*time.Hour + time.Second, semreg.FreshnessExpired, semreg.AvailabilityUnavailable},
		// With serialized wall points, a forward wall step advances age too.
		{"forward-wall-step", 24 * time.Hour, semreg.FreshnessExpired, semreg.AvailabilityUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			provider.now = func() time.Time { calls++; return received.Add(tc.elapsed) }
			metadata, inputs, err := provider.Capture(context.Background(), []semreg.AssetID{publication.asset})
			if err != nil {
				t.Fatal(err)
			}
			view, err := semanticview.Build(metadata, inputs)
			if err != nil {
				t.Fatal(err)
			}
			if calls != 1 || len(view.Assets) != 1 || view.Assets[0].Evaluation == nil || len(view.Assets[0].Evaluation.Facts) == 0 {
				t.Fatalf("missing capture: %+v calls=%d", view, calls)
			}
			for _, fact := range view.Assets[0].Evaluation.Facts {
				if fact.Freshness != tc.freshness || fact.EffectiveAvailability != tc.availability {
					t.Fatalf("fact=%+v want %s/%s", fact, tc.freshness, tc.availability)
				}
			}
			if view.Assets[0].Evaluation.Context.EvaluateMonotonic.ClockEpochID != publication.clockEpoch {
				t.Fatal("lost publisher aging epoch")
			}
			againMetadata, againInputs, err := provider.Capture(context.Background(), []semreg.AssetID{publication.asset})
			if err != nil {
				t.Fatal(err)
			}
			again, err := semanticview.Build(againMetadata, againInputs)
			if err != nil || !reflect.DeepEqual(view, again) {
				t.Fatalf("nondeterministic read: %v", err)
			}
		})
	}
	provider.now = func() time.Time { return received.Add(-time.Nanosecond) }
	if _, _, err := provider.Capture(context.Background(), []semreg.AssetID{publication.asset}); semreg.ErrorIdentifier(err) != semreg.InvalidTime {
		t.Fatalf("backward wall step must fail closed: %v", err)
	}
	after, err := hub.Inspect(publication.asset)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("read changed publication: %v", err)
	}
}

// sharedInstanceReads composes the production HTTP providers over one opened
// host and one process hub that holds a storage publication of its own.
type sharedInstanceReads struct {
	providers *httpControlPlaneProviders
	view      func(context.Context) (semanticview.View, error)
	hubAsset  semreg.AssetID
}

func newSharedInstanceReads(t *testing.T, bindings *managedSidecarBindings) sharedInstanceReads {
	t.Helper()
	hub, publication := newTestSemanticHub(t), m57StoragePublication()
	handle, err := hub.AdmitSource(semhub.Admission{Source: "source:shared-read", Driver: "driver.shared-read"})
	if err != nil {
		t.Fatal(err)
	}
	if err := publication.declare(hub, handle, "driver.shared-read"); err != nil {
		t.Fatal(err)
	}
	if err := publication.publish(hub, handle, m57StorageFacts(1, false)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(bindings.host, nil)
	_, builder, broadcast := composedSurfaceHTTPParts()
	providers, err := newHTTPControlPlaneProviders(ebusgateway.DefaultConfig(), builder, broadcast, nil, nil, nil, nil, nil,
		gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, &gatewayRuntimeControl{hub: hub})
	if err != nil {
		t.Fatal(err)
	}
	var opts portal.Options
	configureGatewayPortalSemanticRead(&opts, providers.sharedSemanticProvider)
	return sharedInstanceReads{providers: providers, view: opts.SharedSemanticView, hubAsset: publication.asset}
}

// read returns the assets of the Portal view after it required GraphQL, and MCP
// when asked, to answer the same selection with the same publications. The MCP
// tool has a fixed deadline, which a large publication can miss under race.
func (r sharedInstanceReads) read(t *testing.T, withMCP bool) map[semreg.AssetID]semanticview.Asset {
	t.Helper()
	view, err := r.view(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assets, ids := map[semreg.AssetID]semanticview.Asset{}, []string{}
	for _, asset := range view.Assets {
		assets[asset.AssetID] = asset
		ids = append(ids, strconv.Quote(string(asset.AssetID)))
	}
	selection := "[" + strings.Join(ids, ",") + "]"
	graphQL := m11GraphQL(t, r.providers.queryHandler, `{ semantic_snapshot(asset_ids:`+selection+`) { assets { asset_id unavailable_reason snapshot { snapshot_id } } } }`)
	if graphQL["errors"] != nil {
		t.Fatalf("GraphQL semantic_snapshot: %v", graphQL["errors"])
	}
	answers := map[string]any{"GraphQL": graphQL["data"].(map[string]any)["semantic_snapshot"]}
	if withMCP {
		response := mcpRPC(t, r.providers.mcpServer.Handler(), `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"semantic_v1_snapshot_get","arguments":{"asset_ids":`+selection+`}}}`)
		if response.Error != nil {
			t.Fatalf("MCP error: %+v", response.Error)
		}
		var envelope map[string]any
		if err := json.Unmarshal([]byte(response.Result["content"].([]any)[0].(map[string]any)["text"].(string)), &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope["error"] != nil {
			t.Fatalf("MCP answer = %v", envelope["error"])
		}
		answers["MCP"] = envelope["data"]
	}
	for surface, data := range answers {
		answer, ok := data.(map[string]any)
		if !ok || len(answer["assets"].([]any)) != len(assets) {
			t.Fatalf("%s answer = %v", surface, data)
		}
		for _, row := range answer["assets"].([]any) {
			got := row.(map[string]any)
			want := assets[semreg.AssetID(got["asset_id"].(string))]
			reason, _ := got["unavailable_reason"].(string)
			snapshot, served := got["snapshot"].(map[string]any)
			if reason != want.UnavailableReason || served != (want.Snapshot != nil) || served && snapshot["snapshot_id"] != string(want.Snapshot.SnapshotID) {
				t.Fatalf("%s row = %v; the Portal has %q", surface, got, want.UnavailableReason)
			}
		}
	}
	return assets
}

// decideInstance applies one lifecycle decision and waits for its state.
func decideInstance(t *testing.T, bindings *managedSidecarBindings, id runtimecontrol.DriverID, method life.Method, want life.ObservedState) {
	t.Helper()
	declarations := bindings.declarations()
	ref := declarations.refs[id]
	status, err := declarations.snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := declarations.setDesired(context.Background(), ref, method, status.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	m06Wait(t, func() bool {
		status, err := declarations.snapshot(ref)
		return err == nil && status.ObservedState == want
	})
}

// TestSharedReadsServeTheRunningInstance reads one instance of the real driver
// through GraphQL and the Portal view. The publication leaves the shared reads
// when the instance stops and returns when it starts; the hub publication stays.
func TestSharedReadsServeTheRunningInstance(t *testing.T) {
	bindings, _, _, published := h08OpenPV(t)
	asset := semreg.AssetID(published)
	reads := newSharedInstanceReads(t, bindings)
	power := func(got semanticview.Asset) bool {
		return got.Snapshot != nil && got.Evaluation != nil && slices.ContainsFunc(got.Snapshot.Facts, func(fact semreg.FactEnvelope) bool {
			return strings.HasPrefix(string(fact.Key.FactID), "pv.ac.power")
		})
	}
	requireHub := func(assets map[semreg.AssetID]semanticview.Asset) {
		t.Helper()
		if len(assets) != 2 || assets[reads.hubAsset].Snapshot == nil {
			t.Fatalf("the hub publication is missing: %v", assets)
		}
	}

	running := reads.read(t, false)
	requireHub(running)
	if !power(running[asset]) || running[asset].Evaluation.Context.EvaluatedAt != running[reads.hubAsset].Evaluation.Context.EvaluatedAt {
		t.Fatalf("running instance = %+v", running[asset])
	}
	facts := len(running[asset].Snapshot.Facts)
	decideInstance(t, bindings, managedSunSpecID, life.MethodStop, life.ObservedStopped)
	stopped := reads.read(t, true)
	requireHub(stopped)
	if got := stopped[asset]; got.Snapshot != nil || got.UnavailableReason != "semantic.read.reason.source_unavailable" {
		t.Fatalf("stopped instance = %+v", got)
	}
	decideInstance(t, bindings, managedSunSpecID, life.MethodStart, life.ObservedRunning)
	m06Wait(t, func() bool {
		_, inputs, err := reads.providers.sharedSemanticProvider.Capture(context.Background(), []semreg.AssetID{asset})
		return err == nil && inputs[0].Snapshot != nil && len(inputs[0].Snapshot.Facts) == facts
	})
	if restarted := reads.read(t, false); !power(restarted[asset]) {
		t.Fatalf("restarted instance = %+v", restarted[asset])
	}
}

// TestSharedReadsNameEveryManagedInstance: each instance of the managed kind
// appears under the asset that the host gave it, whatever its key. An instance without a publication gives the reason.
func TestSharedReadsNameEveryManagedInstance(t *testing.T) {
	const labelled, unread runtimecontrol.DriverID = "instance.roof", "instance.unread"
	ids := []runtimecontrol.DriverID{managedSunSpecID, labelled, unread, managedChargerID}
	drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{unread: true}}
	bindings := scriptedBindings(t, drivers, ids...)
	reads := newSharedInstanceReads(t, bindings)
	assets := reads.read(t, true)
	if len(assets) != len(ids)+1 || assets[reads.hubAsset].Snapshot == nil {
		t.Fatalf("%d assets; want %d", len(assets), len(ids)+1)
	}
	for _, id := range ids {
		got, listed := assets[managedInstanceAsset(id)]
		reason := ""
		if drivers.silent[id] {
			reason = "semantic.read.reason.snapshot_unavailable"
		}
		if !listed || got.UnavailableReason != reason || (got.Snapshot == nil) != drivers.silent[id] {
			t.Errorf("%s: listed %t, reason %q", id, listed, got.UnavailableReason)
		}
	}

	provider := reads.providers.sharedSemanticProvider
	charger := managedInstanceAsset(managedChargerID)
	// One instance alone needs no hub asset.
	if _, inputs, err := provider.Capture(context.Background(), []semreg.AssetID{charger}); err != nil || len(inputs) != 1 || inputs[0].Snapshot == nil {
		t.Fatalf("single instance read = %+v, %v", inputs, err)
	}
	if _, _, err := provider.Capture(context.Background(), []semreg.AssetID{charger, charger}); semreg.ErrorIdentifier(err) != semreg.InvalidValue {
		t.Fatalf("repeated asset = %v", err)
	}
	many := []semreg.AssetID{charger}
	for i := range 32 {
		many = append(many, semreg.AssetID("asset:many-"+strconv.Itoa(i)))
	}
	if _, _, err := provider.Capture(context.Background(), many); semreg.ErrorIdentifier(err) != semreg.BoundsExceeded {
		t.Fatalf("33 assets = %v", err)
	}

	// GraphQL, MCP and the Portal follow the lifecycle of one instance.
	decideInstance(t, bindings, managedChargerID, life.MethodStop, life.ObservedStopped)
	stopped := reads.read(t, true)
	if got := stopped[charger]; got.Snapshot != nil || got.UnavailableReason != "semantic.read.reason.source_unavailable" || stopped[managedInstanceAsset(labelled)].Snapshot == nil {
		t.Fatalf("stopped charger = %+v", got)
	}
	decideInstance(t, bindings, managedChargerID, life.MethodStart, life.ObservedRunning)
	if got := reads.read(t, true)[charger]; got.Snapshot == nil {
		t.Fatalf("restarted charger = %+v", got)
	}

	// Evidence that is neither public nor metadata alone withholds the asset.
	snapshot := *assets[charger].Snapshot
	at := time.Now()
	if got := managedInstanceAssetAt(charger, snapshot, true, at); got.Snapshot == nil {
		t.Fatalf("public publication = %+v", got)
	}
	snapshot.Sources = slices.Clone(snapshot.Sources)
	snapshot.Sources[0].RegistryEvidence.Access = semreg.EvidenceAccessAuthorized
	snapshot.Sources[0].RegistryEvidence.Redaction = semreg.RedactionNone
	if got := managedInstanceAssetAt(charger, snapshot, true, at); got.Snapshot != nil || got.UnavailableReason != "semantic.read.reason.publication_withheld" {
		t.Fatalf("restricted publication = %+v", got)
	}
}
