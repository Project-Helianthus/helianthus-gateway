package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticoperations"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/operation"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
)

const (
	settingsDriverKind driver.DriverKind  = "settingsfixture"
	settingsInstance   driver.InstanceKey = "settings.one"
	// The silent instance runs and publishes nothing.
	settingsSilent driver.InstanceKey = "settings.silent"
)

// hostedSetting is one setting that the synthetic driver publishes.
type hostedSetting struct {
	operation     semreg.DefinitionID
	resource      string
	held, wanted  semreg.Value
	limits        *driver.ValueLimits
	choices       []string
	withoutWriter bool
}

func hostedKelvin(centi int64) semreg.Value {
	return semreg.Value{Kind: semreg.ValueQuantity, Quantity: hostedKelvinQuantity(centi)}
}

func hostedKelvinQuantity(centi int64) *semreg.Quantity {
	return &semreg.Quantity{Number: semreg.Decimal{Coefficient: strconv.FormatInt(centi, 10), Exponent10: -2}, Unit: "unit.kelvin"}
}

func hostedLimits(low, high int64) *driver.ValueLimits {
	return &driver.ValueLimits{Min: hostedKelvinQuantity(low), Max: hostedKelvinQuantity(high),
		Step:   &semreg.Quantity{Number: semreg.Decimal{Coefficient: "5", Exponent10: -1}, Unit: "unit.kelvin"},
		Origin: driver.LimitDeviceQuery, Evidence: []semreg.EvidenceRef{surfaceEvidence("limits")}}
}

const (
	hostedZoneTemperature = "thermal.operation.set_temperature"
	hostedWaterMode       = "thermal.operation.set_dhw_mode"
	hostedFlowMaximum     = "thermal.operation.set_heat_generator_heating_flow_temperature_maximum"
	hostedWithoutExecutor = "thermal.operation.set_heat_generator_dhw_charging_flow_temperature_maximum"
)

func hostedSettings() []hostedSetting {
	return []hostedSetting{
		{operation: hostedZoneTemperature, resource: "resource:settings:zone", held: hostedKelvin(29315), wanted: hostedKelvin(29465), limits: hostedLimits(28815, 29815)},
		{operation: hostedWaterMode, resource: "resource:settings:water", held: m57Symbol("thermal.mode.dhw", "auto"), wanted: m57Symbol("thermal.mode.dhw", "manual"), choices: []string{"auto", "manual", "off"}},
		{operation: hostedFlowMaximum, resource: "resource:settings:generator", held: hostedKelvin(34815), wanted: hostedKelvin(34315), limits: hostedLimits(29315, 35315)},
		{operation: hostedWithoutExecutor, resource: "resource:settings:generator", held: hostedKelvin(32915), wanted: hostedKelvin(32815), limits: hostedLimits(30315, 33815), withoutWriter: true},
	}
}

// settingsDriver publishes the settings of one instance and registers one
// executor for each setting that has a writer. An executor counts its calls,
// publishes the requested value and returns the readback of it.
type settingsDriver struct {
	mu       sync.Mutex
	session  driver.Session
	start    time.Time
	failure  error
	requests map[semreg.DefinitionID][]driver.OperationRequest
	// complete, when set, replaces the completion of the executors.
	complete func(context.Context, driver.Completion) (driver.Completion, error)
}

func (*settingsDriver) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{settingsDriverKind}}
}

func (*settingsDriver) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	if !config.Enabled {
		return nil, nil
	}
	return []driver.InstancePlan{{Driver: settingsDriverKind, Instance: driver.InstanceKey(config.Instance)}}, nil
}

func (d *settingsDriver) Construct(_ context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	return &settingsInstanceRun{driver: d, silent: plan.Instance == settingsSilent}, nil
}

type settingsInstanceRun struct {
	driver *settingsDriver
	silent bool
}

func (r *settingsInstanceRun) Start(ctx context.Context, session driver.Session) error {
	if r.silent {
		return nil
	}
	err := r.driver.publish(ctx, session)
	r.driver.mu.Lock()
	r.driver.failure = err
	r.driver.mu.Unlock()
	return err
}

func (*settingsInstanceRun) FenceWithdrawal() {}

func (*settingsInstanceRun) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

func settingsMetadata(id semreg.DefinitionID) (semreg.OperationMetadata, semreg.DefinitionID, error) {
	metadata := thermal.Metadata()
	for _, candidate := range metadata.Operations {
		if candidate.Ref.ID != id {
			continue
		}
		for _, field := range metadata.Fields {
			if field.Ref.ID == candidate.Argument.ID {
				return candidate, field.Dimension.ID, nil
			}
		}
	}
	return semreg.OperationMetadata{}, "", fmt.Errorf("the pack does not define %s", id)
}

func (d *settingsDriver) candidate(field, dimension semreg.DefinitionID, resource string, value semreg.Value, revision int) semreg.FactCandidate {
	now := time.Now()
	wall := surfaceTime(now)
	mono := semreg.MonotonicPoint{ClockEpochID: "clock:settings", Nanoseconds: semreg.Uint64(strconv.FormatInt(int64(now.Sub(d.start)), 10))}
	binding := semreg.NativeBindingID("binding:" + resource)
	epoch, generation, source := semreg.SourceEpochID("placeholder"), semreg.Uint64("1"), semreg.SourceID("placeholder")
	evidence := []semreg.EvidenceRef{surfaceEvidence("fact " + string(field))}
	pack := thermal.Metadata().Pack
	return semreg.FactCandidate{
		CandidateID: semreg.CandidateID("candidate:" + string(field)), Value: &value, Revision: semreg.Uint64(strconv.Itoa(revision)),
		Key: semreg.FactKey{PackID: pack.ID, PackVersion: pack.Version, FactID: field,
			Dimensions: []semreg.Dimension{{ID: dimension, Value: semreg.Value{Kind: semreg.ValueText, Text: &resource}}}},
		Quality: semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted,
			Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
		Times: semreg.Times{ReceivedAt: wall, ReceiptMonotonic: mono, EvaluatedAt: wall, EvaluateMonotonic: mono},
		FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy:settings", Version: "1.0.0", FreshForNS: semreg.Uint64(strconv.FormatInt(int64(time.Hour), 10)),
			RetainForNS: semreg.Uint64(strconv.FormatInt(int64(2*time.Hour), 10)), MaxWallUncertaintyNS: "0"},
		BindingID: &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
		Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:" + string(field)), Kind: semreg.OriginNativeObservation,
			SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: evidence},
		Evidence: evidence,
	}
}

func (d *settingsDriver) publish(ctx context.Context, session driver.Session) error {
	catalog, err := graph.Embedded()
	if err != nil {
		return err
	}
	rooted, ok := session.Native().(interface{ Root() driver.NodeRef })
	if !ok {
		return errors.New("the native registry has no root")
	}
	producer := rooted.Root()
	d.mu.Lock()
	d.session, d.start = session, time.Now().Add(-time.Second)
	d.mu.Unlock()
	batch := semreg.PublicationBatch{SourceUpserts: []semreg.SourceDescriptor{{
		ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: surfaceEvidence("registry"),
		StartedAt: surfaceTime(d.start), State: semreg.SourceCurrent, Revision: "1",
	}}}
	type declared struct {
		route     driver.SettingRoute
		candidate semreg.FactCandidate
		writer    bool
	}
	var routes []declared
	known := map[string]bool{}
	for _, setting := range hostedSettings() {
		metadata, dimension, err := settingsMetadata(setting.operation)
		if err != nil {
			return err
		}
		resource := semreg.ResourceID(setting.resource)
		binding := semreg.NativeBindingID("binding:" + setting.resource)
		service := semreg.ServiceInstanceID("service:" + setting.resource)
		capability := semreg.CapabilityInstanceID("capability:" + string(setting.operation))
		evidence := surfaceEvidence(setting.resource)
		if !known[setting.resource] {
			known[setting.resource] = true
			kind, _ := catalog.ServiceSubjectKind(metadata.Service)
			class, _ := catalog.ResourceKindClass(kind)
			slot := setting.resource
			anchor := semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: []semreg.EvidenceRef{evidence}}
			if class == semreg.AnchorComponent || class == semreg.AnchorEpisode {
				parent := semreg.ResourceID("resource:settings:parent")
				anchor.Parent = &parent
			}
			batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{ResourceID: resource, Kind: kind, Anchor: anchor, State: semreg.ResourceCurrent, Revision: "1",
				Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:" + setting.resource), Kind: semreg.OriginOperator, Evidence: []semreg.EvidenceRef{evidence}}})
			batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{BindingID: binding, NativeResource: evidence, State: semreg.BindingCurrent, Revision: "1"})
			batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{BindingID: binding, Resource: &resource, State: semreg.LinkQualified, Basis: []semreg.EvidenceRef{evidence}, Revision: "1"})
			batch.ServiceUpserts = append(batch.ServiceUpserts, semreg.ServiceInstance{InstanceID: service, Definition: metadata.Service, Resource: &resource, BindingID: binding,
				Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Revision: "1"})
		}
		candidate := d.candidate(metadata.Argument.ID, dimension, setting.resource, setting.held, 1)
		batch.FactUpserts = append(batch.FactUpserts, candidate)
		constraint := semreg.TypedField{ID: metadata.Argument.ID, Value: setting.held}
		if len(setting.choices) != 0 {
			field := metadata.Argument.ID + "_supported"
			supported := semreg.Value{Kind: semreg.ValueSymbols}
			for _, choice := range setting.choices {
				supported.Symbols = append(supported.Symbols, semreg.Symbol{Namespace: field, Token: choice, Known: true})
			}
			batch.FactUpserts = append(batch.FactUpserts, d.candidate(field, dimension, setting.resource, supported, 1))
			constraint = semreg.TypedField{ID: field, Value: supported}
		}
		batch.CapabilityUpserts = append(batch.CapabilityUpserts, semreg.CapabilityInstance{InstanceID: capability, Definition: metadata.Capability, ServiceInstance: service, BindingID: binding,
			Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Constraints: []semreg.TypedField{constraint},
			ActivationEvidence: []semreg.EvidenceRef{evidence}, Revision: "1"})
		element := driver.Element{Subject: driver.NodeRef{Bridge: producer.Bridge, ID: resource}, Key: candidate.Key}
		routes = append(routes, declared{writer: !setting.withoutWriter, candidate: candidate, route: driver.SettingRoute{
			For: element, Owner: driver.SourceRef{For: element, Producer: producer, PathKey: "settings"}, Operation: metadata.Ref, Limits: setting.limits,
			Route: operation.Route{BindingID: binding, ServiceInstance: service, CapabilityInstance: capability, SourceID: "placeholder", SourceEpochID: "placeholder", DriverGeneration: "1"},
		}})
	}
	slices.SortFunc(batch.FactUpserts, func(a, b semreg.FactCandidate) int {
		return strings.Compare(string(a.CandidateID), string(b.CandidateID))
	})
	slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return strings.Compare(string(a.ResourceID), string(b.ResourceID)) })
	slices.SortFunc(batch.BindingUpserts, func(a, b semreg.NativeBinding) int { return strings.Compare(string(a.BindingID), string(b.BindingID)) })
	slices.SortFunc(batch.IdentityLinkUpserts, func(a, b semreg.IdentityLink) int { return strings.Compare(string(a.BindingID), string(b.BindingID)) })
	slices.SortFunc(batch.ServiceUpserts, func(a, b semreg.ServiceInstance) int {
		return strings.Compare(string(a.InstanceID), string(b.InstanceID))
	})
	slices.SortFunc(batch.CapabilityUpserts, func(a, b semreg.CapabilityInstance) int {
		return strings.Compare(string(a.InstanceID), string(b.InstanceID))
	})
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	if err := tx.Stage(batch); err != nil {
		return err
	}
	for _, declared := range routes {
		owner := declared.route.Owner
		if err := tx.DeclareSource(driver.Source{For: owner.For, Producer: owner.Producer, PathKey: owner.PathKey, Priority: 10}); err != nil {
			return err
		}
		if err := tx.DeclareSettingRoute(declared.route); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	for _, declared := range routes {
		if !declared.writer {
			continue
		}
		if _, err := session.RegisterExecutor(declared.route, settingsExecutor{driver: d, held: declared.candidate}); err != nil {
			return err
		}
	}
	return nil
}

type settingsExecutor struct {
	driver *settingsDriver
	held   semreg.FactCandidate
}

func (e settingsExecutor) Execute(ctx context.Context, dispatch driver.Dispatch) (driver.Completion, error) {
	d := e.driver
	d.mu.Lock()
	if d.requests == nil {
		d.requests = map[semreg.DefinitionID][]driver.OperationRequest{}
	}
	id := dispatch.Request.Operation.ID
	d.requests[id] = append(d.requests[id], dispatch.Request)
	revision, session, complete := len(d.requests[id])+1, d.session, d.complete
	d.mu.Unlock()

	evidence := []semreg.EvidenceRef{surfaceEvidence("write " + string(id))}
	at := semreg.EvaluationContext{EvaluatedAt: dispatch.AdmittedAt, EvaluateMonotonic: semreg.MonotonicPoint{ClockEpochID: "clock:settings-write", Nanoseconds: "1"}}
	completion := driver.Completion{Outcome: operation.OutcomeApplied, OutcomeEvidence: evidence,
		Dispatch:        &operation.DispatchEvidence{AttemptID: "attempt:settings", Started: at, Completed: &at, Delivery: operation.DeliverySent, PossibleSideEffect: true, Evidence: evidence},
		Acknowledgement: &operation.Acknowledgement{State: operation.AckAccepted, At: dispatch.AdmittedAt, Evidence: evidence},
	}
	if complete != nil {
		return complete(ctx, completion)
	}
	// The readback must be later than the admission.
	admitted, err := strconv.ParseInt(string(dispatch.AdmittedAt.UnixNanoseconds), 10, 64)
	if err != nil {
		return driver.Completion{}, err
	}
	for time.Now().UnixNano() <= admitted {
		time.Sleep(time.Microsecond)
	}
	dimension := e.held.Key.Dimensions[0]
	next := d.candidate(e.held.Key.FactID, dimension.ID, *dimension.Value.Text, dispatch.ExpectedEffect.Expected, revision)
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return driver.Completion{}, err
	}
	defer func() { _ = tx.Abort(ctx) }()
	if err := tx.Stage(semreg.PublicationBatch{ObservedAt: next.Times.ReceivedAt, FactUpserts: []semreg.FactCandidate{next}}); err != nil {
		return driver.Completion{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return driver.Completion{}, err
	}
	cut, err := session.SemanticInput().Capture(ctx, driver.Filter{Assets: []semreg.AssetID{dispatch.Request.AssetID}})
	if err != nil || len(cut.Snapshots) != 1 {
		return driver.Completion{}, fmt.Errorf("readback capture: %v", err)
	}
	snapshot := cut.Snapshots[0]
	for _, envelope := range snapshot.Facts {
		if !reflect.DeepEqual(envelope.Key, dispatch.ExpectedEffect.Fact) || len(envelope.Candidates) != 1 {
			continue
		}
		candidate := envelope.Candidates[0]
		route := dispatch.Route
		completion.ReadbackSnapshot = &snapshot
		completion.Readback = &operation.Readback{SnapshotID: snapshot.SnapshotID, Revisions: snapshot.Revisions, CandidateID: candidate.CandidateID, CandidateRevision: candidate.Revision,
			BindingID: route.BindingID, SourceID: route.SourceID, SourceEpochID: route.SourceEpochID, DriverGeneration: route.DriverGeneration, Relation: operation.ReadbackConfirms,
			Evaluation: semreg.EvaluationContext{EvaluatedAt: candidate.Times.ReceivedAt, EvaluateMonotonic: candidate.Times.ReceiptMonotonic}, Evidence: evidence}
		return completion, nil
	}
	return driver.Completion{}, errors.New("readback candidate missing")
}

// received returns the requests that the executors of one operation received.
func (d *settingsDriver) received(id semreg.DefinitionID) []driver.OperationRequest {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.requests[id])
}

func (d *settingsDriver) executions() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	calls := 0
	for _, requests := range d.requests {
		calls += len(requests)
	}
	return calls
}

// hostedSurface is the public GraphQL and MCP surface of the gateway.
type hostedSurface struct {
	ctx          context.Context
	query, tools http.Handler
	provider     *hubSemanticSnapshotProvider
}

func newHostedSurface(t *testing.T, ctx context.Context, hub *semhub.Hub) hostedSurface {
	t.Helper()
	provider := newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: hub})
	builder := graphql.NewBuilder(nil, nil)
	if err := installGatewaySemanticOperationRoute(builder); err != nil {
		t.Fatal(err)
	}
	query, _, _, server, err := newHTTPControlPlaneSemanticHandlers(&ebusgateway.Gateway{}, builder, graphql.NewBroadcastHub(nil), provider)
	if err != nil {
		t.Fatal(err)
	}
	return hostedSurface{ctx: ctx, query: query, tools: server.Handler(), provider: provider}
}

// openSettingsHost opens a host with the synthetic driver behind the public
// surface.
func openSettingsHost(t *testing.T, hub *semhub.Hub) (hostedSurface, *settingsDriver) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	settings := &settingsDriver{}
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{
		{Kind: string(settingsDriverKind), Instance: string(settingsInstance), Enabled: true},
		{Kind: string(settingsDriverKind), Instance: string(settingsSilent), Enabled: true},
	}, settings)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for _, instance := range []driver.InstanceKey{settingsInstance, settingsSilent} {
		ref := life.Ref{Driver: settingsDriverKind, Instance: instance}
		if status := waitForGatewayHostSettled(t, ctx, host, ref); status.ObservedState != life.ObservedRunning {
			settings.mu.Lock()
			defer settings.mu.Unlock()
			t.Fatalf("%s is %s: %v", instance, status.ObservedState, settings.failure)
		}
	}
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	return newHostedSurface(t, ctx, hub), settings
}

// waitForGatewayHostSettled waits until the first start has ended.
func waitForGatewayHostSettled(t *testing.T, ctx context.Context, host *gatewayHost, ref life.Ref) life.Status {
	t.Helper()
	for {
		status, changed, err := host.site.Watch(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState != life.ObservedStarting && status.ObservedState != life.ObservedStopped {
			return status
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("%s did not start", ref.Instance)
		}
	}
}

type hostedReply struct {
	Data   map[string]json.RawMessage
	Errors []struct {
		Message    string
		Extensions map[string]any
	}
}

func (s hostedSurface) post(t *testing.T, query string, variables map[string]any) hostedReply {
	t.Helper()
	body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body)).WithContext(s.ctx)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	s.query.ServeHTTP(recorder, request)
	var reply hostedReply
	if err := json.Unmarshal(recorder.Body.Bytes(), &reply); err != nil {
		t.Fatalf("status %d, reply %s: %v", recorder.Code, recorder.Body, err)
	}
	return reply
}

// snapshot reads assets through the GraphQL semantic_snapshot field.
func (s hostedSurface) snapshot(t *testing.T, ids ...semreg.AssetID) semanticview.View {
	t.Helper()
	selected, err := json.Marshal(ids)
	if err != nil {
		t.Fatal(err)
	}
	reply := s.post(t, `{ semantic_snapshot(asset_ids:`+string(selected)+`)`+m11Selection(reflect.TypeOf(semanticview.View{}))+` }`, nil)
	if len(reply.Errors) != 0 {
		t.Fatalf("semantic_snapshot: %+v", reply.Errors)
	}
	// GraphQL returns null for a member that the record omits.
	var document any
	if err := json.Unmarshal(reply.Data["semantic_snapshot"], &document); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(m11Normalize(document))
	if err != nil {
		t.Fatal(err)
	}
	var view semanticview.View
	if err := json.Unmarshal(raw, &view); err != nil {
		t.Fatal(err)
	}
	return view
}

// resources reads every row of the semantic_resources list.
func (s hostedSurface) resources(t *testing.T) (assets []semreg.AssetID, omitted []semreg.AssetID) {
	t.Helper()
	reply := s.post(t, `{ semantic_resources(page_size:200) }`, nil)
	var document string
	if len(reply.Errors) != 0 || json.Unmarshal(reply.Data["semantic_resources"], &document) != nil {
		t.Fatalf("semantic_resources: %+v", reply)
	}
	var list struct {
		Members []struct {
			AssetID semreg.AssetID `json:"asset_id"`
		} `json:"members"`
		Next        string `json:"next_page"`
		NotIncluded []struct {
			AssetID semreg.AssetID `json:"asset_id"`
		} `json:"not_included"`
	}
	if err := json.Unmarshal([]byte(document), &list); err != nil {
		t.Fatal(err)
	}
	if list.Next != "" {
		t.Fatal("semantic_resources left a page")
	}
	for _, member := range list.Members {
		if !slices.Contains(assets, member.AssetID) {
			assets = append(assets, member.AssetID)
		}
	}
	for _, row := range list.NotIncluded {
		omitted = append(omitted, row.AssetID)
	}
	return assets, omitted
}

// settingsAsset finds the one asset with settings in the public replies.
func (s hostedSurface) settingsAsset(t *testing.T) semanticview.Asset {
	t.Helper()
	assets, _ := s.resources(t)
	for _, asset := range s.snapshot(t, assets...).Assets {
		if asset.Snapshot != nil && len(asset.Snapshot.Capabilities) != 0 {
			return asset
		}
	}
	t.Fatalf("no asset of %v has a capability", assets)
	return semanticview.Asset{}
}

// hostedOperationInput builds a semantic_operation input from a public reply
// and the wanted value.
func hostedOperationInput(t *testing.T, asset semanticview.Asset, id semreg.DefinitionID, value semreg.Value) map[string]any {
	t.Helper()
	metadata, _, err := settingsMetadata(id)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := asset.Snapshot
	for _, capability := range snapshot.Capabilities {
		if capability.Definition != metadata.Capability {
			continue
		}
		return map[string]any{
			"asset_id": asset.AssetID, "binding_id": capability.BindingID, "capability_instance_id": capability.InstanceID, "operation": metadata.Ref,
			"arguments":                  []semreg.TypedField{{ID: metadata.Argument.ID, Value: value}},
			"expected_semantic_revision": snapshot.Revisions.Semantic, "expected_capability_revision": snapshot.Revisions.Capabilities,
			"expected_capability_instance_revision": capability.Revision, "expected_source_epoch_id": capability.SourceEpochID,
			"expected_driver_generation": capability.DriverGeneration, "preconditions": []any{}, "timeout_ms": 5000,
		}
	}
	t.Fatalf("no capability for %s", id)
	return nil
}

func (s hostedSurface) operate(t *testing.T, input map[string]any) (map[string]any, hostedReply) {
	t.Helper()
	reply := s.post(t, `mutation($input: semantic_operation_input!) { semantic_operation(input: $input) { status kernel_outcome delivery acknowledgement readback_relation reason } }`, map[string]any{"input": input})
	var result map[string]any
	if err := json.Unmarshal(reply.Data["semantic_operation"], &result); err != nil && len(reply.Errors) == 0 {
		t.Fatal(err)
	}
	return result, reply
}

func requireHostedResult(t *testing.T, what string, got map[string]any, reply hostedReply, want map[string]any) {
	t.Helper()
	for _, member := range []string{"status", "kernel_outcome", "delivery", "acknowledgement", "readback_relation", "reason"} {
		if _, stated := want[member]; !stated {
			want[member] = nil
		}
	}
	if len(reply.Errors) != 0 || !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: %v, errors %+v; want %v", what, got, reply.Errors, want)
	}
}

func hostedRefusal(reason string) map[string]any {
	return map[string]any{"status": "failed", "kernel_outcome": "rejected", "delivery": "not_sent", "reason": reason}
}

// A request that is built from public replies reaches the executor that the
// driver registered once, and the reply is the result of that executor.
func TestHostSemanticOperationReachesTheRegisteredExecutorOnce(t *testing.T) {
	surface, settings := openSettingsHost(t, nil)
	for _, setting := range hostedSettings() {
		if setting.withoutWriter {
			continue
		}
		t.Run(string(setting.operation), func(t *testing.T) {
			before := settings.executions()
			asset := surface.settingsAsset(t)
			input := hostedOperationInput(t, asset, setting.operation, setting.wanted)
			result, reply := surface.operate(t, input)
			requireHostedResult(t, "operation", result, reply, map[string]any{"status": "readback_confirmed", "kernel_outcome": "applied",
				"delivery": "sent", "acknowledgement": "accepted", "readback_relation": "confirms"})
			received := settings.received(setting.operation)
			if len(received) != 1 || settings.executions() != before+1 {
				t.Fatalf("the executor received %d requests, all executors %d more", len(received), settings.executions()-before)
			}
			want, err := json.Marshal(input["arguments"])
			if err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(received[0].Arguments)
			if err != nil {
				t.Fatal(err)
			}
			if received[0].AssetID != asset.AssetID || !bytes.Equal(got, want) || received[0].Timeout != 5*time.Second {
				t.Fatalf("the executor received %+v; want %v", received[0], input)
			}

			// The same request now names an outdated semantic revision.
			result, reply = surface.operate(t, input)
			requireHostedResult(t, "outdated request", result, reply, hostedRefusal("semantic.operation.reason.admission:revision_conflict"))
			if settings.executions() != before+1 {
				t.Fatal("an outdated request reached an executor")
			}
		})
	}
}

// Each member that ties a request to one publication is checked alone. A
// request that is wrong in it is refused and calls no executor.
func TestHostSemanticOperationRefusesWithoutAnExecutorCall(t *testing.T) {
	hub, hubAsset := newHostedHub(t)
	surface, settings := openSettingsHost(t, hub)
	asset := surface.settingsAsset(t)
	wanted := hostedKelvin(29465)
	for name, test := range map[string]struct {
		operation semreg.DefinitionID
		mutate    func(map[string]any)
		reason    string
	}{
		"outdated semantic revision":              {mutate: func(input map[string]any) { input["expected_semantic_revision"] = "99" }, reason: "admission:revision_conflict"},
		"outdated capability revision":            {mutate: func(input map[string]any) { input["expected_capability_revision"] = "99" }, reason: "admission:revision_conflict"},
		"outdated capability instance revision":   {mutate: func(input map[string]any) { input["expected_capability_instance_revision"] = "99" }, reason: "admission:revision_conflict"},
		"other source epoch":                      {mutate: func(input map[string]any) { input["expected_source_epoch_id"] = "epoch:other" }, reason: "admission:stale_source_epoch"},
		"other driver generation":                 {mutate: func(input map[string]any) { input["expected_driver_generation"] = "99" }, reason: "admission:stale_driver_generation"},
		"other binding":                           {mutate: func(input map[string]any) { input["binding_id"] = "binding:other" }, reason: "no_route"},
		"other capability":                        {mutate: func(input map[string]any) { input["capability_instance_id"] = "capability:other" }, reason: "capability_instance_missing"},
		"operation without a registered executor": {operation: hostedWithoutExecutor, reason: "executor_missing"},
		"asset of the publication hub":            {mutate: func(input map[string]any) { input["asset_id"] = hubAsset }, reason: "executor_missing"},
		"unknown asset":                           {mutate: func(input map[string]any) { input["asset_id"] = "asset:unknown" }, reason: "executor_missing"},
	} {
		t.Run(name, func(t *testing.T) {
			id, value := semreg.DefinitionID(hostedZoneTemperature), wanted
			if test.operation != "" {
				id, value = test.operation, hostedKelvin(32815)
			}
			input := hostedOperationInput(t, asset, id, value)
			if test.mutate != nil {
				test.mutate(input)
			}
			result, reply := surface.operate(t, input)
			requireHostedResult(t, name, result, reply, hostedRefusal("semantic.operation.reason."+test.reason))
		})
	}

	// The complete definition selects the method.
	for name, mutate := range map[string]func(*semreg.DefinitionRef){
		"id":           func(ref *semreg.DefinitionRef) { ref.ID = "thermal.operation.undefined" },
		"version":      func(ref *semreg.DefinitionRef) { ref.Version = "9.0.0" },
		"pack id":      func(ref *semreg.DefinitionRef) { ref.Pack.ID = "helianthus.pack.undefined" },
		"pack version": func(ref *semreg.DefinitionRef) { ref.Pack.Version = "9.0.0" },
	} {
		t.Run("undefined operation "+name, func(t *testing.T) {
			input := hostedOperationInput(t, asset, hostedZoneTemperature, wanted)
			ref := input["operation"].(semreg.DefinitionRef)
			mutate(&ref)
			input["operation"] = ref
			result, reply := surface.operate(t, input)
			requireHostedResult(t, name, result, reply, hostedRefusal(string(semreg.DefinitionOwnerMissing)))
		})
	}

	assets, omitted := surface.resources(t)
	if len(omitted) != 1 {
		t.Fatalf("assets %v, omitted %v", assets, omitted)
	}
	input := hostedOperationInput(t, asset, hostedZoneTemperature, wanted)
	input["asset_id"] = omitted[0]
	result, reply := surface.operate(t, input)
	requireHostedResult(t, "asset without a publication", result, reply, hostedRefusal("semantic.read.reason.source_unavailable"))

	input = hostedOperationInput(t, asset, hostedZoneTemperature, wanted)
	input["timeout_ms"] = 0
	if result, reply := surface.operate(t, input); result != nil || len(reply.Errors) != 1 || reply.Errors[0].Extensions["code"] != string(semanticoperations.CodeInvalidArgument) {
		t.Fatalf("invalid request: %v %+v", result, reply)
	}
	if calls := settings.executions(); calls != 0 {
		t.Fatalf("the executors received %d requests", calls)
	}
}

// The reply states what the executor returned. It is not repeated and gains no
// evidence.
func TestHostSemanticOperationReturnsWhatTheExecutorStates(t *testing.T) {
	surface, settings := openSettingsHost(t, nil)
	input := hostedOperationInput(t, surface.settingsAsset(t), hostedZoneTemperature, hostedKelvin(29465))
	for name, test := range map[string]struct {
		complete func(context.Context, driver.Completion) (driver.Completion, error)
		want     map[string]any
	}{
		"acknowledged without a readback": {
			complete: func(_ context.Context, completion driver.Completion) (driver.Completion, error) {
				completion.Outcome = operation.OutcomeAcknowledgedUnverified
				return completion, nil
			},
			want: map[string]any{"status": "protocol_ack", "kernel_outcome": "acknowledged_unverified", "delivery": "sent", "acknowledgement": "accepted"},
		},
		"failed without evidence": {
			complete: func(context.Context, driver.Completion) (driver.Completion, error) {
				return driver.Completion{}, errors.New("synthetic failure")
			},
			want: map[string]any{"status": "unknown", "kernel_outcome": "indeterminate", "delivery": "unknown", "reason": "semantic.operation.reason.unavailable"},
		},
		"bounded by the stated time": {
			complete: func(ctx context.Context, completion driver.Completion) (driver.Completion, error) {
				deadline, bounded := ctx.Deadline()
				if !bounded || time.Until(deadline) > 5*time.Second {
					return completion, nil
				}
				return driver.Completion{}, context.DeadlineExceeded
			},
			want: map[string]any{"status": "unknown", "kernel_outcome": "indeterminate", "delivery": "unknown", "reason": "semantic.operation.reason.unavailable"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			before := settings.executions()
			settings.mu.Lock()
			settings.complete = test.complete
			settings.mu.Unlock()
			result, reply := surface.operate(t, input)
			requireHostedResult(t, name, result, reply, test.want)
			if calls := settings.executions() - before; calls != 1 {
				t.Fatalf("the executor received %d requests", calls)
			}
		})
	}
}

// The heating driver of the gateway publishes and writes a setting of the
// synthetic installation through the same public surface.
func TestHostSemanticOperationReachesTheHeatingDriver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	wire := namespaceWire{newConnectedPublicationWire()}
	site := newNamespaceSite(wire.connectedCountingWire)
	endpoint := newScriptedEndpoint(t, false)
	endpoint.mu.Lock()
	endpoint.busReply = wire.serve
	endpoint.mu.Unlock()
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	cfg.ScanSource = connectedSiteAddresses.initiator
	cfg.ScanSourceAuto, cfg.ScanOnStart, cfg.BroadcastListen = false, false, false
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	factory := heatingFactory()
	stepped := make(chan connectedRefresh, 1)
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{heatingHostInstance(cfg, true)},
		connectedSteppedFactory{Factory: factory, ready: stepped, now: time.Now, awaitAdmission: factory.AwaitAdmission})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	admitConnectedSite(t, connectedSiteAddresses.initiator, resolveStartupScanSourceConfig(cfg).StartupCompanionTarget)
	devices, err := factory.Registry(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	identifyConnectedDevices(t, devices)
	refresh := <-stepped
	for _, step := range []string{"discovery", "state", "config", "boiler_slow", "boiler_medium", "boiler_fast", "state"} {
		if err := refresh.RunRefreshStep(ctx, step); err != nil {
			t.Fatal(err)
		}
	}
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	surface := newHostedSurface(t, ctx, nil)

	assets, omitted := surface.resources(t)
	for _, asset := range surface.snapshot(t, assets...).Assets {
		if asset.Snapshot == nil || asset.Evaluation == nil || asset.Evaluation.Revisions != asset.Snapshot.Revisions {
			t.Fatalf("%s is listed and not served: %s", asset.AssetID, asset.UnavailableReason)
		}
	}
	if len(assets) == 0 || len(omitted) != 0 {
		t.Fatalf("assets %v, omitted %v", assets, omitted)
	}
	input := hostedOperationInput(t, surface.settingsAsset(t), hostedFlowMaximum, hostedKelvin(34315))
	before := site.snapshot()
	result, reply := surface.operate(t, input)
	want := map[string]any{"status": "readback_confirmed", "kernel_outcome": "applied", "delivery": "sent", "acknowledgement": "accepted", "readback_relation": "confirms"}
	if result["status"] == "protocol_ack" {
		// The driver bounds its own readback. A slow machine can end it, and the
		// reply then states the acknowledged write alone.
		want = map[string]any{"status": "protocol_ack", "kernel_outcome": "acknowledged_unverified", "delivery": "sent", "acknowledgement": "accepted"}
	}
	requireHostedResult(t, "flow maximum", result, reply, want)
	written := site.snapshot()
	if reflect.DeepEqual(before, written) {
		t.Fatal("the installation holds the value from before the operation")
	}
	input["expected_semantic_revision"] = "99"
	result, reply = surface.operate(t, input)
	requireHostedResult(t, "outdated request", result, reply, hostedRefusal("semantic.operation.reason.admission:revision_conflict"))
	if !reflect.DeepEqual(written, site.snapshot()) {
		t.Fatal("an outdated request changed the installation")
	}
}

// Without an open host nothing can be sent.
func TestHostSemanticOperationUnbound(t *testing.T) {
	surface, settings := openSettingsHost(t, nil)
	input := hostedOperationInput(t, surface.settingsAsset(t), hostedZoneTemperature, hostedKelvin(29465))
	resetGatewayComposedSurfaces()
	result, reply := surface.operate(t, input)
	if result != nil || len(reply.Errors) != 1 || reply.Errors[0].Extensions["code"] != string(semanticoperations.CodeUnavailable) {
		t.Fatalf("operation without a host: %v %+v", result, reply)
	}
	if settings.executions() != 0 {
		t.Fatal("an executor was called without a bound host")
	}
}
