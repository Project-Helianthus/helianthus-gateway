package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

type powerConversionData struct {
	Primary, Sibling, Conflict json.RawMessage
	Family                     struct {
		Instance string
		Flags    []string
	}
	Source struct {
		ProtocolID string `json:"protocol_id"`
		ProfileID  string `json:"profile_id"`
	}
	Records      map[string]string
	Observations map[string]powerConversionObservation
}

type powerConversionObservation struct {
	Resource, Record string
	Facts            []struct {
		ID, Coefficient, Unit string
		Exponent10            int
	}
	Native []struct{ Member, Record, Value, Unit string }
}

type powerConversionDeclaration struct {
	Kind, Instance string
	Transport      struct{ Interface string }
	Options        struct {
		CacheAge time.Duration `json:"cache_age"`
		Context  []struct {
			InterfaceIndex int `json:"interface_index"`
		}
	}
}

// powerConversionSetup selects the inputs of one fixture. The zero value
// declares the primary and the sibling and gives each one input with its
// declared interface index.
type powerConversionSetup struct {
	// conflict configures the primary by the family flags and declares a
	// second source under the same instance identity.
	conflict     bool
	successor    bool
	primaryIndex int
	// publications, when set, records what the drivers publish through their
	// own sessions.
	publications *powerConversionPublications
}

// powerConversionPublications keeps the session of each start of an instance
// and the last fact batch staged through it. It passes every call through.
type powerConversionPublications struct {
	mu     sync.Mutex
	starts map[driver.InstanceKey][]*powerConversionSession
}

type powerConversionSession struct {
	driver.Session
	mu   sync.Mutex
	last semreg.PublicationBatch
}

func (s *powerConversionSession) Publisher() driver.Publisher {
	return powerConversionPublisher{inner: s.Session.Publisher(), session: s}
}

type powerConversionPublisher struct {
	inner   driver.Publisher
	session *powerConversionSession
}

func (p powerConversionPublisher) Begin(ctx context.Context) (driver.PublicationTransaction, error) {
	tx, err := p.inner.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return powerConversionTransaction{PublicationTransaction: tx, session: p.session}, nil
}

type powerConversionTransaction struct {
	driver.PublicationTransaction
	session *powerConversionSession
}

func (tx powerConversionTransaction) Stage(batch semreg.PublicationBatch) error {
	if len(batch.FactUpserts) != 0 {
		tx.session.mu.Lock()
		tx.session.last = batch
		tx.session.mu.Unlock()
	}
	return tx.PublicationTransaction.Stage(batch)
}

type powerConversionFactory struct {
	driver.Factory
	publications *powerConversionPublications
}

func (f powerConversionFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := f.Factory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	failures, ok := instance.(driver.TerminalFailureSource)
	if !ok {
		return nil, errors.New("recorded instance has no terminal failure signal")
	}
	return powerConversionInstance{Instance: instance, TerminalFailureSource: failures, key: plan.Instance, publications: f.publications}, nil
}

type powerConversionInstance struct {
	driver.Instance
	driver.TerminalFailureSource
	key          driver.InstanceKey
	publications *powerConversionPublications
}

func (i powerConversionInstance) Start(ctx context.Context, session driver.Session) error {
	recorded := &powerConversionSession{Session: session}
	i.publications.mu.Lock()
	i.publications.starts[i.key] = append(i.publications.starts[i.key], recorded)
	i.publications.mu.Unlock()
	return i.Instance.Start(ctx, recorded)
}

// startPowerConversionHost is startRecordedFieldbusHost with the recording of
// publications around the recorded factory.
func startPowerConversionHost(t *testing.T, f *powerConversionFixture, publications *powerConversionPublications) *gatewayHost {
	t.Helper()
	factories := gatewayDriverFactories()
	index := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, f.ref.Driver)
	})
	if index < 0 {
		t.Fatalf("no registered factory for %s", f.ref.Driver)
	}
	factory, err := newRecordedFieldbusFactory(f.origin, f.sources.open)
	if err != nil {
		t.Fatal(err)
	}
	factories[index] = powerConversionFactory{Factory: factory, publications: publications}
	host, err := openGatewayHost(t.Context(), filepath.Join(t.TempDir(), "runtime_state.json"), f.sidecars.hostInstances, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), rctlBound)
		defer cancel()
		if err := host.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.site.WaitInitial(t.Context()); err != nil {
		t.Fatal(err)
	}
	return host
}

// stageAgain opens a transaction on a recorded session and stages the facts of
// its last batch at later revisions, after change altered them.
func (s *powerConversionSession) stageAgain(t *testing.T, id string, change func(*semreg.FactCandidate)) driver.PublicationTransaction {
	t.Helper()
	s.mu.Lock()
	last := s.last
	s.mu.Unlock()
	raw, err := json.Marshal(last.FactUpserts)
	if err != nil {
		t.Fatal(err)
	}
	var facts []semreg.FactCandidate
	powerConversionDecode(t, raw, &facts)
	if len(facts) == 0 {
		t.Fatal("session staged no fact")
	}
	for i := range facts {
		revision, err := strconv.ParseUint(string(facts[i].Revision), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		facts[i].Revision = semreg.Uint64(strconv.FormatUint(revision+1, 10))
		change(&facts[i])
	}
	batch, err := s.Prepare(func(batch *semreg.PublicationBatch) {
		batch.Contract, batch.AssetID, batch.SourceID = last.Contract, last.AssetID, last.SourceID
		batch.SourceEpochID, batch.ObservedAt = last.SourceEpochID, last.ObservedAt
		batch.BatchID = semreg.BatchID(string(last.BatchID) + "-" + id)
		batch.FactUpserts = facts
	})
	if err != nil {
		t.Fatalf("prepare %s batch: %v", id, err)
	}
	tx, err := s.Publisher().Begin(t.Context())
	if err != nil {
		t.Fatalf("begin %s transaction: %v", id, err)
	}
	if err := tx.Stage(batch); err != nil {
		t.Fatalf("stage %s batch: %v", id, err)
	}
	return tx
}

type powerConversionFixture struct {
	data     powerConversionData
	primary  powerConversionDeclaration
	sibling  powerConversionDeclaration
	conflict powerConversionDeclaration
	ref      life.Ref
	peer     life.Ref
	origin   time.Time
	sources  *recordedFieldbusSources
	host     *gatewayHost
	sidecars *managedSidecars
	surface  managedReplaySurface
	graph    http.Handler
	// receipts holds the receipt offset of each delivered record.
	receipts map[string]time.Duration
	sequence uint64
}

func powerConversionDecode(t *testing.T, raw []byte, into any) {
	t.Helper()
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatalf("decode: %v: %s", err, raw)
	}
}

// startPowerConversionFixture runs the configured instances in the managed
// host. It must run inside a synctest bubble.
func startPowerConversionFixture(t *testing.T, setup powerConversionSetup) *powerConversionFixture {
	t.Helper()
	f := &powerConversionFixture{
		sources:  &recordedFieldbusSources{inputs: map[string][]*recordedFieldbusInput{}, opens: map[string]int{}},
		receipts: map[string]time.Duration{}, origin: time.Now().Add(-time.Second),
	}
	raw, err := os.ReadFile("testdata/offline_acceptance/power_conversion.json")
	if err != nil {
		t.Fatal(err)
	}
	powerConversionDecode(t, raw, &f.data)
	powerConversionDecode(t, f.data.Primary, &f.primary)
	powerConversionDecode(t, f.data.Sibling, &f.sibling)
	powerConversionDecode(t, f.data.Conflict, &f.conflict)
	declarations := []json.RawMessage{f.data.Primary, f.data.Sibling}
	var args []string
	if setup.conflict {
		declarations = []json.RawMessage{f.data.Sibling, f.data.Conflict}
		args = slices.Clone(f.data.Family.Flags)
		f.primary.Instance = f.data.Family.Instance
	}
	for _, declared := range []powerConversionDeclaration{f.primary, f.sibling} {
		index := declared.Options.Context[0].InterfaceIndex
		if declared.Instance == f.primary.Instance && setup.primaryIndex != 0 {
			index = setup.primaryIndex
		}
		inputs := []*recordedFieldbusInput{newRecordedFieldbusInput(index)}
		if declared.Instance == f.primary.Instance && setup.successor {
			inputs = append(inputs, newRecordedFieldbusInput(index))
		}
		f.sources.inputs[declared.Transport.Interface] = inputs
	}
	encoded, err := json.Marshal(declarations)
	if err != nil {
		t.Fatal(err)
	}
	cfg, flags := parseGatewayFlagSet(t, append(args, "-host-instances="+string(encoded))...)
	previous := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = previous })
	hub := newTestSemanticHub(t)
	f.sidecars = prepareManagedSidecars(t.Context(), cfg, hub, rctlGUID, nil)
	f.ref = hostInstanceRef(gatewayHostInstance{Kind: f.primary.Kind, Instance: f.primary.Instance})
	f.peer = hostInstanceRef(gatewayHostInstance{Kind: f.sibling.Kind, Instance: f.sibling.Instance})
	if setup.publications != nil {
		f.host = startPowerConversionHost(t, f, setup.publications)
	} else {
		f.host = startRecordedFieldbusHost(t, t.Context(), f.sidecars.hostInstances, f.ref.Driver, f.origin, f.sources)
	}

	bindGatewayComposedSurfaces(f.host, nil)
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
	f.surface = managedReplaySurface{t: t, mux: mux}
	f.graph = providers.queryHandler
	synctest.Wait()
	return f
}

// input returns the input of one open of an instance and requires the number of
// opens so far to be exactly that one.
func (f *powerConversionFixture) input(t *testing.T, declared powerConversionDeclaration, opens int) *recordedFieldbusInput {
	t.Helper()
	if got := f.opens()[declared.Transport.Interface]; got != opens {
		t.Fatalf("%s opened %d times, want %d", declared.Instance, got, opens)
	}
	return f.sources.inputs[declared.Transport.Interface][opens-1]
}

// running returns the input of an open whose receive loop is waiting.
func (f *powerConversionFixture) running(t *testing.T, declared powerConversionDeclaration, opens int) *recordedFieldbusInput {
	t.Helper()
	input := f.input(t, declared, opens)
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	waitRecordedFieldbusEvent(t, ctx, input.waiting, declared.Instance+" receive")
	return input
}

func (f *powerConversionFixture) opens() map[string]int {
	f.sources.mu.Lock()
	defer f.sources.mu.Unlock()
	return maps.Clone(f.sources.opens)
}

func (f *powerConversionFixture) record(t *testing.T, name string) recordedFieldbusRecord {
	t.Helper()
	raw, err := hex.DecodeString(f.data.Records[name])
	if err != nil || len(raw) == 0 {
		t.Fatalf("record %q: %v", name, err)
	}
	time.Sleep(time.Millisecond)
	f.sequence++
	return recordedFieldbusRecord{raw: raw, sequence: f.sequence, offset: time.Since(f.origin)}
}

// deliverAt delivers one record received at the given instant.
func (f *powerConversionFixture) deliverAt(t *testing.T, input *recordedFieldbusInput, at time.Time, name string) {
	t.Helper()
	time.Sleep(time.Until(at.Add(-time.Millisecond)))
	f.deliver(t, input, name)
}

func (f *powerConversionFixture) deliver(t *testing.T, input *recordedFieldbusInput, names ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	for _, name := range names {
		record := f.record(t, name)
		f.receipts[name] = record.offset
		input.deliver(t, ctx, record)
	}
	synctest.Wait()
}

// acquire delivers the initial records of both instances.
func (f *powerConversionFixture) acquire(t *testing.T) (primary, sibling *recordedFieldbusInput) {
	t.Helper()
	primary, sibling = f.running(t, f.primary, 1), f.running(t, f.sibling, 1)
	f.deliver(t, primary, "identity_codes", "identity_family", "measurement", "capacity")
	f.deliver(t, sibling, "sibling_measurement")
	return primary, sibling
}

// quiet requires that the reads open no source, close none and leave every
// receive loop where it was. The recorded source has no send side.
func (f *powerConversionFixture) quiet(t *testing.T, read func()) {
	t.Helper()
	state := func() string {
		var out []string
		for name, inputs := range f.sources.inputs {
			for i, input := range inputs {
				out = append(out, fmt.Sprintf("%s/%d closes=%d receives=%d queued=%d",
					name, i, input.closes.Load(), len(input.waiting), len(input.records)))
			}
		}
		slices.Sort(out)
		return fmt.Sprint(out, f.opens())
	}
	synctest.Wait()
	before := state()
	read()
	synctest.Wait()
	if after := state(); after != before {
		t.Fatalf("served reads changed the source traffic: %s -> %s", before, after)
	}
}

type powerConversionReading struct {
	Value      *string
	Unit       string
	Validity   string
	ReceivedAt string `json:"received_at"`
}

// members walks the served namespace of one instance and returns its attributes
// by member name.
func (f *powerConversionFixture) members(t *testing.T, instance string) map[string]managedReplayMemberKey {
	t.Helper()
	data, failed := f.surface.call("driver_namespaces_list", map[string]any{})
	var roster struct {
		Root       string
		Namespaces []struct {
			Namespace string
			Instances []string
		}
	}
	powerConversionDecode(t, data, &roster)
	if failed {
		t.Fatalf("namespaces: %s", data)
	}
	out := map[string]managedReplayMemberKey{}
	for _, namespace := range roster.Namespaces {
		if !slices.Contains(namespace.Instances, instance) {
			continue
		}
		queue := []string{roster.Root}
		for len(queue) != 0 {
			members, ok := f.surface.list(namespace.Namespace, instance, queue[0])
			queue = queue[1:]
			if !ok {
				continue
			}
			for _, member := range members {
				switch {
				case member.Kind == "node":
					queue = append(queue, member.Node)
				case member.Kind == "attribute" && member.Key != nil:
					out[member.Key.Local] = *member.Key
				}
			}
		}
	}
	return out
}

func (f *powerConversionFixture) reading(t *testing.T, key managedReplayMemberKey) powerConversionReading {
	t.Helper()
	data, failed := f.surface.call("driver_member_get", map[string]any{"key": key})
	var answer struct {
		Descriptor struct {
			Instance    struct{ Instance string }
			Local, Mode string
		}
		Value struct{ Encoded []byte }
	}
	powerConversionDecode(t, data, &answer)
	if failed || answer.Descriptor.Instance.Instance != key.Instance || answer.Descriptor.Local != key.Local || answer.Descriptor.Mode != "read" {
		t.Fatalf("native member scope for %+v: %s", key, data)
	}
	var reading powerConversionReading
	powerConversionDecode(t, answer.Value.Encoded, &reading)
	return reading
}

func (f *powerConversionFixture) native(t *testing.T, instance, observation string) {
	t.Helper()
	members := f.members(t, instance)
	want := f.data.Observations[observation]
	if len(want.Native) == 0 {
		t.Fatalf("observation %q has no native expectation", observation)
	}
	for _, point := range want.Native {
		key, ok := members[point.Member]
		if !ok || key.Instance != instance {
			t.Fatalf("%s has no native member %s", instance, point.Member)
		}
		got := f.reading(t, key)
		received := strconv.FormatInt(f.receipts[point.Record].Nanoseconds(), 10)
		if got.Value == nil || *got.Value != point.Value || got.Unit != point.Unit || got.Validity != "good" || got.ReceivedAt != received {
			t.Fatalf("%s %s = %+v value=%q, want %q %q received %s", instance, point.Member, got, powerConversionText(got.Value), point.Value, point.Unit, received)
		}
	}
}

func powerConversionText(value *string) string {
	if value == nil {
		return "<none>"
	}
	return *value
}

type powerConversionAsset struct {
	ID       string `json:"asset_id"`
	Reason   string `json:"unavailable_reason"`
	Snapshot *struct {
		Sources []struct {
			ID       string `json:"source_id"`
			Epoch    string `json:"source_epoch_id"`
			Protocol string `json:"protocol_id"`
			Profile  string `json:"profile_id"`
			State    string
		}
		Resources []struct {
			ID   string `json:"resource_id"`
			Kind string
		}
		Facts []powerConversionFact
	}
	Evaluation *struct {
		Facts []struct {
			Candidate    string `json:"candidate_id"`
			Freshness    string
			Availability string `json:"effective_availability"`
		}
	}
	Projection *struct {
		Dispositions []struct {
			Item    string `json:"item_id"`
			Kind    string
			Outcome string
			Reason  *string
		}
	}
}

type powerConversionFact struct {
	Key struct {
		ID         string `json:"fact_id"`
		Dimensions []struct{ Value struct{ Text string } }
	}
	Candidates []struct {
		ID         string `json:"candidate_id"`
		Generation string `json:"driver_generation"`
		Epoch      string `json:"source_epoch_id"`
		Origin     struct {
			Kind   string
			Source string `json:"source_id"`
			Epoch  string `json:"source_epoch_id"`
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
					Exponent10  int
				}
				Unit string
			}
		}
	}
}

func (f *powerConversionFixture) mcpAsset(t *testing.T, ref life.Ref) powerConversionAsset {
	t.Helper()
	id := gatewayInstanceAsset(ref.Driver, ref.Instance)
	data, failed := f.surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []any{id}})
	var view struct{ Assets []powerConversionAsset }
	powerConversionDecode(t, data, &view)
	if failed || len(view.Assets) != 1 || view.Assets[0].ID != string(id) {
		t.Fatalf("semantic MCP answer for %s: %s", id, data)
	}
	return view.Assets[0]
}

func (f *powerConversionFixture) graphAsset(t *testing.T, ref life.Ref) powerConversionAsset {
	t.Helper()
	id := gatewayInstanceAsset(ref.Driver, ref.Instance)
	result := m11GraphQL(t, f.graph, fmt.Sprintf(`{ semantic_snapshot(asset_ids:[%q]) { assets {
	  asset_id unavailable_reason snapshot {
	    sources { source_id source_epoch_id protocol_id profile_id state }
	    resources { resource_id kind }
	    facts { key { fact_id dimensions { value { text } } } candidates {
	      candidate_id driver_generation source_epoch_id origin { kind source_id source_epoch_id }
	      quality { validity availability qualification promotion } times { received_at { unix_nanoseconds } }
	      value { quantity { number { coefficient exponent10 } unit } }
	    } }
	  }
	} } }`, id))
	if result["errors"] != nil {
		t.Fatalf("semantic_snapshot: %v", result["errors"])
	}
	raw, err := json.Marshal(result["data"])
	if err != nil {
		t.Fatal(err)
	}
	var data struct {
		View struct{ Assets []powerConversionAsset } `json:"semantic_snapshot"`
	}
	powerConversionDecode(t, raw, &data)
	if len(data.View.Assets) != 1 || data.View.Assets[0].ID != string(id) {
		t.Fatalf("GraphQL answer for %s: %s", id, raw)
	}
	return data.View.Assets[0]
}

// observed requires exactly the facts of one observation, from one current
// source, on one pack resource, with the receipt time of its record. It returns
// the source epoch.
func (f *powerConversionFixture) observed(t *testing.T, asset powerConversionAsset, observation string) string {
	t.Helper()
	want := f.data.Observations[observation]
	if asset.Reason != "" || asset.Snapshot == nil {
		t.Fatalf("%s has no publication: %s", asset.ID, asset.Reason)
	}
	source := "source:" + strings.TrimPrefix(asset.ID, "asset:")
	var epoch string
	for _, current := range asset.Snapshot.Sources {
		if current.State != "current" {
			continue
		}
		if epoch != "" || current.ID != source || current.Protocol != f.data.Source.ProtocolID || current.Profile != f.data.Source.ProfileID {
			t.Fatalf("%s current sources: %+v", asset.ID, asset.Snapshot.Sources)
		}
		epoch = current.Epoch
	}
	packs := 0
	for _, resource := range asset.Snapshot.Resources {
		if resource.ID == want.Resource && resource.Kind == "resource.battery_pack" {
			packs++
		}
	}
	if epoch == "" || packs != 1 || len(asset.Snapshot.Facts) != len(want.Facts) || len(want.Facts) == 0 {
		t.Fatalf("%s epoch %q, packs %d, facts %+v", asset.ID, epoch, packs, asset.Snapshot.Facts)
	}
	received := strconv.FormatInt(f.origin.Add(f.receipts[want.Record]).UnixNano(), 10)
	for _, expected := range want.Facts {
		index := slices.IndexFunc(asset.Snapshot.Facts, func(fact powerConversionFact) bool { return fact.Key.ID == expected.ID })
		if index < 0 {
			t.Fatalf("%s has no %s", asset.ID, expected.ID)
		}
		fact := asset.Snapshot.Facts[index]
		if len(fact.Candidates) != 1 || len(fact.Key.Dimensions) != 1 || fact.Key.Dimensions[0].Value.Text != want.Resource {
			t.Fatalf("%s identity: %+v", expected.ID, fact)
		}
		candidate := fact.Candidates[0]
		if candidate.Value == nil || candidate.Value.Quantity == nil {
			t.Fatalf("%s has no quantity: %+v", expected.ID, candidate)
		}
		quantity := candidate.Value.Quantity
		if quantity.Number.Coefficient != expected.Coefficient || quantity.Number.Exponent10 != expected.Exponent10 || quantity.Unit != expected.Unit {
			t.Fatalf("%s = %+v, want %+v", expected.ID, quantity, expected)
		}
		var qualification, promotion string
		switch expected.ID {
		case "storage.pack.current", "storage.pack.voltage", "storage.state.soc", "storage.state.soh":
			qualification, promotion = "qualified", "promoted"
		case "storage.temperature.pack":
			qualification, promotion = "candidate", "unpromoted"
		default:
			t.Fatalf("%s has no quality expectation", expected.ID)
		}
		if candidate.Origin.Kind != "native_observation" || candidate.Origin.Source != source || candidate.Origin.Epoch != epoch ||
			candidate.Epoch != epoch || candidate.Generation != "1" ||
			candidate.Quality.Validity != "good" || candidate.Quality.Availability != "available" ||
			candidate.Quality.Qualification != qualification || candidate.Quality.Promotion != promotion || candidate.Times.Received.Nanos != received {
			t.Fatalf("%s source, quality or time, want %s/%s and received %s: %+v", expected.ID, qualification, promotion, received, candidate)
		}
	}
	return epoch
}

// evaluated requires every fact of the asset to have one freshness, one
// availability and, in the projection, its exact or withheld disposition.
func (f *powerConversionFixture) evaluated(t *testing.T, asset powerConversionAsset, freshness, availability string) {
	t.Helper()
	if asset.Snapshot == nil || asset.Evaluation == nil || asset.Projection == nil || len(asset.Snapshot.Facts) == 0 {
		t.Fatalf("%s has no evaluated publication: %+v", asset.ID, asset)
	}
	for _, fact := range asset.Snapshot.Facts {
		found := false
		for _, row := range asset.Evaluation.Facts {
			if row.Candidate != fact.Candidates[0].ID {
				continue
			}
			found = true
			if row.Freshness != freshness || row.Availability != availability {
				t.Fatalf("%s %s is %s/%s, want %s/%s", asset.ID, fact.Key.ID, row.Freshness, row.Availability, freshness, availability)
			}
		}
		outcome, reason := "exact", ""
		switch {
		case availability == "unavailable":
			outcome, reason = "withheld", "semantic.read.reason.fact_unavailable"
		case fact.Key.ID == "storage.temperature.pack":
			outcome, reason = "withheld", "semantic.read.reason.capability_unqualified"
		}
		dispositionCount := 0
		for _, row := range asset.Projection.Dispositions {
			if row.Kind != "fact" || row.Item != fact.Key.ID {
				continue
			}
			dispositionCount++
			reasonMatches := row.Reason == nil
			if reason != "" {
				reasonMatches = row.Reason != nil && *row.Reason == reason
			}
			if row.Outcome != outcome || !reasonMatches {
				t.Fatalf("%s %s disposition = %s/%q, want %s/%q", asset.ID, fact.Key.ID, row.Outcome, powerConversionText(row.Reason), outcome, reason)
			}
		}
		if !found || dispositionCount != 1 {
			t.Fatalf("%s %s: evaluated %t, dispositions %d, want one", asset.ID, fact.Key.ID, found, dispositionCount)
		}
	}
}

// unpublished requires an explicit reason and no publication at all.
func (f *powerConversionFixture) unpublished(t *testing.T, ref life.Ref) {
	t.Helper()
	for surface, asset := range map[string]powerConversionAsset{"semantic MCP": f.mcpAsset(t, ref), "GraphQL": f.graphAsset(t, ref)} {
		if asset.Reason == "" || asset.Snapshot != nil {
			t.Fatalf("%s serves %s: reason %q, snapshot %+v", surface, asset.ID, asset.Reason, asset.Snapshot)
		}
	}
}

// withdrawn requires that an earlier publication serves no fact and no current
// source.
func (f *powerConversionFixture) withdrawn(t *testing.T, ref life.Ref) {
	t.Helper()
	for surface, asset := range map[string]powerConversionAsset{"semantic MCP": f.mcpAsset(t, ref), "GraphQL": f.graphAsset(t, ref)} {
		if asset.Snapshot == nil || len(asset.Snapshot.Facts) != 0 || len(asset.Snapshot.Sources) == 0 {
			t.Fatalf("%s did not withdraw %s: %+v", surface, asset.ID, asset)
		}
		for _, source := range asset.Snapshot.Sources {
			if source.State != "retired" {
				t.Fatalf("%s still serves source %s of %s as %s", surface, source.ID, asset.ID, source.State)
			}
		}
	}
}

func (f *powerConversionFixture) closed(t *testing.T, input *recordedFieldbusInput) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	waitRecordedFieldbusEvent(t, ctx, input.canceled, "receive cancellation")
	waitRecordedFieldbusEvent(t, ctx, input.closed, "input close")
	if got := input.closes.Load(); got != 1 {
		t.Fatalf("input closed %d times, want one", got)
	}
}

func (f *powerConversionFixture) status(t *testing.T, ref life.Ref) life.Status {
	t.Helper()
	status, err := f.host.site.Snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	return status
}

func (f *powerConversionFixture) decide(t *testing.T, method life.Method, want life.ObservedState) life.Status {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	requireRecoveryFixtureDecision(t, ctx, f.host.site, f.ref, method, f.status(t, f.ref).DesiredRevision)
	synctest.Wait()
	status := waitForGatewayHostState(t, ctx, f.host, f.ref, want)
	synctest.Wait()
	return status
}

// siblingContinues delivers a new record to the healthy instance and requires
// it on every surface.
func (f *powerConversionFixture) siblingContinues(t *testing.T, input *recordedFieldbusInput, epoch string) {
	t.Helper()
	if got := f.status(t, f.peer).ObservedState; got != life.ObservedRunning {
		t.Fatalf("healthy sibling is %s", got)
	}
	f.deliver(t, input, "sibling_next_measurement")
	f.quiet(t, func() {
		f.native(t, f.sibling.Instance, "sibling_next")
		for _, asset := range []powerConversionAsset{f.mcpAsset(t, f.peer), f.graphAsset(t, f.peer)} {
			if got := f.observed(t, asset, "sibling_next"); got != epoch {
				t.Fatalf("healthy sibling changed epoch: %s -> %s", epoch, got)
			}
		}
	})
}

func TestComposedPowerConversionReads(t *testing.T) {
	for _, surface := range []string{"native_mcp", "semantic_mcp", "graphql"} {
		t.Run(surface, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startPowerConversionFixture(t, powerConversionSetup{})
				f.acquire(t)
				f.quiet(t, func() {
					switch surface {
					case "native_mcp":
						f.native(t, f.primary.Instance, "primary")
						f.native(t, f.sibling.Instance, "sibling")
						key := f.members(t, f.primary.Instance)[f.data.Observations["primary"].Native[0].Member]
						key.Instance = f.sibling.Instance
						if raw, failed := f.surface.call("driver_member_get", map[string]any{"key": key}); !failed {
							t.Fatalf("a key of one instance on the node of another was accepted: %s", raw)
						}
					case "semantic_mcp":
						primary, sibling := f.mcpAsset(t, f.ref), f.mcpAsset(t, f.peer)
						if f.observed(t, primary, "primary") == f.observed(t, sibling, "sibling") {
							t.Fatal("distinct sources share an epoch")
						}
						f.evaluated(t, primary, "fresh", "available")
						f.evaluated(t, sibling, "fresh", "available")
					case "graphql":
						if f.observed(t, f.graphAsset(t, f.ref), "primary") == f.observed(t, f.graphAsset(t, f.peer), "sibling") {
							t.Fatal("distinct sources share an epoch")
						}
					}
				})
			})
		})
	}
}

func TestComposedPowerConversionLifecycle(t *testing.T) {
	t.Run("normal", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startPowerConversionFixture(t, powerConversionSetup{})
			f.acquire(t)
			for _, ref := range []life.Ref{f.ref, f.peer} {
				if got := f.status(t, ref).ObservedState; got != life.ObservedRunning {
					t.Fatalf("%s is %s", ref.ID(), got)
				}
			}
			f.quiet(t, func() {
				f.native(t, f.primary.Instance, "primary")
				f.observed(t, f.mcpAsset(t, f.ref), "primary")
				f.observed(t, f.graphAsset(t, f.ref), "primary")
			})
		})
	})

	t.Run("degraded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startPowerConversionFixture(t, powerConversionSetup{})
			primary, sibling := f.running(t, f.primary, 1), f.running(t, f.sibling, 1)
			f.deliver(t, sibling, "sibling_measurement")
			f.deliver(t, primary, "measurement")
			siblingEpoch := f.observed(t, f.mcpAsset(t, f.peer), "sibling")

			// Missing identity: the identity members state it and hold no value;
			// the declared selection still admits the measurement.
			members := f.members(t, f.primary.Instance)
			var identity []string
			for _, point := range f.data.Observations["primary"].Native {
				if strings.HasPrefix(point.Record, "identity_") {
					identity = append(identity, point.Member)
				}
			}
			if len(identity) == 0 {
				t.Fatal("fixture names no identity member")
			}
			f.quiet(t, func() {
				for _, member := range identity {
					if got := f.reading(t, members[member]); got.Validity != "absent" || got.Value != nil || got.ReceivedAt != "" {
						t.Fatalf("%s before identification: %+v", member, got)
					}
				}
				f.observed(t, f.mcpAsset(t, f.ref), "primary")
			})

			// Invalid identity: the last accepted family keeps its value and
			// receipt and is marked invalid.
			f.deliver(t, primary, "identity_codes", "identity_family")
			f.native(t, f.primary.Instance, "primary_identity")
			f.deliver(t, primary, "identity_family_invalid")
			family := f.data.Observations["primary_identity"].Native[0]
			f.quiet(t, func() {
				got := f.reading(t, members[family.Member])
				received := strconv.FormatInt(f.receipts[family.Record].Nanoseconds(), 10)
				if got.Validity != "invalid" || powerConversionText(got.Value) != family.Value || got.ReceivedAt != received {
					t.Fatalf("invalid identity: %+v value %s, want retained %s at %s", got, powerConversionText(got.Value), family.Value, received)
				}
				f.observed(t, f.mcpAsset(t, f.ref), "primary")
			})

			// Freshness threshold of the declaration.
			threshold := f.origin.Add(f.receipts["measurement"]).Add(f.primary.Options.CacheAge)
			time.Sleep(time.Until(threshold.Add(-time.Nanosecond)))
			f.quiet(t, func() {
				fresh := f.mcpAsset(t, f.ref)
				f.observed(t, fresh, "primary")
				f.evaluated(t, fresh, "fresh", "available")
			})
			f.deliverAt(t, sibling, threshold.Add(time.Nanosecond), "sibling_next_measurement")
			f.quiet(t, func() {
				expired := f.mcpAsset(t, f.ref)
				f.evaluated(t, expired, "expired", "unavailable")
				// The retained facts are the observed ones; none is made up.
				f.observed(t, expired, "primary")
				healthy := f.mcpAsset(t, f.peer)
				if got := f.observed(t, healthy, "sibling_next"); got != siblingEpoch {
					t.Fatalf("healthy sibling changed epoch: %s -> %s", siblingEpoch, got)
				}
				f.evaluated(t, healthy, "fresh", "available")
			})
		})
	})

	t.Run("reset", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startPowerConversionFixture(t, powerConversionSetup{successor: true})
			retired, sibling := f.acquire(t)
			before := f.observed(t, f.mcpAsset(t, f.ref), "primary")
			siblingEpoch := f.observed(t, f.mcpAsset(t, f.peer), "sibling")
			initial := f.status(t, f.ref)

			after := f.decide(t, life.MethodRestart, life.ObservedRunning)
			f.closed(t, retired)
			successor := f.running(t, f.primary, 2)
			if after.Epoch == initial.Epoch || after.Generation != 1 {
				t.Fatalf("restart lifecycle identity: %s/%d -> %s/%d", initial.Epoch, initial.Generation, after.Epoch, after.Generation)
			}
			f.deliver(t, successor, "successor_identity_family", "successor_measurement")
			f.quiet(t, func() {
				f.native(t, f.primary.Instance, "successor")
				for _, asset := range []powerConversionAsset{f.mcpAsset(t, f.ref), f.graphAsset(t, f.ref)} {
					if got := f.observed(t, asset, "successor"); got == before {
						t.Fatalf("restart kept the source epoch %s", got)
					}
				}
			})
			f.siblingContinues(t, sibling, siblingEpoch)
		})
	})

	t.Run("stale_generation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			publications := &powerConversionPublications{starts: map[driver.InstanceKey][]*powerConversionSession{}}
			f := startPowerConversionFixture(t, powerConversionSetup{successor: true, publications: publications})
			retired, sibling := f.acquire(t)
			before := f.observed(t, f.mcpAsset(t, f.ref), "primary")
			siblingEpoch := f.observed(t, f.mcpAsset(t, f.peer), "sibling")

			// A result of this generation stays in flight across the restart.
			// An altered publication of the same shape is served while the
			// generation is current, so an accepted late one would be seen.
			starts := publications.starts[f.ref.Instance]
			if len(starts) != 1 {
				t.Fatalf("primary started %d times, want one", len(starts))
			}
			old := starts[0]
			altering := func(id, coefficient string) driver.PublicationTransaction {
				altered := 0
				tx := old.stageAgain(t, id, func(fact *semreg.FactCandidate) {
					if fact.Value != nil && fact.Value.Quantity != nil {
						fact.Value.Quantity.Number.Coefficient = coefficient
						altered++
					}
				})
				if altered == 0 {
					t.Fatalf("%s publication alters no value", id)
				}
				return tx
			}
			if err := altering("current", "2").Commit(t.Context()); err != nil {
				t.Fatalf("publication of the current generation: %v", err)
			}
			synctest.Wait()
			served := 0
			for _, fact := range f.mcpAsset(t, f.ref).Snapshot.Facts {
				for _, candidate := range fact.Candidates {
					if candidate.Value != nil && candidate.Value.Quantity != nil && candidate.Value.Quantity.Number.Coefficient == "2" {
						served++
					}
				}
			}
			if served == 0 {
				t.Fatal("altered publication of the current generation is not served")
			}
			inFlight := altering("late", "1")

			f.decide(t, life.MethodRestart, life.ObservedRunning)
			f.closed(t, retired)
			successor := f.running(t, f.primary, 2)
			f.deliver(t, successor, "successor_identity_family", "successor_measurement")
			current := f.observed(t, f.mcpAsset(t, f.ref), "successor")

			// The retired generation releases its result after the successor
			// published, and cannot open another one.
			if err := inFlight.Commit(t.Context()); err == nil || !strings.Contains(err.Error(), "stale_source_epoch") {
				t.Fatalf("late result of the retired generation: %v", err)
			}
			if _, err := old.Publisher().Begin(t.Context()); err == nil || !strings.Contains(err.Error(), "stale_source_epoch") {
				t.Fatalf("new publication of the retired generation: %v", err)
			}
			synctest.Wait()

			// The old source is offered a late record after the new publication.
			ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
			defer cancel()
			retired.enqueue(t, ctx, f.record(t, "late_measurement"))
			// Past several retry delays and inside the freshness window.
			time.Sleep(f.primary.Options.CacheAge / 2)
			synctest.Wait()
			if len(retired.records) != 1 || retired.closes.Load() != 1 {
				t.Fatalf("retired source consumed the late record or was touched again: queued=%d closes=%d", len(retired.records), retired.closes.Load())
			}
			f.input(t, f.primary, 2)
			f.quiet(t, func() {
				f.native(t, f.primary.Instance, "successor")
				for _, asset := range []powerConversionAsset{f.mcpAsset(t, f.ref), f.graphAsset(t, f.ref)} {
					if got := f.observed(t, asset, "successor"); got != current || got == before {
						t.Fatalf("late record changed the served epoch: %s -> %s", current, got)
					}
					for _, fact := range asset.Snapshot.Facts {
						for _, candidate := range fact.Candidates {
							if candidate.Epoch == before || candidate.Origin.Epoch == before {
								t.Fatalf("retired epoch still serves %s", fact.Key.ID)
							}
						}
					}
				}
			})
			f.siblingContinues(t, sibling, siblingEpoch)
		})
	})

	t.Run("partial_failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// The primary has no second input, so its source cannot be reopened.
			f := startPowerConversionFixture(t, powerConversionSetup{})
			retired, sibling := f.acquire(t)
			f.observed(t, f.mcpAsset(t, f.ref), "primary")
			siblingEpoch := f.observed(t, f.mcpAsset(t, f.peer), "sibling")

			ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
			defer cancel()
			requireRecoveryFixtureDecision(t, ctx, f.host.site, f.ref, life.MethodRestart, f.status(t, f.ref).DesiredRevision)
			f.closed(t, retired)
			time.Sleep(time.Second)
			synctest.Wait()
			if status := f.status(t, f.ref); status.ObservedState != life.ObservedBackoff || status.Reason != life.ReasonRetryScheduled {
				t.Fatalf("lost source has no explicit failure: %+v", status)
			}
			if got := f.opens()[f.primary.Transport.Interface]; got < 2 {
				t.Fatalf("faulted source opens = %d, want a failed reopen", got)
			}
			f.withdrawn(t, f.ref)
			f.siblingContinues(t, sibling, siblingEpoch)
		})
	})

	t.Run("identity_conflict", func(t *testing.T) {
		t.Run("declared_instance", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startPowerConversionFixture(t, powerConversionSetup{conflict: true})
				var refusal *managedSidecarStartError
				for _, entry := range f.sidecars.entries {
					if entry.descriptor.DriverID == declaredHostStatusID(f.ref) {
						errors.As(entry.withheld, &refusal)
					}
				}
				if refusal == nil || refusal.reason != drivermanager.ReasonConfigInvalid ||
					refusal.cause != "the kind and instance pair is already configured" {
					t.Fatalf("second declaration of one instance was not refused: %v", refusal)
				}
				f.acquire(t)
				if got := f.opens()[f.conflict.Transport.Interface]; got != 0 {
					t.Fatalf("refused declaration opened %d sources", got)
				}
				for _, asset := range []powerConversionAsset{f.mcpAsset(t, f.ref), f.graphAsset(t, f.ref)} {
					f.observed(t, asset, "family")
				}
			})
		})
		t.Run("source_interface", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// The source identifies itself with another interface index than
				// the declaration associates.
				other := 9
				f := startPowerConversionFixture(t, powerConversionSetup{primaryIndex: other})
				if other == f.primary.Options.Context[0].InterfaceIndex {
					t.Fatal("fixture index does not conflict")
				}
				sibling := f.running(t, f.sibling, 1)
				f.deliver(t, sibling, "sibling_measurement")
				refused := f.sources.inputs[f.primary.Transport.Interface][0]
				ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
				defer cancel()
				waitRecordedFieldbusEvent(t, ctx, refused.closed, "refused input close")
				if status := f.status(t, f.ref); status.ObservedState != life.ObservedFailed || status.Reason != life.ReasonInternalError {
					t.Fatalf("conflicting source was not refused: %+v", status)
				}
				if len(refused.waiting) != 0 || refused.closes.Load() != 1 {
					t.Fatalf("refused source was read %d times and closed %d times", len(refused.waiting), refused.closes.Load())
				}
				f.unpublished(t, f.ref)
				f.siblingContinues(t, sibling, f.observed(t, f.mcpAsset(t, f.peer), "sibling"))
			})
		})
	})

	t.Run("cleanup", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startPowerConversionFixture(t, powerConversionSetup{})
			stopped, sibling := f.acquire(t)
			f.observed(t, f.mcpAsset(t, f.ref), "primary")
			siblingEpoch := f.observed(t, f.mcpAsset(t, f.peer), "sibling")
			key, ok := f.members(t, f.primary.Instance)[f.data.Observations["primary"].Native[0].Member]
			if !ok {
				t.Fatal("running instance has no native member")
			}

			f.decide(t, life.MethodStop, life.ObservedStopped)
			f.closed(t, stopped)
			f.withdrawn(t, f.ref)
			raw, failed := f.surface.call("driver_member_get", map[string]any{"key": key})
			var retired struct {
				Descriptor struct{ Withdrawn bool }
				Value      struct{ Encoded []byte }
			}
			powerConversionDecode(t, raw, &retired)
			if failed || !retired.Descriptor.Withdrawn || retired.Value.Encoded != nil {
				t.Fatalf("stopped instance still serves a native value: %s", raw)
			}
			f.siblingContinues(t, sibling, siblingEpoch)
			f.input(t, f.primary, 1)
		})
	})
}
