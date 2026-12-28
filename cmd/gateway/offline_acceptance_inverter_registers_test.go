package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	inverterPrimary     = "inverter-a"
	inverterSibling     = "inverter-b"
	inverterPrimaryLine = "/dev/synthetic-inverter-a"
	inverterSiblingLine = "/dev/synthetic-inverter-b"
	inverterPower       = "pv.ac.aggregate_active_power"
)

type inverterRegisterFixture struct {
	mu     sync.Mutex
	lines  map[string][]*batterySerialLine
	cycles map[string][][]byte
	input  struct {
		Instances                   json.RawMessage
		Initial, Successor, Sibling map[int]uint16
		Wire                        map[string][]string
		Source                      semreg.SourceDescriptor
		Points                      map[string][]map[string]any
		Identity                    map[string]any
	}
	host             *gatewayHost
	surface          managedReplaySurface
	primary, sibling life.Ref
}

// inverterEvidence is the identity observation a host holds for the primary
// inverter: the fixture evidence with the unit and family replaced.
type inverterEvidence struct {
	unit   byte
	family string
}

// configured returns the fixture instances, with the evidence in the primary
// inverter's options when there is any.
func (f *inverterRegisterFixture) configured(t *testing.T, evidence []inverterEvidence) []byte {
	t.Helper()
	if len(evidence) == 0 {
		return f.input.Instances
	}
	var instances []map[string]any
	batterySerialDecode(t, f.input.Instances, &instances)
	identity := maps.Clone(f.input.Identity)
	profile := maps.Clone(identity["profile"].(map[string]any))
	identity["unit_id"], profile["family"], identity["profile"] = evidence[0].unit, evidence[0].family, profile
	instances[0]["options"].(map[string]any)["protocol_ii"].(map[string]any)["identity"] = identity
	raw, err := json.Marshal(instances)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func startInverterRegisters(t *testing.T, evidence ...inverterEvidence) *inverterRegisterFixture {
	t.Helper()
	f := &inverterRegisterFixture{lines: make(map[string][]*batterySerialLine), cycles: make(map[string][][]byte)}
	raw, err := os.ReadFile("testdata/offline_acceptance/inverter_registers.json")
	if err != nil {
		t.Fatal(err)
	}
	batterySerialDecode(t, raw, &f.input)
	for path, windows := range f.input.Wire {
		for _, window := range windows {
			header, err := hex.DecodeString(window)
			if err != nil || len(header) != 6 {
				t.Fatalf("invalid request header %q: %v", window, err)
			}
			f.cycles[path] = append(f.cycles[path], managedRTUSeal(header))
		}
	}
	previous := flag.CommandLine
	t.Cleanup(func() { flag.CommandLine = previous })
	cfg, fs := parseGatewayFlagSet(t, "-host-instances="+string(f.configured(t, evidence)))
	flag.CommandLine = fs
	hub := newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(t.Context(), cfg, hub, rctlGUID, nil, nil)
	records := h08HostRecords(sidecars)
	kind := driver.DriverKind(managedHostKind())
	f.primary = life.Ref{Driver: kind, Instance: inverterPrimary}
	f.sibling = life.Ref{Driver: kind, Instance: inverterSibling}
	if len(records) != 2 || hostInstanceRef(records[0]) != f.primary || hostInstanceRef(records[1]) != f.sibling {
		t.Fatalf("unexpected configured instances: %+v", records)
	}
	factories := gatewayDriverFactories()
	index := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, kind)
	})
	if index < 0 {
		t.Fatal("configured factory missing")
	}
	probe := recordedSerialLines{}
	probe.learnEndpoint(t, factories[index], records)
	factories[index] = batterySerialFactory{Factory: factories[index], endpoint: probe.endpoint, open: f.openLine}

	f.host, err = openGatewayHost(t.Context(), t.TempDir()+"/runtime_state.json", records, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := f.host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	if err := f.host.site.WaitInitial(ctx); err != nil {
		t.Fatal(err)
	}
	bindGatewayComposedSurfaces(f.host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	// The production snapshot provider, handlers and routes that serve the
	// three reads.
	provider := newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: hub})
	serveManagedInstanceAssets(provider, gatewayComposedSurfaceState.Load())
	builder, broadcast := composedSurfaceHTTPParts()
	query, snapshot, subscription, server, err := newHTTPControlPlaneSemanticHandlers(builder, broadcast, provider)
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), nil, query, snapshot, subscription, server)
	f.surface = managedReplaySurface{t: t, mux: mux}
	return f
}

func (f *inverterRegisterFixture) openLine(path string) *batterySerialLine {
	f.mu.Lock()
	defer f.mu.Unlock()
	image := f.input.Initial
	switch path {
	case inverterPrimaryLine:
		if len(f.lines[path]) != 0 {
			image = f.input.Successor
		}
	case inverterSiblingLine:
		image = f.input.Sibling
	default:
		return nil
	}
	line := &batterySerialLine{started: time.Now(), replies: make(map[string][]byte), arrived: make(chan struct{}, 1)}
	for _, request := range f.cycles[path] {
		offset := int(binary.BigEndian.Uint16(request[2:4]))
		count := int(binary.BigEndian.Uint16(request[4:6]))
		reply := []byte{request[0], request[1], byte(2 * count)}
		for i := range count {
			reply = binary.BigEndian.AppendUint16(reply, image[offset+i])
		}
		line.replies[string(request)] = managedRTUSeal(reply)
	}
	f.lines[path] = append(f.lines[path], line)
	return line
}

func (f *inverterRegisterFixture) line(t *testing.T, path string, opens int) *batterySerialLine {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.lines[path]) != opens {
		t.Fatalf("%s opens = %d, want %d", path, len(f.lines[path]), opens)
	}
	if opens == 0 {
		return nil
	}
	return f.lines[path][opens-1]
}

func (f *inverterRegisterFixture) requireWire(t *testing.T, path string, line *batterySerialLine, cycles, unanswered int) {
	t.Helper()
	want := f.cycles[path]
	line.mu.Lock()
	defer line.mu.Unlock()
	if len(want) != 2 || len(line.requests) != cycles*len(want)+unanswered {
		t.Fatalf("%s requests = %x, want %d complete observations and %d unanswered requests", path, line.requests, cycles, unanswered)
	}
	for i, request := range line.requests {
		index := 0
		if i < cycles*len(want) {
			index = i % len(want)
		}
		if request != string(want[index]) {
			t.Fatalf("%s request %d = %x, want %x", path, i, request, want[index])
		}
	}
}

func inverterAsset(ref life.Ref) semreg.AssetID {
	return managedInstanceAsset(runtimecontrol.DriverID(ref.Instance))
}

func (f *inverterRegisterFixture) snapshot(t *testing.T, ref life.Ref, graph bool) semanticview.Asset {
	t.Helper()
	id := inverterAsset(ref)
	var view semanticview.View
	if graph {
		query := fmt.Sprintf(`{ semantic_snapshot(asset_ids:[%q]) { assets {
			asset_id unavailable_reason snapshot {
				asset_id sources { source_id source_epoch_id protocol_id profile_id state }
				resources { resource_id kind anchor { slot } }
				facts { key { fact_id dimensions { id value { text } } } candidates {
					driver_generation source_epoch_id origin { source_id source_epoch_id }
					quality { validity availability }
					times { received_at { clock_id unix_nanoseconds } }
					value { quantity { number { coefficient exponent10 } unit } }
				} }
			}
		} } }`, id)
		result := m11GraphQL(t, f.surface.mux, query)
		if result["errors"] != nil {
			t.Fatalf("GraphQL semantic_snapshot: %v", result["errors"])
		}
		raw, err := json.Marshal(result["data"])
		if err != nil {
			t.Fatal(err)
		}
		var response struct {
			Snapshot semanticview.View `json:"semantic_snapshot"`
		}
		batterySerialDecode(t, raw, &response)
		view = response.Snapshot
	} else {
		raw, failed := f.surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{id}})
		if failed {
			t.Fatalf("MCP semantic snapshot: %s", raw)
		}
		batterySerialDecode(t, raw, &view)
	}
	if len(view.Assets) != 1 || view.Assets[0].AssetID != id {
		t.Fatalf("expected exactly asset %s, got %+v", id, view.Assets)
	}
	return view.Assets[0]
}

func (f *inverterRegisterFixture) requirePower(t *testing.T, asset semanticview.Asset, coefficient string, start time.Time) batterySerialPublication {
	t.Helper()
	snapshot := asset.Snapshot
	if snapshot == nil || snapshot.AssetID != asset.AssetID || asset.UnavailableReason != "" {
		t.Fatalf("no live scoped observation for %s: %s", asset.AssetID, asset.UnavailableReason)
	}
	var observation batterySerialPublication
	for _, fact := range snapshot.Facts {
		if fact.Key.FactID != inverterPower {
			continue
		}
		dims := fact.Key.Dimensions
		if observation.source != "" || len(fact.Candidates) != 1 || len(dims) != 1 ||
			dims[0].ID != "pv.dimension.inverter" || dims[0].Value.Text == nil {
			t.Fatalf("unexpected power fact: %+v", fact)
		}
		resourceID := *dims[0].Value.Text
		if !slices.ContainsFunc(snapshot.Resources, func(resource semreg.Resource) bool {
			return string(resource.ResourceID) == resourceID && resource.Kind == "resource.inverter" && resource.Anchor.Slot != nil && *resource.Anchor.Slot == "inverter"
		}) {
			t.Fatalf("power has no inverter resource: %q", resourceID)
		}
		candidate := fact.Candidates[0]
		if candidate.Value == nil || candidate.Value.Quantity == nil {
			t.Fatalf("power has no quantity: %+v", candidate)
		}
		q := candidate.Value.Quantity
		if string(q.Number.Coefficient) != coefficient || q.Number.Exponent10 != -1 || q.Unit != "unit.watt" ||
			candidate.Quality.Validity != "good" || candidate.Quality.Availability != "available" {
			t.Fatalf("unexpected power quantity or quality: %+v / %+v", q, candidate.Quality)
		}
		if candidate.Origin.SourceID == nil || candidate.SourceEpochID == nil || candidate.DriverGeneration == nil {
			t.Fatalf("power has no source or generation: %+v", candidate)
		}
		sourceID, epoch := *candidate.Origin.SourceID, *candidate.SourceEpochID
		if !slices.ContainsFunc(snapshot.Sources, func(source semreg.SourceDescriptor) bool {
			return source.SourceID == sourceID && source.SourceEpochID == epoch && source.State == "current" &&
				source.ProtocolID == f.input.Source.ProtocolID && source.ProfileID == f.input.Source.ProfileID
		}) {
			t.Fatalf("power has no current family source: %s/%s", sourceID, epoch)
		}
		received := candidate.Times.ReceivedAt
		ns, err := strconv.ParseInt(string(received.UnixNanoseconds), 10, 64)
		if err != nil || received.ClockID != "clock.utc" || ns < start.UnixNano() || ns > time.Now().UnixNano() {
			t.Fatalf("invalid observation time %+v for acquisition since %v", received, start)
		}
		observation = batterySerialPublication{source: string(sourceID), epoch: string(epoch),
			generation: string(*candidate.DriverGeneration), resource: resourceID, received: received}
	}
	if observation.source == "" {
		t.Fatalf("%s has no served inverter power", asset.AssetID)
	}
	return observation
}

// nativeMembers walks the native roster and returns the attributes of one
// instance by their local name.
func (f *inverterRegisterFixture) nativeMembers(t *testing.T, ref life.Ref) map[string]managedReplayMemberKey {
	t.Helper()
	raw, failed := f.surface.call("driver_namespaces_list", map[string]any{})
	var roster struct {
		Root string
	}
	batterySerialDecode(t, raw, &roster)
	if failed || roster.Root == "" {
		t.Fatalf("no native roster: %s", raw)
	}
	attributes := make(map[string]managedReplayMemberKey)
	nodes := []string{roster.Root}
	seen := map[string]bool{roster.Root: true}
	for len(nodes) > 0 {
		node := nodes[0]
		nodes = nodes[1:]
		members, ok := f.surface.list(string(ref.Driver), string(ref.Instance), node)
		if !ok {
			t.Fatalf("cannot list native members under %s for %s", node, ref)
		}
		for _, entry := range members {
			if entry.Kind == "node" && entry.Node != "" && !seen[entry.Node] {
				seen[entry.Node] = true
				nodes = append(nodes, entry.Node)
			}
			if entry.Kind == "attribute" && entry.Key != nil {
				key := *entry.Key
				if key.Namespace != string(ref.Driver) || key.Instance != string(ref.Instance) || key.Node != node {
					t.Fatalf("unscoped native member: %+v", key)
				}
				attributes[key.Local] = key
			}
		}
	}
	return attributes
}

func (f *inverterRegisterFixture) nativeKey(t *testing.T, ref life.Ref, member string) managedReplayMemberKey {
	t.Helper()
	key, ok := f.nativeMembers(t, ref)[member]
	if !ok {
		t.Fatalf("no scoped %s member for %s", member, ref)
	}
	return key
}

func (f *inverterRegisterFixture) native(t *testing.T, key managedReplayMemberKey, value any) {
	t.Helper()
	raw, failed := f.surface.call("driver_member_get", map[string]any{"key": key})
	var result struct {
		Value struct {
			Status  string
			Encoded []byte
		}
	}
	batterySerialDecode(t, raw, &result)
	if failed || result.Value.Status != "live_only" || len(result.Value.Encoded) == 0 {
		t.Fatalf("no native readback for %+v: %s", key, raw)
	}
	batterySerialDecode(t, result.Value.Encoded, value)
}

// requirePoints compares each expected point with the one served point at its
// offset. A point has no member beside the expected ones. A scaled value is a
// binary fraction, so numbers compare within a tolerance.
func requirePoints(t *testing.T, ref life.Ref, served, expected []map[string]any) {
	t.Helper()
	if len(expected) == 0 {
		t.Fatalf("%s has no expected points", ref)
	}
	for _, want := range expected {
		var at []map[string]any
		for _, point := range served {
			if point["offset"] == want["offset"] {
				at = append(at, point)
			}
		}
		if len(at) != 1 || !maps.EqualFunc(at[0], want, func(got, value any) bool {
			if number, ok := value.(float64); ok {
				other, ok := got.(float64)
				return ok && math.Abs(other-number) < 1e-9
			}
			return got == value
		}) {
			t.Fatalf("%s native point = %v, want %v", ref, at, want)
		}
	}
}

func TestComposedInverterRegisterReads(t *testing.T) {
	t.Run("native_register_points", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startInverterRegisters(t)
			primary := f.line(t, inverterPrimaryLine, 1)
			sibling := f.line(t, inverterSiblingLine, 1)
			var first, second managedReplayMemberKey
			for _, tc := range []struct {
				ref                 life.Ref
				unit                byte
				power, secondWindow uint16
				isolation           uint16
			}{{f.primary, 17, 325, 15, 500}, {f.sibling, 18, 619, 33, 600}} {
				key := f.nativeKey(t, tc.ref, "registers")
				if tc.ref == f.primary {
					first = key
				} else {
					second = key
				}
				var image struct {
					Offset uint16
					Words  []uint16
					Points []map[string]any `json:"points"`
				}
				f.native(t, key, &image)
				if image.Offset != 0 || len(image.Words) != 250 {
					t.Fatalf("%s native window: offset=%d length=%d", tc.ref, image.Offset, len(image.Words))
				}
				want := make([]uint16, 250)
				for index, word := range map[int]uint16{0: 1, 2: 120, 3: 101, 4: 42, 6: 35, 36: tc.power, 56: 25, 93: 255, 94: 412, 104: 42, 125: tc.secondWindow, 200: tc.isolation} {
					want[index] = word
				}
				if !slices.Equal(image.Words, want) {
					t.Fatalf("%s native image differs: %v", tc.ref, image.Words)
				}
				requirePoints(t, tc.ref, image.Points, f.input.Points[string(tc.ref.Instance)])
				var qualification struct {
					Family    string `json:"configured_family"`
					Unit      byte   `json:"configured_unit"`
					Automatic string `json:"automatic_qualification"`
					Observed  bool   `json:"identity_observed"`
				}
				f.native(t, f.nativeKey(t, tc.ref, "qualification"), &qualification)
				if qualification.Family != "MID" || qualification.Unit != tc.unit ||
					qualification.Automatic != "unknown" || qualification.Observed {
					t.Fatalf("%s configured qualification = %+v", tc.ref, qualification)
				}
			}
			if first.Node == second.Node {
				t.Fatalf("distinct instances share a native node: %+v / %+v", first, second)
			}
			for _, field := range []struct {
				name   string
				change func(*managedReplayMemberKey)
			}{
				{"namespace", func(k *managedReplayMemberKey) { k.Namespace = "absent" }},
				{"instance", func(k *managedReplayMemberKey) { k.Instance = second.Instance }},
				{"node", func(k *managedReplayMemberKey) { k.Node = second.Node }},
				{"local", func(k *managedReplayMemberKey) { k.Local = "absent" }},
			} {
				key := first
				field.change(&key)
				if raw, failed := f.surface.call("driver_member_get", map[string]any{"key": key}); !failed {
					t.Fatalf("native read accepted mismatched %s: %s", field.name, raw)
				}
			}
			f.requireWire(t, inverterPrimaryLine, primary, 1, 0)
			f.requireWire(t, inverterSiblingLine, sibling, 1, 0)
		})
	})
	for _, surface := range []struct {
		name  string
		graph bool
	}{{"semantic_mcp", false}, {"graphql", true}} {
		t.Run(surface.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startInverterRegisters(t)
				primary := f.line(t, inverterPrimaryLine, 1)
				sibling := f.line(t, inverterSiblingLine, 1)
				first := f.requirePower(t, f.snapshot(t, f.primary, surface.graph), "325", primary.started)
				second := f.requirePower(t, f.snapshot(t, f.sibling, surface.graph), "619", sibling.started)
				if first.source == second.source || first.resource == second.resource {
					t.Fatalf("distinct assets share identity: %+v / %+v", first, second)
				}
				f.requireWire(t, inverterPrimaryLine, primary, 1, 0)
				f.requireWire(t, inverterSiblingLine, sibling, 1, 0)
			})
		})
	}
}

func (f *inverterRegisterFixture) decide(t *testing.T, method life.Method, want life.ObservedState) life.Status {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	before, err := f.host.site.Snapshot(f.primary)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.host.site.SetDesired(ctx, f.primary, method, before.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	for {
		status, changed, err := f.host.site.Watch(f.primary)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == want && (method != life.MethodRestart || status.Epoch != before.Epoch) {
			return status
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("%s left status %+v: %v", method, status, ctx.Err())
		}
	}
}

func TestComposedInverterRegisterLifecycle(t *testing.T) {
	t.Run("normal", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startInverterRegisters(t)
			line := f.line(t, inverterPrimaryLine, 1)
			asset := f.snapshot(t, f.primary, false)
			f.requirePower(t, asset, "325", line.started)
			for id, expected := range map[semreg.DefinitionID]semreg.Quantity{
				"pv.dc.aggregate_power":   {Number: semreg.Decimal{Coefficient: "12"}, Unit: "unit.watt"},
				"pv.energy.generated":     {Number: semreg.Decimal{Coefficient: "9", Exponent10: 6}, Unit: "unit.joule"},
				"pv.temperature.inverter": {Number: semreg.Decimal{Coefficient: "29865", Exponent10: -2}, Unit: "unit.kelvin"},
			} {
				if !slices.ContainsFunc(asset.Snapshot.Facts, func(fact semreg.FactEnvelope) bool {
					return fact.Key.FactID == id && len(fact.Candidates) == 1 && fact.Candidates[0].Value != nil &&
						reflect.DeepEqual(fact.Candidates[0].Value.Quantity, &expected)
				}) {
					t.Fatalf("missing expected %s quantity: %+v", id, expected)
				}
			}
			f.requireWire(t, inverterPrimaryLine, line, 1, 0)
		})
	})
	for _, condition := range []string{"degraded", "partial_failure"} {
		t.Run(condition, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startInverterRegisters(t)
				primary := f.line(t, inverterPrimaryLine, 1)
				sibling := f.line(t, inverterSiblingLine, 1)
				before := f.snapshot(t, f.primary, false)
				f.requirePower(t, before, "325", primary.started)
				healthy := f.requirePower(t, f.snapshot(t, f.sibling, false), "619", sibling.started)
				primary.mu.Lock()
				primary.fault = true
				primary.mu.Unlock()
				time.Sleep(32 * time.Second)
				synctest.Wait()
				after := f.snapshot(t, f.primary, false)
				if after.Snapshot == nil || !reflect.DeepEqual(before.Snapshot.Facts, after.Snapshot.Facts) {
					t.Fatalf("failed refresh changed prior facts: %+v", after)
				}
				if condition == "partial_failure" {
					current := f.requirePower(t, f.snapshot(t, f.sibling, true), "619", sibling.started)
					if current.source != healthy.source || current.resource != healthy.resource || current.epoch != healthy.epoch ||
						current.generation != healthy.generation || current.received == healthy.received {
						t.Fatalf("sibling did not refresh in place: %+v / %+v", healthy, current)
					}
					f.requireWire(t, inverterPrimaryLine, primary, 1, 1)
					f.requireWire(t, inverterSiblingLine, sibling, 2, 0)
					return
				}
				time.Sleep(30 * time.Second)
				synctest.Wait()
				stale := f.snapshot(t, f.primary, false)
				power := before.Snapshot.Facts[slices.IndexFunc(before.Snapshot.Facts, func(fact semreg.FactEnvelope) bool {
					return fact.Key.FactID == inverterPower
				})].Candidates[0].CandidateID
				if stale.Snapshot == nil || stale.Evaluation == nil || !reflect.DeepEqual(before.Snapshot.Facts, stale.Snapshot.Facts) ||
					!slices.ContainsFunc(stale.Evaluation.Facts, func(fact semreg.EvaluatedFact) bool {
						return fact.CandidateID == power && fact.Freshness == semreg.FreshnessStale &&
							fact.EffectiveAvailability == semreg.AvailabilityDegraded
					}) {
					t.Fatalf("expected %s stale and degraded: %+v", power, stale.Evaluation)
				}
				time.Sleep(240 * time.Second)
				synctest.Wait()
				expired := f.snapshot(t, f.primary, false)
				if expired.Snapshot == nil || expired.Projection == nil || !reflect.DeepEqual(before.Snapshot.Facts, expired.Snapshot.Facts) {
					t.Fatalf("no retained audit observation or disposition: %+v", expired)
				}
				withheld := false
				for _, row := range expired.Projection.Dispositions {
					if row.ItemID == inverterPower {
						withheld = row.Outcome == "withheld" && row.Reason != nil && *row.Reason == "semantic.read.reason.fact_unavailable"
					}
				}
				if !withheld {
					t.Fatalf("expired inverter power lacks a withholding reason: %+v", expired.Projection.Dispositions)
				}
				f.requireWire(t, inverterPrimaryLine, primary, 1, 10)
			})
		})
	}
	t.Run("cleanup", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startInverterRegisters(t)
			primary := f.line(t, inverterPrimaryLine, 1)
			sibling := f.line(t, inverterSiblingLine, 1)
			f.requirePower(t, f.snapshot(t, f.primary, false), "325", primary.started)
			healthy := f.requirePower(t, f.snapshot(t, f.sibling, false), "619", sibling.started)
			key := f.nativeKey(t, f.primary, "registers")
			f.decide(t, life.MethodStop, life.ObservedStopped)
			primary.mu.Lock()
			closed := primary.closed
			primary.mu.Unlock()
			if !closed {
				t.Fatal("joined stop left the retired stream open")
			}
			stopped := f.snapshot(t, f.primary, false)
			if stopped.Snapshot != nil || stopped.Evaluation != nil || stopped.Projection != nil || len(stopped.Selections) != 0 ||
				stopped.UnavailableReason != "semantic.read.reason.source_unavailable" {
				t.Fatalf("stopped inverter still serves a live observation: %+v", stopped)
			}
			raw, failed := f.surface.call("driver_member_get", map[string]any{"key": key})
			var retired struct {
				Descriptor struct{ Withdrawn bool }
				Value      struct {
					Status  string
					Encoded []byte
				}
			}
			batterySerialDecode(t, raw, &retired)
			if failed || !retired.Descriptor.Withdrawn || retired.Value.Status != "unavailable" || len(retired.Value.Encoded) != 0 {
				t.Fatalf("retired native member did not withdraw its value: %s", raw)
			}
			time.Sleep(32 * time.Second)
			synctest.Wait()
			current := f.requirePower(t, f.snapshot(t, f.sibling, false), "619", sibling.started)
			if current.source != healthy.source || current.resource != healthy.resource || current.epoch != healthy.epoch ||
				current.generation != healthy.generation || current.received == healthy.received {
				t.Fatalf("sibling did not continue after cleanup: %+v / %+v", healthy, current)
			}
			f.line(t, inverterPrimaryLine, 1)
			f.line(t, inverterSiblingLine, 1)
			f.requireWire(t, inverterPrimaryLine, primary, 1, 0)
			f.requireWire(t, inverterSiblingLine, sibling, 2, 0)
		})
	})
	t.Run("identity_conflict", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startInverterRegisters(t, inverterEvidence{unit: 17, family: "MAX"})
			sibling := f.line(t, inverterSiblingLine, 1)
			healthy := f.requirePower(t, f.snapshot(t, f.sibling, false), "619", sibling.started)
			refused := func() {
				t.Helper()
				status, err := f.host.site.Snapshot(f.primary)
				if err != nil || status.ObservedState != life.ObservedFailed || status.Reason != life.ReasonConfigInvalid || status.NextAttempt != 0 {
					t.Fatalf("contrary evidence was not refused without a retry: %+v %v", status, err)
				}
				f.line(t, inverterPrimaryLine, 0)
				for _, graph := range []bool{false, true} {
					asset := f.snapshot(t, f.primary, graph)
					if asset.Snapshot != nil || asset.Evaluation != nil || asset.Projection != nil || len(asset.Selections) != 0 ||
						asset.UnavailableReason != "semantic.read.reason.snapshot_unavailable" {
						t.Fatalf("refused inverter published an observation: %+v", asset)
					}
				}
				if published := f.nativeMembers(t, f.primary); len(published) != 0 {
					t.Fatalf("refused inverter published native members: %v", published)
				}
			}
			refused()
			time.Sleep(32 * time.Second)
			synctest.Wait()
			refused()
			current := f.requirePower(t, f.snapshot(t, f.sibling, true), "619", sibling.started)
			if current.source != healthy.source || current.resource != healthy.resource || current.epoch != healthy.epoch ||
				current.generation != healthy.generation || current.received == healthy.received {
				t.Fatalf("sibling did not continue beside the refusal: %+v / %+v", healthy, current)
			}
			f.requireWire(t, inverterSiblingLine, sibling, 2, 0)
		})
	})
	for _, admitted := range []struct {
		name     string
		evidence inverterEvidence
		observed bool
	}{
		{"matching_identity", inverterEvidence{unit: 17, family: "MID"}, true},
		{"identity_of_another_unit", inverterEvidence{unit: 18, family: "MAX"}, false},
	} {
		t.Run(admitted.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startInverterRegisters(t, admitted.evidence)
				line := f.line(t, inverterPrimaryLine, 1)
				f.requirePower(t, f.snapshot(t, f.primary, false), "325", line.started)
				var qualification struct {
					Family   string `json:"configured_family"`
					Observed bool   `json:"identity_observed"`
				}
				f.native(t, f.nativeKey(t, f.primary, "qualification"), &qualification)
				if qualification.Family != "MID" || qualification.Observed != admitted.observed {
					t.Fatalf("admitted qualification = %+v", qualification)
				}
				f.requireWire(t, inverterPrimaryLine, line, 1, 0)
			})
		})
	}
	for _, scenario := range []struct {
		name string
		hold bool
	}{{"reset", false}, {"stale_generation", true}} {
		t.Run(scenario.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startInverterRegisters(t)
				retired := f.line(t, inverterPrimaryLine, 1)
				before := f.requirePower(t, f.snapshot(t, f.primary, false), "325", retired.started)
				initial, err := f.host.site.Snapshot(f.primary)
				if err != nil {
					t.Fatal(err)
				}
				if scenario.hold {
					held := make(chan struct{})
					retired.mu.Lock()
					retired.held = held
					retired.mu.Unlock()
					select {
					case <-held:
						synctest.Wait()
					case <-time.After(31 * time.Second):
						t.Fatal("poll did not reach the reply barrier")
					}
				}
				status := f.decide(t, life.MethodRestart, life.ObservedRunning)
				if status.Epoch == initial.Epoch {
					t.Fatalf("restart kept old lifetime: %+v", status)
				}
				successor := f.line(t, inverterPrimaryLine, 2)
				current := f.requirePower(t, f.snapshot(t, f.primary, false), "487", successor.started)
				if current.epoch == before.epoch || current.source != before.source || current.resource != before.resource ||
					current.received == before.received {
					t.Fatalf("restart did not replace the observation in a new source epoch: %+v / %+v", before, current)
				}
				retired.mu.Lock()
				closed, cancelErr := retired.closed, retired.cancelErr
				retired.mu.Unlock()
				if !closed {
					t.Fatal("restart did not close the retired line")
				}
				if !scenario.hold {
					f.requireWire(t, inverterPrimaryLine, retired, 1, 0)
					f.requireWire(t, inverterPrimaryLine, successor, 1, 0)
					return
				}
				if !errors.Is(cancelErr, context.Canceled) || !errors.Is(retired.deliverHeldReply(), io.ErrClosedPipe) {
					t.Fatalf("held poll did not cancel before closed-line delivery: %v", cancelErr)
				}
				synctest.Wait()
				after := f.snapshot(t, f.primary, false)
				if got := f.requirePower(t, after, "487", successor.started); got != current {
					t.Fatalf("late reply changed successor: %+v / %+v", current, got)
				}
				for _, fact := range after.Snapshot.Facts {
					for _, candidate := range fact.Candidates {
						if candidate.SourceEpochID == nil || string(*candidate.SourceEpochID) != current.epoch {
							t.Fatalf("late reply left a retired candidate: %+v", candidate)
						}
					}
				}
				f.line(t, inverterPrimaryLine, 2)
				f.requireWire(t, inverterPrimaryLine, retired, 1, 1)
				f.requireWire(t, inverterPrimaryLine, successor, 1, 0)
			})
		})
	}
}
