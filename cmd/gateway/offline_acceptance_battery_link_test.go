package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"maps"
	"net/http"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

type batteryLinkFrame struct {
	Identifier string
	Payload    string
	Sequence   uint64
}

func (f batteryLinkFrame) record(t *testing.T, offset time.Duration) recordedFieldbusRecord {
	t.Helper()
	id, err := strconv.ParseUint(f.Identifier, 16, 32)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := hex.DecodeString(f.Payload)
	if err != nil || len(payload) != 8 {
		t.Fatalf("invalid fixture payload %q: %v", f.Payload, err)
	}
	raw := make([]byte, 16)
	binary.NativeEndian.PutUint32(raw, uint32(id))
	raw[4] = byte(len(payload))
	copy(raw[8:], payload)
	return recordedFieldbusRecord{raw: raw, sequence: f.Sequence, offset: offset}
}

type batteryLinkFixture struct {
	Primary, Peer                       json.RawMessage
	Initial, Replacement, Late, Sibling batteryLinkFrame
	SiblingNext                         batteryLinkFrame `json:"sibling_next"`
	NativeMember                        string           `json:"native_member"`
	Profile                             string
	PrimaryPack                         string `json:"primary_pack"`
	ConflictingInterface                string `json:"conflicting_interface"`
}

type batteryLinkRun struct {
	ctx                         context.Context
	fixture                     batteryLinkFixture
	host                        *gatewayHost
	sidecars                    *managedSidecars
	surface                     managedReplaySurface
	primary, peer               life.Ref
	input, sibling, replacement *recordedFieldbusInput
	sources                     *recordedFieldbusSources
	origin                      time.Time
}

const (
	batteryLinkPrimaryInterface = "replay-link-a"
	batteryLinkPeerInterface    = "replay-link-b"
)

func startBatteryLink(t *testing.T, collide, failReplacement bool) *batteryLinkRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	t.Cleanup(cancel)
	f := &batteryLinkRun{ctx: ctx, origin: time.Now().Add(-time.Millisecond)}
	raw, err := os.ReadFile("testdata/offline_acceptance/battery_link.json")
	if err != nil {
		t.Fatal(err)
	}
	linkDecode(t, raw, &f.fixture)
	var primary, peer gatewayHostInstance
	linkDecode(t, f.fixture.Primary, &primary)
	linkDecode(t, f.fixture.Peer, &peer)
	f.primary, f.peer = hostInstanceRef(primary), hostInstanceRef(peer)
	// The driver declares the first source through its own configured input.
	fieldbus, err := json.Marshal([]any{map[string]any{"interface": batteryLinkPrimaryInterface, "options": primary.Options}})
	if err != nil {
		t.Fatal(err)
	}
	declarations := []any{f.fixture.Peer}
	if collide {
		// The same source identity enters through the other declaration path
		// with a distinct receiver. Managed admission must refuse it.
		declarations = append(declarations, map[string]any{
			"kind": primary.Kind, "instance": primary.Instance,
			"transport": map[string]string{"interface": f.fixture.ConflictingInterface}, "options": primary.Options,
		})
	}
	declared, err := json.Marshal(declarations)
	if err != nil {
		t.Fatal(err)
	}
	cfg, fs := parseGatewayFlagSet(t, "-fieldbus-instances="+string(fieldbus), "-host-instances="+string(declared))
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	hub := newTestSemanticHub(t)
	f.sidecars = prepareManagedSidecars(ctx, cfg, hub, rctlGUID, nil)
	replacementIndex := 9
	if failReplacement {
		replacementIndex = 99
	}
	f.input, f.sibling, f.replacement = newRecordedFieldbusInput(9), newRecordedFieldbusInput(11), newRecordedFieldbusInput(replacementIndex)
	f.sources = &recordedFieldbusSources{inputs: map[string][]*recordedFieldbusInput{
		batteryLinkPrimaryInterface: {f.input, f.replacement}, batteryLinkPeerInterface: {f.sibling},
	}, opens: map[string]int{}}
	f.host = startRecordedFieldbusHost(t, ctx, f.sidecars.hostInstances, f.primary.Driver, f.origin, f.sources)
	bindGatewayComposedSurfaces(f.host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	builder, broadcast := composedSurfaceHTTPParts()
	query, snapshot, subscription, server, err := newHTTPControlPlaneSemanticHandlers(builder, broadcast,
		newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: hub}))
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), nil,
		query, snapshot, subscription, server)
	f.surface = managedReplaySurface{t: t, mux: mux}
	waitForGatewayHostState(t, ctx, f.host, f.peer, life.ObservedRunning)
	waitRecordedFieldbusEvent(t, ctx, f.sibling.waiting, "sibling first receive")
	waitForGatewayHostState(t, ctx, f.host, f.primary, life.ObservedRunning)
	waitRecordedFieldbusEvent(t, ctx, f.input.waiting, "primary first receive")
	return f
}

func linkDecode(t *testing.T, raw []byte, target any) {
	t.Helper()
	if err := json.Unmarshal(raw, target); err != nil {
		t.Fatalf("decode: %v: %s", err, raw)
	}
}

func (f *batteryLinkRun) deliver(t *testing.T, input *recordedFieldbusInput, frame batteryLinkFrame) time.Time {
	t.Helper()
	time.Sleep(time.Millisecond)
	at := time.Now()
	input.deliver(t, f.ctx, frame.record(t, at.Sub(f.origin)))
	return at
}

func (f *batteryLinkRun) assertOpens(t *testing.T, primary int) {
	t.Helper()
	f.sources.mu.Lock()
	defer f.sources.mu.Unlock()
	want := map[string]int{batteryLinkPeerInterface: 1}
	want[batteryLinkPrimaryInterface] = primary
	if !maps.Equal(f.sources.opens, want) {
		t.Fatalf("receiver opens = %v, want %v", f.sources.opens, want)
	}
}

func (f *batteryLinkRun) nativeKeys(t *testing.T, ref life.Ref) map[string]managedReplayMemberKey {
	t.Helper()
	data, failed := f.surface.call("driver_namespaces_list", map[string]any{})
	var roster struct {
		Root string
	}
	linkDecode(t, data, &roster)
	if failed || roster.Root == "" {
		t.Fatalf("native roster: %s", data)
	}
	keys := map[string]managedReplayMemberKey{}
	queue := []string{roster.Root}
	seen := map[string]bool{}
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		if seen[node] {
			continue
		}
		seen[node] = true
		members, ok := f.surface.list(string(ref.Driver), string(ref.Instance), node)
		if !ok {
			continue
		}
		for _, member := range members {
			if member.Kind == "node" {
				queue = append(queue, member.Node)
			}
			if member.Kind == "attribute" && member.Key != nil {
				keys[member.Key.Local] = *member.Key
			}
		}
	}
	return keys
}

type batteryLinkReading struct {
	Value          *string
	Unit, Validity string
	ReceivedAt     string `json:"received_at"`
}

func (f *batteryLinkRun) native(t *testing.T, key managedReplayMemberKey) batteryLinkReading {
	t.Helper()
	raw, failed := f.surface.call("driver_member_get", map[string]any{"key": key})
	if failed {
		t.Fatalf("native read %s: %s", key.Local, raw)
	}
	var member struct{ Value tree.Value }
	linkDecode(t, raw, &member)
	var reading batteryLinkReading
	linkDecode(t, member.Value.Encoded, &reading)
	return reading
}

func (f *batteryLinkRun) snapshot(t *testing.T, ref life.Ref, graphql bool) semanticview.Asset {
	t.Helper()
	id := gatewayInstanceAsset(ref.Driver, ref.Instance)
	if graphql {
		view := (hostedSurface{ctx: f.ctx, query: f.surface.mux}).snapshot(t, id)
		if len(view.Assets) != 1 || view.Assets[0].AssetID != id {
			t.Fatalf("GraphQL asset %s: %+v", id, view.Assets)
		}
		return view.Assets[0]
	}
	return wallConnectorSnapshot(t, f.surface, id)
}

func (f *batteryLinkRun) status(t *testing.T, ref life.Ref) life.Status {
	t.Helper()
	status, err := f.host.site.Snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	return status
}

func (f *batteryLinkRun) change(t *testing.T, method life.Method, state life.ObservedState) life.Status {
	t.Helper()
	requireRecoveryFixtureDecision(t, f.ctx, f.host.site, f.primary, method, f.status(t, f.primary).DesiredRevision)
	return waitForGatewayHostState(t, f.ctx, f.host, f.primary, state)
}

func (f *batteryLinkRun) closed(t *testing.T, input *recordedFieldbusInput) {
	t.Helper()
	waitRecordedFieldbusEvent(t, f.ctx, input.canceled, "receive cancellation")
	waitRecordedFieldbusEvent(t, f.ctx, input.closed, "receiver close")
	if input.closes.Load() != 1 {
		t.Fatalf("receiver %d closed %d times", input.index, input.closes.Load())
	}
}

func (f *batteryLinkRun) unavailable(t *testing.T, ref life.Ref) {
	t.Helper()
	asset := f.snapshot(t, ref, false)
	if asset.Snapshot == nil || len(asset.Snapshot.Facts) != 0 || len(asset.Snapshot.Sources) != 1 || asset.Snapshot.Sources[0].State != "retired" {
		t.Fatalf("inactive instance %v did not retract the live publication: %+v", ref, asset)
	}
	for local, key := range f.nativeKeys(t, ref) {
		if !strings.HasPrefix(local, f.fixture.NativeMember+".") {
			continue
		}
		raw, failed := f.surface.call("driver_member_get", map[string]any{"key": key})
		if failed {
			continue
		}
		var member struct{ Value tree.Value }
		linkDecode(t, raw, &member)
		if member.Value.Status == tree.StatusLiveOnly {
			t.Fatalf("inactive instance %v still serves live native member %s", ref, local)
		}
	}

}

func (f *batteryLinkRun) assertNative(t *testing.T, ref life.Ref, value, unit, validity string, at time.Time) {
	t.Helper()
	suffix := ".02"
	if ref == f.peer {
		suffix = ".03"
	}
	key, ok := f.nativeKeys(t, ref)[f.fixture.NativeMember+suffix]
	if !ok || key.Instance != string(ref.Instance) || key.Namespace != string(ref.Driver) {
		t.Fatalf("missing scoped native member %q for %v: %+v", f.fixture.NativeMember, ref, key)
	}
	got := f.native(t, key)
	if got.Value == nil || *got.Value != value || got.Unit != unit || got.Validity != validity ||
		got.ReceivedAt != strconv.FormatInt(at.Sub(f.origin).Nanoseconds(), 10) {
		t.Fatalf("%v native observation: %+v, expected %s %s (%s) at %v", ref, got, value, unit, validity, at)
	}
}

func (f *batteryLinkRun) assertNativeScope(t *testing.T) {
	t.Helper()
	primary := f.nativeKeys(t, f.primary)[f.fixture.NativeMember+".02"]
	peer := f.nativeKeys(t, f.peer)[f.fixture.NativeMember+".03"]
	wrongNamespace, wrongInstance, wrongNode, wrongMember := primary, primary, primary, primary
	wrongNamespace.Namespace = "absent"
	wrongInstance.Instance = peer.Instance
	wrongNode.Node = peer.Node
	wrongMember.Local = peer.Local
	for _, key := range []managedReplayMemberKey{wrongNamespace, wrongInstance, wrongNode, wrongMember} {
		if raw, failed := f.surface.call("driver_member_get", map[string]any{"key": key}); !failed {
			t.Fatalf("native read accepted a mismatched scope %+v: %s", key, raw)
		}
	}
}

func (f *batteryLinkRun) assertTraffic(t *testing.T, ref life.Ref, received string) {
	t.Helper()
	keys := f.nativeKeys(t, ref)
	for local, want := range map[string]string{"diagnostic.received": received, "diagnostic.skipped": "0"} {
		key, ok := keys[local]
		if !ok {
			t.Fatalf("%v missing %s", ref, local)
		}
		got := f.native(t, key)
		if got.Value == nil || *got.Value != want || got.Unit != "native.count" {
			t.Fatalf("%v %s: %+v, want %s", ref, local, got, want)
		}
	}
}

// A complete observation is the three rows of the supplied measurement record.
func (f *batteryLinkRun) assertObservation(t *testing.T, asset semanticview.Asset, pack, remaining, cycles string, at time.Time, generation uint64) semreg.SourceEpochID {
	t.Helper()
	snapshot := asset.Snapshot
	if snapshot == nil || asset.UnavailableReason != "" || len(snapshot.Sources) != 1 {
		t.Fatalf("missing or ambiguous publication for %s: %+v", asset.AssetID, asset)
	}
	source := snapshot.Sources[0]
	expectedSource := semreg.SourceID("source:" + strings.TrimPrefix(string(asset.AssetID), "asset:"))
	if source.SourceID != expectedSource || source.ProtocolID != "protocol.can" || string(source.ProfileID) != f.fixture.Profile || source.State != "current" {
		t.Fatalf("unexpected source for %s: %+v", asset.AssetID, source)
	}
	if len(snapshot.Resources) != 1 || string(snapshot.Resources[0].ResourceID) != pack || snapshot.Resources[0].Kind != "resource.battery_pack" {
		t.Fatalf("unexpected resource for %s: %+v", asset.AssetID, snapshot.Resources)
	}
	want := map[semreg.DefinitionID]struct {
		quantity  semreg.Quantity
		promotion semreg.Promotion
	}{
		"storage.capacity.full_charge": {semreg.Quantity{Number: semreg.Decimal{Coefficient: "98"}, Unit: "unit.ampere_hour"}, semreg.PromotionUnpromoted},
		"storage.capacity.remaining":   {semreg.Quantity{Number: semreg.Decimal{Coefficient: remaining, Exponent10: -1}, Unit: "unit.ampere_hour"}, semreg.PromotionUnpromoted},
		"storage.state.cycle_count":    {semreg.Quantity{Number: semreg.Decimal{Coefficient: cycles, Exponent10: -1}, Unit: "unit.one"}, semreg.PromotionPromoted},
	}
	for _, envelope := range snapshot.Facts {
		expected, ok := want[envelope.Key.FactID]
		dimensions := envelope.Key.Dimensions
		if !ok || len(envelope.Candidates) != 1 || len(dimensions) != 1 || dimensions[0].ID != "storage.dimension.pack" ||
			dimensions[0].Value.Text == nil || *dimensions[0].Value.Text != pack {
			t.Fatalf("unexpected or duplicated LINK fact at %s: %+v", pack, envelope)
		}
		fact := envelope.Candidates[0]
		if fact.Value == nil || fact.Value.Quantity == nil || *fact.Value.Quantity != expected.quantity ||
			fact.Quality.Validity != semreg.ValidityGood || fact.Quality.Availability != semreg.AvailabilityAvailable ||
			fact.Quality.Qualification != semreg.QualificationQualified || fact.Quality.Promotion != expected.promotion ||
			fact.Origin.Kind != semreg.OriginNativeObservation || fact.Origin.SourceID == nil || *fact.Origin.SourceID != expectedSource ||
			fact.SourceEpochID == nil || *fact.SourceEpochID != source.SourceEpochID ||
			fact.DriverGeneration == nil || string(*fact.DriverGeneration) != strconv.FormatUint(generation, 10) ||
			fact.Times.ReceivedAt.ClockID != "clock.utc" || string(fact.Times.ReceivedAt.UnixNanoseconds) != strconv.FormatInt(at.UnixNano(), 10) {
			t.Fatalf("%s expected %+v from %s generation %d at %v, got %+v", envelope.Key.FactID, expected, expectedSource, generation, at, fact)
		}
		delete(want, envelope.Key.FactID)
	}
	if len(want) != 0 {
		t.Fatalf("incomplete measurement for %s: missing %v", pack, want)
	}
	return source.SourceEpochID
}

const batteryLinkPeerPack = "can/battery-link-peer/pack.03"

// The recorded factory has no writer. The receive and open counts also
// delimit every HTTP read from the scripted acquisitions.
func TestComposedBatteryLinkReads(t *testing.T) {
	for _, name := range []string{"native_mcp", "semantic_mcp", "graphql"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startBatteryLink(t, false, false)
				primary := f.deliver(t, f.input, f.fixture.Initial)
				peer := f.deliver(t, f.sibling, f.fixture.Sibling)
				f.assertTraffic(t, f.primary, "1")
				f.assertTraffic(t, f.peer, "1")
				if name == "native_mcp" {
					f.assertNative(t, f.primary, "601e-1", "Ah", "good", primary)
					f.assertNative(t, f.peer, "586e-1", "Ah", "good", peer)
					f.assertNativeScope(t)
				} else {
					graphql := name == "graphql"
					f.assertObservation(t, f.snapshot(t, f.primary, graphql), f.fixture.PrimaryPack, "601", "25", primary, 1)
					f.assertObservation(t, f.snapshot(t, f.peer, graphql), batteryLinkPeerPack, "586", "28", peer, 1)
				}
				f.assertTraffic(t, f.primary, "1")
				f.assertTraffic(t, f.peer, "1")
				f.assertOpens(t, 1)
			})
		})
	}
}

func TestComposedBatteryLinkLifecycle(t *testing.T) {
	t.Run("normal", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatteryLink(t, false, false)
			at := f.deliver(t, f.input, f.fixture.Initial)
			f.assertObservation(t, f.snapshot(t, f.primary, false), f.fixture.PrimaryPack, "601", "25", at, 1)
			f.assertTraffic(t, f.primary, "1")
			f.assertOpens(t, 1)
		})
	})
	t.Run("degraded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatteryLink(t, false, false)
			at := f.deliver(t, f.input, f.fixture.Initial)
			original := f.snapshot(t, f.primary, false)
			f.assertObservation(t, original, f.fixture.PrimaryPack, "601", "25", at, 1)
			time.Sleep(time.Until(at.Add(4*time.Second + 2*time.Nanosecond)))
			expired := f.snapshot(t, f.primary, false)
			if expired.Snapshot == nil || !reflect.DeepEqual(original.Snapshot.Facts, expired.Snapshot.Facts) || expired.Projection == nil {
				t.Fatalf("freshness changed the retained observations or omitted disposition: %+v", expired)
			}
			for _, row := range expired.Projection.Dispositions {
				if row.ItemID == "storage.capacity.remaining" && row.Outcome == "withheld" && row.Reason != nil &&
					*row.Reason == "semantic.read.reason.fact_unavailable" {
					f.assertTraffic(t, f.primary, "1")
					f.assertOpens(t, 1)
					return
				}
			}
			t.Fatalf("expired observation was not explicitly withheld: %+v", expired.Projection.Dispositions)
		})
	})
	for _, name := range []string{"reset", "stale_generation"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startBatteryLink(t, false, false)
				primary := f.deliver(t, f.input, f.fixture.Initial)
				peer := f.deliver(t, f.sibling, f.fixture.Sibling)
				before := f.status(t, f.primary)
				peerBefore := f.status(t, f.peer)
				epoch := f.assertObservation(t, f.snapshot(t, f.primary, false), f.fixture.PrimaryPack, "601", "25", primary, 1)
				f.assertObservation(t, f.snapshot(t, f.peer, false), batteryLinkPeerPack, "586", "28", peer, 1)
				requireRecoveryFixtureDecision(t, f.ctx, f.host.site, f.primary, life.MethodRestart, before.DesiredRevision)
				f.closed(t, f.input)
				waitRecordedFieldbusEvent(t, f.ctx, f.replacement.waiting, "replacement first receive")
				after := waitForGatewayHostState(t, f.ctx, f.host, f.primary, life.ObservedRunning)
				f.assertOpens(t, 2)
				if after.Epoch == before.Epoch || after.Generation == 0 {
					t.Fatalf("restart did not establish a fresh lifecycle: %+v -> %+v", before, after)
				}
				fresh := f.deliver(t, f.replacement, f.fixture.Replacement)
				freshEpoch := f.assertObservation(t, f.snapshot(t, f.primary, false), f.fixture.PrimaryPack, "618", "26", fresh, uint64(after.Generation))
				if freshEpoch == epoch || !fresh.After(primary) {
					t.Fatalf("restart retained the old epoch or time: %s %v", freshEpoch, fresh)
				}
				if name == "stale_generation" {
					f.input.enqueue(t, f.ctx, f.fixture.Late.record(t, time.Since(f.origin)))
					synctest.Wait()
					if len(f.input.records) != 1 {
						t.Fatal("retired receive loop consumed the late input")
					}
					f.assertObservation(t, f.snapshot(t, f.primary, true), f.fixture.PrimaryPack, "618", "26", fresh, uint64(after.Generation))
					f.assertNative(t, f.primary, "618e-1", "Ah", "good", fresh)
				}
				f.assertTraffic(t, f.primary, "1")
				f.assertObservation(t, f.snapshot(t, f.peer, false), batteryLinkPeerPack, "586", "28", peer, 1)
				if got := f.status(t, f.peer); got.Generation != peerBefore.Generation || got.Epoch != peerBefore.Epoch ||
					got.ObservedState != life.ObservedRunning || f.sibling.closes.Load() != 0 {
					t.Fatalf("restart affected sibling: %+v -> %+v", peerBefore, got)
				}
				f.assertOpens(t, 2)
			})
		})
	}
	t.Run("partial_failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatteryLink(t, false, true)
			at := f.deliver(t, f.input, f.fixture.Initial)
			f.assertObservation(t, f.snapshot(t, f.primary, false), f.fixture.PrimaryPack, "601", "25", at, 1)
			peer := f.deliver(t, f.sibling, f.fixture.Sibling)
			f.assertObservation(t, f.snapshot(t, f.peer, false), batteryLinkPeerPack, "586", "28", peer, 1)
			failed := f.change(t, life.MethodRestart, life.ObservedFailed)
			f.closed(t, f.input)
			waitRecordedFieldbusEvent(t, f.ctx, f.replacement.closed, "rejected receiver close")
			if failed.Reason != life.ReasonInternalError || f.replacement.closes.Load() != 1 {
				t.Fatalf("replacement did not report and close its mismatched receiver: %+v", failed)
			}
			f.unavailable(t, f.primary)
			peer = f.deliver(t, f.sibling, f.fixture.SiblingNext)
			f.assertObservation(t, f.snapshot(t, f.peer, true), batteryLinkPeerPack, "587", "29", peer, 1)
			f.assertTraffic(t, f.peer, "2")
			f.assertOpens(t, 2)
		})
	})
	t.Run("identity_conflict", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatteryLink(t, true, false)
			id := declaredHostStatusID(f.primary)
			entry := (&managedSidecarBindings{sidecars: f.sidecars}).entry(id)
			var refusal *managedSidecarStartError
			if entry == nil || !errors.As(entry.withheld, &refusal) || refusal.reason != drivermanager.ReasonConfigInvalid || refusal.cause != "the kind and instance pair is already configured" || entry.runtime != nil {
				t.Fatalf("conflicting fieldbus source lacks a managed refusal: %v", refusal)
			}
			at := f.deliver(t, f.input, f.fixture.Initial)
			f.assertObservation(t, f.snapshot(t, f.primary, false), f.fixture.PrimaryPack, "601", "25", at, 1)
			f.assertTraffic(t, f.primary, "1")
			peer := f.deliver(t, f.sibling, f.fixture.Sibling)
			f.assertObservation(t, f.snapshot(t, f.peer, false), batteryLinkPeerPack, "586", "28", peer, 1)
			f.assertTraffic(t, f.peer, "1")
			f.assertOpens(t, 1)
		})
	})
	t.Run("cleanup", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatteryLink(t, false, false)
			at := f.deliver(t, f.input, f.fixture.Initial)
			f.assertObservation(t, f.snapshot(t, f.primary, false), f.fixture.PrimaryPack, "601", "25", at, 1)
			peer := f.deliver(t, f.sibling, f.fixture.Sibling)
			f.assertObservation(t, f.snapshot(t, f.peer, false), batteryLinkPeerPack, "586", "28", peer, 1)
			f.change(t, life.MethodStop, life.ObservedStopped)
			f.closed(t, f.input)
			f.unavailable(t, f.primary)
			peer = f.deliver(t, f.sibling, f.fixture.SiblingNext)
			f.assertObservation(t, f.snapshot(t, f.peer, false), batteryLinkPeerPack, "587", "29", peer, 1)
			f.assertTraffic(t, f.peer, "2")
			if f.sibling.closes.Load() != 0 {
				t.Fatal("stopping the primary closed its sibling")
			}
			f.assertOpens(t, 1)
		})
	})
}
