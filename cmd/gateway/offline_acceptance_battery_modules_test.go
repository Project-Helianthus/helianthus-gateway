package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/big"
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
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

type batteryModuleSample struct {
	Identifier   uint32
	Payload      string
	Native       string
	Ratio        string
	Sequence     uint64
	OffsetMillis int64 `json:"offset_ms"`
}

func (s batteryModuleSample) record(t *testing.T) recordedFieldbusRecord {
	t.Helper()
	payload, err := hex.DecodeString(s.Payload)
	if err != nil || len(payload) != 8 {
		t.Fatalf("invalid sample payload %q: %v", s.Payload, err)
	}
	raw := make([]byte, 16)
	binary.NativeEndian.PutUint32(raw, s.Identifier)
	raw[4] = byte(len(payload))
	copy(raw[8:], payload)
	return recordedFieldbusRecord{raw: raw, sequence: s.Sequence, offset: time.Duration(s.OffsetMillis) * time.Millisecond}
}

type batteryModulesFixture struct {
	Primary, Peer, Conflict string
	NativeTemperature       string `json:"native_temperature"`
	NativeSOC               string `json:"native_soc"`
	ResourcePrefix          string `json:"resource_prefix"`
	EvidenceKind            string `json:"evidence_kind"`
	Samples                 map[string]batteryModuleSample

	origin           time.Time
	maxAge           time.Duration
	primary, sibling life.Ref
	input, peer      *recordedFieldbusInput
	next             *recordedFieldbusInput
	sources          *recordedFieldbusSources
	host             *gatewayHost
	sidecars         *managedSidecars
	surface          managedReplaySurface
	ctx              context.Context
}

func startBatteryModules(t *testing.T, refuseReopen, conflict bool) *batteryModulesFixture {
	t.Helper()
	f := &batteryModulesFixture{origin: time.Now().Add(-500 * time.Millisecond)}
	raw, err := os.ReadFile("testdata/offline_acceptance/battery_modules.json")
	if err != nil {
		t.Fatal(err)
	}
	batterySerialDecode(t, raw, f)
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	t.Cleanup(cancel)
	f.ctx = ctx
	config := referenceFieldbusInstance(t)
	f.primary = hostInstanceRef(config)
	var options struct {
		CacheAge time.Duration `json:"cache_age"`
	}
	batterySerialDecode(t, config.Options, &options)
	f.maxAge = options.CacheAge
	var configuredTransport struct{ Interface string }
	batterySerialDecode(t, config.Transport, &configuredTransport)
	if configuredTransport.Interface != f.Primary || f.maxAge <= 0 {
		t.Fatalf("unexpected configured transport or freshness: %+v / %s", configuredTransport, f.maxAge)
	}
	peer, duplicate := config, config
	peer.Instance, peer.Transport = "module-sibling", json.RawMessage(fmt.Sprintf(`{"interface":%q}`, f.Peer))
	duplicate.Transport = json.RawMessage(fmt.Sprintf(`{"interface":%q}`, f.Conflict))
	f.sibling = hostInstanceRef(peer)
	declare := func(instance gatewayHostInstance) string {
		return fmt.Sprintf(`{"kind":%q,"instance":%q,"transport":%s,"options":%s}`,
			instance.Kind, instance.Instance, instance.Transport, instance.Options)
	}
	declarations := declare(peer)
	if conflict {
		declarations += "," + declare(duplicate)
	}
	cfg, fs := parseGatewayFlagSet(t, append(familyFlagArgs(t, "v104"), "-host-instances=["+declarations+"]")...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	hub := newTestSemanticHub(t)
	f.sidecars = prepareManagedSidecars(ctx, cfg, hub, rctlGUID, nil, nil)
	f.input, f.peer, f.next = newRecordedFieldbusInput(7), newRecordedFieldbusInput(11), newRecordedFieldbusInput(7)
	f.sources = &recordedFieldbusSources{
		inputs: map[string][]*recordedFieldbusInput{f.Peer: {f.peer}},
		opens:  make(map[string]int),
	}
	f.sources.inputs[f.Primary] = []*recordedFieldbusInput{f.input}
	if !refuseReopen {
		f.sources.inputs[f.Primary] = append(f.sources.inputs[f.Primary], f.next)
	}
	f.host = startRecordedFieldbusHost(t, ctx, f.sidecars.hostInstances, f.primary.Driver, f.origin, f.sources)
	bindGatewayComposedSurfaces(f.host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	builder, broadcast := composedSurfaceHTTPParts()
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	providers, err := newHTTPControlPlaneProviders(cfg, builder, broadcast, nil, nil, nil, nil, nil,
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
	waitForGatewayHostState(t, ctx, f.host, f.primary, life.ObservedRunning)
	waitRecordedFieldbusEvent(t, ctx, f.input.waiting, "primary receive")
	waitForGatewayHostState(t, ctx, f.host, f.sibling, life.ObservedRunning)
	waitRecordedFieldbusEvent(t, ctx, f.peer.waiting, "sibling receive")
	return f
}

func (f *batteryModulesFixture) deliver(t *testing.T, input *recordedFieldbusInput, sample string) batteryModuleSample {
	t.Helper()
	reading, ok := f.Samples[sample]
	if !ok {
		t.Fatalf("no sample %q", sample)
	}
	input.deliver(t, f.ctx, reading.record(t))
	return reading
}

func moduleIdentitySuffix(ref life.Ref) string {
	key, _ := json.Marshal([2]string{string(ref.Driver), string(ref.Instance)})
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:8])
}

func moduleAsset(ref life.Ref) semreg.AssetID {
	return semreg.AssetID("asset:instance:" + moduleIdentitySuffix(ref))
}

func (f *batteryModulesFixture) snapshot(t *testing.T, ref life.Ref) semanticview.Asset {
	t.Helper()
	id := moduleAsset(ref)
	data, failed := f.surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{id}})
	if failed {
		t.Fatalf("semantic MCP request failed: %s", data)
	}
	var view semanticview.View
	batterySerialDecode(t, data, &view)
	return requireModuleAsset(t, view, id)
}

func requireModuleAsset(t *testing.T, view semanticview.View, id semreg.AssetID) semanticview.Asset {
	t.Helper()
	if len(view.Assets) != 1 || view.Assets[0].AssetID != id {
		t.Fatalf("expected exactly asset %s, got %+v", id, view.Assets)
	}
	return view.Assets[0]
}

func (f *batteryModulesFixture) member(t *testing.T, ref life.Ref, local string) managedReplayMemberKey {
	t.Helper()
	raw, failed := f.surface.call("driver_namespaces_list", map[string]any{})
	var roster struct {
		Root       string
		Namespaces []struct {
			Owner, Namespace string
			Instances        []string
		}
	}
	if failed {
		t.Fatalf("discover native namespace: %s", raw)
	}
	batterySerialDecode(t, raw, &roster)
	for _, entry := range roster.Namespaces {
		if entry.Owner != string(ref.Driver) || !slices.Contains(entry.Instances, string(ref.Instance)) {
			continue
		}
		queue := []string{roster.Root}
		seen := map[string]bool{roster.Root: true}
		for len(queue) > 0 {
			members, ok := f.surface.list(entry.Namespace, string(ref.Instance), queue[0])
			if !ok {
				t.Fatalf("read native inventory at %s", queue[0])
			}
			queue = queue[1:]
			for _, m := range members {
				switch {
				case m.Kind == "attribute" && m.Key != nil && m.Key.Local == local:
					return *m.Key
				case m.Kind == "node" && m.Node != "" && !seen[m.Node]:
					seen[m.Node] = true
					queue = append(queue, m.Node)
				}
			}
		}
	}
	t.Fatalf("missing attribute %s for %v", local, ref)
	return managedReplayMemberKey{}
}

func (f *batteryModulesFixture) read(t *testing.T, key managedReplayMemberKey, ref life.Ref, out any) {
	t.Helper()
	data, failed := f.surface.call("driver_member_get", map[string]any{"key": key})
	if failed {
		t.Fatalf("native MCP read %s: %s", key.Local, data)
	}
	var member struct {
		Descriptor tree.Descriptor
		Value      tree.Value
	}
	batterySerialDecode(t, data, &member)
	if string(member.Descriptor.Namespace) != key.Namespace || member.Descriptor.Instance.Driver != ref.Driver ||
		member.Descriptor.Instance.Instance != ref.Instance ||
		member.Descriptor.Local != key.Local || member.Value.Ref != member.Descriptor.Ref {
		t.Fatalf("incorrect native identity for %+v: %+v", key, member.Descriptor)
	}
	batterySerialDecode(t, member.Value.Encoded, out)
}

func (f *batteryModulesFixture) requireNative(t *testing.T, ref life.Ref, sample batteryModuleSample) managedReplayMemberKey {
	t.Helper()
	return f.requireNativeReading(t, ref, sample, f.NativeSOC, sample.Native, "native.percent")
}

func (f *batteryModulesFixture) requireNativeReading(t *testing.T, ref life.Ref, sample batteryModuleSample, local, expected, unit string) managedReplayMemberKey {
	t.Helper()
	key := f.member(t, ref, local)
	var got struct {
		Value, Unit, Validity string
		ReceivedAt            string `json:"received_at"`
	}
	f.read(t, key, ref, &got)
	value, ok := new(big.Rat).SetString(got.Value)
	if !ok || value.RatString() != expected || got.Unit != unit || got.Validity != "good" ||
		got.ReceivedAt != strconv.FormatInt(sample.record(t).offset.Nanoseconds(), 10) {
		t.Fatalf("native reading %s for %v = %+v, want %s %s at %d ms", local, ref, got, expected, unit, sample.OffsetMillis)
	}
	return key
}

func (f *batteryModulesFixture) requireEvidence(t *testing.T, ref life.Ref, name string, sample batteryModuleSample) {
	t.Helper()
	var docs []struct {
		Interface, Sequence string
		Identifier          uint32
		Data                []int
	}
	f.read(t, f.member(t, ref, "raw.documents"), ref, &docs)
	want := sample.record(t)
	if len(docs) != 1 || docs[0].Interface != name || docs[0].Sequence != strconv.FormatUint(want.sequence, 10) ||
		docs[0].Identifier != sample.Identifier || !slices.EqualFunc(docs[0].Data, want.raw[8:], func(a int, b byte) bool { return a == int(b) }) {
		t.Fatalf("admitted evidence for %v = %+v", ref, docs)
	}
}

func (f *batteryModulesFixture) requirePublication(t *testing.T, asset semanticview.Asset, ref life.Ref, sample batteryModuleSample, complete bool) semreg.FactCandidate {
	t.Helper()
	if asset.UnavailableReason != "" || asset.Snapshot == nil || asset.Evaluation == nil {
		t.Fatalf("%s publication unavailable: %+v", asset.AssetID, asset)
	}
	source := semreg.SourceID("source:instance:" + moduleIdentitySuffix(ref))
	resource := f.ResourcePrefix + string(ref.Instance) + "/battery"
	if asset.Snapshot.AssetID != moduleAsset(ref) ||
		!slices.ContainsFunc(asset.Snapshot.Sources, func(row semreg.SourceDescriptor) bool {
			return row.SourceID == source && row.State == semreg.SourceCurrent && row.ProfileID == semreg.DefinitionID(f.primary.Instance)
		}) || !slices.ContainsFunc(asset.Snapshot.Resources, func(row semreg.Resource) bool {
		return string(row.ResourceID) == resource && row.Kind == "resource.battery_pack"
	}) {
		t.Fatalf("missing current pack source %s or resource %s for %v: sources %+v, resources %+v", source, resource, ref, asset.Snapshot.Sources, asset.Snapshot.Resources)
	}
	want := map[string][2]string{"storage.state.soc": {sample.Ratio, "unit.ratio"}}
	if complete {
		want["storage.pack.voltage"] = [2]string{"50", "unit.volt"}
		want["storage.pack.current"] = [2]string{"-25/2", "unit.ampere"}
		want["storage.pack.power"] = [2]string{"-625", "unit.watt"}
		want["storage.state.soh"] = [2]string{"19/20", "unit.ratio"}
	}
	record := sample.record(t)
	digest := semreg.Digest(fmt.Sprintf("sha256:%x", sha256.Sum256(record.raw)))
	received := semreg.Int64(strconv.FormatInt(f.origin.Add(record.offset).UnixNano(), 10))
	var soc semreg.FactCandidate
	for _, row := range asset.Snapshot.Facts {
		id := string(row.Key.FactID)
		expect, ok := want[id]
		if !ok {
			continue
		}
		if len(row.Candidates) != 1 || len(row.Key.Dimensions) != 1 ||
			row.Key.Dimensions[0].ID != "storage.dimension.pack" || row.Key.Dimensions[0].Value.Text == nil ||
			*row.Key.Dimensions[0].Value.Text != resource {
			t.Fatalf("wrong pack identity or competing candidates for %s: %+v", id, row)
		}
		candidate := row.Candidates[0]
		if candidate.Value == nil || candidate.Value.Quantity == nil {
			t.Fatalf("missing %s quantity: %+v", id, candidate)
		}
		q := candidate.Value.Quantity
		value, ok := new(big.Rat).SetString(string(q.Number.Coefficient) + "e" + strconv.Itoa(int(q.Number.Exponent10)))
		if !ok || value.RatString() != expect[0] || string(q.Unit) != expect[1] {
			t.Fatalf("%s = %+v, want %v", id, q, expect)
		}
		sourceMatches := candidate.Origin.SourceID != nil && *candidate.Origin.SourceID == source
		if id == "storage.pack.power" {
			sourceMatches = candidate.Origin.Kind == semreg.OriginDerived && candidate.Derivation != nil
		}
		if !sourceMatches || candidate.Times.ReceivedAt.UnixNanoseconds != received || candidate.Quality.Validity != semreg.ValidityGood ||
			!slices.ContainsFunc(candidate.Evidence, func(e semreg.EvidenceRef) bool {
				return e.Digest == digest && string(e.Kind) == f.EvidenceKind
			}) || !slices.ContainsFunc(asset.Evaluation.Facts, func(row semreg.EvaluatedFact) bool {
			return row.CandidateID == candidate.CandidateID && row.Freshness == semreg.FreshnessFresh &&
				row.EffectiveAvailability == semreg.AvailabilityAvailable
		}) {
			t.Fatalf("%s lacks fresh evidence from %s at %s: %+v", id, source, received, candidate)
		}
		if id == "storage.state.soc" {
			soc = candidate
		}
		delete(want, id)
	}
	if len(want) != 0 {
		t.Fatalf("%s missing pack facts %v", asset.AssetID, want)
	}
	return soc
}

func (f *batteryModulesFixture) requireOpens(t *testing.T, primaryOpens int, idle ...*recordedFieldbusInput) {
	t.Helper()
	synctest.Wait()
	f.sources.mu.Lock()
	defer f.sources.mu.Unlock()
	if len(f.sources.opens) != 2 || f.sources.opens[f.Primary] != primaryOpens || f.sources.opens[f.Peer] != 1 {
		t.Fatalf("source opens = %v, want %d primary and one sibling", f.sources.opens, primaryOpens)
	}
	for _, input := range idle {
		select {
		case <-input.waiting:
			t.Fatalf("unexpected receive on source %d", input.index)
		default:
		}
	}
}

func TestComposedBatteryModulesReads(t *testing.T) {
	for _, surface := range []string{"native_mcp", "semantic_mcp", "graphql", "normal"} {
		t.Run(surface, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startBatteryModules(t, false, false)
				primary := f.deliver(t, f.input, "initial")
				peer := f.deliver(t, f.peer, "peer")
				switch surface {
				case "native_mcp":
					key := f.requireNative(t, f.primary, primary)
					f.requireNative(t, f.sibling, peer)
					parent, err := tree.ParseNodePath("/" + key.Node)
					if err != nil || len(parent.Devices) == 0 {
						t.Fatalf("native key has no equipment node: %+v, %v", key, err)
					}
					parent.Devices = nil
					mutations := map[string]func(*managedReplayMemberKey){
						"namespace": func(k *managedReplayMemberKey) { k.Namespace = "missing" },
						"instance":  func(k *managedReplayMemberKey) { k.Instance = string(f.sibling.Instance) },
						"node":      func(k *managedReplayMemberKey) { k.Node = strings.TrimPrefix(parent.String(), "/") },
						"local":     func(k *managedReplayMemberKey) { k.Local = "missing" },
					}
					for field, mutate := range mutations {
						wrong := key
						mutate(&wrong)
						if data, failed := f.surface.call("driver_member_get", map[string]any{"key": wrong}); !failed {
							t.Errorf("native key accepted altered %s: %s", field, data)
						}
					}
				case "graphql":
					surface := hostedSurface{ctx: f.ctx, query: f.surface.mux}
					view := surface.snapshot(t, moduleAsset(f.primary))
					f.requirePublication(t, requireModuleAsset(t, view, moduleAsset(f.primary)), f.primary, primary, false)
				case "semantic_mcp":
					f.requirePublication(t, f.snapshot(t, f.primary), f.primary, primary, false)
				case "normal":
					f.requirePublication(t, f.snapshot(t, f.primary), f.primary, primary, true)
					f.requireNativeReading(t, f.primary, primary, f.NativeTemperature, "251", "native.decicelsius")
				}
				f.requireEvidence(t, f.primary, f.Primary, primary)
				f.requireEvidence(t, f.sibling, f.Peer, peer)
				f.requireOpens(t, 1, f.input, f.peer)
			})
		})
	}
}

func (f *batteryModulesFixture) decide(t *testing.T, method life.Method, want life.ObservedState) life.Status {
	t.Helper()
	before, err := f.host.site.Snapshot(f.primary)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, f.ctx, f.host.site, f.primary, method, before.DesiredRevision)
	return waitForGatewayHostState(t, f.ctx, f.host, f.primary, want)
}

func (f *batteryModulesFixture) requireClosed(t *testing.T, input *recordedFieldbusInput) {
	t.Helper()
	waitRecordedFieldbusEvent(t, f.ctx, input.canceled, "receive cancellation")
	waitRecordedFieldbusEvent(t, f.ctx, input.closed, "source close")
	if input.closes.Load() != 1 {
		t.Fatalf("source %d closed %d times", input.index, input.closes.Load())
	}
}

func (f *batteryModulesFixture) requireRetiredPublication(t *testing.T) {
	t.Helper()
	asset := f.snapshot(t, f.primary)
	if asset.Snapshot == nil || asset.Evaluation == nil || len(asset.Snapshot.Facts) != 0 ||
		len(asset.Evaluation.Facts) != 0 || len(asset.Selections) != 0 ||
		len(asset.Snapshot.Sources) != 1 || asset.Snapshot.Sources[0].State != semreg.SourceRetired ||
		slices.ContainsFunc(asset.Snapshot.Bindings, func(row semreg.NativeBinding) bool { return row.State == "current" }) {
		t.Fatalf("stopped generation did not retract the live publication and retain its retired source: %+v", asset)
	}
}

func TestComposedBatteryModulesLifecycle(t *testing.T) {
	t.Run("degraded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatteryModules(t, false, false)
			sample := f.deliver(t, f.input, "initial")
			initial := f.snapshot(t, f.primary)
			charge := f.requirePublication(t, initial, f.primary, sample, false)
			expires := f.origin.Add(sample.record(t).offset + f.maxAge)
			time.Sleep(time.Until(expires))
			stale := f.snapshot(t, f.primary)
			if stale.Snapshot == nil || stale.Evaluation == nil || !reflect.DeepEqual(stale.Snapshot.Facts, initial.Snapshot.Facts) ||
				!slices.ContainsFunc(stale.Evaluation.Facts, func(row semreg.EvaluatedFact) bool {
					return row.CandidateID == charge.CandidateID && row.Freshness == semreg.FreshnessStale &&
						row.EffectiveAvailability == semreg.AvailabilityDegraded
				}) {
				t.Fatalf("configured freshness did not degrade the retained charge: %+v", stale.Evaluation)
			}
			time.Sleep(2 * time.Nanosecond)
			expired := f.snapshot(t, f.primary)
			if expired.Snapshot == nil || expired.Projection == nil ||
				!reflect.DeepEqual(expired.Snapshot.Facts, initial.Snapshot.Facts) {
				t.Fatal("expiration changed retained evidence or omitted its disposition")
			}
			withheld := false
			for _, row := range expired.Projection.Dispositions {
				if row.ItemID == "storage.state.soc" {
					withheld = row.Outcome == "withheld" && row.Reason != nil &&
						*row.Reason == "semantic.read.reason.fact_unavailable"
				}
			}
			if !withheld {
				t.Fatalf("expired charge was not withheld with an explicit reason: %+v", expired.Projection.Dispositions)
			}
			f.requireEvidence(t, f.primary, f.Primary, sample)
			f.requireOpens(t, 1, f.input, f.peer)
		})
	})
	t.Run("partial_failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatteryModules(t, true, false)
			first := f.deliver(t, f.input, "initial")
			f.requirePublication(t, f.snapshot(t, f.primary), f.primary, first, false)
			status := f.decide(t, life.MethodRestart, life.ObservedBackoff)
			f.requireClosed(t, f.input)
			if status.Reason != "RETRY_SCHEDULED" {
				t.Fatalf("failed input has no reason: %+v", status)
			}
			f.requireRetiredPublication(t)
			peer := f.deliver(t, f.peer, "peer")
			f.requirePublication(t, f.snapshot(t, f.sibling), f.sibling, peer, false)
			f.requireEvidence(t, f.sibling, f.Peer, peer)
			f.requireOpens(t, 2, f.input, f.peer)
		})
	})
	for _, condition := range []string{"reset", "stale_generation", "cleanup", "identity_conflict"} {
		t.Run(condition, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startBatteryModules(t, false, condition == "identity_conflict")
				first := f.deliver(t, f.input, "initial")
				peer := f.deliver(t, f.peer, "peer")
				old := f.requirePublication(t, f.snapshot(t, f.primary), f.primary, first, false)
				healthy := f.requirePublication(t, f.snapshot(t, f.sibling), f.sibling, peer, false)
				switch condition {
				case "identity_conflict":
					var refusal *managedSidecarStartError
					for _, entry := range f.sidecars.entries {
						if entry.descriptor.DriverID == declaredHostStatusID(f.primary) {
							errors.As(entry.withheld, &refusal)
						}
					}
					if refusal == nil || refusal.reason != drivermanager.ReasonConfigInvalid ||
						refusal.cause != "the kind and instance pair is already configured" {
						t.Fatalf("duplicate kind and instance has no explicit refusal: %v", refusal)
					}
					original := referenceFieldbusInstance(t)
					differentKind := original
					differentKind.Kind = managedHostKind()
					admitted, refused := configuredHostInstances([]gatewayHostInstance{original}, []gatewayHostInstance{differentKind})
					if len(refused) != 0 || len(admitted) != 1 || hostInstanceRef(admitted[0]) != f.primary {
						t.Fatalf("identity refusal ignored the driver kind: admitted %v, refused %v", admitted, refused)
					}
					f.requireEvidence(t, f.primary, f.Primary, first)
				case "cleanup":
					key := f.requireNative(t, f.primary, first)
					f.decide(t, life.MethodStop, life.ObservedStopped)
					f.requireClosed(t, f.input)
					f.requireRetiredPublication(t)
					data, failed := f.surface.call("driver_member_get", map[string]any{"key": key})
					var retired struct {
						Descriptor tree.Descriptor
						Value      tree.Value
					}
					batterySerialDecode(t, data, &retired)
					if failed || !retired.Descriptor.Withdrawn || retired.Value.Status != tree.StatusUnavailable ||
						len(retired.Value.Encoded) != 0 || retired.Value.ReceivedAt != nil {
						t.Fatalf("retired native member did not return an unavailable value: %s", data)
					}
				default:
					before, err := f.host.site.Snapshot(f.primary)
					if err != nil {
						t.Fatal(err)
					}
					requireRecoveryFixtureDecision(t, f.ctx, f.host.site, f.primary, life.MethodRestart, before.DesiredRevision)
					f.requireClosed(t, f.input)
					waitRecordedFieldbusEvent(t, f.ctx, f.next.waiting, "successor receive")
					after := waitForGatewayHostState(t, f.ctx, f.host, f.primary, life.ObservedRunning)
					if after.Epoch == before.Epoch && after.Generation == before.Generation {
						t.Fatalf("restart reused lifecycle generation %+v", after)
					}
					sample := f.deliver(t, f.next, "successor")
					published := f.snapshot(t, f.primary)
					next := f.requirePublication(t, published, f.primary, sample, true)
					if next.SourceEpochID == nil || old.SourceEpochID == nil || *next.SourceEpochID == *old.SourceEpochID {
						t.Fatalf("fresh publication reused the retired epoch: %v / %v", old.SourceEpochID, next.SourceEpochID)
					}
					if condition == "stale_generation" {
						f.input.enqueue(t, f.ctx, f.Samples["late"].record(t))
						synctest.Wait()
						if len(f.input.records) != 1 {
							t.Fatal("late record was consumed on the closed source")
						}
						served := f.snapshot(t, f.primary)
						f.requirePublication(t, served, f.primary, sample, true)
						if !reflect.DeepEqual(published.Snapshot.Facts, served.Snapshot.Facts) {
							t.Fatal("a late record changed the successor publication")
						}
					}
					f.requireNative(t, f.primary, sample)
					f.requireEvidence(t, f.primary, f.Primary, sample)
					f.requireOpens(t, 2, f.input, f.next, f.peer)
				}
				if got := f.requirePublication(t, f.snapshot(t, f.sibling), f.sibling, peer, false); !reflect.DeepEqual(got, healthy) || f.peer.closes.Load() != 0 {
					t.Fatal("primary lifecycle affected the healthy sibling")
				}
				if condition == "identity_conflict" || condition == "cleanup" {
					f.requireOpens(t, 1, f.input, f.peer)
				}
			})
		})
	}
}
