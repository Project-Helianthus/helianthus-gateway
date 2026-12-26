package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

type wallConnectorSubject struct {
	Driver        driver.DriverKind
	Instance      driver.InstanceKey
	Asset         semreg.AssetID
	Path          string
	StationSlot   string `json:"station_slot"`
	EVSESlot      string `json:"evse_slot"`
	ConnectorSlot string `json:"connector_slot"`
}

type wallConnectorNativeExpectation struct {
	Method, Disposition, Slot, Operation, Field, Payload string
}

type wallConnectorFixtureData struct {
	GatewayFlags        []string        `json:"gateway_flags"`
	EndpointProbeFlags  []string        `json:"endpoint_probe_flags"`
	PrimaryDeclaration  json.RawMessage `json:"primary_declaration"`
	SiblingDeclaration  json.RawMessage `json:"sibling_declaration"`
	ConflictDeclaration json.RawMessage `json:"conflict_declaration"`
	Primary, Sibling    wallConnectorSubject
	Frames              []string
	SuccessorReply      string `json:"successor_reply"`
	InitialAmperes      string `json:"initial_amperes"`
	SuccessorAmperes    string `json:"successor_amperes"`
	Source              wallConnectorSourceExpectation
	Native              wallConnectorNativeExpectation
}

type wallConnectorSourceExpectation struct {
	ProtocolID semreg.DefinitionID `json:"protocol_id"`
	ProfileID  semreg.DefinitionID `json:"profile_id"`
	State      semreg.SourceState
}

type wallConnectorWire struct {
	t                 *testing.T
	endpoint          reflect.Type
	config            map[string][][]byte
	streams           map[string][]*wallConnectorStream
	attempts          map[string]int
	delayFirstReplyTo string
	mu                sync.Mutex
}

type wallConnectorStream struct {
	mu           sync.Mutex
	started      time.Time
	ready        chan struct{}
	closed       chan struct{}
	closeOnce    sync.Once
	pending      []byte
	replies      map[string][]byte
	requests     []string
	unknown      []string
	readBytes    int
	delayReplyTo string
	heldReply    []byte
}

func (s *wallConnectorStream) RTUOffset() time.Duration { return time.Since(s.started) }

func (s *wallConnectorStream) ReadRTUByte(ctx context.Context) (byte, time.Duration, error) {
	for {
		s.mu.Lock()
		if len(s.pending) > 0 {
			b := s.pending[0]
			s.pending = s.pending[1:]
			s.readBytes++
			s.mu.Unlock()
			return b, s.RTUOffset(), nil
		}
		s.mu.Unlock()
		select {
		case <-s.ready:
		case <-s.closed:
			return 0, s.RTUOffset(), io.ErrClosedPipe
		case <-ctx.Done():
			return 0, s.RTUOffset(), ctx.Err()
		}
	}
}

func (s *wallConnectorStream) WriteRTU(_ context.Context, frame []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := hex.EncodeToString(frame)
	s.requests = append(s.requests, key)
	reply, known := s.replies[key]
	if !known {
		s.unknown = append(s.unknown, key)
		return 0, errors.New("unexpected synthetic serial request")
	}
	if key == s.delayReplyTo {
		s.heldReply = reply
		s.delayReplyTo = ""
		return len(frame), nil
	}
	s.queueReply(reply)
	return len(frame), nil
}

// queueReply presents bytes on this line. The caller holds s.mu.
func (s *wallConnectorStream) queueReply(reply []byte) {
	s.pending = append(s.pending, reply...)
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

func (s *wallConnectorStream) releaseHeldReply(t *testing.T, want []byte) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !bytes.Equal(s.heldReply, want) {
		t.Fatal("the predecessor did not retain the requested allocation reply")
	}
	s.queueReply(s.heldReply)
	s.heldReply = nil
}

func (s *wallConnectorStream) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return nil
}

type wallConnectorFactory struct {
	driver.Factory
	wire *wallConnectorWire
}

func (f wallConnectorFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := f.Factory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	open, ok := serialOpener(instance)
	if !ok {
		return nil, errors.New("configured wall connector has no serial opener")
	}
	opener := open.Type()
	open.Set(reflect.MakeFunc(opener, func(args []reflect.Value) []reflect.Value {
		config := args[0]
		path := config.FieldByName("Serial").FieldByName("Path").String()
		wire := f.wire
		wire.mu.Lock()
		defer wire.mu.Unlock()
		wire.attempts[path]++
		frames, ok := wire.config[path]
		if !ok {
			wire.t.Errorf("no configured synthetic line for %q", path)
			return []reflect.Value{reflect.Zero(opener.Out(0)), reflect.ValueOf(errors.New("synthetic serial open refused")).Convert(opener.Out(1))}
		}
		if frames == nil {
			return []reflect.Value{reflect.Zero(opener.Out(0)), reflect.ValueOf(errors.New("synthetic serial line unavailable")).Convert(opener.Out(1))}
		}
		stream := &wallConnectorStream{started: time.Now(), pending: slices.Clone(frames[0]),
			ready: make(chan struct{}, 1), closed: make(chan struct{}), replies: make(map[string][]byte)}
		if wire.attempts[path] == 1 {
			stream.delayReplyTo = wire.delayFirstReplyTo
		}
		for index := 1; index < len(frames); index += 2 {
			stream.replies[hex.EncodeToString(frames[index])] = frames[index+1]
		}
		wire.streams[path] = append(wire.streams[path], stream)
		endpoint := reflect.New(wire.endpoint.Elem())
		for name, value := range map[string]reflect.Value{
			"endpoint": config.FieldByName("Endpoint"), "stream": reflect.ValueOf(stream),
			"timing": config.FieldByName("Timing"), "timeout": config.FieldByName("ResponseTimeout"),
			"generation": reflect.ValueOf(uint64(1)), "admission": config.FieldByName("Admission"),
			"private": config.FieldByName("PrivateFunction"),
		} {
			settableField(endpoint.Elem(), name).Set(value)
		}
		return []reflect.Value{endpoint.Convert(opener.Out(0)), reflect.Zero(opener.Out(1))}
	}))
	return instance, nil
}

func wallConnectorFixture(t *testing.T) (wallConnectorFixtureData, reflect.Type, [][]byte) {
	t.Helper()
	var fixture wallConnectorFixtureData
	body, err := os.ReadFile("testdata/offline_acceptance/wall_connector.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &fixture); err != nil {
		t.Fatal(err)
	}
	var device recordedDeviceData
	if err := json.Unmarshal(recordedFile(t, "m2m/device-data.json"), &device); err != nil {
		t.Fatal(err)
	}
	// The existing host helper learns the transport type from an unopened
	// instance built from the probe's registered factory records.
	var endpoint reflect.Type
	synctest.Test(t, func(t *testing.T) {
		lines := newRecordedSerialLines(t, device)
		openRecordedDeviceHost(t, fixture.EndpointProbeFlags, lines)
		endpoint = lines.endpoint
		time.Sleep(time.Second)
		synctest.Wait()
	})
	frames := make([][]byte, len(fixture.Frames))
	for i, frame := range fixture.Frames {
		frames[i] = decodeWallConnectorFrame(t, frame)
	}
	return fixture, endpoint, frames
}

func decodeWallConnectorFrame(t *testing.T, frame string) []byte {
	t.Helper()
	out, err := hex.DecodeString(frame)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func (fixture wallConnectorFixtureData) flags(t *testing.T, extra json.RawMessage) []string {
	t.Helper()
	records := []json.RawMessage{fixture.PrimaryDeclaration}
	if extra != nil {
		records = append(records, extra)
	}
	encoded, err := json.Marshal(records)
	if err != nil {
		t.Fatal(err)
	}
	return append(slices.Clone(fixture.GatewayFlags), "-host-instances="+string(encoded))
}

func startWallConnector(t *testing.T, endpoint reflect.Type, flags []string, paths map[string][][]byte, delayFirstReplyTo string) (*gatewayHost, *managedSidecars, managedReplaySurface, *wallConnectorWire) {
	t.Helper()
	cfg, fs := parseGatewayFlagSet(t, flags...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	hub := newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(t.Context(), cfg, hub, rctlGUID, nil, nil)
	records := h08HostRecords(sidecars)
	factories := gatewayDriverFactories()
	index := slices.IndexFunc(factories, func(f driver.Factory) bool {
		return slices.Contains(f.Descriptor().Kinds, driver.DriverKind(managedHostKind()))
	})
	if index < 0 {
		t.Fatal("configured serial factory is not registered")
	}
	wire := &wallConnectorWire{t: t, endpoint: endpoint, config: paths, streams: make(map[string][]*wallConnectorStream), attempts: make(map[string]int), delayFirstReplyTo: delayFirstReplyTo}
	factories[index] = wallConnectorFactory{Factory: factories[index], wire: wire}
	opened, err := openGatewayHost(t.Context(), t.TempDir()+"/runtime_state.json", records, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := opened.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := opened.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := opened.site.WaitInitial(t.Context()); err != nil {
		t.Fatal(err)
	}
	bindGatewayComposedSurfaces(opened, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	_, builder, broadcast := composedSurfaceHTTPParts()
	query, snapshot, subscription, server, err := newHTTPControlPlaneSemanticHandlers(builder, broadcast, &hubSemanticSnapshotProvider{hub: hub, now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), cfg.DumpOutputDir,
		nil, query, snapshot, subscription, server)
	return opened, sidecars, managedReplaySurface{t: t, mux: mux}, wire
}

func (w *wallConnectorWire) opened(t *testing.T, path string, count int) *wallConnectorStream {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	got := w.streams[path]
	if len(got) != count {
		t.Fatalf("synthetic serial opens = %d, want %d", len(got), count)
	}
	return got[count-1]
}

func (s *wallConnectorStream) requireInitialRequests(t *testing.T, frames [][]byte) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	want := make([]string, 0, len(frames)/2)
	wantBytes := len(frames[0])
	for index := 1; index < len(frames); index += 2 {
		want = append(want, hex.EncodeToString(frames[index]))
		wantBytes += len(frames[index+1])
	}
	if !slices.Equal(s.requests, want) || len(s.unknown) != 0 || s.readBytes != wantBytes {
		t.Fatalf("wire requests %v, want %v; unknown %v, bytes read %d, want %d", s.requests, want, s.unknown, s.readBytes, wantBytes)
	}
}

func TestComposedWallConnectorReads(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	for _, name := range []string{"native_mcp", "semantic_mcp"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, _, surface, wire := startWallConnector(t, endpoint, fixture.flags(t, nil), map[string][][]byte{fixture.Primary.Path: frames}, "")
				time.Sleep(time.Second)
				synctest.Wait()
				stream := wire.opened(t, fixture.Primary.Path, 1)
				stream.requireInitialRequests(t, frames)
				if name == "native_mcp" {
					requireWallConnectorNativeReadback(t, surface, fixture.Primary, fixture.Native, stream.started)
				} else {
					requireWallConnectorAllocation(t, wallConnectorSnapshot(t, surface, fixture.Primary.Asset), fixture.Primary, fixture.Source, fixture.InitialAmperes, "1", stream.started)
				}
				stream.requireInitialRequests(t, frames)
			})
		})
	}
}

func requireWallConnectorNativeReadback(t *testing.T, surface managedReplaySurface, subject wallConnectorSubject, want wallConnectorNativeExpectation, opened time.Time) {
	t.Helper()
	key, ok := surface.find(string(subject.Driver), string(subject.Instance), want.Method, 0)
	if !ok || key.Instance != string(subject.Instance) {
		t.Fatalf("no native readback method for the configured instance: %+v", key)
	}
	output, failed := surface.call("driver_method_call", map[string]any{"key": key, "input": []byte("{}")})
	var result struct {
		Native []byte
		Error  string
	}
	if err := json.Unmarshal(output, &result); err != nil || failed || result.Error != "" || len(result.Native) == 0 {
		t.Fatalf("native readback failed: %v %s", err, output)
	}
	var status struct {
		Disposition     string
		OutboundAllowed bool `json:"outbound_allowed"`
		Records         []struct {
			Slot      string
			Operation string
			Outcome   string
			Direction string
			Payload   []byte
			Fields    []string `json:"field_names"`
			Receipt   struct {
				ReceivedAt time.Time `json:"received_at"`
				Generation uint64
			}
		} `json:"native_records"`
	}
	if err := json.Unmarshal(result.Native, &status); err != nil || status.Disposition != want.Disposition || status.OutboundAllowed {
		t.Fatalf("invalid native status: %v %s", err, result.Native)
	}
	// The driver response retains the native allocation reply as bytes. The
	// semantic read asserts the decoded value without interpreting those bytes here.
	payload := decodeWallConnectorFrame(t, want.Payload)
	matches := 0
	for _, record := range status.Records {
		if record.Slot != want.Slot {
			continue
		}
		matches++
		if record.Operation != want.Operation || record.Direction != "response" || record.Outcome != "normal" ||
			!slices.Contains(record.Fields, want.Field) || !bytes.Equal(record.Payload, payload) ||
			record.Receipt.Generation != 1 || record.Receipt.ReceivedAt.Before(opened) || record.Receipt.ReceivedAt.After(time.Now()) {
			t.Fatalf("invalid native ampere readback: %+v", record)
		}
	}
	if matches != 1 {
		t.Fatalf("native allocation readbacks = %d, want 1", matches)
	}
}

func wallConnectorSnapshot(t *testing.T, surface managedReplaySurface, id semreg.AssetID) semanticview.Asset {
	t.Helper()
	data, failed := surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{id}})
	var view semanticview.View
	if err := json.Unmarshal(data, &view); err != nil || failed || len(view.Assets) != 1 || view.Assets[0].AssetID != id {
		t.Fatalf("snapshot of %s: %v %s", id, err, data)
	}
	return view.Assets[0]
}

func requireWallConnectorAllocation(t *testing.T, asset semanticview.Asset, subject wallConnectorSubject, expectedSource wallConnectorSourceExpectation, amperes, generation string, opened time.Time) string {
	t.Helper()
	if asset.UnavailableReason != "" || asset.Snapshot == nil || asset.Evaluation == nil {
		t.Fatalf("no current EVSE publication: %s", asset.UnavailableReason)
	}
	snapshot := asset.Snapshot
	var source string
	for _, descriptor := range snapshot.Sources {
		if descriptor.ProtocolID == expectedSource.ProtocolID && descriptor.ProfileID == expectedSource.ProfileID && descriptor.State == expectedSource.State {
			if source != "" {
				t.Fatal("more than one current source for the connector")
			}
			source = string(descriptor.SourceID)
		}
	}
	var station, evse, connector semreg.ResourceID
	for _, resource := range snapshot.Resources {
		if resource.Kind == "resource.charging_station" && resource.Anchor.Slot != nil && *resource.Anchor.Slot == subject.StationSlot {
			station = resource.ResourceID
		}
	}
	for _, resource := range snapshot.Resources {
		if resource.Kind == "resource.evse" && resource.Anchor.Slot != nil && *resource.Anchor.Slot == subject.EVSESlot &&
			resource.Anchor.Parent != nil && *resource.Anchor.Parent == station {
			evse = resource.ResourceID
		}
	}
	for _, resource := range snapshot.Resources {
		if resource.Kind == "resource.connector" && resource.Anchor.Slot != nil && *resource.Anchor.Slot == subject.ConnectorSlot &&
			resource.Anchor.Parent != nil && *resource.Anchor.Parent == evse {
			if connector != "" {
				t.Fatalf("more than one operator connector in slot %s", subject.ConnectorSlot)
			}
			connector = resource.ResourceID
		}
	}
	if source == "" || station == "" || evse == "" || connector == "" {
		t.Fatalf("missing source or configured resource path: source=%s station=%s evse=%s connector=%s", source, station, evse, connector)
	}
	for _, fact := range snapshot.Facts {
		if fact.Key.FactID != "evse.limit.allocated_current" {
			continue
		}
		if len(fact.Candidates) != 1 || len(fact.Key.Dimensions) != 1 {
			t.Fatalf("ambiguous allocation: %+v", fact)
		}
		dimension := fact.Key.Dimensions[0]
		candidate := fact.Candidates[0]
		if dimension.ID != "evse.dimension.connector" || dimension.Value.Text == nil || *dimension.Value.Text != string(connector) {
			t.Fatalf("allocation subject = %+v, want %s", dimension, connector)
		}
		if candidate.Value == nil || candidate.Value.Quantity == nil {
			t.Fatalf("no allocation quantity: %+v", candidate)
		}
		quantity := candidate.Value.Quantity
		if quantity.Number.Coefficient != amperes || quantity.Number.Exponent10 != 0 || quantity.Unit != "unit.ampere" ||
			candidate.Quality.Validity != "good" || candidate.Quality.Availability != "available" ||
			candidate.Origin.SourceID == nil || string(*candidate.Origin.SourceID) != source ||
			candidate.Origin.Kind != semreg.OriginNativeObservation || candidate.DriverGeneration == nil ||
			string(*candidate.DriverGeneration) != generation || candidate.SourceEpochID == nil {
			t.Fatalf("unexpected allocation: quantity=%+v generation=%v quality=%+v", quantity,
				wallConnectorGeneration(candidate.DriverGeneration), candidate.Quality)
		}
		received, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
		if err != nil || received < opened.UnixNano() || received > time.Now().UnixNano() {
			t.Fatalf("allocation timestamp %v outside serial acquisition window", received)
		}
		return string(*candidate.SourceEpochID)
	}
	t.Fatal("missing evse.limit.allocated_current")
	return ""
}

func wallConnectorGeneration(generation *semreg.Uint64) string {
	if generation == nil {
		return ""
	}
	return string(*generation)
}

func requireWallConnectorUnavailable(t *testing.T, asset semanticview.Asset) {
	t.Helper()
	if asset.UnavailableReason == "" || asset.Snapshot != nil {
		t.Fatalf("expected a refusal reason and no publication for %s: %+v", asset.AssetID, asset)
	}
}

func TestComposedWallConnectorLifecycle(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	ref := life.Ref{Driver: fixture.Primary.Driver, Instance: fixture.Primary.Instance}
	path, siblingPath := fixture.Primary.Path, fixture.Sibling.Path
	siblingAsset := gatewayInstanceAsset(fixture.Sibling.Driver, fixture.Sibling.Instance)
	for _, name := range []string{"degraded", "reset", "partial_failure", "stale_generation", "identity_conflict", "cleanup"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := map[string][][]byte{path: frames}
				var extra json.RawMessage
				switch name {
				case "partial_failure", "cleanup":
					extra = fixture.SiblingDeclaration
					config[siblingPath] = frames
				case "identity_conflict":
					extra = fixture.ConflictDeclaration
				}
				if name == "partial_failure" || name == "degraded" {
					config[path] = nil
				}
				var delayReplyTo string
				if name == "stale_generation" {
					delayReplyTo = hex.EncodeToString(frames[len(frames)-2])
				}
				opened, sidecars, surface, wire := startWallConnector(t, endpoint, fixture.flags(t, extra), config, delayReplyTo)
				time.Sleep(time.Second)
				synctest.Wait()
				snapshot := func(asset semreg.AssetID) semanticview.Asset {
					return wallConnectorSnapshot(t, surface, asset)
				}
				switch name {
				case "degraded", "partial_failure":
					status, err := opened.site.Snapshot(ref)
					if err != nil || status.ObservedState == life.ObservedRunning || status.Reason == life.ReasonNone {
						t.Fatalf("missing explicit failure reason: %+v %v", status, err)
					}
					requireWallConnectorUnavailable(t, snapshot(fixture.Primary.Asset))
					wire.mu.Lock()
					attempts := wire.attempts[path]
					wire.mu.Unlock()
					if attempts == 0 {
						t.Fatal("faulted serial open was not attempted")
					}
					if name == "partial_failure" {
						sibling := wire.opened(t, siblingPath, 1)
						sibling.requireInitialRequests(t, frames)
						requireWallConnectorAllocation(t, snapshot(siblingAsset), fixture.Sibling, fixture.Source, fixture.InitialAmperes, "1", sibling.started)
					}
				case "identity_conflict":
					refused := 0
					for _, entry := range sidecars.entries {
						if entry.withheld != nil && strings.Contains(entry.withheld.Error(), "another configured instance holds the same transport") {
							refused++
						}
					}
					if refused != 2 || len(wire.attempts) != 0 {
						t.Fatalf("conflicting transport identity: %d refusals, %d paths attempted", refused, len(wire.attempts))
					}
					requireWallConnectorUnavailable(t, snapshot(fixture.Primary.Asset))
					requireWallConnectorUnavailable(t, snapshot(siblingAsset))
				default:
					old := wire.opened(t, path, 1)
					oldFrames := frames
					if name == "stale_generation" {
						// The driver sent the request while this line was live.
						select {
						case <-old.closed:
							t.Fatal("the predecessor closed before restart")
						default:
						}
						oldFrames = slices.Clone(frames)
						oldFrames[len(oldFrames)-1] = nil
					}
					old.requireInitialRequests(t, oldFrames)
					status, err := opened.site.Snapshot(ref)
					if err != nil || status.ObservedState != life.ObservedRunning || status.Epoch == "" {
						t.Fatalf("charger did not start: %+v %v", status, err)
					}
					epoch := string(status.Epoch)
					if name != "stale_generation" {
						epoch = requireWallConnectorAllocation(t, snapshot(fixture.Primary.Asset), fixture.Primary, fixture.Source, fixture.InitialAmperes, "1", old.started)
					}
					if name == "cleanup" {
						sibling := wire.opened(t, siblingPath, 1)
						sibling.requireInitialRequests(t, frames)
						siblingEpoch := requireWallConnectorAllocation(t, snapshot(siblingAsset), fixture.Sibling, fixture.Source, fixture.InitialAmperes, "1", sibling.started)
						if _, err := opened.site.SetDesired(t.Context(), ref, life.MethodStop, status.DesiredRevision); err != nil {
							t.Fatal(err)
						}
						synctest.Wait()
						stopped, err := opened.site.Snapshot(ref)
						if err != nil || stopped.ObservedState != life.ObservedStopped {
							t.Fatalf("charger did not join: %+v %v", stopped, err)
						}
						requireWallConnectorClosed(t, old)
						stoppedAsset := snapshot(fixture.Primary.Asset)
						if stoppedAsset.Snapshot != nil && len(stoppedAsset.Snapshot.Facts) > 0 {
							t.Fatalf("stopped charger still serves %d fact keys", len(stoppedAsset.Snapshot.Facts))
						}
						if got := requireWallConnectorAllocation(t, snapshot(siblingAsset), fixture.Sibling, fixture.Source, fixture.InitialAmperes, "1", sibling.started); got != siblingEpoch {
							t.Fatal("cleanup replaced sibling publication")
						}
						if wire.opened(t, siblingPath, 1) != sibling {
							t.Fatal("cleanup replaced sibling transport")
						}
						sibling.requireInitialRequests(t, frames)
						return
					}
					// The second acquisition has a different allocated current.
					fresh := slices.Clone(frames)
					fresh[len(fresh)-1] = decodeWallConnectorFrame(t, fixture.SuccessorReply)
					wire.mu.Lock()
					config[path] = fresh
					wire.mu.Unlock()
					if _, err := opened.site.SetDesired(t.Context(), ref, life.MethodRestart, status.DesiredRevision); err != nil {
						t.Fatal(err)
					}
					time.Sleep(time.Second)
					synctest.Wait()
					requireWallConnectorClosed(t, old)
					successor := wire.opened(t, path, 2)
					successor.requireInitialRequests(t, fresh)
					running, err := opened.site.Snapshot(ref)
					// RESTART opens a new source epoch at its first generation.
					if err != nil || running.ObservedState != life.ObservedRunning || running.Generation != 1 ||
						running.Epoch == status.Epoch || running.DesiredRevision <= status.DesiredRevision {
						t.Fatalf("restart did not admit a new host generation: before=%+v after=%+v err=%v", status, running, err)
					}
					live := snapshot(fixture.Primary.Asset)
					current := requireWallConnectorAllocation(t, live, fixture.Primary, fixture.Source, fixture.SuccessorAmperes, "1", successor.started)
					if epoch != string(status.Epoch) || current != string(running.Epoch) || current == epoch {
						t.Fatalf("served epochs do not match the predecessor and successor: %s -> %s", epoch, current)
					}
					if name == "stale_generation" {
						old.releaseHeldReply(t, frames[len(frames)-1])
						synctest.Wait()
						old.requireInitialRequests(t, oldFrames)
						successor.requireInitialRequests(t, fresh)
						wire.mu.Lock()
						attempts := wire.attempts[path]
						wire.mu.Unlock()
						if attempts != 2 {
							t.Fatalf("serial open attempts after late reply = %d, want 2", attempts)
						}
						live = snapshot(fixture.Primary.Asset)
						if got := requireWallConnectorAllocation(t, live, fixture.Primary, fixture.Source, fixture.SuccessorAmperes, "1", successor.started); got != current {
							t.Fatalf("late reply changed the served epoch: %s -> %s", current, got)
						}
					}
					for _, fact := range live.Snapshot.Facts {
						for _, candidate := range fact.Candidates {
							if candidate.SourceEpochID != nil && string(*candidate.SourceEpochID) == epoch {
								t.Fatalf("retired generation still serves %s", fact.Key.FactID)
							}
						}
					}
				}
			})
		})
	}
}

func requireWallConnectorClosed(t *testing.T, stream *wallConnectorStream) {
	t.Helper()
	select {
	case <-stream.closed:
	default:
		t.Fatal("serial stream is still open")
	}
}
