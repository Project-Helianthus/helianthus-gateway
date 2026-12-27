package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	batterySerialPrimaryAsset = "asset:battery-a"
	batterySerialSibling      = "battery-sibling"
	batterySerialSiblingPath  = "/dev/synthetic-sibling"
	batterySerialConflictPath = "/dev/synthetic-conflict"
)

type batterySerialFactory struct {
	driver.Factory
	endpoint reflect.Type
	open     func(string) *batterySerialLine
}

// Construct keeps the registered instance and production endpoint. Only the
// endpoint's byte stream is synthetic.
func (f batterySerialFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := f.Factory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	open, ok := serialOpener(instance)
	if !ok {
		return nil, errors.New("configured battery has no serial opener")
	}
	opener := open.Type()
	open.Set(reflect.MakeFunc(opener, func(args []reflect.Value) []reflect.Value {
		config := args[0]
		path := config.FieldByName("Serial").FieldByName("Path").String()
		line := f.open(path)
		if line == nil {
			return []reflect.Value{reflect.Zero(opener.Out(0)), reflect.ValueOf(fmt.Errorf("unconfigured synthetic line %s", path))}
		}
		endpoint := reflect.New(f.endpoint.Elem())
		for name, value := range map[string]reflect.Value{
			"endpoint": config.FieldByName("Endpoint"), "stream": reflect.ValueOf(line),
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

type batterySerialLine struct {
	mu        sync.Mutex
	started   time.Time
	replies   map[string][]byte
	requests  []string
	pending   []byte
	heldReply []byte
	held      chan struct{}
	fault     bool
	closed    bool
	cancelErr error
	arrived   chan struct{}
}

func (s *batterySerialLine) ReadRTUByte(ctx context.Context) (byte, time.Duration, error) {
	for {
		s.mu.Lock()
		switch {
		case s.closed:
			s.mu.Unlock()
			return 0, s.RTUOffset(), io.ErrClosedPipe
		case len(s.pending) != 0:
			value := s.pending[0]
			s.pending = s.pending[1:]
			s.mu.Unlock()
			return value, s.RTUOffset(), nil
		}
		s.mu.Unlock()
		select {
		case <-s.arrived:
		case <-ctx.Done():
			s.mu.Lock()
			s.cancelErr = ctx.Err()
			s.mu.Unlock()
			return 0, s.RTUOffset(), ctx.Err()
		}
	}
}

func (s *batterySerialLine) WriteRTU(_ context.Context, frame []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, string(frame))
	if s.closed {
		return 0, io.ErrClosedPipe
	}
	reply, ok := s.replies[string(frame)]
	if !ok {
		return 0, fmt.Errorf("unexpected request %x", frame)
	}
	switch {
	case s.held != nil:
		s.heldReply = reply
		close(s.held)
		s.held = nil
	case !s.fault:
		s.pending = append(s.pending, reply...)
		s.signal()
	}
	return len(frame), nil
}

func (s *batterySerialLine) signal() {
	select {
	case s.arrived <- struct{}{}:
	default:
	}
}

func (s *batterySerialLine) RTUOffset() time.Duration { return time.Since(s.started) }

func (s *batterySerialLine) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.signal()
	return nil
}

func (s *batterySerialLine) deliverHeldReply() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.heldReply) == 0 {
		return errors.New("no reply to deliver")
	}
	if s.closed {
		return io.ErrClosedPipe
	}
	s.pending = append(s.pending, s.heldReply...)
	s.heldReply = nil
	s.signal()
	return nil
}

type batterySerialFixture struct {
	mu           sync.Mutex
	device       recordedDeviceData
	lines        map[string][]*batterySerialLine
	requests     map[string][]string
	host         *gatewayHost
	surface      managedReplaySurface
	sidecars     *managedSidecars
	primaryPath  string
	primary      life.Ref
	sibling      life.Ref
	siblingAsset semreg.AssetID
	observation  string
	opened       chan string
}

func startBatterySerialFixture(t *testing.T, conflict bool) *batterySerialFixture {
	t.Helper()
	f := &batterySerialFixture{
		lines: map[string][]*batterySerialLine{}, requests: map[string][]string{},
		observation: loadManagedReplayFixture(t).Method, opened: make(chan string, 3),
	}
	batterySerialDecode(t, recordedFile(t, "m2m/device-data.json"), &f.device)
	f.primaryPath = f.device.Battery.SerialPath
	f.siblingAsset = managedInstanceAsset(runtimecontrol.DriverID(batterySerialSibling))

	// Select the fixture's battery flag group by its configured asset.
	var prefix string
	for _, arg := range f.device.GatewayFlags {
		if name, ok := strings.CutSuffix(arg, "-asset-id="+f.device.Battery.AssetRef); ok {
			prefix = name + "-"
		}
	}
	if prefix == "" {
		t.Fatal("fixture is missing the configured battery asset flag")
	}
	var flags []string
	for _, arg := range f.device.GatewayFlags {
		if strings.HasPrefix(arg, prefix) {
			flags = append(flags, arg)
		}
	}
	previous := flag.CommandLine
	t.Cleanup(func() { flag.CommandLine = previous })
	cfg, fs := parseGatewayFlagSet(t, flags...)
	flag.CommandLine = fs
	hub := newTestSemanticHub(t)
	base := h08HostRecords(prepareManagedSidecars(t.Context(), cfg, hub, rctlGUID, nil, nil))
	if len(base) != 1 || base[0].asset != batterySerialPrimaryAsset {
		t.Fatalf("battery flags did not produce the configured primary: %+v", base)
	}
	f.primary = hostInstanceRef(base[0])
	f.sibling = life.Ref{Driver: f.primary.Driver, Instance: batterySerialSibling}

	declare := func(instance, path string, unit byte) map[string]any {
		var transport map[string]any
		var options map[string]map[string]any
		batterySerialDecode(t, base[0].Transport, &transport)
		batterySerialDecode(t, base[0].Options, &options)
		transport["serial_path"] = path
		if len(options) != 1 {
			t.Fatalf("battery fixture has %d option blocks, want one", len(options))
		}
		for _, option := range options {
			option["unit_id"] = unit
		}
		return map[string]any{"kind": base[0].Kind, "instance": instance, "transport": transport, "options": options}
	}
	declarations := []map[string]any{declare(batterySerialSibling, batterySerialSiblingPath, 8)}
	if conflict {
		declarations = append(declarations, declare(base[0].Instance, batterySerialConflictPath, 9))
	}
	declared, err := json.Marshal(declarations)
	if err != nil {
		t.Fatal(err)
	}
	cfg, fs = parseGatewayFlagSet(t, append(flags, "-host-instances="+string(declared))...)
	flag.CommandLine = fs

	f.sidecars = prepareManagedSidecars(t.Context(), cfg, hub, rctlGUID, nil, nil)
	records := h08HostRecords(f.sidecars)
	factories := gatewayDriverFactories()
	index := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, f.primary.Driver)
	})
	if index < 0 {
		t.Fatal("configured battery factory is missing")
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
	startup, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	if err := f.host.site.WaitInitial(startup); err != nil {
		t.Fatal(err)
	}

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
	return f
}

func (f *batterySerialFixture) openLine(path string) *batterySerialLine {
	f.mu.Lock()
	defer f.mu.Unlock()
	var unit byte
	var soc uint16
	switch path {
	case f.primaryPath:
		unit = 7
		if len(f.lines[path]) > 0 {
			soc = 64
		}
	case batterySerialSiblingPath:
		unit, soc = 8, 41
	case batterySerialConflictPath:
		unit, soc = 9, 93
	default:
		return nil
	}
	line := &batterySerialLine{started: time.Now(), replies: map[string][]byte{}, arrived: make(chan struct{}, 1)}
	var requests []string
	for _, read := range f.device.Battery.Registers {
		read.Count = uint16(len(read.Words))
		read.Words = slices.Clone(read.Words)
		if soc != 0 && read.Offset == 13 {
			read.Words[8] = soc
		}
		request := string(managedRTURequest(unit, read))
		requests = append(requests, request)
		line.replies[request] = managedRTUReply(unit, read.Words)
	}
	f.requests[path] = requests
	f.lines[path] = append(f.lines[path], line)
	select {
	case f.opened <- path:
	default:
	}
	return line
}

func (f *batterySerialFixture) line(t *testing.T, path string, opens int) *batterySerialLine {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if got := len(f.lines[path]); got != opens {
		t.Fatalf("%s opened %d times, want %d", path, got, opens)
	}
	return f.lines[path][opens-1]
}

func (f *batterySerialFixture) wireCount(t *testing.T, path string, line *batterySerialLine) int {
	t.Helper()
	f.mu.Lock()
	want := f.requests[path]
	f.mu.Unlock()
	line.mu.Lock()
	defer line.mu.Unlock()
	if len(want) != 7 {
		t.Fatalf("wire script length %d, want seven requests", len(want))
	}
	for i, frame := range line.requests {
		if frame != want[i%len(want)] {
			t.Fatalf("%s request %d = %x, want %x", path, i, frame, want[i%len(want)])
		}
	}
	return len(line.requests)
}

func batterySerialDecode(t *testing.T, raw []byte, target any) {
	t.Helper()
	if err := json.Unmarshal(raw, target); err != nil {
		t.Fatalf("decode: %v, response %s", err, raw)
	}
}

func (f *batterySerialFixture) method(t *testing.T, ref life.Ref) managedReplayMemberKey {
	t.Helper()
	key, found := f.surface.find(string(ref.Driver), string(ref.Instance), f.observation, 0)
	if !found || key.Instance != string(ref.Instance) {
		t.Fatalf("instance %v has no scoped native method: %+v", ref, key)
	}
	return key
}

type batterySerialNative struct {
	UnitID    byte
	Qualified bool
	Status    *struct {
		SOCPercent       int
		PackVoltageVolts float64
	}
}

func (f *batterySerialFixture) observe(t *testing.T, key managedReplayMemberKey) batterySerialNative {
	t.Helper()
	var got batterySerialNative
	batterySerialDecode(t, f.surface.callNative("driver_method_call", key), &got)
	return got
}

func (f *batterySerialFixture) snapshots(t *testing.T, ids ...semreg.AssetID) []semanticview.Asset {
	t.Helper()
	data, failed := f.surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": ids})
	if failed {
		t.Fatalf("semantic MCP request failed: %s", data)
	}
	var view semanticview.View
	batterySerialDecode(t, data, &view)
	if len(view.Assets) != len(ids) {
		t.Fatalf("semantic MCP returned %d assets, want %d", len(view.Assets), len(ids))
	}
	for i, asset := range view.Assets {
		if asset.AssetID != ids[i] {
			t.Fatalf("semantic MCP asset %d = %s, want %s", i, asset.AssetID, ids[i])
		}
	}
	return view.Assets
}

type batterySerialPublication struct {
	source, resource, epoch, generation string
	received                            semreg.TimePoint
}

func requireBatterySerialPublication(t *testing.T, asset semanticview.Asset, soc string) batterySerialPublication {
	t.Helper()
	if asset.UnavailableReason != "" || asset.Snapshot == nil || asset.Evaluation == nil {
		t.Fatalf("%s has no live publication: %s", asset.AssetID, asset.UnavailableReason)
	}
	snapshot := asset.Snapshot
	if snapshot.AssetID != asset.AssetID {
		t.Fatalf("snapshot asset = %s, want %s", snapshot.AssetID, asset.AssetID)
	}
	bindings := slices.DeleteFunc(slices.Clone(snapshot.Bindings), func(b semreg.NativeBinding) bool {
		return b.State != "current"
	})
	sources := slices.DeleteFunc(slices.Clone(snapshot.Sources), func(source semreg.SourceDescriptor) bool {
		return source.State != "current"
	})
	if len(sources) != 1 || sources[0].ProfileID != hostBatteryProfile || len(bindings) != 1 {
		t.Fatalf("unexpected current battery source or binding: %+v / %+v", sources, bindings)
	}
	want := map[string]struct {
		coefficient string
		exponent    int
		unit        string
	}{
		"storage.state.soc":          {soc, -2, "unit.ratio"},
		"storage.pack.voltage":       {"52", 0, "unit.volt"},
		"storage.pack.current":       {"-1", 0, "unit.ampere"},
		"storage.temperature.pack":   {"29815", -2, "unit.kelvin"},
		"storage.capacity.charge":    {"5", -1, "unit.ampere_hour"},
		"storage.capacity.discharge": {"6", -1, "unit.ampere_hour"},
	}
	binding := bindings[0]
	source := sources[0]
	if binding.AssetID != asset.AssetID || binding.SourceID != source.SourceID || binding.SourceEpochID != source.SourceEpochID {
		t.Fatalf("binding does not name this battery source: %+v", binding)
	}
	publication := batterySerialPublication{source: string(source.SourceID), generation: string(binding.DriverGeneration), epoch: string(binding.SourceEpochID)}
	for _, fact := range snapshot.Facts {
		id := string(fact.Key.FactID)
		expected, required := want[id]
		if !required {
			continue
		}
		if len(fact.Candidates) != 1 || len(fact.Key.Dimensions) != 1 || fact.Key.Dimensions[0].Value.Text == nil ||
			fact.Key.Dimensions[0].ID != "storage.dimension.pack" {
			t.Fatalf("%s has unexpected candidates or pack identity: %+v", id, fact)
		}
		resource := *fact.Key.Dimensions[0].Value.Text
		candidate := fact.Candidates[0]
		if candidate.Value == nil {
			t.Fatalf("%s has no observed value", id)
		}
		quantity := candidate.Value.Quantity
		if quantity == nil || string(quantity.Number.Coefficient) != expected.coefficient ||
			int(quantity.Number.Exponent10) != expected.exponent || string(quantity.Unit) != expected.unit {
			t.Fatalf("%s quantity = %+v, want %+v", id, quantity, expected)
		}
		if candidate.Origin.SourceID == nil || *candidate.Origin.SourceID != source.SourceID ||
			candidate.BindingID == nil || *candidate.BindingID != binding.BindingID ||
			candidate.DriverGeneration == nil || string(*candidate.DriverGeneration) != publication.generation ||
			candidate.SourceEpochID == nil || string(*candidate.SourceEpochID) != publication.epoch ||
			candidate.Quality.Validity != "good" || candidate.Quality.Qualification != "qualified" ||
			candidate.Times.ReceivedAt.UnixNanoseconds == "" {
			t.Fatalf("%s missing qualified source, generation or observation time: %+v", id, candidate)
		}
		if publication.resource == "" {
			publication.resource, publication.received = resource, candidate.Times.ReceivedAt
		}
		if resource != publication.resource || candidate.Times.ReceivedAt != publication.received {
			t.Fatalf("%s does not belong to the same pack observation", id)
		}
		if !slices.ContainsFunc(asset.Evaluation.Facts, func(row semreg.EvaluatedFact) bool {
			return row.CandidateID == candidate.CandidateID && row.Freshness == semreg.FreshnessFresh && row.EffectiveAvailability == semreg.AvailabilityAvailable
		}) {
			t.Fatalf("%s is not served as fresh and available", id)
		}
		delete(want, id)
	}
	if len(want) != 0 {
		t.Fatalf("%s missing required facts: %v", asset.AssetID, want)
	}
	found := false
	for _, resource := range snapshot.Resources {
		found = found || string(resource.ResourceID) == publication.resource && resource.Kind == "resource.battery_pack"
	}
	if !found {
		t.Fatalf("%s missing battery pack resource %s", asset.AssetID, publication.resource)
	}
	return publication
}

func requireBatterySerialTime(t *testing.T, publication batterySerialPublication, start time.Time) {
	t.Helper()
	ns, err := strconv.ParseInt(string(publication.received.UnixNanoseconds), 10, 64)
	if now := time.Now(); err != nil || publication.received.ClockID != "wall.utc" ||
		ns < start.UnixNano() || ns > now.UnixNano() {
		t.Fatalf("publication observation time %+v lies outside the acquisition interval [%v, %v]",
			publication.received, start, now)
	}
}

func TestComposedBatterySerialReads(t *testing.T) {
	t.Run("semantic_mcp", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatterySerialFixture(t, false)
			primary := f.line(t, f.primaryPath, 1)
			sibling := f.line(t, batterySerialSiblingPath, 1)
			for path, line := range map[string]*batterySerialLine{f.primaryPath: primary, batterySerialSiblingPath: sibling} {
				if got := f.wireCount(t, path, line); got != 7 {
					t.Fatalf("%s startup sent %d requests, want one full observation", path, got)
				}
			}
			assets := f.snapshots(t, batterySerialPrimaryAsset, f.siblingAsset)
			first := requireBatterySerialPublication(t, assets[0], "75")
			second := requireBatterySerialPublication(t, assets[1], "41")
			requireBatterySerialTime(t, first, primary.started)
			requireBatterySerialTime(t, second, sibling.started)
			if first.source == second.source || first.resource == second.resource {
				t.Fatalf("distinct packs share identity: %+v / %+v", first, second)
			}
			if a, b := f.wireCount(t, f.primaryPath, primary), f.wireCount(t, batterySerialSiblingPath, sibling); a != 7 || b != 7 {
				t.Fatalf("detached MCP snapshot added serial traffic: %d / %d requests", a, b)
			}
		})
	})
	t.Run("native_mcp", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatterySerialFixture(t, false)
			primary := f.line(t, f.primaryPath, 1)
			sibling := f.line(t, batterySerialSiblingPath, 1)
			for path, line := range map[string]*batterySerialLine{f.primaryPath: primary, batterySerialSiblingPath: sibling} {
				if got := f.wireCount(t, path, line); got != 7 {
					t.Fatalf("%s startup sent %d requests, want one full observation", path, got)
				}
			}
			for _, pack := range []struct {
				ref  life.Ref
				unit byte
				soc  int
			}{{f.primary, 7, 75}, {f.sibling, 8, 41}} {
				key := f.method(t, pack.ref)
				got := f.observe(t, key)
				if got.UnitID != pack.unit || !got.Qualified || got.Status == nil ||
					got.Status.SOCPercent != pack.soc || got.Status.PackVoltageVolts != 52 {
					t.Fatalf("%+v native observation = %+v, status %+v", pack, got, got.Status)
				}
			}
			primaryKey, siblingKey := f.method(t, f.primary), f.method(t, f.sibling)
			for _, field := range []struct {
				name   string
				mutate func(*managedReplayMemberKey)
			}{
				{"namespace", func(key *managedReplayMemberKey) { key.Namespace = "absent" }},
				{"instance", func(key *managedReplayMemberKey) { key.Instance = siblingKey.Instance }},
				{"node", func(key *managedReplayMemberKey) { key.Node = siblingKey.Node }},
				{"local", func(key *managedReplayMemberKey) { key.Local = "absent" }},
			} {
				key := primaryKey
				field.mutate(&key)
				if raw, failed := f.surface.call("driver_method_call", map[string]any{"key": key, "input": []byte("{}")}); !failed {
					t.Fatalf("native method accepted a mismatched %s: %s", field.name, raw)
				}
			}

			if a, b := f.wireCount(t, f.primaryPath, primary), f.wireCount(t, batterySerialSiblingPath, sibling); a != 14 || b != 14 {
				t.Fatalf("native MCP requests = %d / %d, want one additional observation per pack", a, b)
			}
		})
	})
}

func (f *batterySerialFixture) decide(t *testing.T, method life.Method, want life.ObservedState) life.Status {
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
	return waitForGatewayHostState(t, ctx, f.host, f.primary, want)
}

func TestComposedBatterySerialLifecycle(t *testing.T) {
	t.Run("degraded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatterySerialFixture(t, false)
			primary := f.line(t, f.primaryPath, 1)
			initial := f.snapshots(t, batterySerialPrimaryAsset)[0]
			pub := requireBatterySerialPublication(t, initial, "75")
			initialRequests := f.wireCount(t, f.primaryPath, primary)
			if initialRequests != 7 {
				t.Fatalf("initial acquisition sent %d requests, want a complete observation", initialRequests)
			}
			primary.mu.Lock()
			primary.fault = true
			primary.mu.Unlock()
			readRetained := func() (semanticview.Asset, []string) {
				primary.mu.Lock()
				before := slices.Clone(primary.requests)
				primary.mu.Unlock()
				asset := f.snapshots(t, batterySerialPrimaryAsset)[0]
				primary.mu.Lock()
				defer primary.mu.Unlock()
				if !slices.Equal(primary.requests, before) {
					t.Fatalf("freshness read triggered serial traffic: %d to %d requests", len(before), len(primary.requests))
				}
				return asset, before
			}
			time.Sleep(60 * time.Second)
			asset, _ := readRetained()
			if asset.Snapshot == nil || asset.Evaluation == nil {
				t.Fatalf("no retained snapshot at freshness threshold: %+v", asset)
			}
			var stale int
			for _, fact := range asset.Evaluation.Facts {
				if fact.Freshness == semreg.FreshnessStale && fact.EffectiveAvailability == semreg.AvailabilityDegraded {
					stale++
				}
			}
			if stale == 0 || !reflect.DeepEqual(initial.Snapshot.Facts, asset.Snapshot.Facts) {
				t.Fatalf("freshness threshold changed native facts or did not degrade %s: %+v", pub.source, asset.Evaluation.Facts)
			}
			// The receipt remains available for audit after retention expires,
			// but the public projection must withhold it and name the reason.
			time.Sleep(240 * time.Second)
			expired, requests := readRetained()
			if expired.Snapshot == nil || expired.Projection == nil ||
				!reflect.DeepEqual(initial.Snapshot.Facts, expired.Snapshot.Facts) {
				t.Fatalf("expiration changed the audit facts or omitted disposition: %+v", expired)
			}
			withheld := false
			for _, row := range expired.Projection.Dispositions {
				if row.ItemID == "storage.state.soc" {
					withheld = row.Outcome == "withheld" && row.Reason != nil && *row.Reason == "semantic.read.reason.fact_unavailable"
				}
			}
			if !withheld {
				t.Fatalf("expired charge was not withheld with its reason: %+v", expired.Projection.Dispositions)
			}
			if len(requests) <= initialRequests {
				t.Fatal("periodic refresh did not attempt to acquire new data")
			}
			for _, request := range requests[initialRequests:] {
				if request != requests[0] {
					t.Fatalf("failed refresh sent %x, want the first request %x", request, requests[0])
				}
			}
		})
	})
	t.Run("partial_failure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatterySerialFixture(t, false)
			primary := f.line(t, f.primaryPath, 1)
			sibling := f.line(t, batterySerialSiblingPath, 1)
			before := f.snapshots(t, batterySerialPrimaryAsset, f.siblingAsset)
			first := requireBatterySerialPublication(t, before[0], "75")
			second := requireBatterySerialPublication(t, before[1], "41")
			primary.mu.Lock()
			primary.fault = true
			primary.mu.Unlock()
			key := f.method(t, f.primary)
			data, failed := f.surface.call("driver_method_call", map[string]any{"key": key, "input": []byte("{}")})
			var outcome struct {
				Error  string
				Native []byte
			}
			batterySerialDecode(t, data, &outcome)
			if failed || outcome.Error != context.DeadlineExceeded.Error() || len(outcome.Native) != 0 {
				t.Fatalf("unanswered primary request should report a deadline without a value: %s", data)
			}
			healthy := f.observe(t, f.method(t, f.sibling))
			if !healthy.Qualified || healthy.UnitID != 8 || healthy.Status == nil || healthy.Status.SOCPercent != 41 {
				t.Fatalf("native sibling observation after fault: %+v, status %+v", healthy, healthy.Status)
			}
			after := f.snapshots(t, batterySerialPrimaryAsset, f.siblingAsset)
			if got := requireBatterySerialPublication(t, after[0], "75"); got != first {
				t.Fatalf("failed acquisition changed the last good publication: %+v / %+v", first, got)
			}
			if got := requireBatterySerialPublication(t, after[1], "41"); got.generation != second.generation || got.received == second.received {
				t.Fatalf("healthy sibling did not publish new data in the same generation: %+v / %+v", second, got)
			}
			if a, b := f.wireCount(t, f.primaryPath, primary), f.wireCount(t, batterySerialSiblingPath, sibling); a != 8 || b != 14 {
				t.Fatalf("fault / sibling requests = %d / %d, want 8 / 14", a, b)
			}
		})
	})
	t.Run("identity_conflict", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatterySerialFixture(t, true)
			id := declaredHostStatusID(f.primary)
			var refusal *managedSidecarStartError
			for _, entry := range f.sidecars.entries {
				if entry.descriptor.DriverID == id {
					errors.As(entry.withheld, &refusal)
				}
			}
			if refusal == nil || refusal.reason != drivermanager.ReasonConfigInvalid ||
				refusal.cause != "the kind and instance pair is already configured" {
				t.Fatalf("duplicate kind and instance was not explicitly refused: %v", refusal)
			}
			// Reuse the primary's instance key under a different registered
			// kind. A kind-blind admission check would refuse the battery.
			records := h08HostRecords(f.sidecars)
			i := slices.IndexFunc(records, func(record gatewayHostInstance) bool { return hostInstanceRef(record) == f.primary })
			if i < 0 {
				t.Fatal("configured primary was removed by the conflict")
			}
			other := referenceFieldbusInstance(t)
			other.Instance = records[i].Instance
			admitted, refused := configuredHostInstances([]gatewayHostInstance{records[i]}, []gatewayHostInstance{other})
			if len(refused) != 0 || len(admitted) != 1 || hostInstanceRef(admitted[0]) != f.primary {
				t.Fatalf("different driver kinds conflicted: admitted=%v refused=%v", admitted, refused)
			}
			f.mu.Lock()
			conflictOpens := len(f.lines[batterySerialConflictPath])
			f.mu.Unlock()
			if conflictOpens != 0 {
				t.Fatalf("refused configuration opened %d streams", conflictOpens)
			}
			assets := f.snapshots(t, batterySerialPrimaryAsset, f.siblingAsset)
			requireBatterySerialPublication(t, assets[0], "75")
			requireBatterySerialPublication(t, assets[1], "41")
			if got := f.snapshots(t, managedInstanceAsset(runtimecontrol.DriverID(f.primary.Instance)))[0]; got.Snapshot != nil || got.UnavailableReason == "" {
				t.Fatalf("conflicting entry published its derived asset: %+v", got)
			}
		})
	})
	t.Run("cleanup", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := startBatterySerialFixture(t, false)
			primary := f.line(t, f.primaryPath, 1)
			sibling := f.line(t, batterySerialSiblingPath, 1)
			key := f.method(t, f.primary)
			before := f.snapshots(t, batterySerialPrimaryAsset, f.siblingAsset)
			requireBatterySerialPublication(t, before[0], "75")
			healthy := requireBatterySerialPublication(t, before[1], "41")
			f.decide(t, life.MethodStop, life.ObservedStopped)
			primary.mu.Lock()
			closed := primary.closed
			primary.mu.Unlock()
			if !closed {
				t.Fatal("joined stop left the primary stream open")
			}
			assets := f.snapshots(t, batterySerialPrimaryAsset, f.siblingAsset)
			stopped := assets[0]
			if stopped.Snapshot != nil || stopped.Evaluation != nil || stopped.Projection != nil || len(stopped.Selections) != 0 ||
				stopped.UnavailableReason != "semantic.read.reason.source_unavailable" {
				t.Fatalf("stopped primary still serves publication: %+v", stopped)
			}
			if got := requireBatterySerialPublication(t, assets[1], "41"); got != healthy {
				t.Fatalf("stopping one battery changed the sibling: %+v / %+v", healthy, got)
			}
			if raw, failed := f.surface.call("driver_method_call", map[string]any{"key": key, "input": []byte("{}")}); !failed {
				t.Fatalf("retired native method accepted a call: %s", raw)
			}
			f.line(t, f.primaryPath, 1)
			f.line(t, batterySerialSiblingPath, 1)
			if a, b := f.wireCount(t, f.primaryPath, primary), f.wireCount(t, batterySerialSiblingPath, sibling); a != 7 || b != 7 {
				t.Fatalf("stop or subsequent reads emitted wire requests: %d / %d", a, b)
			}
			got := f.observe(t, f.method(t, f.sibling))
			if !got.Qualified || got.UnitID != 8 || got.Status == nil || got.Status.SOCPercent != 41 {
				t.Fatalf("sibling stopped acquiring after primary cleanup: %+v, status %+v", got, got.Status)
			}
			if a, b := f.wireCount(t, f.primaryPath, primary), f.wireCount(t, batterySerialSiblingPath, sibling); a != 7 || b != 14 {
				t.Fatalf("sibling observation after cleanup sent %d / %d requests", a, b)
			}
		})
	})
	for _, tc := range []struct {
		name string
		hold bool
	}{{"reset", false}, {"stale_generation", true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := startBatterySerialFixture(t, false)
				retired := f.line(t, f.primaryPath, 1)
				before := requireBatterySerialPublication(t, f.snapshots(t, batterySerialPrimaryAsset)[0], "75")
				initial, err := f.host.site.Snapshot(f.primary)
				if err != nil {
					t.Fatal(err)
				}
				var finished chan struct{}
				if tc.hold {
					key := f.method(t, f.primary)
					held := make(chan struct{})
					retired.mu.Lock()
					retired.held = held
					retired.mu.Unlock()
					finished = make(chan struct{})
					go func() {
						defer close(finished)
						f.surface.call("driver_method_call", map[string]any{"key": key, "input": []byte("{}")})
					}()
					select {
					case <-held:
						synctest.Wait()
					case <-finished:
						t.Fatal("retired observation finished before its wire barrier")
					case <-time.After(rctlBound):
						t.Fatal("retired observation never reached its wire barrier")
					}
				}

				// Startup has settled. Clear its open events before restarting.
				for len(f.opened) != 0 {
					<-f.opened
				}
				f.decide(t, life.MethodRestart, life.ObservedRunning)
				select {
				case path := <-f.opened:
					if path != f.primaryPath {
						t.Fatalf("restart opened %s, want %s", path, f.primaryPath)
					}
				case <-time.After(rctlBound):
					t.Fatal("restart did not open a successor stream")
				}
				ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
				defer cancel()
				running := waitForGatewayHostState(t, ctx, f.host, f.primary, life.ObservedRunning)
				if running.Epoch == initial.Epoch || running.Generation != 1 {
					t.Fatalf("restart lifecycle identity %s/%d -> %s/%d", initial.Epoch, initial.Generation, running.Epoch, running.Generation)
				}
				successor := f.line(t, f.primaryPath, 2)
				current := requireBatterySerialPublication(t, f.snapshots(t, batterySerialPrimaryAsset)[0], "64")
				if current.epoch == before.epoch || current.received == before.received ||
					current.source != before.source || current.resource != before.resource {
					t.Fatalf("restart did not replace the pack generation and observation: %+v / %+v", before, current)
				}
				requireBatterySerialTime(t, current, successor.started)
				if got := f.wireCount(t, f.primaryPath, successor); got != 7 {
					t.Fatalf("successor sent %d requests, want a complete observation", got)
				}
				if !tc.hold {
					return
				}
				select {
				case <-finished:
				case <-time.After(rctlBound):
					t.Fatal("retired request did not join")
				}
				retired.mu.Lock()
				cancelErr, closed := retired.cancelErr, retired.closed
				retired.mu.Unlock()
				if !errors.Is(cancelErr, context.Canceled) || !closed || !errors.Is(retired.deliverHeldReply(), io.ErrClosedPipe) {
					t.Fatalf("late reply was not fenced by restart cancellation and close: cancellation=%v closed=%t", cancelErr, closed)
				}
				after := f.snapshots(t, batterySerialPrimaryAsset)[0]
				if got := requireBatterySerialPublication(t, after, "64"); got != current {
					t.Fatalf("late reply changed successor: %+v / %+v", current, got)
				}
				for _, fact := range after.Snapshot.Facts {
					for _, candidate := range fact.Candidates {
						if candidate.SourceEpochID == nil || string(*candidate.SourceEpochID) != current.epoch {
							t.Fatalf("retired generation still has a candidate: %+v", candidate)
						}
					}
				}
				f.line(t, f.primaryPath, 2)
				if a, b := f.wireCount(t, f.primaryPath, retired), f.wireCount(t, f.primaryPath, successor); a != 8 || b != 7 {
					t.Fatalf("late reply changed wire counts: %d / %d", a, b)
				}
			})
		})
	}
}
