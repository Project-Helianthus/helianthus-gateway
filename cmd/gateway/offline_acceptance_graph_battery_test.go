package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	rootpkg "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

const (
	graphBatteryOtherInstance = "battery-other"
	graphBatteryPackKind      = semreg.DefinitionID("resource.battery_pack")
	// graphBatteryCells319 is one synthetic 0x319 payload: cell 3 holds the
	// highest voltage and cell 12 the lowest.
	graphBatteryCells319 = "000d7a0c30030c00"
)

// graphBatteryInstance is one configured instance whose receiver opened.
type graphBatteryInstance struct {
	asset   semreg.AssetID
	reading graphBatteryReading
	// pack is the resource identifier that the family states. It is empty
	// where the gateway allocates an identifier.
	pack semreg.ResourceID
	// components lists every resource of the asset as "kind slot < parent
	// kind". The pack is listed by its kind alone.
	components []string
	// relations lists every relation instance of the asset as "definition
	// from-slot > to-kind". Empty means the asset must state none.
	relations []string
}

type graphBatteryReading struct {
	fact  semreg.DefinitionID
	value string
	unit  semreg.DefinitionID
}

func graphBatterySOC(value string) graphBatteryReading {
	return graphBatteryReading{"storage.state.soc", value, "unit.ratio"}
}

// graphBatteryRun is one family acquired through the managed composed host.
type graphBatteryRun struct {
	surface   managedReplaySurface
	host      *gatewayHost
	instances []graphBatteryInstance
	// restart restarts the first instance with relations or, without one, the
	// first instance, and acquires the same synthetic input again.
	restart func(t *testing.T) semreg.AssetID
	// foreign delivers input of another source context to the first receiver.
	foreign            func(t *testing.T)
	portal             *http.ServeMux
	configuredTopology func(*testing.T)
}

func graphBatteryFamilies() []struct {
	name  string
	start func(*testing.T) *graphBatteryRun
} {
	return []struct {
		name  string
		start func(*testing.T) *graphBatteryRun
	}{
		{"serial", startGraphBatterySerial},
		{"modules", startGraphBatteryModules},
		{"power_conversion", startGraphBatteryPowerConversion},
		{"link", startGraphBatteryLink},
	}
}

// startGraphBatterySerial composes the flag-configured pack and two declared
// packs that each name their own battery and storage system.
func startGraphBatterySerial(t *testing.T) *graphBatteryRun {
	t.Helper()
	f := &batterySerialFixture{
		lines: map[string][]*batterySerialLine{}, requests: map[string][]string{}, opened: make(chan string, 8),
	}
	batterySerialDecode(t, recordedFile(t, "m2m/device-data.json"), &f.device)
	f.primaryPath = f.device.Battery.SerialPath
	f.siblingAsset = managedInstanceAsset("battery-sibling")

	var prefix string
	for _, arg := range f.device.GatewayFlags {
		if name, ok := strings.CutSuffix(arg, "-asset-id="+f.device.Battery.AssetRef); ok {
			prefix = name + "-"
		}
	}
	var flags []string
	for _, arg := range f.device.GatewayFlags {
		if prefix != "" && strings.HasPrefix(arg, prefix) {
			flags = append(flags, arg)
		}
	}
	previous := flag.CommandLine
	t.Cleanup(func() { flag.CommandLine = previous })
	cfg, fs := parseGatewayFlagSet(t, flags...)
	flag.CommandLine = fs
	base := h08HostRecords(prepareManagedSidecars(t.Context(), cfg, newTestSemanticHub(t), rctlGUID, nil))
	if len(base) != 1 || base[0].asset != batterySerialPrimaryAsset {
		t.Fatalf("battery flags did not produce the configured primary: %+v", base)
	}
	f.primary = hostInstanceRef(base[0])
	f.sibling = life.Ref{Driver: f.primary.Driver, Instance: batterySerialSibling}

	declare := func(instance, path string, unit byte, battery, system string) map[string]any {
		var transport map[string]any
		var options map[string]map[string]any
		batterySerialDecode(t, base[0].Transport, &transport)
		batterySerialDecode(t, base[0].Options, &options)
		transport["serial_path"] = path
		for _, option := range options {
			option["unit_id"], option["battery"], option["system"] = unit, battery, system
		}
		return map[string]any{"kind": base[0].Kind, "instance": instance, "transport": transport, "options": options}
	}
	declared, err := json.Marshal([]map[string]any{
		declare(batterySerialSibling, batterySerialSiblingPath, 8, "rack-a", "system-a"),
		declare(graphBatteryOtherInstance, batterySerialConflictPath, 9, "rack-b", "system-b"),
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg, fs = parseGatewayFlagSet(t, append(flags, "-host-instances="+string(declared))...)
	flag.CommandLine = fs

	hub := newTestSemanticHub(t)
	f.sidecars = prepareManagedSidecars(t.Context(), cfg, hub, rctlGUID, nil)
	records := h08HostRecords(f.sidecars)
	factories := gatewayDriverFactories()
	index := -1
	for i, factory := range factories {
		if slices.Contains(factory.Descriptor().Kinds, f.primary.Driver) {
			index = i
		}
	}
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
	synctest.Wait()

	flat := []string{
		"resource.battery_cell cell-17 < resource.battery_pack",
		"resource.battery_cell cell-20 < resource.battery_pack",
		"resource.battery_pack",
	}
	parented := func(battery, system string) graphBatteryInstance {
		return graphBatteryInstance{
			components: append(slices.Clone(flat), "resource.battery "+battery, "resource.storage_system "+system),
			relations: []string{
				"storage.relation.battery_pack " + battery + " > resource.battery_pack",
				"storage.relation.system_battery " + system + " > resource.battery",
			},
		}
	}
	sibling, other := parented("rack-a", "system-a"), parented("rack-b", "system-b")
	sibling.asset, other.asset = f.siblingAsset, managedInstanceAsset(graphBatteryOtherInstance)
	sibling.reading, other.reading = graphBatterySOC("41/100"), graphBatterySOC("93/100")
	run := &graphBatteryRun{
		surface: f.surface, host: f.host, portal: graphBatteryPortal(t, f.host, records),
		// The flag-configured pack names no battery, so it states no relation.
		instances: []graphBatteryInstance{{asset: batterySerialPrimaryAsset, reading: graphBatterySOC("3/4"), components: flat, relations: []string{}}, sibling, other},
	}
	run.restart = func(t *testing.T) semreg.AssetID {
		graphBatteryRestart(t, t.Context(), f.host, f.sibling, func() {})
		f.line(t, batterySerialSiblingPath, 2)
		return f.siblingAsset
	}

	return run
}

func startGraphBatteryModules(t *testing.T) *graphBatteryRun {
	t.Helper()
	f := startBatteryModules(t, false, false)
	offset := f.Samples["initial"].OffsetMillis
	cells := func(t *testing.T, input *recordedFieldbusInput, sequence uint64) {
		sample := batteryModuleSample{Identifier: 0x319, Payload: graphBatteryCells319, Sequence: sequence, OffsetMillis: offset + 1}
		input.deliver(t, f.ctx, sample.record(t))
	}
	acquire := func(t *testing.T, input *recordedFieldbusInput, sample string, sequence uint64) {
		f.deliver(t, input, sample)
		cells(t, input, sequence)
		synctest.Wait()
	}
	acquire(t, f.input, "initial", 1001)
	acquire(t, f.peer, "peer", 1002)
	instance := func(ref life.Ref, reading graphBatteryReading) graphBatteryInstance {
		return graphBatteryInstance{
			asset:     gatewayInstanceAsset(ref.Driver, ref.Instance),
			reading:   reading,
			pack:      semreg.ResourceID(f.ResourcePrefix + string(ref.Instance) + "/battery"),
			relations: []string{},
			components: []string{
				"resource.battery_cell cell-12 < resource.battery_pack",
				"resource.battery_cell cell-3 < resource.battery_pack",
				"resource.battery_pack",
			},
		}
	}
	run := &graphBatteryRun{surface: f.surface, host: f.host, portal: graphBatteryPortal(t, f.host, fieldbusRecords(f.sidecars.hostInstances, f.primary.Driver)), instances: []graphBatteryInstance{instance(f.primary, graphBatterySOC("4/5")), instance(f.sibling, graphBatterySOC("41/100"))}}
	run.configuredTopology = func(t *testing.T) {
		graphBatteryConfiguredTopology(t, run.instances[0].pack, f.sidecars.hostInstances, f.primary, f.sibling, f.input.index, f.peer.index,
			[]recordedFieldbusRecord{f.Samples["initial"].record(t)}, []recordedFieldbusRecord{f.Samples["peer"].record(t)})
	}
	run.restart = func(t *testing.T) semreg.AssetID {
		graphBatteryRestart(t, f.ctx, f.host, f.primary, func() {
			f.requireClosed(t, f.input)
			waitRecordedFieldbusEvent(t, f.ctx, f.next.waiting, "successor receive")
		})
		acquire(t, f.next, "successor", 1003)
		return run.instances[0].asset
	}
	return run
}

func startGraphBatteryPowerConversion(t *testing.T) *graphBatteryRun {
	t.Helper()
	f := startPowerConversionFixture(t, powerConversionSetup{successor: true})
	f.data.Records["cells"] = "1903000008000000" + graphBatteryCells319
	primary, sibling := f.acquire(t)
	f.deliver(t, primary, "cells")
	f.deliver(t, sibling, "cells")
	instance := func(ref life.Ref, pack string, reading graphBatteryReading) graphBatteryInstance {
		return graphBatteryInstance{
			asset:     gatewayInstanceAsset(ref.Driver, ref.Instance),
			reading:   reading,
			pack:      semreg.ResourceID(pack),
			relations: []string{},
			components: []string{
				"resource.battery_cell cell-12 < resource.battery_pack",
				"resource.battery_cell cell-3 < resource.battery_pack",
				"resource.battery_pack",
			},
		}
	}
	run := &graphBatteryRun{surface: f.surface, host: f.host, portal: graphBatteryPortal(t, f.host, fieldbusRecords(f.sidecars.hostInstances, f.ref.Driver)), instances: []graphBatteryInstance{instance(f.ref, f.data.Observations["primary"].Resource, graphBatterySOC("3/4")), instance(f.peer, f.data.Observations["sibling"].Resource, graphBatterySOC("41/100"))}}
	run.configuredTopology = func(t *testing.T) {
		graphBatteryConfiguredTopology(t, run.instances[0].pack, f.sidecars.hostInstances, f.ref, f.peer, primary.index, sibling.index,
			[]recordedFieldbusRecord{f.record(t, "identity_codes"), f.record(t, "identity_family"), f.record(t, "measurement")},
			[]recordedFieldbusRecord{f.record(t, "sibling_measurement")})
	}
	run.restart = func(t *testing.T) semreg.AssetID {
		ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
		defer cancel()
		graphBatteryRestart(t, ctx, f.host, f.ref, func() {
			f.closed(t, primary)
			successor := f.running(t, f.primary, 2)
			f.deliver(t, successor, "identity_codes", "identity_family", "measurement", "capacity", "cells")
		})
		return run.instances[0].asset
	}
	run.foreign = func(t *testing.T) {
		// An extended 0x1806 frame of the LINK context arrives on a PCS
		// receiver.
		f.data.Records["link"] = "02f4069808000000107a0d03300ce40c"
		f.deliver(t, primary, "link")
	}
	return run
}

func startGraphBatteryLink(t *testing.T) *graphBatteryRun {
	t.Helper()
	f := startBatteryLink(t, false, false)
	// 0x1806: highest voltage, cell 3 as the lowest and its voltage.
	cells := func(identifier string, sequence uint64) batteryLinkFrame {
		return batteryLinkFrame{Identifier: identifier, Payload: "107a0d03300ce40c", Sequence: sequence}
	}
	f.deliver(t, f.input, f.fixture.Initial)
	f.deliver(t, f.input, cells("9806f402", 11))
	f.deliver(t, f.sibling, f.fixture.Sibling)
	f.deliver(t, f.sibling, cells("9806f403", 21))
	synctest.Wait()
	instance := func(ref life.Ref, pack, source string, reading graphBatteryReading) graphBatteryInstance {
		return graphBatteryInstance{
			asset:     gatewayInstanceAsset(ref.Driver, ref.Instance),
			reading:   reading,
			pack:      semreg.ResourceID(pack),
			relations: []string{},
			components: []string{
				"resource.battery_cell cell-3 < resource.battery_module",
				"resource.battery_module module-" + source + " < resource.battery_pack",
				"resource.battery_pack",
			},
		}
	}
	run := &graphBatteryRun{surface: f.surface, host: f.host, portal: graphBatteryPortal(t, f.host, fieldbusRecords(f.sidecars.hostInstances, f.primary.Driver)), instances: []graphBatteryInstance{instance(f.primary, f.fixture.PrimaryPack, "02", graphBatteryReading{"storage.state.cycle_count", "5/2", "unit.one"}), instance(f.peer, batteryLinkPeerPack, "03", graphBatteryReading{"storage.state.cycle_count", "14/5", "unit.one"})}}
	run.configuredTopology = func(t *testing.T) {
		graphBatteryConfiguredTopology(t, run.instances[0].pack, f.sidecars.hostInstances, f.primary, f.peer, f.input.index, f.sibling.index,
			[]recordedFieldbusRecord{f.fixture.Initial.record(t, time.Millisecond)},
			[]recordedFieldbusRecord{f.fixture.Sibling.record(t, time.Millisecond)})
	}
	run.restart = func(t *testing.T) semreg.AssetID {
		graphBatteryRestart(t, f.ctx, f.host, f.primary, func() {
			f.closed(t, f.input)
			waitRecordedFieldbusEvent(t, f.ctx, f.replacement.waiting, "replacement receive")
		})
		f.deliver(t, f.replacement, f.fixture.Replacement)
		f.deliver(t, f.replacement, cells("9806f402", 2))
		synctest.Wait()
		return run.instances[0].asset
	}
	run.foreign = func(t *testing.T) {
		// A standard 0x319 frame of the PCS context and then the peer's source
		// address arrive on the primary's receiver.
		f.deliver(t, f.input, batteryLinkFrame{Identifier: "319", Payload: graphBatteryCells319, Sequence: 13})
		f.deliver(t, f.input, cells("9806f403", 12))
		f.deliver(t, f.input, f.fixture.SiblingNext)
		synctest.Wait()
	}
	return run
}

// The CAN owner admits an operator system-to-battery relation and leaves
// battery-to-pack and pack-to-interface relations unstated. The same labels
// in two assets must still produce disjoint resources and endpoints.
func graphBatteryConfiguredTopology(t *testing.T, fixturePack semreg.ResourceID, records []gatewayHostInstance, first, second life.Ref, firstIndex, secondIndex int, firstFrames, secondFrames []recordedFieldbusRecord) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	inputs := &recordedFieldbusSources{inputs: map[string][]*recordedFieldbusInput{}, opens: map[string]int{}}
	config := func(ref life.Ref, index int) (gatewayHostInstance, *recordedFieldbusInput) {
		at := slices.IndexFunc(records, func(record gatewayHostInstance) bool { return hostInstanceRef(record) == ref })
		if at < 0 {
			t.Fatalf("%v has no composed record", ref)
		}
		record := records[at]
		var options map[string]json.RawMessage
		var transport struct{ Interface string }
		batterySerialDecode(t, record.Options, &options)
		batterySerialDecode(t, record.Transport, &transport)
		options["system"], options["battery"] = json.RawMessage(`"declared-system"`), json.RawMessage(`"declared-battery"`)
		var err error
		record.Options, err = json.Marshal(options)
		if err != nil {
			t.Fatal(err)
		}
		input := newRecordedFieldbusInput(index)
		inputs.inputs[transport.Interface] = []*recordedFieldbusInput{input}
		return record, input
	}
	a, aInput := config(first, firstIndex)
	b, bInput := config(second, secondIndex)
	origin := time.Now().Add(-2 * time.Second)
	host := startRecordedFieldbusHost(t, t.Context(), []gatewayHostInstance{a, b}, first.Driver, origin, inputs)
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	builder, broadcast := composedSurfaceHTTPParts()
	cfg := rootpkg.DefaultConfig()
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	provider := newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: newTestSemanticHub(t)})
	serveManagedInstanceAssets(provider, gatewayComposedSurfaceState.Load())
	query, snapshot, subscription, server, err := newHTTPControlPlaneSemanticHandlers(builder, broadcast, provider)
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), nil, query, snapshot, subscription, server)
	run := &graphBatteryRun{host: host, surface: managedReplaySurface{t: t, mux: mux}}
	for _, side := range []struct {
		ref    life.Ref
		input  *recordedFieldbusInput
		frames []recordedFieldbusRecord
	}{{first, aInput, firstFrames}, {second, bInput, secondFrames}} {
		waitForGatewayHostState(t, ctx, host, side.ref, life.ObservedRunning)
		waitRecordedFieldbusEvent(t, ctx, side.input.waiting, "configured receiver")
		for _, frame := range side.frames {
			side.input.deliver(t, ctx, frame)
		}
		run.instances = append(run.instances, graphBatteryInstance{asset: gatewayInstanceAsset(side.ref.Driver, side.ref.Instance)})
	}
	synctest.Wait()
	for id, asset := range graphBatteryAssets(t, run) {
		namespace, _, _ := strings.Cut(string(fixturePack), "/")
		prefix := fmt.Sprintf("%s/asset/%x/", namespace, sha256.Sum256([]byte(id)))
		from, to := semreg.ResourceID(prefix+"storage-system/@declared-system"), semreg.ResourceID(prefix+"storage-battery/@declared-battery")
		if len(asset.Snapshot.Relations) != 1 {
			t.Fatalf("%s: configured CAN has %d relations, want only system_battery", id, len(asset.Snapshot.Relations))
		}
		relation := asset.Snapshot.Relations[0]
		if relation.Definition.ID != "storage.relation.system_battery" || relation.From != from || relation.To != to ||
			relation.State != semreg.LinkQualified || len(relation.Basis) == 0 || relation.Origin.Kind != semreg.OriginOperator {
			t.Fatalf("%s: unexpected CAN topology %+v", id, relation)
		}
		listed := graphBatteryListed(t, run)
		for resource, kind := range map[semreg.ResourceID]semreg.DefinitionID{from: "resource.storage_system", to: "resource.battery"} {
			if !slices.ContainsFunc(listed.Resources, func(row graph.ResourceEntry) bool {
				return row.ResourceID == resource && row.AssetID == id && row.Kind == kind
			}) {
				t.Fatalf("%s: configured endpoint %s (%s) is absent from the graph", id, resource, kind)
			}
		}
		var walk graph.TraversalPage
		graphBatteryQuery(t, run, "semantic_traversal", fmt.Sprintf(`(entry:{kind:"resource",resource:%q},planes:["physical"],direction:"both",depth:2,page_size:%d,cut_id:%q)`, from, graph.MaxPageSize, listed.CutID), &walk)
		if walk.CutID != listed.CutID || len(walk.Relations) != 1 || walk.Relations[0].From != from || walk.Relations[0].To != to ||
			walk.Relations[0].AssetID != id || walk.Relations[0].Definition.ID != relation.Definition.ID || walk.Relations[0].Coherence != graph.CoherenceCoherent {
			t.Fatalf("%s: traversal did not return the configured edge: %+v", id, walk.Relations)
		}
	}
}

func graphBatteryPortal(t *testing.T, host *gatewayHost, records []gatewayHostInstance) *http.ServeMux {
	t.Helper()
	contributions, _ := followedPages(t, host, describingFactories(t, records)...)
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(host, source)
	mux := http.NewServeMux()
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{}, source)
	synctest.Wait()
	return mux
}

func graphBatteryPortalRow(t *testing.T, catalog catalogv1.Catalog, instance graphBatteryInstance, pack semreg.ResourceID, listed graph.ResourcePage) catalogv1.Resource {
	t.Helper()
	var matches []catalogv1.Resource
	for _, row := range catalog.Resources {
		if row.ID == string(pack) {
			matches = append(matches, row)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("%s: catalog has %d rows for pack %s, all row IDs %v", instance.asset, len(matches), pack, portalRowIDs(catalog.Resources))
	}
	row := matches[0]
	if row.State != "CURRENT" || row.Source.AssetID != string(instance.asset) || row.Source.Revision != string(listed.CutID) ||
		!slices.Contains(listed.Members, graph.CutMember{AssetID: instance.asset, SnapshotID: semreg.SnapshotID(row.Source.SnapshotID)}) {
		t.Fatalf("%s: Portal row %s (%s) is outside the graph cut: %+v", instance.asset, pack, row.State, listed.Members)
	}
	return row
}

func graphBatteryRestart(t *testing.T, ctx context.Context, host *gatewayHost, ref life.Ref, acquire func()) {
	t.Helper()
	before, err := host.site.Snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, ctx, host.site, ref, life.MethodRestart, before.DesiredRevision)
	synctest.Wait()
	acquire()
	after := waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)
	if after.Epoch == before.Epoch && after.Generation == before.Generation {
		t.Fatalf("restart reused lifecycle generation %+v", after)
	}
	synctest.Wait()
}

// graphBatteryQuery posts one GraphQL field as the Portal page does and decodes
// the canonical record that it returns.
func graphBatteryQuery(t *testing.T, run *graphBatteryRun, field, arguments string, out any) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"query": "query PortalGraph { " + field + arguments + " }", "operationName": "PortalGraph"})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	run.surface.mux.ServeHTTP(response, request)
	var reply struct {
		Data   map[string]string
		Errors []json.RawMessage
	}
	if err := json.Unmarshal(response.Body.Bytes(), &reply); err != nil || len(reply.Errors) != 0 || reply.Data[field] == "" {
		t.Fatalf("GraphQL %s%s: status %d, %s, %v", field, arguments, response.Code, response.Body, err)
	}
	batterySerialDecode(t, []byte(reply.Data[field]), out)
}

func graphBatteryTool(t *testing.T, run *graphBatteryRun, tool string, arguments, out any) {
	t.Helper()
	data, failed := run.surface.call(tool, arguments)
	if failed {
		t.Fatalf("%s %+v failed: %s", tool, arguments, data)
	}
	batterySerialDecode(t, data, out)
}

func graphBatteryAssets(t *testing.T, run *graphBatteryRun) map[semreg.AssetID]semanticview.Asset {
	t.Helper()
	ids := make([]semreg.AssetID, 0, len(run.instances))
	for _, instance := range run.instances {
		ids = append(ids, instance.asset)
	}
	slices.Sort(ids)
	var view semanticview.View
	graphBatteryTool(t, run, mcp.SemanticSnapshotTool, map[string]any{"asset_ids": ids}, &view)
	assets := map[semreg.AssetID]semanticview.Asset{}
	for _, asset := range view.Assets {
		if asset.Snapshot == nil || asset.Projection == nil {
			t.Fatalf("%s has no live publication: %s", asset.AssetID, asset.UnavailableReason)
		}
		assets[asset.AssetID] = asset
	}
	if len(assets) != len(ids) {
		t.Fatalf("snapshot returned %d assets, want %d", len(assets), len(ids))
	}
	return assets
}

func graphBatteryNames(key semreg.FactKey, resource semreg.ResourceID) bool {
	return slices.ContainsFunc(key.Dimensions, func(dimension semreg.Dimension) bool {
		return dimension.Value.Text != nil && *dimension.Value.Text == string(resource)
	})
}

// graphBatteryShape checks the component edges of one asset and returns its
// pack and its relation instances.
func graphBatteryShape(t *testing.T, instance graphBatteryInstance, snapshot semreg.Snapshot) semreg.ResourceID {
	t.Helper()
	resources := map[semreg.ResourceID]semreg.Resource{}
	var packs []semreg.ResourceID
	for _, resource := range snapshot.Resources {
		if resource.State != semreg.ResourceCurrent {
			t.Fatalf("%s holds a resource that is not current: %+v", instance.asset, resource)
		}
		resources[resource.ResourceID] = resource
		if resource.Kind == graphBatteryPackKind {
			packs = append(packs, resource.ResourceID)
		}
	}
	if len(packs) != 1 || instance.pack != "" && packs[0] != instance.pack {
		t.Fatalf("%s packs = %v, want one %s", instance.asset, packs, instance.pack)
	}
	slot := func(resource semreg.Resource) string {
		if resource.Anchor.Slot == nil {
			t.Fatalf("resource has no anchor slot: %+v", resource)
		}
		return *resource.Anchor.Slot
	}
	var components []string
	for _, resource := range resources {
		switch {
		case resource.Kind == graphBatteryPackKind:
			if resource.Anchor.Parent != nil {
				t.Fatalf("pack has a parent anchor: %+v", resource)
			}
			components = append(components, string(resource.Kind))
		case resource.Anchor.Parent == nil:
			components = append(components, string(resource.Kind)+" "+slot(resource))
		default:
			parent, held := resources[*resource.Anchor.Parent]
			if !held || resource.Anchor.Class != semreg.AnchorComponent {
				t.Fatalf("%s component %s has no held parent: %+v", instance.asset, resource.ResourceID, resource.Anchor)
			}
			components = append(components, string(resource.Kind)+" "+slot(resource)+" < "+string(parent.Kind))
		}
	}
	slices.Sort(components)
	want := slices.Sorted(slices.Values(instance.components))
	if !slices.Equal(components, want) {
		t.Fatalf("%s components\n got %v\nwant %v", instance.asset, components, want)
	}
	var relations []string
	for _, relation := range snapshot.Relations {
		from, fromHeld := resources[relation.From]
		to, toHeld := resources[relation.To]
		if !fromHeld || !toHeld || relation.State != semreg.LinkQualified {
			t.Fatalf("%s relation lacks a current endpoint or is not qualified: %+v", instance.asset, relation)
		}
		relations = append(relations, string(relation.Definition.ID)+" "+slot(from)+" > "+string(to.Kind))
	}
	slices.Sort(relations)
	if !slices.Equal(relations, instance.relations) {
		t.Fatalf("%s relations\n got %v\nwant %v", instance.asset, relations, instance.relations)
	}
	return packs[0]
}

// graphBatteryPlanes applies the catalog's membership rule to one resource: the
// planes of its kind that its anchor class or an element about it reaches.
func graphBatteryPlanes(t *testing.T, catalog *graph.Catalog, snapshot semreg.Snapshot, resource semreg.Resource) []graph.PlaneID {
	t.Helper()
	element := func(id semreg.DefinitionID, kind graph.ElementKind) graph.Element {
		for _, row := range catalog.Elements() {
			if row.ElementKind == kind && row.Ref.ID == id {
				return row
			}
		}
		t.Fatalf("catalog has no %s %s", kind, id)
		return graph.Element{}
	}
	reached := map[graph.PlaneID]bool{}
	reach := func(planes []graph.PlaneID) {
		for _, plane := range planes {
			reached[plane] = true
		}
	}
	if resource.Anchor.Class == semreg.AnchorEquipment || resource.Anchor.Class == semreg.AnchorComponent {
		reached[graph.PlanePhysical] = true
	}
	for _, fact := range snapshot.Facts {
		row := element(fact.Key.FactID, graph.KindFact)
		if row.Fact == nil || row.Fact.Subject.Dimension == nil {
			continue
		}
		for _, dimension := range fact.Key.Dimensions {
			if dimension.ID == row.Fact.Subject.Dimension.ID && dimension.Value.Text != nil && *dimension.Value.Text == string(resource.ResourceID) {
				reach(row.Planes)
			}
		}
	}
	for _, service := range snapshot.Services {
		if service.Resource == nil || *service.Resource != resource.ResourceID || service.Availability == semreg.AvailabilityWithdrawn {
			continue
		}
		reach(element(service.Definition.ID, graph.KindService).Planes)
		for _, capability := range snapshot.Capabilities {
			if capability.ServiceInstance == service.InstanceID && capability.Availability != semreg.AvailabilityWithdrawn {
				reach(element(capability.Definition.ID, graph.KindCapability).Planes)
			}
		}
	}
	for _, relation := range snapshot.Relations {
		if relation.From == resource.ResourceID || relation.To == resource.ResourceID {
			reach(element(relation.Definition.ID, graph.KindRelation).Planes)
		}
	}
	var planes []graph.PlaneID
	for _, plane := range element(resource.Kind, graph.KindResourceKind).Planes {
		if reached[plane] {
			planes = append(planes, plane)
		}
	}
	return planes
}

// graphBatteryListed reads every resource of the served cut through MCP and
// requires GraphQL to give the same record for that cut.
func graphBatteryListed(t *testing.T, run *graphBatteryRun) graph.ResourcePage {
	t.Helper()
	var listed, queried graph.ResourcePage
	graphBatteryTool(t, run, mcp.SemanticResourcesListTool, map[string]any{"page_size": graph.MaxPageSize}, &listed)
	graphBatteryQuery(t, run, "semantic_resources", fmt.Sprintf("(page_size:%d,cut_id:%q)", graph.MaxPageSize, listed.CutID), &queried)
	if listed.NextPage != "" || !reflect.DeepEqual(listed, queried) {
		t.Fatalf("resource reads differ between MCP and GraphQL:\n%+v\n%+v", listed, queried)
	}
	return listed
}

// graphBatteryPacks counts the battery pack resources of the served cut.
func graphBatteryPacks(listed graph.ResourcePage) int {
	count := 0
	for _, entry := range listed.Resources {
		if entry.Kind == graphBatteryPackKind {
			count++
		}
	}
	return count
}

// graphBatteryIdentity is the set of asset and resource pairs of the family.
func graphBatteryIdentity(assets map[semreg.AssetID]semanticview.Asset) []string {
	var identity []string
	for id, asset := range assets {
		for _, resource := range asset.Snapshot.Resources {
			identity = append(identity, string(id)+" "+string(resource.Kind)+" "+string(resource.ResourceID))
		}
		for _, relation := range asset.Snapshot.Relations {
			identity = append(identity, string(id)+" "+string(relation.Definition.ID)+" "+string(relation.From)+" "+string(relation.To))
		}
	}
	slices.Sort(identity)
	return identity
}

func TestComposedBatteryGraphAndPortal(t *testing.T) {
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range graphBatteryFamilies() {
		t.Run(family.name, func(t *testing.T) {
			t.Run("resources", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					run := family.start(t)
					assets := graphBatteryAssets(t, run)
					listed := graphBatteryListed(t, run)
					if got := graphBatteryPacks(listed); got != len(run.instances) {
						t.Fatalf("graph holds %d packs, want %d", got, len(run.instances))
					}
					packs, charges := map[semreg.ResourceID]bool{}, map[string]bool{}
					for _, instance := range run.instances {
						snapshot := *assets[instance.asset].Snapshot
						pack := graphBatteryShape(t, instance, snapshot)
						packs[pack] = true
						for _, resource := range snapshot.Resources {
							if !slices.ContainsFunc(listed.Resources, func(entry graph.ResourceEntry) bool {
								return entry.AssetID == instance.asset && entry.ResourceID == resource.ResourceID && entry.Kind == resource.Kind
							}) {
								t.Fatalf("%s resource %s is not listed in the graph", instance.asset, resource.ResourceID)
							}
						}
						var values []string
						for _, fact := range snapshot.Facts {
							if !graphBatteryNames(fact.Key, pack) {
								continue
							}
							for _, candidate := range fact.Candidates {
								raw, err := json.Marshal(candidate.Value)
								if err != nil {
									t.Fatal(err)
								}
								values = append(values, string(fact.Key.FactID)+"="+string(raw))
							}
						}
						slices.Sort(values)
						if len(values) == 0 {
							t.Fatalf("%s states no observation of its pack", instance.asset)
						}
						charges[strings.Join(values, "\n")] = true
					}
					if len(packs) != len(run.instances) || len(charges) != len(run.instances) {
						t.Fatalf("instances share a pack or its observations: packs %v, observations %v", packs, charges)
					}
					if run.foreign != nil {
						run.foreign(t)
						afterForeign := graphBatteryAssets(t, run)
						if got, want := graphBatteryIdentity(afterForeign), graphBatteryIdentity(assets); !slices.Equal(got, want) {
							t.Fatalf("another source context changed the graph:\n got %v\nwant %v", got, want)
						}
						for id, asset := range assets {
							if !reflect.DeepEqual(afterForeign[id].Snapshot.Facts, asset.Snapshot.Facts) {
								t.Fatalf("another source context changed the facts of %s", id)
							}
						}
						if got := graphBatteryPacks(graphBatteryListed(t, run)); got != len(run.instances) {
							t.Fatalf("another source context added a pack: %d", got)
						}
					}
					before := graphBatteryIdentity(assets)
					restarted := run.restart(t)
					after := graphBatteryAssets(t, run)
					if got := graphBatteryIdentity(after); !slices.Equal(got, before) {
						t.Fatalf("restart changed the canonical identity:\n got %v\nwant %v", got, before)
					}
					current := func(asset semanticview.Asset) []semreg.SourceEpochID {
						var epochs []semreg.SourceEpochID
						for _, source := range asset.Snapshot.Sources {
							if source.State == semreg.SourceCurrent {
								epochs = append(epochs, source.SourceEpochID)
							}
						}
						return epochs
					}
					if old, next := current(assets[restarted]), current(after[restarted]); len(old) != 1 || len(next) != 1 || old[0] == next[0] {
						t.Fatalf("restart did not publish from a new source epoch: %v / %v", old, next)
					}
				})
			})
			t.Run("relations", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					run := family.start(t)
					assets := graphBatteryAssets(t, run)
					for _, instance := range run.instances {
						snapshot := *assets[instance.asset].Snapshot
						pack := graphBatteryShape(t, instance, snapshot)
						var walk graph.TraversalPage
						graphBatteryTool(t, run, mcp.SemanticTraverseTool, map[string]any{
							"entry":  map[string]any{"kind": "resource", "resource": pack},
							"planes": []string{"physical"}, "direction": "both", "depth": 2, "page_size": graph.MaxPageSize,
						}, &walk)
						var queried graph.TraversalPage
						graphBatteryQuery(t, run, "semantic_traversal", fmt.Sprintf(
							`(entry:{kind:"resource",resource:%q},planes:["physical"],direction:"both",depth:2,page_size:%d,cut_id:%q)`,
							pack, graph.MaxPageSize, walk.CutID), &queried)
						if !reflect.DeepEqual(walk, queried) {
							t.Fatalf("traversal differs between MCP and GraphQL:\n%+v\n%+v", walk, queried)
						}
						if len(walk.Relations) != len(instance.relations) {
							t.Fatalf("%s pack reaches %d relations, want %d: %+v", instance.asset, len(walk.Relations), len(instance.relations), walk.Relations)
						}
						reached := func(id semreg.ResourceID) bool {
							return slices.ContainsFunc(walk.Resources, func(row graph.ReachedResource) bool {
								return row.ResourceID == id && row.AssetID == instance.asset
							})
						}
						for _, relation := range walk.Relations {
							if !reached(relation.From) || !reached(relation.To) || relation.Coherence != graph.CoherenceCoherent {
								t.Fatalf("%s edge lacks an endpoint of its own asset: %+v", instance.asset, relation)
							}
						}
					}
					if family.name != "serial" {
						if run.configuredTopology == nil {
							t.Fatal("configured CAN topology fixture is missing")
						}
						run.configuredTopology(t)
					}
				})
			})
			t.Run("plane_membership", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					run := family.start(t)
					assets := graphBatteryAssets(t, run)
					listed := graphBatteryListed(t, run)
					if listed.Catalog != catalog.Digest() {
						t.Fatalf("served catalog %s is not the pinned catalog %s", listed.Catalog, catalog.Digest())
					}
					for _, instance := range run.instances {
						snapshot := *assets[instance.asset].Snapshot
						for _, resource := range snapshot.Resources {
							want := graphBatteryPlanes(t, catalog, snapshot, resource)
							at := slices.IndexFunc(listed.Resources, func(entry graph.ResourceEntry) bool {
								return entry.AssetID == instance.asset && entry.ResourceID == resource.ResourceID
							})
							if at < 0 || len(want) == 0 || !slices.Equal(listed.Resources[at].Planes, want) {
								t.Fatalf("%s %s planes differ from the catalog rule %v: %+v", instance.asset, resource.ResourceID, want, listed.Resources)
							}
						}
					}
				})
			})
			t.Run("lens_parity", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					run := family.start(t)
					assets := graphBatteryAssets(t, run)
					listed := graphBatteryListed(t, run)
					packs := map[semreg.AssetID]semreg.ResourceID{}
					for _, instance := range run.instances {
						packs[instance.asset] = graphBatteryShape(t, instance, *assets[instance.asset].Snapshot)
					}
					rootFacts := map[semreg.CandidateID]bool{}
					for _, lens := range catalog.Lenses() {
						if family.name != "serial" && lens.ID != "lens.energy_flow" && lens.ID != "lens.equipment_composition" {
							continue
						}
						depth := lens.MaxDepth
						if depth == 0 {
							depth = graph.MaxTraversalDepth
						}
						arguments := map[string]any{
							"lens": lens.ID, "entry": map[string]any{"kind": "lens_roots", "lens": lens.ID},
							"direction": "both", "depth": depth, "page_size": graph.MaxPageSize, "cut_id": listed.CutID,
						}
						var read, queried graph.LensResult
						graphBatteryTool(t, run, mcp.SemanticLensGetTool, arguments, &read)
						graphBatteryQuery(t, run, "semantic_lens", fmt.Sprintf(
							`(lens:%q,entry:{kind:"lens_roots",lens:%q},direction:"both",depth:%d,page_size:%d,cut_id:%q)`,
							lens.ID, lens.ID, depth, graph.MaxPageSize, listed.CutID), &queried)
						if read.Cut.CutID != listed.CutID || read.Lens != lens.ID || read.NextPage != nil || !reflect.DeepEqual(read, queried) {
							t.Fatalf("lens %s differs between MCP and GraphQL at cut %s:\n%+v\n%+v", lens.ID, listed.CutID, read, queried)
						}
						for _, fact := range read.Facts {
							for _, candidate := range fact.Candidates {
								rootFacts[candidate.CandidateID] = true
							}
						}
						if len(read.Resources) == 0 && read.EntryStatus == "" {
							t.Fatalf("lens %s is empty and states no reason: %+v", lens.ID, read)
						}
						if lens.ID != "lens.equipment_composition" {
							continue
						}
						// The lens follows relation instances, so it need not hold the
						// components that only a parent anchor joins to their pack.
						for id, pack := range packs {
							if !slices.ContainsFunc(read.Resources, func(row graph.LensResource) bool {
								return row.AssetID == id && row.Resource.ResourceID == pack && slices.Contains(row.Planes, graph.PlanePhysical)
							}) {
								t.Fatalf("lens %s lacks the acquired pack %s of %s", lens.ID, pack, id)
							}
						}
					}
					if family.name == "serial" {
						graphBatterySerialLensReach(t, run, listed, catalog, *assets[batterySerialPrimaryAsset].Snapshot, rootFacts)
					}
					// The Portal page opens a resource by this walk.
					var planes []string
					for _, plane := range catalog.Planes() {
						planes = append(planes, strconv.Quote(string(plane.ID)))
					}
					for id, pack := range packs {
						var walk graph.TraversalPage
						graphBatteryQuery(t, run, "semantic_traversal", fmt.Sprintf(
							`(entry:{kind:"resource",resource:%q},planes:[%s],direction:"both",depth:%d,page_size:%d,cut_id:%q)`,
							pack, strings.Join(planes, ","), graph.MaxTraversalDepth, graph.MaxPageSize, listed.CutID), &walk)
						if walk.CutID != listed.CutID || !slices.ContainsFunc(walk.Resources, func(row graph.ReachedResource) bool {
							return row.ResourceID == pack && row.AssetID == id && row.Depth == 0
						}) {
							t.Fatalf("Portal resource walk does not open %s of %s: %+v", pack, id, walk)
						}
					}
					served := portalReadServedFixture(t, run.portal)
					for _, instance := range run.instances {
						pack := packs[instance.asset]
						row := graphBatteryPortalRow(t, served, instance, pack, listed)
						snapshot, report := portalRowRecords(t, row)
						graphSnapshot := assets[instance.asset].Snapshot
						if !reflect.DeepEqual(snapshot.Resources, graphSnapshot.Resources) ||
							!reflect.DeepEqual(snapshot.Relations, graphSnapshot.Relations) ||
							!reflect.DeepEqual(snapshot.Facts, graphSnapshot.Facts) ||
							!reflect.DeepEqual(snapshot.Services, graphSnapshot.Services) ||
							!reflect.DeepEqual(snapshot.Capabilities, graphSnapshot.Capabilities) {
							t.Fatalf("%s: catalog source changed the resources, edges, or service metadata", pack)
						}
						lens := graphBatteryPackLens(t, run, listed, pack)
						if slices.ContainsFunc(lens.Resources, func(r graph.LensResource) bool {
							return r.Resource.Kind == graphBatteryPackKind && (r.AssetID != instance.asset || r.Resource.ResourceID != pack)
						}) {
							t.Fatalf("%s: resource lens reached another instance's pack", pack)
						}
						h := &portalResourceHost{t: t, surface: run.surface}
						h.requireGraph(row, lens.Cut, graphBatteryPackKind, lens.Lens)
						graphBatteryReport(t, listed, snapshot, report, lens, pack, instance.reading.fact, "target:gateway-semantic-storage")
						entry := slices.IndexFunc(listed.Resources, func(r graph.ResourceEntry) bool { return r.ResourceID == pack && r.AssetID == instance.asset })
						member := slices.IndexFunc(lens.Resources, func(r graph.LensResource) bool { return r.Resource.ResourceID == pack && r.AssetID == instance.asset })
						if entry < 0 || member < 0 {
							t.Fatalf("%s: catalog row is absent from the resource list or lens", pack)
						}
						energy := catalog.Lenses()[slices.IndexFunc(catalog.Lenses(), func(candidate graph.Lens) bool { return candidate.ID == lens.Lens })]
						want := slices.DeleteFunc(slices.Clone(listed.Resources[entry].Planes), func(plane graph.PlaneID) bool { return !slices.Contains(energy.Planes, plane) })
						if len(want) == 0 || !slices.Equal(lens.Resources[member].Planes, want) {
							t.Fatalf("%s: lens planes %v, want %v from graph planes %v filtered by %v", pack, lens.Resources[member].Planes, want, listed.Resources[entry].Planes, energy.Planes)
						}
					}
				})
			})
			t.Run("portal", func(t *testing.T) {
				var response []byte
				var observations []graphBatteryPortalObservation
				var overview []semanticview.Asset
				synctest.Test(t, func(t *testing.T) {
					run := family.start(t)
					assets := graphBatteryAssets(t, run)
					listed := graphBatteryListed(t, run)
					response = portalMuxPost(t, run.portal, "/graphql/portal/v1", portalCatalogRequest)
					served := portalDecodeCatalog(t, response)
					if len(served.Resources) != len(run.instances) {
						t.Fatalf("Portal catalog has rows %v, want one row per open receiver", portalRowIDs(served.Resources))
					}
					for _, instance := range run.instances {
						pack := graphBatteryShape(t, instance, *assets[instance.asset].Snapshot)
						row := graphBatteryPortalRow(t, served, instance, pack, listed)
						observation := graphBatteryPortalReading(t, row, instance.reading)
						observations = append(observations, observation)
						if family.name == "serial" {
							overview = append(overview, assets[instance.asset])
						}
					}
				})
				graphBatteryRenderCatalog(t, response, observations, overview)
			})
			t.Run("never_opened_receiver", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					graphBatteryNeverOpened(t, family.name)
				})
			})
		})
	}
}

// graphBatteryNeverOpened configures a refused second source. Its receiver
// never opens, and the graph holds only the packs of the opened receivers.
func graphBatteryNeverOpened(t *testing.T, family string) {
	t.Helper()
	run := &graphBatteryRun{}
	var opens func() int
	switch family {
	case "serial":
		f := startBatterySerialFixture(t, true)
		run.surface = f.surface
		run.portal = graphBatteryPortal(t, f.host, h08HostRecords(f.sidecars))
		opens = func() int {
			f.mu.Lock()
			defer f.mu.Unlock()
			return len(f.lines[batterySerialConflictPath])
		}
	case "modules":
		f := startBatteryModules(t, false, true)
		f.deliver(t, f.input, "initial")
		f.deliver(t, f.peer, "peer")
		run.surface = f.surface
		run.portal = graphBatteryPortal(t, f.host, fieldbusRecords(f.sidecars.hostInstances, f.primary.Driver))
		opens = func() int {
			f.sources.mu.Lock()
			defer f.sources.mu.Unlock()
			return f.sources.opens[f.Conflict]
		}
	case "power_conversion":
		f := startPowerConversionFixture(t, powerConversionSetup{conflict: true})
		f.acquire(t)
		run.surface = f.surface
		run.portal = graphBatteryPortal(t, f.host, fieldbusRecords(f.sidecars.hostInstances, f.ref.Driver))
		opens = func() int { return f.opens()[f.conflict.Transport.Interface] }
	case "link":
		f := startBatteryLink(t, true, false)
		f.deliver(t, f.input, f.fixture.Initial)
		f.deliver(t, f.sibling, f.fixture.Sibling)
		run.surface = f.surface
		run.portal = graphBatteryPortal(t, f.host, fieldbusRecords(f.sidecars.hostInstances, f.primary.Driver))
		opens = func() int {
			f.sources.mu.Lock()
			defer f.sources.mu.Unlock()
			return f.sources.opens[f.fixture.ConflictingInterface]
		}
	default:
		t.Fatalf("unknown family %s", family)
	}
	synctest.Wait()
	if got := opens(); got != 0 {
		t.Fatalf("refused source opened %d receivers", got)
	}
	listed := graphBatteryListed(t, run)
	if got := graphBatteryPacks(listed); got != 2 {
		t.Fatalf("graph holds %d packs for two opened receivers", got)
	}
	portal := portalReadServedFixture(t, run.portal)
	if len(portal.Resources) != 2 {
		t.Fatalf("Portal holds rows %v for two opened receivers", portalRowIDs(portal.Resources))
	}
	for _, row := range portal.Resources {
		if row.Source.Revision != string(listed.CutID) || !slices.ContainsFunc(listed.Resources, func(entry graph.ResourceEntry) bool {
			return entry.AssetID == semreg.AssetID(row.Source.AssetID) && entry.ResourceID == semreg.ResourceID(row.ID) && entry.Kind == graphBatteryPackKind
		}) {
			t.Fatalf("Portal row %s of %s is not an acquired pack", row.ID, row.Source.AssetID)
		}
	}
}

type graphBatteryPortalObservation struct {
	Pack      string
	Candidate semreg.CandidateID
	Quantity  semreg.Quantity
}

// The detail page reads the catalog resource. Check the identity, quality
// and availability of its observation before checking what the page shows.
func graphBatteryPortalReading(t *testing.T, row catalogv1.Resource, reading graphBatteryReading) graphBatteryPortalObservation {
	t.Helper()
	pack := semreg.ResourceID(row.ID)
	snapshot, _ := portalRowRecords(t, row)
	var evaluation semreg.EvaluationView
	batterySerialDecode(t, row.Source.Evaluation, &evaluation)
	if evaluation.SnapshotID != snapshot.SnapshotID || evaluation.Revisions != snapshot.Revisions {
		t.Fatalf("%s: Portal evaluation is for another snapshot or revision", pack)
	}
	for _, fact := range snapshot.Facts {
		if !graphBatteryNames(fact.Key, pack) || fact.Key.FactID != reading.fact {
			continue
		}
		var candidates []semreg.FactCandidate
		for _, candidate := range fact.Candidates {
			if candidate.BindingID != nil && string(*candidate.BindingID) == row.Source.BindingID &&
				candidate.SourceEpochID != nil && string(*candidate.SourceEpochID) == row.Source.SourceEpoch &&
				candidate.DriverGeneration != nil && string(*candidate.DriverGeneration) == strconv.FormatUint(row.Source.DriverGeneration, 10) {
				candidates = append(candidates, candidate)
			}
		}
		got, unit := portalQuantity(t, candidates)
		candidate := candidates[0]
		if got != reading.value || unit != reading.unit || candidate.Quality.Qualification != semreg.QualificationQualified ||
			candidate.Quality.Promotion != semreg.PromotionPromoted || !slices.ContainsFunc(evaluation.Facts, func(fact semreg.EvaluatedFact) bool {
			return fact.CandidateID == candidate.CandidateID && fact.CandidateRevision == candidate.Revision &&
				fact.Freshness == semreg.FreshnessFresh && (fact.EffectiveAvailability == semreg.AvailabilityAvailable || fact.EffectiveAvailability == semreg.AvailabilityDegraded)
		}) {
			t.Fatalf("%s: Portal reading %s %s (quality %+v), want a readable %s %s", pack, got, unit, candidate.Quality, reading.value, reading.unit)
		}
		return graphBatteryPortalObservation{Pack: row.ID, Candidate: candidate.CandidateID, Quantity: *candidate.Value.Quantity}
	}
	t.Fatalf("%s: Portal source lacks %s of its acquired pack", pack, reading.fact)
	return graphBatteryPortalObservation{}
}

// Run the served Portal bundle on the actual HTTP reply. The stub implements
// only the DOM operations used by this renderer and returns the detached reply.
func graphBatteryRenderCatalog(t *testing.T, response []byte, observations []graphBatteryPortalObservation, overview []semanticview.Asset) {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		t.Fatalf("the served Portal catalog renderer requires node: %v", err)
	}
	payload, err := json.Marshal(struct {
		Response     json.RawMessage
		Observations []graphBatteryPortalObservation
		Overview     []semanticview.Asset
	}{Response: response, Observations: observations, Overview: overview})
	if err != nil {
		t.Fatal(err)
	}
	const script = `
const { readFileSync } = require("node:fs");
const assert = require("node:assert/strict");
const vm = require("node:vm");
const { Response, Observations, Overview } = JSON.parse(readFileSync(0, "utf8"));
class Element {
  children = [];
  controls = new Map();
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  setAttribute(name, value) { this.controls.set(name, value); }
  addEventListener(event, handler) { if (event === "click") this.click = handler; }
}
const context = vm.createContext({
  HTMLElement: class {}, customElements: { define() {} }, console, TextEncoder,
  document: { createElement: () => new Element() },
  fetch: async (endpoint) => {
    assert.equal(endpoint, "/graphql/portal/v1");
    return { ok: true, json: async () => Response };
  },
});
vm.runInContext(readFileSync(process.argv[1], "utf8"), context);
const Shell = vm.runInContext("PortalShell", context);
function* nodes(element) {
  yield element;
  for (const child of element.children) yield* nodes(child);
}
const button = (element, name) => [...nodes(element)].find((node) => node.controls.get("data-catalog-control") === name);
(async () => {
  const catalog = await context.readPortalCatalog("/graphql/portal/v1");
  const shell = new Shell(), body = new Element();
  assert.equal(shell._renderPortalCatalog(catalog, body), true);
  assert.equal(catalog.resources.length, Observations.length);
  for (let index = 0; index < catalog.resources.length; index++) {
    const row = catalog.resources[index];
    const expected = Observations.find((observation) => observation.Pack === row.resource_id);
    assert.ok(expected, row.resource_id);
    const prefix = "Quality value: candidate=" + context.catalogBrief(expected.Candidate, 80);
    const { number, unit } = expected.Quantity;
    const value = prefix + "; kind=quantity; coefficient=" + number.coefficient + "; exponent10=" + number.exponent10 + "; unit=" + unit;
    const texts = [], pages = new Set();
    for (;;) {
      const detail = [...nodes(body)].find((node) => node.className === "portal-catalog-detail");
      const lines = [...nodes(detail)].map((node) => node.textContent);
      assert.ok(lines.includes("Resource " + (index + 1) + " of " + catalog.resources.length + ": " + row.resource_id), row.resource_id);
      const page = lines.find((line) => line?.startsWith("Evidence page "));
      assert.ok(page && !pages.has(page), row.resource_id + " did not advance its evidence page");
      pages.add(page);
      texts.push(...lines);
      const next = button(detail, "Next Evidence");
      if (next.disabled) break;
      next.click();
    }
    if (Overview) {
      // The serial page has a typed overview that includes the charge reading.
      const card = context.semanticContributionCards(catalog, Overview, undefined, [row]);
      assert.ok(card.includes("candidate=" + expected.Candidate), row.resource_id + " did not render its charge candidate");
      assert.ok(card.includes(number.coefficient + "e" + number.exponent10 + " " + unit), row.resource_id + " did not render its charge value");
      for (const other of Observations.filter((observation) => observation.Pack !== row.resource_id)) {
        assert.ok(!card.includes("candidate=" + other.Candidate), row.resource_id + " rendered a sibling's charge");
      }
    } else {
      assert.ok(texts.includes(value), row.resource_id + " did not render " + value);
      for (const other of Observations.filter((observation) => observation.Pack !== row.resource_id)) {
        const otherCandidate = "Quality value: candidate=" + context.catalogBrief(other.Candidate, 80) + ";";
        assert.ok(!texts.some((line) => line?.startsWith(otherCandidate)), row.resource_id + " rendered a sibling's reading");
      }
    }
    const next = button(body, "Next Resource");
    assert.equal(next.disabled, index + 1 === catalog.resources.length);
    if (!next.disabled) next.click();
  }
})().catch((error) => { console.error(error); process.exitCode = 1; });
`
	runPortalCatalogBundle(t, script, payload)
}

// graphBatteryPackLens reopens the resource on both graph surfaces at the cut
// of the Portal row. This is the storage lens named by the projection contract.
func graphBatteryPackLens(t *testing.T, run *graphBatteryRun, listed graph.ResourcePage, pack semreg.ResourceID) graph.LensResult {
	t.Helper()
	return graphBatteryResourceLens(t, run, listed, pack, "lens.energy_flow", 16)
}

func graphBatteryResourceLens(t *testing.T, run *graphBatteryRun, listed graph.ResourcePage, resource semreg.ResourceID, lens semreg.DefinitionID, depth int) graph.LensResult {
	t.Helper()
	var read, queried graph.LensResult
	graphBatteryTool(t, run, mcp.SemanticLensGetTool, map[string]any{
		"entry": map[string]any{"kind": graph.EntryResource, "resource": resource},
		"lens":  lens, "cut_id": listed.CutID, "direction": graph.DirectionBoth, "depth": depth, "page_size": graph.MaxPageSize,
	}, &read)
	graphBatteryQuery(t, run, "semantic_lens", fmt.Sprintf(
		`(lens:%q,entry:{kind:"resource",resource:%q},direction:"both",depth:%d,page_size:%d,cut_id:%q)`,
		lens, resource, depth, graph.MaxPageSize, listed.CutID), &queried)
	if read.Cut.CutID != listed.CutID || read.Lens != lens || read.Entry.Kind != graph.EntryResource ||
		read.Entry.Resource != resource || read.NextPage != nil || !reflect.DeepEqual(read, queried) {
		t.Fatalf("%s: resource lens differs across graph surfaces at cut %s", resource, listed.CutID)
	}
	return read
}

// A cell can be opened as a resource even if no relation takes a root-based
// lens to that cell. Inspect promoted quantities independently from any entity.
func graphBatterySerialLensReach(t *testing.T, run *graphBatteryRun, listed graph.ResourcePage, catalog *graph.Catalog, snapshot semreg.Snapshot, roots map[semreg.CandidateID]bool) {
	t.Helper()
	entries := catalog.Elements()
	reads := map[semreg.ResourceID]graph.LensResult{}
	cellFacts := map[semreg.DefinitionID]bool{"storage.cell.voltage_maximum": false, "storage.cell.voltage_minimum": false}
	for _, fact := range snapshot.Facts {
		at := slices.IndexFunc(entries, func(row graph.Element) bool {
			return row.ElementKind == graph.KindFact && row.Ref.ID == fact.Key.FactID && row.Fact != nil && row.Fact.Subject.Dimension != nil
		})
		if at < 0 {
			continue
		}
		element := entries[at]
		subject := slices.IndexFunc(fact.Key.Dimensions, func(d semreg.Dimension) bool { return d.ID == element.Fact.Subject.Dimension.ID && d.Value.Text != nil })
		if subject < 0 {
			continue
		}
		resource := semreg.ResourceID(*fact.Key.Dimensions[subject].Value.Text)
		for _, candidate := range fact.Candidates {
			if candidate.Value == nil || candidate.Value.Quantity == nil || candidate.Quality.Promotion != semreg.PromotionPromoted {
				continue
			}
			_, isolatedCell := cellFacts[fact.Key.FactID]
			if roots[candidate.CandidateID] {
				if isolatedCell {
					t.Errorf("%s unexpectedly reached from lens roots without a relation edge", fact.Key.FactID)
				}
				continue
			}
			reply, ok := reads[resource]
			if !ok {
				reply = graphBatteryPackLens(t, run, listed, resource)
				reads[resource] = reply
			}
			direct := slices.ContainsFunc(reply.Facts, func(row graph.LensFact) bool {
				return row.Subject == resource && reflect.DeepEqual(row.Key, fact.Key) && slices.ContainsFunc(row.Candidates, func(held semreg.FactCandidate) bool { return held.CandidateID == candidate.CandidateID })
			})
			t.Logf("promoted %s: absent from lens roots; direct energy-flow entry: %t", fact.Key.FactID, direct)
			if isolatedCell {
				cellFacts[fact.Key.FactID] = true
				if !direct {
					t.Errorf("%s is absent from the direct energy-flow entry", fact.Key.FactID)
				}
			}
		}
	}
	for fact, observed := range cellFacts {
		if !observed {
			t.Errorf("no promoted observation for anchor-only cell fact %s", fact)
		}
	}
}

func graphBatteryReport(t *testing.T, listed graph.ResourcePage, snapshot semreg.Snapshot, report projection.ProjectionReport, lens graph.LensResult, pack semreg.ResourceID, item semreg.DefinitionID, target semreg.TargetID) {
	t.Helper()
	if report.Manifest.TargetID != target || report.Manifest.Lens == nil || *report.Manifest.Lens != lens.Lens ||
		report.SnapshotID != snapshot.SnapshotID || report.Revisions != snapshot.Revisions ||
		lens.Cut.CutID != listed.CutID || !slices.Contains(lens.Cut.Members, graph.CutMember{AssetID: snapshot.AssetID, SnapshotID: report.SnapshotID}) {
		t.Fatalf("%s: %s report does not name its target, lens and member of the shared cut: %+v", pack, target, report.Manifest)
	}
	if _, err := projection.ValidateReport(snapshot, report, &lens); err != nil {
		t.Fatalf("%s: %s report: %v", pack, target, err)
	}
	if !slices.ContainsFunc(report.Dispositions, func(row projection.ProjectionDisposition) bool {
		return row.Kind == projection.ItemFact && row.ItemID == item && slices.Contains(row.Resources, pack) &&
			slices.ContainsFunc(row.SourceKeys, func(key semreg.FactKey) bool { return key.FactID == item && graphBatteryNames(key, pack) })
	}) {
		t.Fatalf("%s: %s report does not cite its pack for %s", pack, target, item)
	}
}

// graphBatteryCurrent reads the registered storage binding through the machine
// GraphQL handler. Only HTTP transport is in-process.
func graphBatteryCurrent(t *testing.T, run *graphBatteryRun, asset semreg.AssetID) recordedCurrent {
	t.Helper()
	bindings := &managedSidecarBindings{host: run.host}
	handler, err := gatewayRemoteSemanticHandler(http.NotFoundHandler(), map[string]struct{}{string(asset): {}}, nil, bindings.batteryCurrentRead, nil)
	if err != nil {
		t.Fatal(err)
	}
	const operation = "SemanticStorageCurrent"
	payload, err := json.Marshal(map[string]any{
		"operationName": operation,
		"query":         "query SemanticStorageCurrent($request:m2m_current_snapshot_request!){ semantic_storage_current(request:$request){ snapshot evaluation selections projection } }",
		"variables":     map[string]any{"request": map[string]string{"contract_id": "PUBLIC_GRAPHQL_SEMANTIC_STORAGE_V1", "asset_ref": string(asset)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/graphql/m2m/v1", strings.NewReader(string(payload)))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("%s: storage current HTTP %d: %s", asset, response.Code, response.Body)
	}
	return decodeRecordedCurrent(t, response.Body.Bytes())
}

func TestComposedBatteryTargetReports(t *testing.T) {
	for _, family := range graphBatteryFamilies() {
		t.Run(family.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := family.start(t)
				assets := graphBatteryAssets(t, run)
				listed := graphBatteryListed(t, run)
				ids := make([]semreg.AssetID, 0, len(run.instances))
				for _, instance := range run.instances {
					ids = append(ids, instance.asset)
				}
				queried := (hostedSurface{ctx: t.Context(), query: run.surface.mux}).snapshot(t, ids...)
				served := portalReadServedFixture(t, run.portal)
				var held bool
				for _, instance := range run.instances {
					asset := assets[instance.asset]
					pack := graphBatteryShape(t, instance, *asset.Snapshot)
					lens := graphBatteryPackLens(t, run, listed, pack)
					at := slices.IndexFunc(queried.Assets, func(row semanticview.Asset) bool { return row.AssetID == instance.asset })
					report := *asset.Projection
					if at < 0 || !reflect.DeepEqual(queried.Assets[at].Projection, asset.Projection) {
						t.Fatalf("%s: snapshot report differs between GraphQL and MCP", pack)
					}
					graphBatteryReport(t, listed, *asset.Snapshot, report, lens, pack, instance.reading.fact, "target:semantic-snapshot-read")
					row := graphBatteryPortalRow(t, served, instance, pack, listed)
					snapshot, portalReport := portalRowRecords(t, row)
					graphBatteryReport(t, listed, snapshot, portalReport, lens, pack, instance.reading.fact, "target:gateway-semantic-storage")
					current := graphBatteryCurrent(t, run, instance.asset)
					graphBatteryReport(t, listed, current.Snapshot, current.Projection, lens, pack, instance.reading.fact, "target:gateway-semantic-storage")
					if family.name == "serial" {
						for _, transformed := range []projection.ProjectionReport{portalReport, current.Projection} {
							if !slices.ContainsFunc(transformed.Dispositions, func(row projection.ProjectionDisposition) bool {
								return row.ItemID == "storage.capacity.charge" && row.Outcome == projection.ProjectionTransformed &&
									slices.Contains(row.Resources, pack) && len(row.Loss) == 1 && row.Loss[0].Kind == projection.LossPolicy &&
									row.Loss[0].Description == "counter continuity/reset/wrap remains native evidence" &&
									slices.ContainsFunc(row.SourceKeys, func(key semreg.FactKey) bool {
										return key.FactID == row.ItemID && graphBatteryNames(key, pack)
									})
							}) {
								t.Errorf("%s: %s report did not explain the charge-counter mapping loss", pack, transformed.Manifest.TargetID)
							}
						}
						continue
					}
					item, reason := semreg.DefinitionID("storage.capacity.remaining"), semreg.DefinitionID("declared_by_specification")
					switch family.name {
					case "modules":
						item = "storage.cell.voltage_minimum"
					case "power_conversion":
						item, reason = "storage.temperature.pack", "semantic.read.reason.capability_unqualified"
					}
					subject := func(key semreg.FactKey) bool {
						if family.name != "modules" {
							return graphBatteryNames(key, pack)
						}
						return slices.ContainsFunc(asset.Snapshot.Resources, func(resource semreg.Resource) bool {
							return resource.Kind == "resource.battery_cell" && resource.Anchor.Parent != nil && *resource.Anchor.Parent == pack && graphBatteryNames(key, resource.ResourceID)
						})
					}

					for _, disposition := range report.Dispositions {
						if disposition.ItemID != item {
							continue
						}
						if len(disposition.SourceKeys) == 0 && family.name == "power_conversion" {
							if disposition.Outcome != projection.ProjectionUnknown || disposition.Reason == nil ||
								*disposition.Reason != "semantic.read.reason.value_unknown" || len(disposition.Resources) != 0 {
								t.Errorf("%s: absent temperature has an unexpected disposition: %+v", pack, disposition)
							}
							continue
						}
						held = true
						if disposition.Outcome != projection.ProjectionWithheld || disposition.Reason == nil || *disposition.Reason != reason ||
							!slices.ContainsFunc(disposition.SourceKeys, func(key semreg.FactKey) bool { return key.FactID == item && subject(key) }) {
							t.Errorf("%s: %s did not retain its withheld outcome, source key and owner reason %s: %+v", pack, item, reason, disposition)
						}
					}
				}
				if family.name != "serial" && !held {
					t.Fatal("no acquired pack has the expected non-exact disposition")
				}
			})
		})
	}
}
