package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"io"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const retainedTestSource = byte(0x31)

// retainedTestOptions returns complete wiring.
func retainedTestOptions() retainedEBusConsumerOptions {
	return retainedEBusConsumerOptions{
		AdmittedSource:     func() (byte, bool) { return 0, false },
		ScheduleWriter:     &lateEBusScheduleWriter{},
		ConfigWriter:       &lateEBusConfigWriter{},
		WatchProvider:      &lateEBusWatchSummaryProvider{},
		GraphQLWriter:      &lateEBusGraphQLWriter{},
		GraphQLWatchSource: &lateEBusGraphQLWatchSummaryProvider{},
	}
}

func TestRetainedEBusConsumersRejectsMissingWiring(t *testing.T) {
	cases := []struct {
		name   string
		remove func(*retainedEBusConsumerOptions)
	}{
		{name: "admitted source", remove: func(o *retainedEBusConsumerOptions) { o.AdmittedSource = nil }},
		{name: "schedule writer", remove: func(o *retainedEBusConsumerOptions) { o.ScheduleWriter = nil }},
		{name: "config writer", remove: func(o *retainedEBusConsumerOptions) { o.ConfigWriter = nil }},
		{name: "watch provider", remove: func(o *retainedEBusConsumerOptions) { o.WatchProvider = nil }},
		{name: "GraphQL writer", remove: func(o *retainedEBusConsumerOptions) { o.GraphQLWriter = nil }},
		{name: "GraphQL watch provider", remove: func(o *retainedEBusConsumerOptions) { o.GraphQLWatchSource = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := retainedTestOptions()
			tc.remove(&opts)
			retained, err := newRetainedEBusConsumers(opts)
			if !errors.Is(err, errRetainedEBusConsumersWiring) || !strings.HasSuffix(err.Error(), ": "+tc.name) {
				t.Fatalf("newRetainedEBusConsumers() error = %v; want missing %s", err, tc.name)
			}
			if retained != nil {
				t.Fatal("rejected wiring returned an owner")
			}
		})
	}
}

// Complete wiring binds every late surface, and the bound writers refuse a
// write while no source is admitted.
func TestRetainedEBusConsumersBindsEverySurface(t *testing.T) {
	opts := retainedTestOptions()
	if _, err := newRetainedEBusConsumers(opts); err != nil {
		t.Fatal(err)
	}
	if result := opts.ConfigWriter.SetSystemConfig(context.Background(), "field", "value"); result.Success || result.Error != semanticWriterSourceNotAdmittedError {
		t.Fatalf("config write without an admitted source = %+v", result)
	}
	if result, err := opts.ScheduleWriter.SetZoneTimeProgram(context.Background(), 0, 0, nil); err != nil || result.Success || result.Error != semanticWriterSourceNotAdmittedError {
		t.Fatalf("schedule write without an admitted source = %+v, %v", result, err)
	}
	for name, bound := range map[string]bool{
		"MCP watch provider":     opts.WatchProvider.delegate != nil,
		"GraphQL watch provider": opts.GraphQLWatchSource.delegate != nil,
		"GraphQL writer":         opts.GraphQLWriter.delegate != nil,
	} {
		if !bound {
			t.Errorf("%s is not bound", name)
		}
	}
}

// Each registered MCP write tool of the bound owner writers has one available
// route, and each reported route names a registered tool.
func TestCommandRoutingNamesRegisteredTools(t *testing.T) {
	opts := retainedTestOptions()
	opts.AdmittedSource = func() (byte, bool) { return retainedTestSource, true }
	if _, err := newRetainedEBusConsumers(opts); err != nil {
		t.Fatal(err)
	}
	checkRoutesFollowRegisteredTools(t, opts.ConfigWriter)
	checkRoutesFollowRegisteredTools(t, opts.ScheduleWriter)
	surface := httpSurfaceMCPFixture(t)
	surface.scheduleWriter, surface.configWriter = opts.ScheduleWriter, opts.ConfigWriter
	t.Cleanup(clearResponderCapability)
	before := gatewayInventoryNames(t, surface.server)
	if err := installGatewayHTTPMCPSurface(surface); err != nil {
		t.Fatal(err)
	}
	reported := []string{}
	for _, owner := range []m8CommandRoutingSnapshotter{opts.ConfigWriter, opts.ScheduleWriter} {
		fragment, err := owner.M8CommandRoutingState()
		if err != nil {
			t.Fatal(err)
		}
		for _, route := range fragment.Routes {
			if !route.Available {
				t.Errorf("route %+v is not available with an admitted source", route)
			}
			reported = append(reported, strings.TrimPrefix(route.SemanticPath, "/mcp/"))
		}
	}
	for _, name := range gatewayInventoryNames(t, surface.server) {
		written := strings.HasSuffix(name, "_set_config") || strings.HasSuffix(name, "_time_program")
		if written && !slices.Contains(before, name) && !slices.Contains(reported, name) {
			t.Errorf("registered write tool %s has no route in %v", name, reported)
		}
		reported = slices.DeleteFunc(reported, func(route string) bool { return route == name })
	}
	if len(reported) != 0 {
		t.Errorf("routes without a registered tool: %v", reported)
	}
}

// checkRoutesFollowRegisteredTools requires that a writer reports no route
// before a server is bound, and afterwards only the one whose tool is registered.
func checkRoutesFollowRegisteredTools(t *testing.T, writer interface {
	m8CommandRoutingSnapshotter
	BindToolLookup(func(string) bool)
}) {
	t.Helper()
	fragment, err := writer.M8CommandRoutingState()
	if err != nil || len(fragment.Routes) != 0 {
		t.Fatalf("routes without a server = %+v, %v", fragment.Routes, err)
	}
	candidates := []string{}
	writer.BindToolLookup(func(tool string) bool {
		candidates = append(candidates, tool)
		return true
	})
	if _, err := writer.M8CommandRoutingState(); err != nil || len(candidates) < 2 {
		t.Fatalf("candidate tools = %v, %v", candidates, err)
	}
	only := candidates[0]
	writer.BindToolLookup(func(tool string) bool { return tool == only })
	fragment, err = writer.M8CommandRoutingState()
	if err != nil || len(fragment.Routes) != 1 || fragment.Routes[0].SemanticPath != "/mcp/"+only {
		t.Fatalf("routes with only %s registered = %+v, %v", only, fragment.Routes, err)
	}
}

func publishConnectedEnergyFrame(t *testing.T, site *siteRouting, day time.Time) {
	t.Helper()
	if site.refreshPlanes() == 0 {
		t.Fatal("synthetic registry produced no broadcast planes")
	}
	if errs := site.Router.HandleBroadcast(connectedEnergyFrame(day)); len(errs) != 0 {
		t.Fatal(errs)
	}
}

func connectedEnergyFrame(day time.Time) protocol.Frame {
	date := uint16(day.Year()-2000)<<9 | uint16(day.Month())<<5 | uint16(day.Day())
	command := [2]byte{0xb5, 0x16}
	frame := protocol.Frame{Source: 0x10, Target: protocol.AddressBroadcast, Primary: command[0], Secondary: command[1], Data: []byte{1, 0, 0xff, 4, 3, 0, 0, 0, 0, 0, 0}}
	binary.LittleEndian.PutUint16(frame.Data[5:7], date)
	binary.LittleEndian.PutUint32(frame.Data[7:], math.Float32bits(12500))
	return frame
}

func connectedEnergySite(t *testing.T) (ebusgateway.Config, *siteRouting) {
	t.Helper()
	cfg := connectedPublicationConfig()
	cfg.SemanticCachePath = t.TempDir() + "/cache.json"
	cfg.BroadcastListen = true
	cfg.ScanSource = connectedSiteAddresses.initiator
	site := newSiteRouting(cfg.Providers)
	registerConnectedDevices(t, site.Registry)
	return cfg, site
}

func connectedPublicationConfig() ebusgateway.Config {
	cfg := ebusgateway.DefaultConfig()
	cfg.Transport = newConnectedPublicationWire()
	return cfg
}

func newConnectedPublicationWire() connectedCountingWire {
	return connectedCountingWire{newConnectedSiteWire(newConnectedSite())}
}

type connectedBarrierWire struct{ connectedCountingWire }

// recordAdapterInfoRequests forwards one adapter connection at a time and
// records the identifier of every information request.
func recordAdapterInfoRequests(t *testing.T, address string) (string, <-chan transport.AdapterInfoID) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	requests := make(chan transport.AdapterInfoID, 4)
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			adapter, err := net.Dial("tcp4", address)
			if err != nil {
				_ = client.Close()
				return
			}
			go func() {
				_, _ = io.Copy(client, adapter)
				_ = client.Close()
			}()
			var pair [2]byte
			for {
				if _, err := io.ReadFull(client, pair[:]); err != nil {
					break
				}
				if command, data, ok := scriptDecode(pair[0], pair[1]); ok && command == scriptRequestInfo {
					select {
					case requests <- transport.AdapterInfoID(data):
					default:
					}
				}
				if _, err := adapter.Write(pair[:]); err != nil {
					break
				}
			}
			_ = adapter.Close()
		}
	}()
	return listener.Addr().String(), requests
}

func TestConnectedDriverHonorsStartupScanBarrierForAdapterInfo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	t.Cleanup(cancel)
	wire := &pf02Wire{
		connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
		identities: map[byte]controllerlessDevice{
			connectedSiteAddresses.heatSource: {deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler"))},
		},
	}
	endpoint := newScriptedEndpoint(t, false)
	entered, release := make(chan struct{}), make(chan struct{})
	enter, open := sync.OnceFunc(func() { close(entered) }), sync.OnceFunc(func() { close(release) })
	t.Cleanup(open)
	endpoint.mu.Lock()
	endpoint.busReply = func(session *scriptedSession) func(byte, byte) error {
		reply := connectedAdapterReplies(wire, session, nil)
		return func(command, data byte) error {
			// Hold the first arbitration, so no source can be admitted.
			enter()
			<-release
			return reply(command, data)
		}
	}
	endpoint.mu.Unlock()
	address, requests := recordAdapterInfoRequests(t, endpoint.bound())
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = address
	cfg.SemanticCachePath = ""
	cfg.BroadcastListen = false
	cfg.ScanOnStart = true
	cfg.StartupSource.Source = &cfg.ScanSource
	cfg.StartupProbeTargets = []byte{connectedSiteAddresses.heatSource}
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	host, err := openGatewayHost(ctx, t.TempDir()+"/runtime.json",
		[]gatewayHostInstance{heatingHostInstance(cfg, true)}, heatingFactory())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Close(context.Background()) })
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	scan, err := heatingFactory().StartupScanSignals(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the instance never started its admission probe")
	}
	select {
	case <-scan.SemanticBootstrapReady:
		t.Fatal("the startup scan barrier opened before a source was admitted")
	case request := <-requests:
		t.Fatalf("driver issued %v while the startup scan barrier was closed and no source was admitted", request)
	case <-time.After(100 * time.Millisecond):
	}
	open()
	select {
	case request := <-requests:
		if request != transport.AdapterInfoVersion {
			t.Fatalf("first adapter request = %v, want version", request)
		}
	case <-ctx.Done():
		t.Fatal("driver never requested adapter information after the startup scan barrier opened")
	}
	select {
	case <-scan.SemanticBootstrapReady:
	default:
		t.Fatal("driver requested adapter information before the startup scan barrier opened")
	}
}

type connectedRefresh interface {
	HoldPolling()
	SetPollTiming(func() time.Time, func(context.Context, time.Duration) bool)
	RunRefreshStep(context.Context, string) error
}

type connectedSteppedFactory struct {
	driver.Factory
	ready          chan connectedRefresh
	now            func() time.Time
	awaitAdmission func(driver.InstanceKey) error
}

func (factory connectedSteppedFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := factory.Factory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	refresh, ok := instance.(connectedRefresh)
	if !ok {
		return nil, errors.New("instance has no stepped refresh")
	}
	if factory.awaitAdmission != nil {
		if err := factory.awaitAdmission(plan.Instance); err != nil {
			return nil, err
		}
	}
	if factory.now != nil {
		refresh.HoldPolling()
		refresh.SetPollTiming(factory.now, func(context.Context, time.Duration) bool { return true })
	}
	factory.ready <- refresh
	return instance, nil
}

type connectedCountingWire struct{ *connectedSiteWire }

func (wire connectedCountingWire) StartArbitration(byte) error {
	wire.mu.Lock()
	defer wire.mu.Unlock()
	wire.pending, wire.telegram = wire.pending[:0], wire.telegram[:0]
	wire.escaped, wire.answered = false, false
	return nil
}

func (connectedCountingWire) ArbitrationSendsSource() bool { return false }

func connectedResponseSymbols(reply []byte) []byte {
	segment := append([]byte{byte(len(reply))}, reply...)
	symbols := []byte{protocol.SymbolAck}
	for _, value := range append(segment, protocol.CRC(segment)) {
		switch value {
		case protocol.SymbolEscape:
			symbols = append(symbols, protocol.SymbolEscape, 0)
		case protocol.SymbolSyn:
			symbols = append(symbols, protocol.SymbolEscape, 1)
		default:
			symbols = append(symbols, value)
		}
	}
	return symbols
}

func TestConnectedPassiveReadEfficiencyAndInvalidation(t *testing.T) {
	for _, policy := range []ebusgateway.ObserveFirstExternalWritePolicy{
		ebusgateway.ObserveFirstExternalWritePolicyRecordOnly,
		ebusgateway.ObserveFirstExternalWritePolicyInvalidateOnly,
	} {
		t.Run(string(policy), func(t *testing.T) {
			testConnectedPassiveRead(t, policy)
		})
	}
}

// connectedPressureRegister and connectedFlowRegister are heat source registers.
var connectedPressureRegister, connectedFlowRegister uint16 = 0x0200, 0x1800

type connectedWatchSummaries struct {
	graphql graphql.WatchSummary
	mcp     mcp.WatchSummary
}

func testConnectedPassiveRead(t *testing.T, policy ebusgateway.ObserveFirstExternalWritePolicy) {
	t.Helper()
	const phaseBudget = 9 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	values := newConnectedSite()
	values.b509[connectedPressureRegister] = []byte{0, 0}
	wire := connectedCountingWire{newConnectedSiteWire(values)}
	cfg := ebusgateway.DefaultConfig()
	cfg.SemanticCachePath = ""
	cfg.TransportConfig = ebusgateway.TransportConfig{Protocol: ebusgateway.TransportAdapterDirect, Network: "tcp", Address: "adapter.invalid:9999"}
	cfg.BroadcastListen = true
	cfg.ObserveFirstEnabled = true
	cfg.PassiveStateDirectApply = true
	cfg.PassiveConfigDirectApply = false
	cfg.ExternalWritePolicy = policy
	cfg.ScanSource = connectedSiteAddresses.initiator
	cfg.StartupCompanionTarget = connectedSiteAddresses.controller
	var requests atomic.Int32
	first := make(chan protocol.Frame, 1)
	selector := []byte{connectedSiteCommands.read, byte(connectedPressureRegister >> 8), byte(connectedPressureRegister & 0xff)}
	record := func(request protocol.Frame) {
		if request.Target == connectedSiteAddresses.heatSource && bytes.Equal(request.Data, selector) {
			requests.Add(1)
			select {
			case first <- request:
			default:
			}
		}
	}
	hub := graphql.NewBroadcastHub(nil)
	provider := graphql.NewLiveSemanticProvider()
	site := connectedOwnedPassiveRead(t, ctx, cfg, wire, provider, hub, record, time.Now, phaseBudget)
	store, run, exchange := site.store, site.run, site.exchange

	trafficCtx, finishTraffic := context.WithTimeout(ctx, phaseBudget)
	defer finishTraffic()
	snapshot := func() connectedWatchSummaries {
		result := connectedWatchSummaries{graphql: heatingGraphQLWatchSummary{}.Snapshot(), mcp: heatingMCPWatchSummary{}.Snapshot()}
		return result
	}
	run(trafficCtx, "discovery")
	run(trafficCtx, "boiler_fast")
	var request protocol.Frame
	select {
	case request = <-first:
	default:
		t.Fatal("initial refresh did not send the selected register request")
	}
	request.Source = 0x10
	command := [2]byte{0x07, 0}
	beacon := protocol.Frame{Source: request.Source, Target: protocol.AddressBroadcast, Primary: command[0], Secondary: command[1], Data: []byte{1}}
	for range cfg.PassiveDedupRecoveryEventThreshold {
		exchange(t, trafficCtx, beacon, nil)
	}
	// Start the recovery interval after the tap has received the beacon prefix.
	time.Sleep(cfg.PassiveDedupRecoveryHysteresis)
	exchange(t, trafficCtx, beacon, nil)
	response := append(append([]byte(nil), selector...), 0x80, 0x01)
	exchange(t, trafficCtx, request, response)
	waitForConnectedMetric(t, trafficCtx, store, "direct_apply_total", 1)
	before := requests.Load()
	run(trafficCtx, "boiler_fast")
	if got := requests.Load(); got != before {
		t.Fatalf("passive shadow hit sent %d requests", got-before)
	}
	status := provider.BoilerStatus()
	if status == nil || status.State.WaterPressureBar == nil {
		t.Fatal("passively refreshed boiler status has no water pressure")
	}
	if pressure := *status.State.WaterPressureBar; pressure != 1.5 {
		t.Fatalf("passively refreshed water pressure = %g, want 1.5", pressure)
	}
	waitForConnectedMetric(t, trafficCtx, store, "passive_hits_total", 1)
	summary := snapshot()
	if summary.graphql.Inventory.TotalEntries == 0 || summary.mcp.Inventory.TotalEntries == 0 {
		t.Fatalf("watch inventory did not survive both adapters: %+v", summary)
	}
	if policy == ebusgateway.ObserveFirstExternalWritePolicyInvalidateOnly {
		request.Data = append([]byte{connectedSiteCommands.write}, selector[1:]...)
		request.Data = append(request.Data, 0x40, 0x01)
		exchange(t, trafficCtx, request, append(append([]byte(nil), request.Data[:3]...), 0x01))
		awaitConnectedCondition(t, trafficCtx, "passive write invalidation", func() bool {
			for _, row := range (heatingGraphQLWatchSummary{}).Snapshot().Inventory.StateClasses {
				if row.Class == "invalidated" && row.Count == 1 {
					return true
				}
			}
			return false
		})
		run(trafficCtx, "boiler_fast")
		if got := requests.Load(); got != before+1 {
			t.Fatalf("invalidated key sent %d requests; want one", got-before)
		}
	}
}

type connectedOwnedSite struct {
	host     *gatewayHost
	store    *ebusgateway.BusObservabilityStore
	run      func(context.Context, string)
	exchange func(*testing.T, context.Context, protocol.Frame, []byte)
	// resetPassive reports an adapter reset on the passive connection.
	resetPassive func(*testing.T)
	// losePassive closes the passive connection and refuses its replacement.
	losePassive func()
}

// reachPassiveState moves the passive tap to its next state with real input. An
// adapter reset selects the short settling window, complete transactions end the
// warmup and a lost connection ends the tap.
func (site connectedOwnedSite) reachPassiveState(t *testing.T, ctx context.Context, want string) {
	t.Helper()
	switch want {
	case "available":
		command := [2]byte{0x07, 0}
		site.resetPassive(t)
		awaitConnectedCondition(t, ctx, "passive settling after the reset", func() bool {
			return site.store.Snapshot().Summary.Status.Warmup.Blocker == "post_reset_settling"
		})
		for range ebusgateway.DefaultObserveFirstWarmupPostResetTransactions {
			site.exchange(t, ctx, protocol.Frame{Source: 0x10, Target: protocol.AddressBroadcast, Primary: command[0], Secondary: command[1], Data: []byte{1}}, nil)
		}
	case "unavailable":
		site.losePassive()
	}
	awaitConnectedCondition(t, ctx, "passive state "+want, func() bool {
		return site.store.Snapshot().Summary.Status.Capability.PassiveState == want
	})
}

// startConnectedOwner runs the owning instance without a source until the caller
// admits one. A clock holds its polling for single steps; without a clock the
// instance runs its own schedule and broadcast consumer.
func startConnectedOwner(t *testing.T, ctx context.Context, cfg ebusgateway.Config, sink *heatingDocumentSink, now func() time.Time) (*gatewayHost, connectedRefresh) {
	t.Helper()
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	owner := heatingFactory()
	factory := connectedSteppedFactory{
		Factory: owner, ready: make(chan connectedRefresh, 1), now: now,
		awaitAdmission: owner.AwaitAdmission,
	}
	host, err := openGatewayHost(ctx, t.TempDir()+"/runtime.json", []gatewayHostInstance{heatingHostInstance(cfg, true)}, factory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Close(context.Background()) })
	if sink != nil {
		if err := owner.AttachDocumentSink(heatingInstanceKey, sink); err != nil {
			t.Fatal(err)
		}
	}
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
	return host, <-factory.ready
}

// admitConnectedSite registers the synthetic devices on the instance and
// admits the source and companion.
func admitConnectedSite(t *testing.T, source, companion byte) {
	t.Helper()
	devices, err := heatingFactory().Registry(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	registerConnectedDevices(t, devices)
	if err := heatingFactory().Admit(heatingInstanceKey, source, companion); err != nil {
		t.Fatal(err)
	}
}

// listenConnectedSite registers the synthetic devices on the instance and routes
// broadcasts to them.
func listenConnectedSite(t *testing.T) {
	t.Helper()
	devices, err := heatingFactory().Registry(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	routes, err := heatingFactory().Router(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	registerConnectedDevices(t, devices)
	if (&siteRouting{Registry: devices, Router: routes}).refreshPlanes() == 0 {
		t.Fatal("no device plane receives broadcasts")
	}
}

// connectedAdapterReplies answers the active connection of an adapter from a
// synthetic wire and records each request the wire answered.
func connectedAdapterReplies(wire *pf02Wire, session *scriptedSession, record func(protocol.Frame)) func(byte, byte) error {
	return func(command, data byte) error {
		if command == scriptRequestStart {
			_ = wire.StartArbitration(data)
			return session.write(scriptEncode(scriptReplyStarted, data))
		}
		wire.mu.Lock()
		wasAnswered := wire.answered
		wire.mu.Unlock()
		reply := wire.adapterSend(data)
		wire.mu.Lock()
		if telegram := wire.telegram; record != nil && !wasAnswered && wire.answered && len(telegram) >= 6 {
			record(protocol.Frame{Source: telegram[0], Target: telegram[1], Primary: telegram[2], Secondary: telegram[3], Data: bytes.Clone(telegram[5 : len(telegram)-1])})
		}
		wire.mu.Unlock()
		return session.writeRaw(reply)
	}
}

func connectedOwnedPassiveRead(t *testing.T, ctx context.Context, cfg ebusgateway.Config, active connectedCountingWire, provider *graphql.LiveSemanticProvider, hub *graphql.BroadcastHub, record func(protocol.Frame), now func() time.Time, phaseBudget time.Duration) connectedOwnedSite {
	t.Helper()
	endpoint := newScriptedEndpoint(t, false)
	passiveReady := make(chan *scriptedSession, 1)
	wire := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: active}}
	endpoint.mu.Lock()
	endpoint.busReply = func(session *scriptedSession) func(byte, byte) error {
		if session.index == 2 {
			passiveReady <- session
		}
		return connectedAdapterReplies(wire, session, record)
	}
	endpoint.mu.Unlock()
	cfg.TransportConfig = rccOwnedConfig().TransportConfig
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.ScanOnStart = false
	startupCtx, finishStartup := context.WithTimeout(ctx, phaseBudget)
	defer finishStartup()
	host, refresh := startConnectedOwner(t, ctx, cfg, &heatingDocumentSink{provider: provider, hub: hub}, now)
	if now != nil {
		admitConnectedSite(t, cfg.ScanSource, cfg.StartupCompanionTarget)
	} else {
		// Without an admitted source the instance only listens.
		listenConnectedSite(t)
	}
	store := newOwnedHeatingObservability(cfg, heatingFactory())
	var passive *scriptedSession
	select {
	case passive = <-passiveReady:
	case <-startupCtx.Done():
		t.Fatalf("owned passive connection: %v", startupCtx.Err())
	}
	awaitConnectedCondition(t, startupCtx, "owned passive tap connected", func() bool {
		return store.Snapshot().Summary.Status.Capability.TapConnected
	})
	t.Cleanup(func() {
		if starts, sends := endpoint.requestCount(2, scriptRequestStart), endpoint.requestCount(2, scriptRequestSend); starts != 0 || sends != 0 {
			t.Errorf("passive connection sent %d starts and %d symbols", starts, sends)
		}
	})
	run := func(ctx context.Context, step string) {
		t.Helper()
		if err := refresh.RunRefreshStep(ctx, step); err != nil {
			t.Fatal(err)
		}
	}
	return connectedOwnedSite{host: host, store: store, run: run, exchange: passive.exchange, resetPassive: func(t *testing.T) {
		t.Helper()
		if err := passive.writeRaw(scriptReset(0x01)); err != nil {
			t.Fatal(err)
		}
	}, losePassive: func() {
		endpoint.refuse()
		_ = passive.conn.Close()
	}}
}

func (session *scriptedSession) exchange(t *testing.T, ctx context.Context, request protocol.Frame, response []byte) {
	t.Helper()
	symbols := append([]byte{protocol.SymbolSyn}, escapeOwnedFixtureBytes(gatewayWireupFrameBytes(request))...)
	if response != nil {
		symbols = append(symbols, protocol.SymbolAck)
		symbols = append(symbols, escapeOwnedFixtureBytes(gatewayWireupResponseSegmentBytes(response))...)
		symbols = append(symbols, protocol.SymbolAck)
	}
	symbols = append(symbols, protocol.SymbolSyn)
	frames := make([][2]byte, 0, len(symbols))
	for _, symbol := range symbols {
		frames = append(frames, scriptEncode(scriptReplyReceived, symbol))
	}
	deadline, _ := ctx.Deadline()
	if err := session.conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := session.write(frames...); err != nil {
		t.Fatal(err)
	}
}

func waitForConnectedMetric(t *testing.T, ctx context.Context, store *ebusgateway.BusObservabilityStore, metric string, value int) {
	t.Helper()
	const family = "B509"
	prefix := fmt.Sprintf("%s{family=%q,", metric, family)
	awaitConnectedCondition(t, ctx, prefix, func() bool {
		for _, line := range strings.Split(store.RenderPrometheus(), "\n") {
			if strings.HasPrefix(line, prefix) && strings.HasSuffix(line, fmt.Sprintf("} %d", value)) {
				return true
			}
		}
		return false
	})
}

func awaitConnectedCondition(t *testing.T, ctx context.Context, label string, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", label, ctx.Err())
		case <-tick.C:
		}
	}
}

func TestConnectedQualifiedBoilerFlowUsesAdmittedHub(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	t.Cleanup(cancel)
	var flowReads atomic.Int32
	selector := []byte{connectedSiteCommands.read, byte(connectedFlowRegister >> 8), byte(connectedFlowRegister & 0xff)}
	wire := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()}}
	endpoint := newScriptedEndpoint(t, false)
	endpoint.mu.Lock()
	endpoint.busReply = func(session *scriptedSession) func(byte, byte) error {
		return connectedAdapterReplies(wire, session, func(request protocol.Frame) {
			if request.Target == connectedSiteAddresses.heatSource && bytes.Equal(request.Data, selector) {
				flowReads.Add(1)
			}
		})
	}
	endpoint.mu.Unlock()
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.SemanticCachePath = ""
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false
	provider := graphql.NewLiveSemanticProvider()
	_, refresh := startConnectedOwner(t, ctx, cfg, &heatingDocumentSink{provider: provider, hub: graphql.NewBroadcastHub(nil)}, time.Now)
	hub := newTestSemanticHub(t)
	handle, err := hub.AdmitSource(semhub.Admission{Source: "source:synthetic-boiler", Driver: primaryHeatingDriverID})
	if err != nil {
		t.Fatal(err)
	}
	const asset = semreg.AssetID("asset:synthetic-boiler")
	admitConnectedSite(t, retainedTestSource, connectedSiteAddresses.controller)
	flow, err := heatingFactory().OwnedBoilerFlow(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	// The production publication declares and begins against the same hub.
	publication := &ownedHeatingPublication{hub: hub, source: handle.Source(), driver: string(primaryHeatingDriverID)}
	if err := flow.Bind(retainedTestSource, connectedSiteAddresses.controller, handle, syntheticFlowQualification(asset, handle, retainedTestSource), publication.declarer(handle),
		func(authority any, asset semreg.AssetID) (any, error) {
			if authority != handle {
				return nil, errors.New("wrong authority")
			}
			tx, err := hub.Begin(handle, asset)
			if err != nil {
				return nil, err
			}
			return heatingTransaction{Tx: tx}, nil
		}, hub.ReadAdmitted,
		func(asset semreg.AssetID) (semreg.Snapshot, error) {
			view, err := hub.Inspect(asset)
			return view.Snapshot, err
		},
	); err != nil {
		t.Fatal(err)
	}
	for _, step := range []string{"discovery", "boiler_fast"} {
		if err := refresh.RunRefreshStep(ctx, step); err != nil {
			t.Fatal(err)
		}
	}
	status := provider.BoilerStatus()
	if status == nil || status.State.FlowTemperatureC == nil || *status.State.FlowTemperatureC != 40 || flowReads.Load() != 1 {
		t.Fatalf("qualified flow read count %d, status %+v", flowReads.Load(), status)
	}
	view, err := hub.Inspect(asset)
	if err != nil || len(view.Snapshot.Facts) != 1 || len(view.Snapshot.Facts[0].Candidates) != 1 {
		t.Fatalf("qualified flow facts %+v: %v", view.Snapshot.Facts, err)
	}
	fact := view.Snapshot.Facts[0].Candidates[0]
	if fact.SourceEpochID == nil || *fact.SourceEpochID != handle.Epoch() ||
		fact.DriverGeneration == nil || *fact.DriverGeneration != handle.GenerationID() ||
		fact.Origin.SourceID == nil || *fact.Origin.SourceID != handle.Source() {
		t.Fatalf("publication is outside its admission: %+v", fact)
	}
	if err := heatingFactory().Withdraw(heatingInstanceKey); err != nil {
		t.Fatal(err)
	}
	view, err = hub.Inspect(asset)
	status = provider.BoilerStatus()
	if err != nil || len(view.Snapshot.Facts) != 0 || status == nil || status.State.FlowTemperatureC != nil || status.State.WaterPressureBar == nil || flowReads.Load() != 1 {
		t.Fatalf("withdrawal facts %+v, status %+v, reads %d: %v", view.Snapshot.Facts, status, flowReads.Load(), err)
	}
}

// startWireBus runs a bus over the adapter connection that cfg dials, as a test
// of a synthetic wire needs it. It ends with the test.
func startWireBus(t *testing.T, cfg ebusgateway.Config) *protocol.Bus {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), pf02PhaseTimeout)
	config := cfg.TransportConfig
	conn, err := config.Dial(ctx, config.Network, config.Address, config.DialTimeout)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	wire := transport.NewENHTransport(conn, config.ReadTimeout, config.WriteTimeout)
	if _, err := wire.Init(0x01); err != nil {
		cancel()
		_ = conn.Close()
		t.Fatal(err)
	}
	bus := protocol.NewBus(wire, cfg.BusConfig, cfg.QueueCapacity)
	bus.Run(ctx)
	t.Cleanup(func() {
		cancel()
		<-bus.Done()
		if err := wire.Close(); err != nil {
			t.Error(err)
		}
	})
	return bus
}
