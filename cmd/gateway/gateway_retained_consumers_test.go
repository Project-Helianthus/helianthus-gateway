package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	eebusruntime "github.com/Project-Helianthus/helianthus-eebusreg"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const retainedTestSource = byte(0x31)

// retainedTestOptions returns complete wiring. Only the gateway, builder,
// semantic runtime and broadcast hub are live; the other required
// collaborators are inert values that the exercised methods do not touch.
func retainedTestOptions(t *testing.T) retainedEBusConsumerOptions {
	t.Helper()
	gateway, err := ebusgateway.New(context.Background(), ebusgateway.Config{Transport: transport.NewLoopback()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gateway.Close() })
	builder := graphql.NewBuilder(gateway.Registry, nil)
	hub := graphql.NewBroadcastHub(nil)
	return retainedEBusConsumerOptions{
		Config:               ebusgateway.DefaultConfig(),
		Gateway:              gateway,
		Builder:              builder,
		SemanticRuntime:      graphql.WireSemantic(builder, gateway.Router, hub),
		SemanticHub:          newTestSemanticHub(t),
		Hub:                  hub,
		Control:              &gatewayRuntimeControl{},
		AddressTableInserter: ebusgateway.NewAddressTableInserter(ebusgateway.NewAddressTable(gateway.Registry), ebusgateway.DefaultConfig()),
		EEBusAdapter:         &eebusRuntimeAdapter{},
		AdmittedSource:       builder.AdmittedMutationSource,
		ScheduleWriter:       &lateEBusScheduleWriter{},
		ConfigWriter:         &lateEBusConfigWriter{},
		WatchProvider:        &lateEBusWatchSummaryProvider{},
		GraphQLWriter:        &lateEBusGraphQLWriter{},
		GraphQLWatchSource:   &lateEBusGraphQLWatchSummaryProvider{},
	}
}

func newRetainedTestConsumers(t *testing.T, ctx context.Context, opts retainedEBusConsumerOptions) *retainedEBusConsumers {
	t.Helper()
	retained, err := newRetainedEBusConsumers(ctx, opts)
	if err != nil {
		t.Fatalf("newRetainedEBusConsumers() error = %v", err)
	}
	return retained
}

// retainedTestScope returns a live generation scope and a function that
// fences its generation.
func retainedTestScope(t *testing.T) (*ebusGenerationScope, func()) {
	t.Helper()
	adm := &genAdmission{}
	key := genKey("inc.retained", 1, 1, 1)
	adm.set(key)
	scopes := make(chan *ebusGenerationScope, 1)
	runner := genRunner(t, ebusGenerationTaskConfig{Admitted: adm.admitted, Tasks: []ebusGenerationTask{
		{Name: "capture-scope", Run: func(_ context.Context, scope *ebusGenerationScope) error {
			scopes <- scope
			return nil
		}},
	}})
	if err := runner.Admit(key); err != nil {
		t.Fatalf("Admit() error = %v", err)
	}
	select {
	case scope := <-scopes:
		return scope, func() {
			if !runner.Fence(key) {
				t.Fatal("generation was not fenced")
			}
		}
	case <-time.After(rctlBound):
		t.Fatal("generation task did not start")
		return nil, nil
	}
}

func startRetainedTestReconstructor(t *testing.T) *ebusgateway.PassiveTransactionReconstructor {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	cfg.PassiveTransport = transport.NewLoopback()
	reconstructor, err := ebusgateway.StartPassiveTransactionReconstructor(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reconstructor.Close() })
	return reconstructor
}

func TestRetainedEBusConsumersRejectsMissingWiring(t *testing.T) {
	cases := []struct {
		name   string
		ctx    context.Context
		remove func(*retainedEBusConsumerOptions)
	}{
		{name: "process context"},
		{name: "gateway", remove: func(o *retainedEBusConsumerOptions) { o.Gateway = nil }},
		{name: "builder", remove: func(o *retainedEBusConsumerOptions) { o.Builder = nil }},
		{name: "semantic runtime", remove: func(o *retainedEBusConsumerOptions) { o.SemanticRuntime = nil }},
		{name: "semantic publication hub", remove: func(o *retainedEBusConsumerOptions) { o.SemanticHub = nil }},
		{name: "broadcast hub", remove: func(o *retainedEBusConsumerOptions) { o.Hub = nil }},
		{name: "runtime control", remove: func(o *retainedEBusConsumerOptions) { o.Control = nil }},
		{name: "address-table inserter", remove: func(o *retainedEBusConsumerOptions) { o.AddressTableInserter = nil }},
		{name: "eeBUS runtime adapter", remove: func(o *retainedEBusConsumerOptions) { o.EEBusAdapter = nil }},
		{name: "admitted source", remove: func(o *retainedEBusConsumerOptions) { o.AdmittedSource = nil }},
		{name: "schedule writer", remove: func(o *retainedEBusConsumerOptions) { o.ScheduleWriter = nil }},
		{name: "config writer", remove: func(o *retainedEBusConsumerOptions) { o.ConfigWriter = nil }},
		{name: "watch provider", remove: func(o *retainedEBusConsumerOptions) { o.WatchProvider = nil }},
		{name: "GraphQL writer", remove: func(o *retainedEBusConsumerOptions) { o.GraphQLWriter = nil }},
		{name: "GraphQL watch provider", remove: func(o *retainedEBusConsumerOptions) { o.GraphQLWatchSource = nil }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := retainedTestOptions(t)
			ctx := context.Background()
			if tc.remove == nil {
				ctx = nil
			} else {
				tc.remove(&opts)
			}
			retained, err := newRetainedEBusConsumers(ctx, opts)
			if !errors.Is(err, errRetainedEBusConsumersWiring) || !strings.HasSuffix(err.Error(), ": "+tc.name) {
				t.Fatalf("newRetainedEBusConsumers() error = %v; want missing %s", err, tc.name)
			}
			if retained != nil {
				t.Fatal("rejected wiring returned an owner")
			}
		})
	}
}

func TestRetainedEBusConsumersAcceptsCompleteWiringWithoutOptionalObservers(t *testing.T) {
	opts := retainedTestOptions(t)
	opts.BusObservability, opts.Deduplicator = nil, nil
	retained := newRetainedTestConsumers(t, context.Background(), opts)
	if surface := retained.surface(); surface.listener != nil || surface.reconstructor != nil {
		t.Fatalf("surface before any generation = %#v; want empty", surface)
	}
	if retained.hasSemanticBarrier() {
		t.Fatal("default configuration created a semantic barrier")
	}
	if poller, promoter := retained.pollerAndPromoter(); poller != nil || promoter != nil {
		t.Fatal("constructor started a retained consumer")
	}
}

// The inserter subscribes only after the admitted source is installed through
// a live generation, and exactly once however often and concurrently the
// admission paths ask for it.
func TestRetainedEBusConsumersSubscribesInserterOnceAfterAdmission(t *testing.T) {
	opts := retainedTestOptions(t)
	retained := newRetainedTestConsumers(t, context.Background(), opts)
	var calls atomic.Int32
	subscribe := retained.subscribeInserter
	retained.subscribeInserter = func(active *ebusgateway.PassiveTransactionReconstructor) (*ebusgateway.PassiveClassifiedSubscription, error) {
		calls.Add(1)
		return subscribe(active)
	}

	// No reconstructor yet, even with an admitted source.
	opts.Builder.SetAdmittedMutationSource(retainedTestSource)
	retained.subscribeAddressTableInserter()
	opts.Builder.ClearAdmittedMutationSource()
	if calls.Load() != 0 {
		t.Fatal("inserter subscribed without a published reconstructor")
	}

	scope, fence := retainedTestScope(t)
	active := startRetainedTestReconstructor(t)
	if !retained.publishReconstructor(scope, active) || retained.currentReconstructor() != active {
		t.Fatal("live generation did not publish its reconstructor")
	}
	retained.subscribeAddressTableInserter()
	if calls.Load() != 0 {
		t.Fatal("inserter subscribed before admission")
	}

	if !retained.installAdmittedSource(scope, retainedTestSource) {
		t.Fatal("live generation could not install the admitted source")
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			retained.subscribeAddressTableInserter()
		}()
	}
	wg.Wait()
	retained.subscribeAddressTableInserter()
	if got := calls.Load(); got != 1 {
		t.Fatalf("inserter subscribed %d times after admission; want 1", got)
	}
	if !retained.insertSubscribed.Load() {
		t.Fatal("successful subscription was not recorded")
	}

	// A fenced generation neither clears nor installs the source.
	fence()
	if retained.clearAdmittedSource(scope) || retained.installAdmittedSource(scope, retainedTestSource+1) {
		t.Fatal("fenced generation changed the admitted source")
	}
	if source, ok := opts.Builder.AdmittedMutationSource(); !ok || source != retainedTestSource {
		t.Fatalf("admitted source = %#x/%v; want %#x/true", source, ok, retainedTestSource)
	}
	retained.withdrawAdmittedSource(true)
	if _, ok := opts.Builder.AdmittedMutationSource(); ok {
		t.Fatal("forced withdrawal left the admitted source installed")
	}
}

// A fenced generation installs no admitted source, so the inserter stays
// unsubscribed.
func TestRetainedEBusConsumersFencedAdmissionDoesNotSubscribeInserter(t *testing.T) {
	opts := retainedTestOptions(t)
	retained := newRetainedTestConsumers(t, context.Background(), opts)
	var calls atomic.Int32
	retained.subscribeInserter = func(*ebusgateway.PassiveTransactionReconstructor) (*ebusgateway.PassiveClassifiedSubscription, error) {
		calls.Add(1)
		return nil, errors.New("unexpected subscription")
	}
	scope, fence := retainedTestScope(t)
	active := startRetainedTestReconstructor(t)
	if !retained.publishReconstructor(scope, active) {
		t.Fatal("live generation did not publish its reconstructor")
	}
	fence()
	if retained.installAdmittedSource(scope, retainedTestSource) {
		t.Fatal("fenced generation installed the admitted source")
	}
	retained.subscribeAddressTableInserter()
	if calls.Load() != 0 {
		t.Fatal("inserter subscribed without an admitted source")
	}
}

func retainedBarrierOptions(t *testing.T) retainedEBusConsumerOptions {
	t.Helper()
	opts := retainedTestOptions(t)
	opts.Config.ScanOnStart = true
	opts.SourceSelectionAdmit = true
	return opts
}

func requireBarrierOpen(t *testing.T, retained *retainedEBusConsumers) {
	t.Helper()
	select {
	case <-retained.semanticBarrier:
	case <-time.After(rctlBound):
		t.Fatal("semantic barrier did not open")
	}
}

// The barrier closes once: repeated and concurrent admission outcomes and the
// later process exit do not close it again.
func TestRetainedEBusConsumersClosesSemanticBarrierOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	retained := newRetainedTestConsumers(t, ctx, retainedBarrierOptions(t))
	if !retained.hasSemanticBarrier() {
		t.Fatal("startup scan with source-selection admission did not create a semantic barrier")
	}
	exited := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(exited)
	}()
	retained.openSemanticBarrierOnProcessExit()
	select {
	case <-retained.semanticBarrier:
		t.Fatal("semantic barrier opened before any admission outcome")
	default:
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			retained.closeSemanticBarrier()
		}()
	}
	wg.Wait()
	requireBarrierOpen(t, retained)
	cancel()
	<-exited
	retained.closeSemanticBarrier()
}

func TestRetainedEBusConsumersOpensSemanticBarrierOnProcessExit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	retained := newRetainedTestConsumers(t, ctx, retainedBarrierOptions(t))
	retained.openSemanticBarrierOnProcessExit()
	cancel()
	requireBarrierOpen(t, retained)
	retained.closeSemanticBarrier()
}

func TestRetainedEBusConsumersCreatesBarrierOnlyForDeferredStartupScan(t *testing.T) {
	for _, tc := range []struct {
		name        string
		scanOnStart bool
		admit       bool
		want        bool
	}{
		{name: "startup scan with source-selection admission", scanOnStart: true, admit: true, want: true},
		{name: "startup scan without deferred admission", scanOnStart: true},
		{name: "source-selection admission without startup scan", admit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := retainedTestOptions(t)
			opts.Config.ScanOnStart = tc.scanOnStart
			opts.Config.BroadcastListen = false
			opts.SourceSelectionAdmit = tc.admit
			retained := newRetainedTestConsumers(t, context.Background(), opts)
			if retained.hasSemanticBarrier() != tc.want {
				t.Fatalf("semantic barrier present = %v; want %v", retained.hasSemanticBarrier(), tc.want)
			}
			retained.closeSemanticBarrier()
		})
	}
}

func TestRetainedEBusConsumersRecordsSurfaceWithoutStartingLegacyAcquisition(t *testing.T) {
	original := startVaillantSemanticPollingFn
	t.Cleanup(func() { startVaillantSemanticPollingFn = original })
	startVaillantSemanticPollingFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.LiveSemanticProvider, *graphql.BroadcastHub, <-chan struct{}) *vaillantSemanticPoller {
		t.Error("legacy acquisition was started")
		return nil
	}
	retained := newRetainedTestConsumers(t, context.Background(), retainedBarrierOptions(t))
	for generation := 1; generation <= 2; generation++ {
		if err := retained.ensureProcessSurface(); err != nil {
			t.Fatalf("generation %d: ensureProcessSurface() error = %v", generation, err)
		}
	}
	if !retained.surfaceReady {
		t.Fatal("process surface readiness was not recorded")
	}
	retained.closeSemanticBarrier()
}

func TestRetainedEBusConsumersSurfaceReportsPublishedReconstructor(t *testing.T) {
	retained := newRetainedTestConsumers(t, context.Background(), retainedTestOptions(t))
	scope, _ := retainedTestScope(t)
	active := startRetainedTestReconstructor(t)
	if !retained.publishReconstructor(scope, active) {
		t.Fatal("live generation did not publish its reconstructor")
	}
	surface := retained.surface()
	if surface.reconstructor != active {
		t.Fatal("consumer shutdown surface does not report the published reconstructor")
	}
	if surface.listener != nil {
		t.Fatal("consumer shutdown surface reports a listener that was never started")
	}
}

func publishConnectedEnergyFrame(t *testing.T, gateway *ebusgateway.Gateway, day time.Time) {
	t.Helper()
	if gateway.RefreshRouterPlanes() == 0 {
		t.Fatal("synthetic registry produced no broadcast planes")
	}
	if errs := gateway.Router.HandleBroadcast(connectedEnergyFrame(day)); len(errs) != 0 {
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

func connectedEnergySite(t *testing.T, ctx context.Context) (ebusgateway.Config, *ebusgateway.Gateway) {
	t.Helper()
	cfg := connectedPublicationConfig()
	cfg.SemanticCachePath = t.TempDir() + "/cache.json"
	cfg.BroadcastListen = true
	cfg.ScanSource = connectedSiteAddresses.initiator
	gateway, err := ebusgateway.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gateway.Close() })
	gateway.Start(ctx)
	registerConnectedSite(t, gateway)
	return cfg, gateway
}

func connectedPublicationConfig() ebusgateway.Config {
	cfg := ebusgateway.DefaultConfig()
	cfg.Transport = newConnectedPublicationWire()
	return cfg
}

func newConnectedPublicationWire() connectedCountingWire {
	return connectedCountingWire{newVaillantPublicationWire(newVaillantPublicationSite())}
}

type connectedInfoTransport struct {
	transport.RawTransport
	requests chan transport.AdapterInfoID
}

func (raw connectedInfoTransport) RequestInfo(id transport.AdapterInfoID) ([]byte, error) {
	select {
	case raw.requests <- id:
	default:
	}
	return nil, errors.New("synthetic adapter information unavailable")
}

type connectedBarrierWire struct {
	connectedCountingWire
	info connectedInfoTransport
}

func (wire connectedBarrierWire) RequestInfo(id transport.AdapterInfoID) ([]byte, error) {
	return wire.info.RequestInfo(id)
}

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

var startConnectedLegacyPolling = startVaillantSemanticPolling

func TestConnectedLegacyAdapterInfoWaitsForStartupScanBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	t.Cleanup(cancel)
	raw := connectedBarrierWire{
		connectedCountingWire: newConnectedPublicationWire(),
		info:                  connectedInfoTransport{requests: make(chan transport.AdapterInfoID, 4)},
	}
	cfg := ebusgateway.DefaultConfig()
	cfg.Transport = raw
	cfg.SemanticCachePath = ""
	cfg.ScanOnStart = true
	cfg.ScanSource = connectedSiteAddresses.initiator
	gateway, err := ebusgateway.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gateway.Close() })
	gateway.Start(ctx)
	registerConnectedSite(t, gateway)

	opts := retainedTestOptions(t)
	opts.Config = cfg
	opts.SourceSelectionAdmit = true
	opts.Gateway = gateway
	retained := newRetainedTestConsumers(t, ctx, opts)
	startConnectedLegacyPolling(ctx, cfg, gateway, opts.SemanticRuntime.Provider(), opts.Hub, retained.semanticBarrier)
	select {
	case request := <-raw.info.requests:
		t.Fatalf("legacy poller issued %v before the startup scan barrier opened", request)
	case <-time.After(100 * time.Millisecond):
	}
	retained.closeSemanticBarrier()
	select {
	case request := <-raw.info.requests:
		if request != transport.AdapterInfoVersion {
			t.Fatalf("first adapter request = %v, want version", request)
		}
	case <-ctx.Done():
		t.Fatal("legacy poller never requested adapter information after the startup scan barrier opened")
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

type connectedPassiveStream struct {
	transport.RawTransport
	events chan transport.StreamEvent
}

type connectedCountingWire struct{ *vaillantPublicationWire }

func (wire connectedCountingWire) StartArbitration(byte) error {
	wire.mu.Lock()
	defer wire.mu.Unlock()
	wire.pending, wire.telegram = wire.pending[:0], wire.telegram[:0]
	wire.escaped, wire.answered = false, false
	return nil
}

func (connectedCountingWire) ArbitrationSendsSource() bool { return false }

func (stream connectedPassiveStream) ReadEventContext(ctx context.Context) (transport.StreamEvent, error) {
	select {
	case event := <-stream.events:
		return event, nil
	case <-ctx.Done():
		return transport.StreamEvent{}, ctx.Err()
	}
}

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

func (stream connectedPassiveStream) exchange(t *testing.T, ctx context.Context, request protocol.Frame, response []byte) {
	t.Helper()
	send := func(value byte, escaped bool) {
		t.Helper()
		select {
		case stream.events <- transport.StreamEvent{Kind: transport.StreamEventByte, Byte: value, WasEscaped: escaped}:
		case <-ctx.Done():
			t.Fatalf("passive fixture delivery: %v", ctx.Err())
		}
	}
	framed := func(payload []byte) {
		for _, value := range append(payload, protocol.CRC(payload)) {
			send(value, value == protocol.SymbolEscape || value == protocol.SymbolSyn)
		}
	}
	send(protocol.SymbolSyn, false)
	framed(append([]byte{request.Source, request.Target, request.Primary, request.Secondary, byte(len(request.Data))}, request.Data...))
	if response != nil {
		send(protocol.SymbolAck, false)
		framed(append([]byte{byte(len(response))}, response...))
		send(protocol.SymbolAck, false)
	}
	send(protocol.SymbolSyn, false)
}

func TestConnectedPassiveReadEfficiencyAndInvalidation(t *testing.T) {
	for _, policy := range []ebusgateway.ObserveFirstExternalWritePolicy{
		ebusgateway.ObserveFirstExternalWritePolicyRecordOnly,
		ebusgateway.ObserveFirstExternalWritePolicyInvalidateOnly,
	} {
		t.Run(string(policy), func(t *testing.T) {
			var baseline, owned []connectedWatchSummaries
			if !t.Run("baseline", func(t *testing.T) { baseline = testConnectedPassiveRead(t, policy, true) }) {
				return
			}
			if !t.Run("owned", func(t *testing.T) { owned = testConnectedPassiveRead(t, policy, false) }) {
				return
			}
			if !reflect.DeepEqual(baseline, owned) {
				t.Fatalf("watch summaries differ after identical traffic:\nbaseline %+v\nowned %+v", baseline, owned)
			}
		})
	}
}

var connectedSiteAddresses = struct {
	initiator, heatSource, controller byte
}{vaillantPublicationSource, vaillantPublicationBoiler, vaillantPublicationController}

var connectedSiteCommands = struct {
	read, write byte
}{vaillantB509OpcodeRead, vaillantB509OpcodeWrite}

func registerConnectedSite(t *testing.T, gateway *ebusgateway.Gateway) {
	t.Helper()
	registerConnectedDevices(t, gateway.Registry)
}

var registerConnectedDevices = vaillantPublicationRegisterDevices

type connectedWatchSummaries struct {
	graphql graphql.WatchSummary
	mcp     mcp.WatchSummary
}

func testConnectedPassiveRead(t *testing.T, policy ebusgateway.ObserveFirstExternalWritePolicy, legacy bool) []connectedWatchSummaries {
	t.Helper()
	const phaseBudget = 9 * time.Second
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	site := newVaillantPublicationSite()
	site.b509[boiler_b509_water_pressure] = []byte{0, 0}
	wire := connectedCountingWire{newVaillantPublicationWire(site)}
	stream := connectedPassiveStream{transport.NewLoopback(), make(chan transport.StreamEvent)}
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
	selector := []byte{connectedSiteCommands.read, byte(boiler_b509_water_pressure >> 8), byte(boiler_b509_water_pressure & 0xff)}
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
	var store *ebusgateway.BusObservabilityStore
	var exchange func(*testing.T, context.Context, protocol.Frame, []byte)
	var run func(context.Context, string)
	var graphqlWatch graphql.WatchSummaryProvider
	var mcpWatch mcp.WatchSummaryProvider
	if legacy {
		cfg.Transport = wire
		cfg.PassiveTransport = stream
		store, run, graphqlWatch, mcpWatch = connectedBaselinePassiveRead(t, ctx, cfg, provider, hub, record)
		exchange = stream.exchange
	} else {
		site := connectedOwnedPassiveRead(t, ctx, cfg, wire, provider, hub, record, time.Now, phaseBudget)
		store, run, exchange = site.store, site.run, site.exchange
		graphqlWatch = heatingGraphQLWatchSummary{}
		mcpWatch = heatingMCPWatchSummary{}
	}

	trafficCtx, finishTraffic := context.WithTimeout(ctx, phaseBudget)
	defer finishTraffic()
	snapshot := func() connectedWatchSummaries {
		result := connectedWatchSummaries{graphql: graphqlWatch.Snapshot(), mcp: mcpWatch.Snapshot()}
		result.graphql.LastUpdatedAt, result.mcp.LastUpdatedAt = nil, nil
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
	summaries := []connectedWatchSummaries{summary}
	if policy == ebusgateway.ObserveFirstExternalWritePolicyInvalidateOnly {
		request.Data = append([]byte{connectedSiteCommands.write}, selector[1:]...)
		request.Data = append(request.Data, 0x40, 0x01)
		exchange(t, trafficCtx, request, append(append([]byte(nil), request.Data[:3]...), 0x01))
		awaitConnectedCondition(t, trafficCtx, "passive write invalidation", func() bool {
			for _, row := range graphqlWatch.Snapshot().Inventory.StateClasses {
				if row.Class == "invalidated" && row.Count == 1 {
					return true
				}
			}
			return false
		})
		summaries = append(summaries, snapshot())
		run(trafficCtx, "boiler_fast")
		if got := requests.Load(); got != before+1 {
			t.Fatalf("invalidated key sent %d requests; want one", got-before)
		}
	}
	return summaries
}

func connectedBaselinePassiveRead(t *testing.T, ctx context.Context, cfg ebusgateway.Config, provider *graphql.LiveSemanticProvider, hub *graphql.BroadcastHub, record func(protocol.Frame)) (*ebusgateway.BusObservabilityStore, func(context.Context, string), graphql.WatchSummaryProvider, mcp.WatchSummaryProvider) {
	t.Helper()
	cfg.BusConfig.Observer = protocol.BusObserverFunc(func(event protocol.BusEvent) error {
		if event.Kind == protocol.BusEventRequestComplete {
			record(event.Request)
		}
		return nil
	})
	store, dedup := newReferenceCollector(t, &cfg)
	gateway, err := ebusgateway.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gateway.Close() })
	gateway.Start(ctx)
	registerConnectedSite(t, gateway)
	reconstructor, err := ebusgateway.StartPassiveTransactionReconstructor(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reconstructor.Close() })
	if err := dedup.AttachReconstructor(ctx, reconstructor); err != nil {
		t.Fatal(err)
	}
	scheduleCtx, stopSchedule := context.WithCancel(ctx)
	poller := startConnectedLegacyPolling(scheduleCtx, cfg, gateway, provider, hub, make(chan struct{}))
	stopSchedule()
	awaitConnectedCondition(t, ctx, "baseline task queue stopped", func() bool {
		poller.tasks.mu.Lock()
		defer poller.tasks.mu.Unlock()
		return poller.tasks.stopped
	})
	dedup.SetWatchObserver(poller.shadow)
	if err := poller.AttachPassiveShadowProducer(ctx, dedup); err != nil {
		t.Fatal(err)
	}
	run := func(ctx context.Context, step string) {
		if step == "discovery" {
			poller.refreshDiscovery(ctx)
		} else {
			poller.refreshBoilerStatus(ctx)
		}
	}
	return store, run, newGraphQLWatchSummaryProvider(poller.shadow), newMCPWatchSummaryProvider(poller.shadow)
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
	if lent, err := owner.Lent(heatingInstanceKey); err != nil || lent {
		t.Fatalf("instance ownership: lent=%t error=%v", lent, err)
	}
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
	if (&ebusgateway.Gateway{Registry: devices, Router: routes}).RefreshRouterPlanes() == 0 {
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
		admitConnectedSite(t, cfg.ScanSource, resolveStartupScanSourceConfig(cfg).StartupCompanionTarget)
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
	family := ebusgateway.NewB509WatchKey(connectedSiteAddresses.heatSource, boiler_b509_water_pressure).Family()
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
	selector := []byte{connectedSiteCommands.read, byte(boiler_b509_flow_temperature >> 8), byte(boiler_b509_flow_temperature & 0xff)}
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
	base, handle, _ := m15Fixture(t)
	admitConnectedSite(t, base.binding.Identity.Initiator, connectedSiteAddresses.controller)
	base.binding.Identity.Target = connectedSiteAddresses.heatSource
	base.attempt.Identity = base.binding.Identity
	base.binding.Basis[0] = boilerThermalEvidence(base.attempt)
	base.binding.Policy.FreshForNS = "5000000000"
	base.binding.Policy.RetainForNS = "10000000000"
	doc, err := json.Marshal(base.binding)
	if err != nil {
		t.Fatal(err)
	}
	flow, err := heatingFactory().OwnedBoilerFlow(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	// The production publication declares and begins against the same hub.
	publication := &ownedHeatingPublication{hub: base.hub, source: handle.Source(), driver: string(primaryEBusDriverID)}
	if err := flow.Bind(base.binding.Identity.Initiator, connectedSiteAddresses.controller, handle, string(doc), publication.declarer(handle),
		func(authority any, asset semreg.AssetID) (any, error) {
			if authority != handle {
				return nil, errors.New("wrong authority")
			}
			tx, err := base.hub.Begin(handle, asset)
			if err != nil {
				return nil, err
			}
			return heatingTransaction{tx}, nil
		}, base.hub.ReadAdmitted,
		func(asset semreg.AssetID) (semreg.Snapshot, error) {
			view, err := base.hub.Inspect(asset)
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
	view, err := base.hub.Inspect(base.binding.Identity.Asset)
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
	view, err = base.hub.Inspect(base.binding.Identity.Asset)
	status = provider.BoilerStatus()
	if err != nil || len(view.Snapshot.Facts) != 0 || status == nil || status.State.FlowTemperatureC != nil || status.State.WaterPressureBar == nil || flowReads.Load() != 1 {
		t.Fatalf("withdrawal facts %+v, status %+v, reads %d: %v", view.Snapshot.Facts, status, flowReads.Load(), err)
	}
}

// The schedule gate: an acquisition holding the lock when the suspension
// arrives ends normally; queued acquisitions wait at the task boundary; the
// inline fallback skips; a waiting caller whose context ends gives up; every
// schedule view of one poller shares the suspension; resume releases the
// waiting acquisition and leaves no suspension behind.
func TestRetainedPollerWaitsForSuccessorSourceScheduleGate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queue := newSemanticTaskScheduler()
	go queue.run(ctx)
	pollMu := &sync.Mutex{}
	s := &semanticPollSchedule{tasks: queue, pollMu: pollMu}
	t.Cleanup(s.resumeAcquisition)

	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s.enqueueTask("in-flight", semanticTaskPriorityLow, func(context.Context) {
		close(entered)
		<-release
		close(finished)
	})
	scheduleWait(t, entered)
	// A second view of the same poller suspends it.
	(&semanticPollSchedule{pollMu: pollMu}).suspendAcquisition()
	(&semanticPollSchedule{pollMu: pollMu}).suspendAcquisition()
	queued := make(chan struct{})
	s.enqueueTask("queued", semanticTaskPriorityHigh, func(context.Context) { close(queued) })
	close(release)
	scheduleWait(t, finished)
	select {
	case <-queued:
		t.Fatal("queued acquisition ran while suspended")
	case <-time.After(50 * time.Millisecond):
	}

	inline := false
	(&semanticPollSchedule{pollMu: pollMu}).enqueueTask("inline", semanticTaskPriorityLow, func(context.Context) { inline = true })
	if inline {
		t.Fatal("inline fallback ran while suspended")
	}

	direct, directCancel := context.WithCancel(context.Background())
	gaveUp := make(chan struct{})
	go func() {
		defer close(gaveUp)
		s.withPollLock(direct, func(context.Context) { t.Error("direct acquisition ran while suspended") })
	}()
	directCancel()
	scheduleWait(t, gaveUp)

	(&semanticPollSchedule{pollMu: pollMu}).resumeAcquisition()
	scheduleWait(t, queued)
	if _, suspended := s.suspension(); suspended {
		t.Fatal("suspension left behind after resume")
	}
	s.resumeAcquisition()
	ran := false
	(&semanticPollSchedule{pollMu: pollMu}).enqueueTask("inline", semanticTaskPriorityLow, func(context.Context) { ran = true })
	if !ran {
		t.Fatal("inline fallback skipped after resume")
	}
}

// The leaf-promotion capture window takes the poll lock through the
// suspension gate: while the poller is suspended between generations it
// waits, and it proceeds once acquisition resumes.
func TestRetainedPollerWaitsForSuccessorSourceCaptureWindowLock(t *testing.T) {
	source, poller := newRetainedPollerGateCaptureSource(t)
	poller.suspendAcquisition()
	t.Cleanup(poller.resumeAcquisition)
	type lockResult struct {
		unlock func()
		err    error
	}
	locked := make(chan lockResult, 1)
	go func() {
		unlock, err := source.lockCaptureWindow(context.Background())
		locked <- lockResult{unlock: unlock, err: err}
	}()
	select {
	case <-locked:
		t.Fatal("capture window locked the poller while it was suspended")
	case <-time.After(50 * time.Millisecond):
	}
	poller.setSourceAndCompanion(0x31, 0x36)
	poller.resumeAcquisition()
	select {
	case result := <-locked:
		if result.err != nil {
			t.Fatalf("capture window lock after resume: %v", result.err)
		}
		if poller.pollMu.TryLock() {
			poller.pollMu.Unlock()
			t.Fatal("capture window returned without holding the poll lock")
		}
		initiator, companion := poller.sourceAndCompanion()
		result.unlock()
		if initiator != 0x31 || companion != 0x36 {
			t.Fatalf("capture window source = %#02x/%#02x; want %#02x/%#02x", initiator, companion, 0x31, 0x36)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("capture window did not proceed after resume")
	}
}

// A capture whose request ends while the poller stays suspended gives up
// instead of waiting for a resume that may never come.
func TestRetainedPollerWaitsForSuccessorSourceCaptureWindowGivesUpWithRequest(t *testing.T) {
	source, poller := newRetainedPollerGateCaptureSource(t)
	poller.suspendAcquisition()
	t.Cleanup(poller.resumeAcquisition)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		unlock, err := source.lockCaptureWindow(ctx)
		if err == nil {
			unlock()
		}
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("capture window returned while the poller was suspended: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("capture window error = %v; want %v", err, context.Canceled)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("capture window kept waiting after its request ended")
	}
	if !poller.pollMu.TryLock() {
		t.Fatal("a capture that gave up left the poll lock held")
	}
	poller.pollMu.Unlock()
}

type retainedPollerGateSnapshotProvider struct{}

func (retainedPollerGateSnapshotProvider) Snapshot() (eebusruntime.SnapshotV1, error) {
	return eebusruntime.SnapshotV1{}, errors.New("snapshot unused by the capture window lock")
}

type retainedPollerGateCommandRouter struct{ mcp.EEBusV1CommandRouter }

func newRetainedPollerGateCaptureSource(t *testing.T) (*leafPromotionLiveSource, *vaillantSemanticPoller) {
	t.Helper()
	poller := &vaillantSemanticPoller{}
	source := newLeafPromotionLiveSource(
		poller, retainedPollerGateSnapshotProvider{}, retainedPollerGateCommandRouter{},
		func() (byte, bool) { return 0x31, true },
	)
	if source == nil {
		t.Fatal("leaf promotion live source was not constructed")
	}
	return source, poller
}
