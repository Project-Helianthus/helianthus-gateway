package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mdns"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// gatewayProcessJoinTimeout bounds how long a fixture waits for run to leave
// after cancellation and release. A process that does not leave in that time
// is a real shutdown failure and is reported, not retried.
const gatewayProcessJoinTimeout = 30 * time.Second

// warmEmbeddedSemanticCatalog loads the embedded element catalog, which run
// loads exactly once per test process while it preflights the semantic hub.
// On a cold start under the race detector that load takes about two and a
// half seconds, a cost that belongs to no assertion about HTTP availability,
// so it is paid here before any assertion deadline starts. A load error is
// fatal, as it is for run.
func warmEmbeddedSemanticCatalog(t *testing.T) {
	t.Helper()
	if _, err := graph.Embedded(); err != nil {
		t.Fatalf("embedded semantic catalog: %v", err)
	}
}

// gatewayTestProcess owns one run of the gateway for one test. Its cleanup
// cancels the run, releases whatever the test deliberately blocked and waits
// for run to return, so no hook, temporary directory or other fixture of the
// test is restored or removed while run can still use it. The cleanup is
// registered after the fixture cleanups of the caller and therefore runs
// before them.
type gatewayTestProcess struct {
	t       *testing.T
	cancel  context.CancelFunc
	release func()
	done    chan error

	mu     sync.Mutex
	exited bool
	result error
}

// startGatewayTestProcess starts runFn in its own goroutine once the shared
// catalog is warm. cancel ends the context passed to runFn; release (may be
// nil) must free every deliberately blocked step of runFn and be safe to call
// more than once.
func startGatewayTestProcess(t *testing.T, ctx context.Context, cancel context.CancelFunc, release func(), runFn func(context.Context) error) *gatewayTestProcess {
	t.Helper()
	warmEmbeddedSemanticCatalog(t)
	p := &gatewayTestProcess{t: t, cancel: cancel, release: release, done: make(chan error, 1)}
	t.Cleanup(p.stop)
	go func() { p.done <- runFn(ctx) }()
	return p
}

// observe records that run returned with err; a second call is a no-op.
func (p *gatewayTestProcess) observe(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.exited {
		p.exited, p.result = true, err
	}
}

// exitedWithin waits up to d for run to return and reports whether it did.
func (p *gatewayTestProcess) exitedWithin(d time.Duration) (bool, error) {
	p.mu.Lock()
	if p.exited {
		defer p.mu.Unlock()
		return true, p.result
	}
	p.mu.Unlock()
	select {
	case err := <-p.done:
		p.observe(err)
		return true, err
	case <-time.After(d):
		return false, nil
	}
}

// stop cancels and joins run. It reports a run that does not return; the
// goroutine cannot be killed, so that report is the failure of the test.
func (p *gatewayTestProcess) stop() {
	p.cancel()
	if p.release != nil {
		p.release()
	}
	if ok, _ := p.exitedWithin(gatewayProcessJoinTimeout); !ok {
		p.t.Errorf("run did not return within %v of cancellation and release; its fixtures are still in use", gatewayProcessJoinTimeout)
	}
}

func TestIssue851RunKeepsHTTPShellAliveWhenEBusConstructionFails(t *testing.T) {
	originalHTTP := startHTTPServerFn
	t.Cleanup(func() { startHTTPServerFn = originalHTTP })

	wireObserveFirstObserversFn = func(*ebusgateway.Config) (*ebusgateway.BusObservabilityStore, *ebusgateway.ActivePassiveDeduplicator, error) {
		return nil, nil, nil
	}
	startVaillantSemanticPollingFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.LiveSemanticProvider, *graphql.BroadcastHub, <-chan struct{}) *vaillantSemanticPoller {
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	httpStarted := make(chan struct{}, 1)
	var surfaceErr error
	endpoint := newScriptedEndpoint(t, false)
	endpoint.rejectInit.Store(true)
	startHTTPServerFn = func(_ context.Context, _ ebusgateway.Config, gateway *ebusgateway.Gateway, _ *graphql.Builder, _ *graphql.BroadcastHub, _ graphql.SemanticProvider, _ mcp.ScheduleWriter, _ mcp.ConfigWriter, _ *ebusgateway.BusObservabilityStore, _ *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
		if gateway != nil {
			surfaceErr = errors.New("HTTP shell received a shadow gateway")

		}
		waitOwnedBusRead(t, "failed adapter handshake", func() bool {
			return endpoint.requestCount(1, scriptRequestInit) > 0
		})
		if _, err := heatingFactory().Registry(heatingInstanceKey); err == nil {
			surfaceErr = errors.New("registry remained available after a rejected handshake")
		}
		httpStarted <- struct{}{}
		cancel()
		return nil, nil, nil
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = ""
	cfg.Transport = nil
	cfg.TransportConfig.Protocol = ebusgateway.TransportENH
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime-state.json")

	withRuntimeControlTestState(t, &cfg)
	process := startGatewayTestProcess(t, ctx, cancel, nil, func(ctx context.Context) error { return run(ctx, cfg) })
	select {
	case <-httpStarted:
	case err := <-process.done:
		process.observe(err)
		t.Fatalf("run exited before HTTP shell startup: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP shell did not start after eBUS construction failure")
	}
	if surfaceErr != nil {
		t.Fatal(surfaceErr)
	}
	exited, err := process.exitedWithin(2 * time.Second)
	if !exited {
		t.Fatal("run did not exit after context cancellation")
	}
	if err != nil {
		t.Fatalf("run returned fatal eBUS construction/shutdown error: %v", err)
	}
	if endpoint.requestCount(1, scriptRequestInit) == 0 {
		t.Fatal("test did not exercise eBUS construction")
	}
}

func TestIssue851HTTPShellStartsWhileEBusConstructionIsBlocked(t *testing.T) {
	originalHTTP := startHTTPServerFn
	t.Cleanup(func() { startHTTPServerFn = originalHTTP })

	initStarted := make(chan struct{}, 1)
	initRelease := make(chan struct{})
	releaseInit := sync.OnceFunc(func() { close(initRelease) })
	httpStarted := make(chan struct{}, 1)
	startHTTPServerFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.Builder, *graphql.BroadcastHub, graphql.SemanticProvider, mcp.ScheduleWriter, mcp.ConfigWriter, *ebusgateway.BusObservabilityStore, *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
		httpStarted <- struct{}{}
		return nil, nil, nil
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = ""
	cfg.Transport = nil
	cfg.TransportConfig.Protocol = ebusgateway.TransportENH
	cfg.TransportConfig.Network = "tcp"
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuseArbitration.Store(true)
	initReply := func(int, int) []byte {
		select {
		case initStarted <- struct{}{}:
		default:
		}
		<-initRelease
		rejected := scriptEncode(scriptReplyFault, 0x01)
		return rejected[:]
	}
	endpoint.initReply.Store(&initReply)
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime-state.json")

	ctx, cancel := context.WithCancel(context.Background())
	withRuntimeControlTestState(t, &cfg)
	process := startGatewayTestProcess(t, ctx, cancel, releaseInit, func(ctx context.Context) error { return run(ctx, cfg) })
	select {
	case <-initStarted:
	case err := <-process.done:
		process.observe(err)
		t.Fatalf("run exited before the blocked dial started: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("eBUS construction did not start")
	}
	select {
	case <-httpStarted:
	case err := <-process.done:
		process.observe(err)
		t.Fatalf("run exited while eBUS construction was blocked: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("HTTP shell waited for blocked eBUS construction")
	}
	releaseInit()
	cancel()
	exited, err := process.exitedWithin(3 * time.Second)
	if !exited {
		t.Fatal("run did not shut down after blocked construction was released")
	}
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
}

func TestIssue851DelayedHealthyDriverWakesOneImmediateStartupScan(t *testing.T) {
	originalHTTP := startHTTPServerFn
	t.Cleanup(func() { startHTTPServerFn = originalHTTP })

	initStarted := make(chan struct{}, 1)
	initRelease := make(chan struct{})
	releaseInit := sync.OnceFunc(func() { close(initRelease) })
	httpStarted := make(chan struct{}, 1)
	startHTTPServerFn = func(context.Context, ebusgateway.Config, *ebusgateway.Gateway, *graphql.Builder, *graphql.BroadcastHub, graphql.SemanticProvider, mcp.ScheduleWriter, mcp.ConfigWriter, *ebusgateway.BusObservabilityStore, *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
		httpStarted <- struct{}{}
		return nil, nil, nil
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = ""
	cfg.Transport = nil
	cfg.TransportConfig.Protocol = ebusgateway.TransportENH
	cfg.TransportConfig.Network = "tcp"
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	wire := &pf02Wire{
		connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
		identities: map[byte]controllerlessDevice{0x08: {
			deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler")),
		}},
	}
	served := make(chan struct{})
	t.Cleanup(func() {
		releaseInit()
		_ = listener.Close()
		<-served
	})
	go func() {
		defer close(served)
		conn, err := listener.AcceptTCP()
		if err != nil {
			return
		}
		close(initStarted)
		<-initRelease
		wire.serveAdapter(&scriptedSession{conn: conn})
	}()
	cfg.TransportConfig.Address = listener.Addr().String()
	cfg.BroadcastListen = false
	cfg.ScanOnStart = true
	source := byte(0x31)
	cfg.StartupSource.Source = &source
	cfg.StartupProbeTargets = []byte{0x08}
	cfg.ScanInterval = time.Minute
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime-state.json")

	ctx, cancel := context.WithCancel(context.Background())
	withRuntimeControlTestState(t, &cfg)
	process := startGatewayTestProcess(t, ctx, cancel, releaseInit, func(ctx context.Context) error { return run(ctx, cfg) })
	select {
	case <-initStarted:
	case err := <-process.done:
		process.observe(err)
		t.Fatalf("run() exited before the delayed dial started: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("delayed eBUS construction did not start")
	}
	select {
	case <-httpStarted:
	case err := <-process.done:
		process.observe(err)
		t.Fatalf("run() exited before HTTP shell startup: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("HTTP shell waited for delayed healthy eBUS construction")
	}
	if got := wire.identityProbes.Load(); got != 0 {
		t.Fatalf("scan sent %d probes before the adapter answered", got)
	}
	releaseInit()
	firstScan := time.NewTimer(time.Second)
	defer firstScan.Stop()
	sample := time.NewTicker(time.Millisecond)
	defer sample.Stop()
	for wire.identityProbes.Load() == 0 {
		select {
		case <-sample.C:
		case err := <-process.done:
			process.observe(err)
			t.Fatalf("run() exited before delayed healthy startup scan: %v", err)
		case <-firstScan.C:
			t.Fatal("owner did not begin its initial scan after the adapter answered")
		}
	}
	time.Sleep(25 * time.Millisecond)
	if got := wire.identityProbes.Load(); got != 1 {
		t.Fatalf("initial startup identity probes = %d, want exactly one", got)
	}
	cancel()
	exited, err := process.exitedWithin(3 * time.Second)
	if !exited {
		t.Fatal("run() did not shut down after delayed healthy scan")
	}
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
}

func TestIssue851HTTPShellStartsBeforeENHSourceSelectionWarmup(t *testing.T) {
	originalHTTP := startHTTPServerFn
	t.Cleanup(func() { startHTTPServerFn = originalHTTP })

	initStarted := make(chan struct{}, 1)
	initRelease := make(chan struct{})
	releaseInit := sync.OnceFunc(func() { close(initRelease) })
	httpStarted := make(chan struct{}, 1)
	var surfaceErr error
	startHTTPServerFn = func(_ context.Context, _ ebusgateway.Config, gateway *ebusgateway.Gateway, builder *graphql.Builder, _ *graphql.BroadcastHub, _ graphql.SemanticProvider, schedule mcp.ScheduleWriter, config mcp.ConfigWriter, _ *ebusgateway.BusObservabilityStore, _ *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
		if gateway != nil || builder == nil || schedule == nil || config == nil {
			surfaceErr = errors.New("early HTTP shell received nil runtime binding")
		} else if _, admitted := builder.AdmittedMutationSource(); admitted {
			surfaceErr = errors.New("early HTTP shell exposed an admitted write source")
		} else if result, err := schedule.SetZoneTimeProgram(context.Background(), 0, 0, nil); err != nil || result.Success || result.Error != semanticWriterSourceNotAdmittedError {
			surfaceErr = errors.New("early HTTP schedule binding did not fail closed")
		} else if result := config.SetSystemConfig(context.Background(), "field", "value"); result.Success || result.Error != semanticWriterSourceNotAdmittedError {
			surfaceErr = errors.New("early HTTP config binding did not fail closed")
		}
		httpStarted <- struct{}{}
		return nil, nil, nil
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = ""
	cfg.Transport = nil
	cfg.TransportConfig.Protocol = ebusgateway.TransportENH
	cfg.TransportConfig.Network = "tcp"
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuseArbitration.Store(true)
	initReply := func(int, int) []byte {
		select {
		case initStarted <- struct{}{}:
		default:
		}
		<-initRelease
		rejected := scriptEncode(scriptReplyFault, 0x01)
		return rejected[:]
	}
	endpoint.initReply.Store(&initReply)
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.BroadcastListen = true
	cfg.ScanOnStart = false
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime-state.json")

	ctx, cancel := context.WithCancel(context.Background())
	withRuntimeControlTestState(t, &cfg)
	process := startGatewayTestProcess(t, ctx, cancel, releaseInit, func(ctx context.Context) error { return run(ctx, cfg) })
	select {
	case <-initStarted:
	case err := <-process.done:
		process.observe(err)
		t.Fatalf("run exited before the ENH dial started: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("eBUS ENH construction did not start")
	}
	select {
	case <-httpStarted:
	case err := <-process.done:
		process.observe(err)
		t.Fatalf("run exited before early HTTP shell: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("HTTP shell waited for ENH passive source-selection warmup")
	}
	if surfaceErr != nil {
		t.Fatal(surfaceErr)
	}
	releaseInit()
	cancel()
	exited, err := process.exitedWithin(3 * time.Second)
	if !exited {
		t.Fatal("run did not shut down after early HTTP test cancellation")
	}
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
}

func TestIssue851RunCanonicalizesURIOverrideForAllRuntimePolicies(t *testing.T) {
	originalHTTP := startHTTPServerFn
	t.Cleanup(func() { startHTTPServerFn = originalHTTP })

	tests := []struct {
		name         string
		uri          string
		wantProtocol ebusgateway.TransportProtocol
		wantNetwork  string
	}{
		{name: "ebusd", uri: "ebusd://127.0.0.1:8888", wantProtocol: ebusgateway.TransportEbusdTCP, wantNetwork: "tcp"},
		{name: "tcp plain", uri: "tcp-plain://127.0.0.1:9999", wantProtocol: ebusgateway.TransportTCPPlain, wantNetwork: "tcp"},
		{name: "udp plain", uri: "udp-plain://127.0.0.1:9999", wantProtocol: ebusgateway.TransportUDPPlain, wantNetwork: "udp"},
		{name: "adapter direct enh", uri: "adapter-direct://127.0.0.1:1", wantProtocol: ebusgateway.TransportAdapterDirect, wantNetwork: "tcp"},
		{name: "adapter direct ens", uri: "adapter-direct-ens://127.0.0.1:1", wantProtocol: adapterDirectENSProtocol, wantNetwork: "tcp"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			type runtimeObservation struct {
				cfg      ebusgateway.Config
				admitted bool
				source   byte
			}
			httpObserved := make(chan runtimeObservation, 1)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			startHTTPServerFn = func(_ context.Context, cfg ebusgateway.Config, _ *ebusgateway.Gateway, builder *graphql.Builder, _ *graphql.BroadcastHub, _ graphql.SemanticProvider, _ mcp.ScheduleWriter, _ mcp.ConfigWriter, _ *ebusgateway.BusObservabilityStore, _ *ebusgateway.ShadowCache) (*http.Server, mdns.Advertiser, error) {
				source, admitted := builder.AdmittedMutationSource()
				httpObserved <- runtimeObservation{cfg: cfg, admitted: admitted, source: source}
				return nil, nil, nil
			}

			cfg := ebusgateway.DefaultConfig()
			cfg.HTTPAddr = ""
			cfg.Transport = nil
			cfg.TransportConfig.Protocol = ebusgateway.TransportENH
			cfg.TransportConfig.Network = "unix"
			endpoint := newScriptedEndpoint(t, false)
			endpoint.closeOnAccept.Store(true)
			address := endpoint.bound()
			if test.wantNetwork == "udp" {
				socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = socket.Close() })
				address = socket.LocalAddr().String()
			}
			scheme, _, _ := strings.Cut(test.uri, "://")
			cfg.TransportConfig.Address = scheme + "://" + address
			cfg.TransportConfig.DialTimeout = time.Millisecond
			cfg.BroadcastListen = false
			cfg.ScanOnStart = false
			cfg.ScanSource = 0
			cfg.ScanSourceAuto = true
			cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime-state.json")

			withRuntimeControlTestState(t, &cfg)
			process := startGatewayTestProcess(t, ctx, cancel, nil, func(ctx context.Context) error { return run(ctx, cfg) })
			var httpResult runtimeObservation
			select {
			case httpResult = <-httpObserved:
			case err := <-process.done:
				process.observe(err)
				t.Fatalf("run() exited before HTTP observation: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("HTTP runtime did not start")
			}
			assertCanonical := func(label string, observed ebusgateway.Config) {
				t.Helper()
				if observed.TransportConfig.Protocol != test.wantProtocol || observed.TransportConfig.Network != test.wantNetwork || observed.TransportConfig.Address != address {
					t.Fatalf("%s transport = protocol:%q network:%q address:%q, want %q/%q/%q", label, observed.TransportConfig.Protocol, observed.TransportConfig.Network, observed.TransportConfig.Address, test.wantProtocol, test.wantNetwork, address)
				}
			}
			assertCanonical("HTTP", httpResult.cfg)
			var instanceTransport heatingTransportOptions
			if err := json.Unmarshal(heatingHostInstance(httpResult.cfg, true).Transport, &instanceTransport); err != nil {
				t.Fatal(err)
			}
			if instanceTransport.Protocol != string(test.wantProtocol) || instanceTransport.Network != test.wantNetwork || instanceTransport.Address != address {
				t.Fatalf("owner transport document = %+v", instanceTransport)
			}
			cancel()
			if httpResult.admitted || httpResult.source != 0 {
				t.Fatalf("early HTTP admitted source = 0x%02X admitted=%v, want fail-closed 0x00/false", httpResult.source, httpResult.admitted)
			}
			exited, err := process.exitedWithin(3 * time.Second)
			if !exited {
				t.Fatal("run() did not stop after discovery observation")
			}
			if err != nil {
				t.Fatalf("run() error = %v", err)
			}
		})
	}
}

// TestIssue1937GatewayTestProcessJoinsBeforeFixtureCleanup covers the early
// exit of a test body: the subtest returns while the process is still
// running, and the fixture cleanup registered before the process starts must
// not run until the process has returned. The synthetic process offers the
// fixture cleanup a window after cancellation; a cleanup that ran inside that
// window is observed by the process.
func TestIssue1937GatewayTestProcessJoinsBeforeFixtureCleanup(t *testing.T) {
	const window = 150 * time.Millisecond
	cases := []struct {
		name string
		// blocked processes ignore their context and leave only when the
		// release function frees them.
		blocked bool
	}{
		{name: "leaves on cancellation"},
		{name: "leaves only when the blocked dial is released", blocked: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				fixtureRestored   = make(chan struct{})
				processSawRestore atomic.Bool
				processReturned   atomic.Bool
				started           = make(chan struct{})
				release           = make(chan struct{})
				releaseOnce       = sync.OnceFunc(func() { close(release) })
			)
			t.Run("body returns early", func(t *testing.T) {
				t.Cleanup(func() { close(fixtureRestored) })
				ctx, cancel := context.WithCancel(context.Background())
				startGatewayTestProcess(t, ctx, cancel, releaseOnce, func(ctx context.Context) error {
					close(started)
					if tc.blocked {
						<-release
					} else {
						<-ctx.Done()
					}
					select {
					case <-fixtureRestored:
						processSawRestore.Store(true)
					case <-time.After(window):
					}
					processReturned.Store(true)
					return nil
				})
				<-started
			})
			if !processReturned.Load() {
				t.Fatal("subtest finished while the process was still running")
			}
			if processSawRestore.Load() {
				t.Fatal("the fixture cleanup ran before the process returned")
			}
		})
	}
}

// TestIssue1937GatewayTestProcessReportsFailedShutdown keeps a failed
// shutdown visible: a process that returns an error is reported through
// exitedWithin, and the helper does not turn it into success.
func TestIssue1937GatewayTestProcessReportsFailedShutdown(t *testing.T) {
	wantErr := errors.New("synthetic shutdown failure")
	ctx, cancel := context.WithCancel(context.Background())
	process := startGatewayTestProcess(t, ctx, cancel, nil, func(ctx context.Context) error {
		<-ctx.Done()
		return wantErr
	})
	cancel()
	exited, err := process.exitedWithin(5 * time.Second)
	if !exited {
		t.Fatal("synthetic process did not exit after cancellation")
	}
	if !errors.Is(err, wantErr) {
		t.Fatalf("exitedWithin error = %v, want %v", err, wantErr)
	}
	if again, errAgain := process.exitedWithin(0); !again || !errors.Is(errAgain, wantErr) {
		t.Fatalf("second exitedWithin = %v, %v; want the recorded result", again, errAgain)
	}
}
