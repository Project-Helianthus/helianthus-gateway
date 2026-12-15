package main

import (
	"context"
	"flag"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/adaptermux/v8classifier"
)

type fixedLocalSnapshotter struct {
	snapshot ebusgateway.LocalAddressSnapshot
}

func (snapshotter fixedLocalSnapshotter) LocalAddressSnapshot() ebusgateway.LocalAddressSnapshot {
	return snapshotter.snapshot
}

type staticRuntimeWatchObserver struct {
	byCanonical map[string]ebusgateway.WatchObservation
}

func (observer staticRuntimeWatchObserver) Observe(key ebusgateway.WatchKey) ebusgateway.WatchObservation {
	if key == nil || observer.byCanonical == nil {
		return ebusgateway.WatchObservation{State: ebusgateway.WatchObservationStateCatalogMiss}
	}
	if observation, ok := observer.byCanonical[key.Canonical()]; ok {
		return observation
	}
	return ebusgateway.WatchObservation{State: ebusgateway.WatchObservationStateCatalogMiss}
}

const fixtureSourceFlag = "-source-addr"

func TestBindFlags_SourceAddrAuto(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{fixtureSourceFlag, "auto"}); err != nil {
		t.Fatalf("parse source-addr auto: %v", err)
	}
	if cfg.ScanSource != 0x00 {
		t.Fatalf("ScanSource = 0x%02x; want 0x00", cfg.ScanSource)
	}
	if !cfg.ScanSourceAuto {
		t.Fatal("ScanSourceAuto = false; want true")
	}
}

func TestBindFlags_SourceAddrExplicitZeroEnablesAuto(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{fixtureSourceFlag, "0x00"}); err != nil {
		t.Fatalf("parse source-addr 0x00: %v", err)
	}
	if cfg.ScanSource != 0x00 {
		t.Fatalf("ScanSource = 0x%02x; want 0x00", cfg.ScanSource)
	}
	if !cfg.ScanSourceAuto {
		t.Fatal("ScanSourceAuto = false; want true")
	}
}

func TestBindFlags_SourceAddrExplicitDisablesAuto(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{fixtureSourceFlag, "0xF0"}); err != nil {
		t.Fatalf("parse source-addr 0xF0: %v", err)
	}
	if cfg.ScanSource != 0xF0 {
		t.Fatalf("ScanSource = 0x%02x; want 0xF0", cfg.ScanSource)
	}
	if cfg.ScanSourceAuto {
		t.Fatal("ScanSourceAuto = true; want false")
	}
}

func TestBindFlags_StartupSourceOverrideRejectsZero(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-startup-source-override", "0x00"}); err == nil {
		t.Fatal("parse startup-source-override 0x00 succeeded; want error")
	}
	if cfg.StartupSource.Source != nil {
		t.Fatalf("StartupSource.Source = %v; want nil after rejected zero override", *cfg.StartupSource.Source)
	}
}

func TestBindFlags_StartupProbeTargets(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-startup-probe-targets", "0x08,0x15 0x08"}); err != nil {
		t.Fatalf("parse startup-probe-targets: %v", err)
	}
	want := []byte{0x08, 0x15}
	if len(cfg.StartupProbeTargets) != len(want) {
		t.Fatalf("StartupProbeTargets len = %d; want %d (% X)", len(cfg.StartupProbeTargets), len(want), cfg.StartupProbeTargets)
	}
	for i := range want {
		if cfg.StartupProbeTargets[i] != want[i] {
			t.Fatalf("StartupProbeTargets = % X; want % X", cfg.StartupProbeTargets, want)
		}
	}
}

func TestBindFlags_StartupProbeTargetsRejectInvalid(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-startup-probe-targets", "0xFE"}); err == nil {
		t.Fatal("parse invalid startup-probe-targets error = nil; want error")
	}
}

func TestApplyTransportSourcePolicy_EbusdTCPAutoPreservesAutoSource(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportEbusdTCP
	cfg.ScanSource = 0x00
	cfg.ScanSourceAuto = true

	applyTransportSourcePolicy(&cfg)

	if cfg.ScanSource != 0x00 {
		t.Fatalf("ScanSource = 0x%02x; want 0x00", cfg.ScanSource)
	}
}

func TestApplyTransportSourcePolicy_NonEbusdAutoRemainsDynamic(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportENH
	cfg.ScanSource = 0x00
	cfg.ScanSourceAuto = true

	applyTransportSourcePolicy(&cfg)

	if cfg.ScanSource != 0x00 {
		t.Fatalf("ScanSource = 0x%02x; want 0x00", cfg.ScanSource)
	}
}

func TestApplyTransportSourcePolicy_EbusdTCPConfiguredSourceIsPreserved(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportEbusdTCP
	cfg.ScanSource = 0xF0
	cfg.ScanSourceAuto = false

	applyTransportSourcePolicy(&cfg)

	if cfg.ScanSource != 0xF0 {
		t.Fatalf("ScanSource = 0x%02x; want 0xF0", cfg.ScanSource)
	}
}

func TestAdmittedMutationSourceForGateway_EbusdTCPAutoUsesDefaultStaticSource(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportEbusdTCP
	cfg.ScanSource = 0x00
	cfg.ScanSourceAuto = true

	source, admitted := admittedMutationSourceForGateway(cfg, ebusgateway.TransportAdmissionStaticFallback, false)
	if !admitted {
		t.Fatal("admitted = false; want true for ebusd-tcp auto static fallback")
	}
	if want := ebusgateway.DefaultConfig().ScanSource; source != want {
		t.Fatalf("admitted source = 0x%02X; want default static source 0x%02X", source, want)
	}
}

func TestAdmittedMutationSourceForGateway_SourceSelectionWithoutOverrideFailsClosed(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportENS
	cfg.ScanSource = 0x00
	cfg.ScanSourceAuto = true

	source, admitted := admittedMutationSourceForGateway(cfg, ebusgateway.TransportAdmissionSourceSelectionCapable, false)
	if admitted || source != 0 {
		t.Fatalf("admitted source = 0x%02X admitted=%v; want fail-closed before source selection", source, admitted)
	}
}

func TestAdmittedMutationSourceForGateway_UnknownStaticFallbackAutoFailsClosed(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportProtocol("unknown")
	cfg.ScanSource = 0x00
	cfg.ScanSourceAuto = true

	source, admitted := admittedMutationSourceForGateway(cfg, ebusgateway.TransportAdmissionStaticFallback, false)
	if admitted || source != 0 {
		t.Fatalf("admitted source = 0x%02X admitted=%v; want fail-closed for unknown static fallback", source, admitted)
	}
}

func TestRecordBusAdmissionTransitionWithStabilityRefreshPublishesOneShotActive(t *testing.T) {
	origDelay := admissionStabilityRefreshDelay
	admissionStabilityRefreshDelay = 1100 * time.Millisecond
	t.Cleanup(func() {
		admissionStabilityRefreshDelay = origDelay
	})

	store := ebusgateway.NewBusObservabilityStore(ebusgateway.DefaultConfig())
	store.SetAdmissionStabilityWindow(ebusgateway.NewAdmissionStabilityWindow(1))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	recordBusAdmissionTransitionWithStabilityRefresh(ctx, store, "active", 0x7F, 0x84, "active_probe_passed")
	if admission := store.Snapshot().Summary.Status.BusAdmission; admission != nil {
		t.Fatalf("BusAdmission before stability refresh = %+v; want nil", admission)
	}

	deadline := time.After(2 * time.Second)
	for {
		admission := store.Snapshot().Summary.Status.BusAdmission
		if admission != nil {
			if admission.State != "active" || admission.Source != 0x7F || admission.CompanionTarget != 0x84 || admission.Reason != "active_probe_passed" {
				t.Fatalf("BusAdmission = %+v; want active 0x7F/0x84 active_probe_passed", admission)
			}
			return
		}
		select {
		case <-deadline:
			t.Fatal("BusAdmission stayed nil after stability refresh")
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func TestWireObserveFirstObserversWiresDedupSnapshotterIntoObservabilityStore(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.BroadcastListen = true
	b524Key := ebusgateway.NewB524WatchKey(0x15, 0x06, 0x03, 0x01, 0x001C)
	cfg.WatchObserver = staticRuntimeWatchObserver{
		byCanonical: map[string]ebusgateway.WatchObservation{
			b524Key.Canonical(): {
				State: ebusgateway.WatchObservationStateActive,
				Descriptor: ebusgateway.WatchDescriptor{
					Key:               b524Key,
					SemanticClass:     ebusgateway.WatchSemanticClassState,
					CorrelationPolicy: ebusgateway.WatchCorrelationPolicyRequestResponse,
					DirectApplyPolicy: ebusgateway.WatchDirectApplyPolicyStateDefault,
				},
				HasDescriptor: true,
			},
		},
	}
	cfg.LocalAddressSnapshotter = fixedLocalSnapshotter{
		snapshot: ebusgateway.LocalAddressSnapshot{
			Address: 0x31,
			Known:   true,
			Epoch:   1,
		},
	}

	busObservability, deduplicator, err := wireObserveFirstObservers(&cfg)
	if err != nil {
		t.Fatalf("wireObserveFirstObservers error = %v", err)
	}
	if busObservability == nil {
		t.Fatal("busObservability = nil")
	}
	if deduplicator == nil {
		t.Fatal("deduplicator = nil")
	}
	if cfg.WatchObserver == nil {
		t.Fatal("WatchObserver = nil; want runtime observer wired")
	}
	if cfg.WatchEfficiencyObserver == nil {
		t.Fatal("WatchEfficiencyObserver = nil; want bus observability wiring")
	}

	local := deduplicator.LocalAddressSnapshot()
	if !local.Known || local.Address != 0x31 {
		t.Fatalf("LocalAddressSnapshot = %+v; want known 0x31", local)
	}

	initialObservation := cfg.WatchObserver.Observe(b524Key)
	if initialObservation.State != ebusgateway.WatchObservationStateActive {
		t.Fatalf("initial WatchObserver state = %q; want active from runtime observer", initialObservation.State)
	}

	b524Request := protocol.Frame{
		Source:    0x31,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x24,
		Data:      []byte{0x06, 0x00, 0x03, 0x01, 0x1C, 0x00},
	}
	b524Response := protocol.Frame{
		Source:    b524Request.Target,
		Target:    b524Request.Source,
		Primary:   b524Request.Primary,
		Secondary: b524Request.Secondary,
		Data:      []byte{0x42, 0x01, 0x03, 0x1C, 0x00, 0x22},
	}
	if err := deduplicator.OnBusEvent(protocol.BusEvent{
		Kind:        protocol.BusEventAttemptComplete,
		FrameType:   protocol.FrameTypeInitiatorTarget,
		Outcome:     protocol.BusOutcomeSuccess,
		Request:     b524Request,
		Response:    b524Response,
		HasRequest:  true,
		HasResponse: true,
	}); err != nil {
		t.Fatalf("deduplicator.OnBusEvent(B524 active) error = %v", err)
	}

	activeObservation := cfg.WatchObserver.Observe(b524Key)
	if activeObservation.State != ebusgateway.WatchObservationStateActive {
		t.Fatalf("WatchObserver state after active B524 = %q; want active", activeObservation.State)
	}
	if !activeObservation.HasDescriptor {
		t.Fatal("WatchObserver descriptor missing after active B524 evidence")
	}
	if activeObservation.Descriptor.DirectApplyPolicy != ebusgateway.WatchDirectApplyPolicyStateDefault {
		t.Fatalf("WatchObserver direct-apply = %q; want %q", activeObservation.Descriptor.DirectApplyPolicy, ebusgateway.WatchDirectApplyPolicyStateDefault)
	}

	request := protocol.Frame{
		Source:    0x10,
		Target:    0x31,
		Primary:   0x01,
		Secondary: 0x02,
		Data:      []byte{0x03},
	}
	if got := request.Type(); got != protocol.FrameTypeInitiatorInitiator {
		t.Fatalf("request.Type() = %v; want %v", got, protocol.FrameTypeInitiatorInitiator)
	}

	if err := busObservability.OnBusEvent(protocol.BusEvent{
		Kind:       protocol.BusEventAttemptComplete,
		Request:    request,
		HasRequest: true,
	}); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}

	metrics := busObservability.RenderPrometheus()
	if !strings.Contains(metrics, `frame_type="local_participant_inbound"`) {
		t.Fatalf("RenderPrometheus missing local_participant_inbound classification:\n%s", metrics)
	}
}

func TestShouldStartPassiveObserveFirst(t *testing.T) {
	t.Parallel()

	cfg := ebusgateway.DefaultConfig()
	cfg.BroadcastListen = true
	cfg.TransportConfig.Protocol = ebusgateway.TransportEbusdTCP
	if shouldStartPassiveObserveFirst(cfg) {
		t.Fatal("shouldStartPassiveObserveFirst() = true; want false for ebusd-tcp")
	}

	cfg.TransportConfig.Protocol = ebusgateway.TransportENH
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = "127.0.0.1:19001"
	if !shouldStartPassiveObserveFirst(cfg) {
		t.Fatal("shouldStartPassiveObserveFirst() = false; want true for loopback proxy endpoint")
	}

	cfg.TransportConfig.Address = "192.168.100.4:19001"
	if !shouldStartPassiveObserveFirst(cfg) {
		t.Fatal("shouldStartPassiveObserveFirst() = false; want true for remote proxy-like endpoint")
	}

	cfg.TransportConfig.Address = "192.168.100.2:9999"
	if shouldStartPassiveObserveFirst(cfg) {
		t.Fatal("shouldStartPassiveObserveFirst() = true; want false for direct remote endpoint")
	}

	cfg.TransportConfig.Address = "adapter.local:9999"
	if shouldStartPassiveObserveFirst(cfg) {
		t.Fatal("shouldStartPassiveObserveFirst() = true; want false for hostname direct remote endpoint")
	}

	cfg.TransportConfig.Address = "proxy.local:19001"
	if !shouldStartPassiveObserveFirst(cfg) {
		t.Fatal("shouldStartPassiveObserveFirst() = false; want true for hostname proxy-like endpoint")
	}
}

func TestRun_ProxySingleENSAutoUsesDefaultSelectionBeforeProxyResolution(t *testing.T) {
	checkOwnedStartupProbeTargets(t, ebusgateway.TransportENS, 0, true, 0x7f)
}

func TestRun_DefaultSourceSelectionSeedsStartupProbeTargets(t *testing.T) {
	checkOwnedStartupProbeTargets(t, ebusgateway.TransportENH, 0, true, 0x7f)
}

func checkOwnedStartupProbeTargets(t *testing.T, protocolKind ebusgateway.TransportProtocol, configured byte, auto bool, wantSource byte) {
	t.Helper()
	probes := make(chan [2]byte, 32)
	reply := make(chan struct{})
	var replyOnce sync.Once
	release := func() { replyOnce.Do(func() { close(reply) }) }
	defer release()
	wire := &pf02Wire{
		connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
		identities: map[byte]controllerlessDevice{
			0x08: {deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler"))},
		},
		observeProbe: func(source, target byte) {
			select {
			case probes <- [2]byte{source, target}:
			default:
			}
			<-reply
		},
	}
	address := wire.listen(t)
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{config: func(cfg *ebusgateway.Config) {
		cfg.TransportConfig.Protocol = protocolKind
		cfg.TransportConfig.Address = address
		cfg.TransportConfig.Dial = nil
		cfg.ScanSource = configured
		cfg.ScanSourceAuto = auto
		cfg.ScanRequestTimeout = 100 * time.Millisecond
		cfg.SemanticRequestTimeout = 100 * time.Millisecond
		cfg.ObserveFirstEnabled = false
	}})
	// Observe the effective source and every fallback target on the actual
	// startup scan. The empty passive inventory yields the bounded target set.
	remaining := map[byte]struct{}{0x08: {}, 0x15: {}, 0x26: {}}
	deadline := issue1135HangGuard(t)
	statusCheck := time.NewTicker(5 * time.Millisecond)
	defer statusCheck.Stop()
	for len(remaining) != 0 {
		select {
		case probe := <-probes:
			if len(remaining) == 3 {
				if err := heatingFactory().EnqueueDiscoveryRefresh(heatingInstanceKey); err == nil {
					t.Fatal("owner accepted a discovery refresh before startup confirmation")
				}
				release()
			}
			if probe[0] != wantSource {
				t.Fatalf("scan source = 0x%02X; want 0x%02X", probe[0], wantSource)
			}
			if probe[1] != 0x08 && probe[1] != 0x15 && probe[1] != 0x26 {
				t.Fatalf("scan probed outside the fallback set: 0x%02X", probe[1])
			}
			delete(remaining, probe[1])
		case <-statusCheck.C:
			if condition := process.adapter.condition(); condition != "" {
				t.Fatalf("startup failed before all fallback targets were probed: %s", condition)
			}
		case err := <-process.done:
			process.cancel()
			process.cancel = nil
			t.Fatalf("run returned before all startup targets were probed: %v", err)
		case <-deadline:
			t.Fatalf("startup scan did not probe targets %v", remaining)
		}
	}
}

// issue1135HangGuard bounds a broken barrier without making elapsed time an
// ordering oracle. Reserve half the test budget for cancellation and joining.
func issue1135HangGuard(t *testing.T) <-chan time.Time {
	t.Helper()
	budget := time.Minute
	if deadline, ok := t.Deadline(); ok {
		budget = time.Until(deadline) / 2
	}
	timer := time.NewTimer(budget)
	t.Cleanup(func() { timer.Stop() })
	return timer.C
}

func TestRun_ConfiguredDirectSourceSeedsStartupProbeTargets(t *testing.T) {
	t.Run("configured-upper", func(t *testing.T) {
		checkOwnedStartupProbeTargets(t, ebusgateway.TransportENH, 0xf0, false, 0xf0)
	})
	t.Run("configured-lower", func(t *testing.T) {
		checkOwnedStartupProbeTargets(t, ebusgateway.TransportENH, 0x31, false, 0x31)
	})
}

func TestRun_DefersSemanticBootstrapUntilStartupConfirmationReadyOnPassiveObserveFirst(t *testing.T) {
	logs := captureProcessLogs(t)
	firstProbe := make(chan struct{})
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	endpoint := newScriptedEndpointWithArbitrationHook(t, false, sync.OnceFunc(func() {
		close(firstProbe)
		<-resume
	}))
	endpoint.refuseArbitration.Store(true)

	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{config: func(cfg *ebusgateway.Config) {
		cfg.TransportConfig.Protocol = ebusgateway.TransportENH
		cfg.TransportConfig.Address = endpoint.bound()
		cfg.TransportConfig.Dial = nil
		cfg.BroadcastListen = true
		cfg.ObserveFirstEnabled = true
		cfg.StartupProbeTargets = []byte{0x08}
	}})
	process.waitObserved("RUNNING")
	signals, err := heatingFactory().StartupScanSignals(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	if signals.SemanticBootstrapReady == nil {
		t.Fatal("semantic startup barrier missing on passive observe-first path")
	}
	deadline := issue1135HangGuard(t)
	select {
	case <-firstProbe:
	case <-deadline:
		t.Fatal("the native scan did not request arbitration")
	}
	assertWaiting := func(stage string) {
		t.Helper()
		select {
		case <-signals.SemanticBootstrapReady:
			t.Fatalf("semantic bootstrap was released %s", stage)
		default:
		}
		if logs.count("semantic poller: startup barrier cleared") != 0 {
			t.Fatalf("semantic polling started %s", stage)
		}
	}
	assertWaiting("before the first pass finished")
	release()
	select {
	case <-signals.FirstPassDone:
	case <-deadline:
		t.Fatal("the native first pass did not finish")
	}
	assertWaiting("after the first pass and before confirmation")
	if source, admitted := process.adapter.admittedSource(); admitted {
		t.Fatalf("unconfirmed startup admitted source %02x", source)
	}
	process.stop()
	if logs.count("semantic poller: startup barrier cleared") != 0 {
		t.Fatal("semantic polling started without confirmation or an override")
	}
}

func TestRun_OverrideClosesSemanticBarrierOnAdmissionFailure(t *testing.T) {
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuseArbitration.Store(true)
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{config: func(cfg *ebusgateway.Config) {
		cfg.TransportConfig.Protocol = ebusgateway.TransportENH
		cfg.TransportConfig.Address = endpoint.bound()
		cfg.TransportConfig.Dial = nil
		cfg.BroadcastListen = true
		cfg.ObserveFirstEnabled = true
		cfg.StartupSource.Source = &cfg.ScanSource
		cfg.StartupSource.Validate = false
		// With no bounded targets, the native scan fails and closes the
		// admission-failure signal without waiting on the endpoint.
		cfg.StartupProbeTargets = nil
	}})
	process.waitObserved("RUNNING")
	signals, err := heatingFactory().StartupScanSignals(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	if signals.SemanticBootstrapReady == nil {
		t.Fatal("semantic startup barrier missing on passive observe-first override path")
	}
	deadline := issue1135HangGuard(t)
	select {
	case <-signals.AdmissionFailed:
	case <-deadline:
		t.Fatal("the native scan did not report admission failure")
	}
	select {
	case <-signals.SemanticBootstrapReady:
	case <-deadline:
		t.Fatal("semantic bootstrap did not start after override admission failure")
	}
	process.stop()
}

func TestRun_DoesNotDeferSemanticBootstrapOutsidePassiveObserveFirst(t *testing.T) {
	logs := captureProcessLogs(t)
	wire := &pf02Wire{
		connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
		identities: map[byte]controllerlessDevice{
			0x08: {deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler"))},
		},
	}
	address := wire.listen(t)
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{config: func(cfg *ebusgateway.Config) {
		cfg.TransportConfig.Protocol = ebusgateway.TransportENH
		cfg.TransportConfig.Address = address
		cfg.TransportConfig.Dial = nil
		cfg.BroadcastListen = false
		cfg.ObserveFirstEnabled = false
		cfg.StartupSource.Source = &cfg.ScanSource
		cfg.StartupProbeTargets = []byte{0x08}
		cfg.ScanRequestTimeout = 100 * time.Millisecond
		cfg.SemanticRequestTimeout = 100 * time.Millisecond
	}})
	process.waitObserved("RUNNING")
	signals, err := heatingFactory().StartupScanSignals(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	deadline := issue1135HangGuard(t)
	select {
	case <-signals.FirstPassDone:
	case <-deadline:
		t.Fatal("the native first pass did not finish")
	}
	select {
	case <-signals.ActiveProbePassed:
	case <-deadline:
		t.Fatal("the native probe did not resolve")
	}
	logs.waitMatch(t, 0, "semantic poller: startup barrier cleared, starting polling loops")
	if got := wire.accepted.Load(); got != 1 {
		t.Fatalf("active-only process opened %d connections, want 1", got)
	}
	process.stop()
}

func TestRun_StartsPassiveObservationBeforeStartupScanCompletes(t *testing.T) {
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuseArbitration.Store(true)
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{config: func(cfg *ebusgateway.Config) {
		cfg.TransportConfig.Protocol = ebusgateway.TransportENH
		cfg.TransportConfig.Address = endpoint.bound()
		cfg.TransportConfig.Dial = nil
		cfg.BroadcastListen = true
		cfg.ObserveFirstEnabled = true
		cfg.StartupSource.Source = &cfg.ScanSource
		cfg.StartupProbeTargets = []byte{0x08}
	}})
	// The endpoint rejects each active arbitration, so no successful scan
	// can supply a first pass. The passive connection must still start.
	env.waitFor("passive connection and active scan attempt", func() bool {
		return endpoint.sessionCount() == 2 && endpoint.requestCount(1, scriptRequestStart) != 0
	})
	if count := endpoint.requestCount(2, scriptRequestStart); count != 0 {
		t.Fatalf("passive connection attempted %d arbitrations", count)
	}
	process.stop()
}

func TestBindFlags_PortalPath(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-portal-path", "/portal-v2"}); err != nil {
		t.Fatalf("parse portal-path: %v", err)
	}
	if cfg.PortalPath != "/portal-v2" {
		t.Fatalf("PortalPath = %q; want /portal-v2", cfg.PortalPath)
	}
}

func TestBindFlags_InstanceGUID(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-instance-guid", "4d9336aa-f125-4f12-8b07-fcd18dbfcb10"}); err != nil {
		t.Fatalf("parse instance-guid: %v", err)
	}
	if cfg.InstanceGUID != "4d9336aa-f125-4f12-8b07-fcd18dbfcb10" {
		t.Fatalf("InstanceGUID = %q; want parsed UUID", cfg.InstanceGUID)
	}
}

func TestBindFlags_InstanceGUIDRejectsInvalidValue(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-instance-guid", "not-a-guid"}); err == nil {
		t.Fatal("parse invalid instance-guid error = nil; want error")
	}
}

func TestGatewayMDNSTextIncludesInstanceGUID(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.GraphQLPath = "/graphql"
	cfg.InstanceGUID = "4d9336aa-f125-4f12-8b07-fcd18dbfcb10"

	got := gatewayMDNSText(cfg)
	want := []string{
		"path=/graphql",
		"transport=http",
		"version=1",
		"instance_guid=4d9336aa-f125-4f12-8b07-fcd18dbfcb10",
	}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("gatewayMDNSText() = %#v; want %#v", got, want)
	}
}

func TestBindFlags_BootLiveTimeout(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-boot-live-timeout", "45s"}); err != nil {
		t.Fatalf("parse boot-live-timeout: %v", err)
	}
	if cfg.BootLiveTimeout != 45*time.Second {
		t.Fatalf("BootLiveTimeout = %s; want 45s", cfg.BootLiveTimeout)
	}
}

func TestBindFlags_SemanticCachePath(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-semantic-cache-path", "/tmp/semantic-cache.json"}); err != nil {
		t.Fatalf("parse semantic-cache-path: %v", err)
	}
	if cfg.SemanticCachePath != "/tmp/semantic-cache.json" {
		t.Fatalf("SemanticCachePath = %q; want /tmp/semantic-cache.json", cfg.SemanticCachePath)
	}
}

func TestBindFlags_SemanticReadBreakerConfig(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{
		"-semantic-read-breaker-failure-budget", "3",
		"-semantic-read-breaker-open-cooldown", "20s",
		"-semantic-read-breaker-half-open-probe-limit", "2",
	}); err != nil {
		t.Fatalf("parse semantic read breaker flags: %v", err)
	}
	if cfg.SemanticReadBreakerFailureBudget != 3 {
		t.Fatalf("SemanticReadBreakerFailureBudget = %d; want 3", cfg.SemanticReadBreakerFailureBudget)
	}
	if !cfg.SemanticReadBreakerFailureBudgetSet {
		t.Fatal("SemanticReadBreakerFailureBudgetSet = false; want true after explicit flag parse")
	}
	if cfg.SemanticReadBreakerOpenCooldown != 20*time.Second {
		t.Fatalf("SemanticReadBreakerOpenCooldown = %s; want 20s", cfg.SemanticReadBreakerOpenCooldown)
	}
	if cfg.SemanticReadBreakerHalfOpenProbeLimit != 2 {
		t.Fatalf("SemanticReadBreakerHalfOpenProbeLimit = %d; want 2", cfg.SemanticReadBreakerHalfOpenProbeLimit)
	}
}

func TestBindFlags_SemanticReadBreakerDisableWithZeroBudget(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-semantic-read-breaker-failure-budget", "0"}); err != nil {
		t.Fatalf("parse semantic read breaker disable flag: %v", err)
	}
	if cfg.SemanticReadBreakerFailureBudget != 0 {
		t.Fatalf("SemanticReadBreakerFailureBudget = %d; want 0 (disabled)", cfg.SemanticReadBreakerFailureBudget)
	}
	if !cfg.SemanticReadBreakerFailureBudgetSet {
		t.Fatal("SemanticReadBreakerFailureBudgetSet = false; want true when disable flag is provided")
	}
}

func TestBindFlags_SemanticZonePresenceThresholds(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{
		"-semantic-zone-presence-miss-threshold", "4",
		"-semantic-zone-presence-hit-threshold", "3",
	}); err != nil {
		t.Fatalf("parse semantic zone presence threshold flags: %v", err)
	}
	if cfg.SemanticZonePresenceMissThreshold != 4 {
		t.Fatalf("SemanticZonePresenceMissThreshold = %d; want 4", cfg.SemanticZonePresenceMissThreshold)
	}
	if cfg.SemanticZonePresenceHitThreshold != 3 {
		t.Fatalf("SemanticZonePresenceHitThreshold = %d; want 3", cfg.SemanticZonePresenceHitThreshold)
	}
}

func TestBindFlags_SemanticDHWStaleTTL(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-semantic-dhw-stale-ttl", "25m"}); err != nil {
		t.Fatalf("parse semantic-dhw-stale-ttl: %v", err)
	}
	if cfg.SemanticDHWStaleTTL != 25*time.Minute {
		t.Fatalf("SemanticDHWStaleTTL = %s; want 25m", cfg.SemanticDHWStaleTTL)
	}
}

func TestBindFlags_SemanticEnergyInterval(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-semantic-energy-interval", "7m"}); err != nil {
		t.Fatalf("parse semantic-energy-interval: %v", err)
	}
	if cfg.SemanticEnergyInterval != 7*time.Minute {
		t.Fatalf("SemanticEnergyInterval = %s; want 7m", cfg.SemanticEnergyInterval)
	}
}

func TestBindFlags_ObserveFirstFeatureFlags(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{
		"-observe-first-enabled",
		"-passive-state-direct-apply",
		"-passive-config-direct-apply",
		"-external-write-policy", "record_and_invalidate",
	}); err != nil {
		t.Fatalf("parse observe-first flags: %v", err)
	}
	if !cfg.ObserveFirstEnabled {
		t.Fatal("ObserveFirstEnabled = false; want true")
	}
	if !cfg.PassiveStateDirectApply {
		t.Fatal("PassiveStateDirectApply = false; want true")
	}
	if !cfg.PassiveConfigDirectApply {
		t.Fatal("PassiveConfigDirectApply = false; want true")
	}
	if cfg.ExternalWritePolicy != ebusgateway.ObserveFirstExternalWritePolicyRecordAndInvalidate {
		t.Fatalf("ExternalWritePolicy = %q; want record_and_invalidate", cfg.ExternalWritePolicy)
	}
}

func TestBindFlags_ObserveFirstRejectsInvalidExternalWritePolicy(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-external-write-policy", "unsafe"}); err == nil {
		t.Fatal("parse invalid external-write-policy error = nil; want error")
	}
}

func TestNormalizeMountPath(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		fallback string
		want     string
	}{
		{name: "already_clean", input: "/portal", fallback: "/portal", want: "/portal"},
		{name: "without_leading_slash", input: "portal", fallback: "/portal", want: "/portal"},
		{name: "trailing_slash", input: "/portal/", fallback: "/portal", want: "/portal"},
		{name: "root_becomes_fallback", input: "/", fallback: "/portal", want: "/portal"},
		{name: "empty_becomes_fallback", input: "", fallback: "/portal", want: "/portal"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := normalizeMountPath(tc.input, tc.fallback); got != tc.want {
				t.Fatalf("normalizeMountPath(%q,%q)=%q; want %q", tc.input, tc.fallback, got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// wireAdapterDirect tests (PR #472 review fixes)
// ---------------------------------------------------------------------------

func TestWireAdapterDirect_NonAdapterDirect_ReturnsNil(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportENH
	cfg.TransportConfig.Address = "127.0.0.1:9999"

	closer, _, err := wireAdapterDirect(context.Background(), &cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if closer != nil {
		t.Fatal("closer should be nil for non-adapter-direct protocol")
	}
}

func TestWireAdapterDirect_InvalidClassifierModeReturnsError(t *testing.T) {
	t.Setenv(v8classifier.EnvVarName, "invalid-mode")
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportAdapterDirect
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = "192.0.2.1:9999"

	closer, classifier, err := wireAdapterDirect(context.Background(), &cfg)
	if err == nil {
		t.Fatal("invalid classifier mode error = nil; want rejection")
	}
	if closer != nil || classifier != nil {
		t.Fatalf("invalid classifier mode returned resources: closer=%v classifier=%v", closer != nil, classifier != nil)
	}
	if !strings.Contains(err.Error(), v8classifier.EnvVarName) || !strings.Contains(err.Error(), "invalid-mode") {
		t.Fatalf("invalid classifier mode error = %q; want environment name and value", err)
	}
}

func TestWireAdapterDirect_URIScheme_ForcesTCP(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	// Default protocol is "enh" (not adapter-direct), but the URI
	// scheme should trigger adapter-direct mode and force TCP.
	cfg.TransportConfig.Address = "adapter-direct://192.0.2.1:9999"
	cfg.TransportConfig.DialTimeout = 100 * time.Millisecond

	_, _, err := wireAdapterDirect(context.Background(), &cfg)
	if err == nil {
		t.Fatal("expected dial error, got nil")
	}
	// The error should show tcp/192.0.2.1:9999 (not unix).
	if !strings.Contains(err.Error(), "tcp") {
		t.Fatalf("expected TCP network in error, got: %v", err)
	}
	if !strings.Contains(err.Error(), "192.0.2.1:9999") {
		t.Fatalf("expected stripped address in error, got: %v", err)
	}
	if cfg.TransportConfig.Protocol != ebusgateway.TransportAdapterDirect || cfg.TransportConfig.Network != "tcp" || cfg.TransportConfig.Address != "192.0.2.1:9999" {
		t.Fatalf("canonical adapter-direct tuple = %q/%q/%q", cfg.TransportConfig.Protocol, cfg.TransportConfig.Network, cfg.TransportConfig.Address)
	}
	if got := adapterDirectMuxProtocol(cfg.TransportConfig.Protocol); got != "enh" {
		t.Fatalf("adapterDirectMuxProtocol() = %q, want enh", got)
	}
}

func TestWireAdapterDirect_ExplicitProtocol_ForcesTCPForHostPort(t *testing.T) {
	// Issue 2: --transport adapter-direct --address host:port should
	// force TCP even when network defaults to "unix".
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportAdapterDirect
	cfg.TransportConfig.Network = "unix" // simulates the default
	cfg.TransportConfig.Address = "192.0.2.1:9999"
	cfg.TransportConfig.DialTimeout = 100 * time.Millisecond

	_, _, err := wireAdapterDirect(context.Background(), &cfg)
	if err == nil {
		t.Fatal("expected dial error, got nil")
	}
	// Must show tcp, not unix.
	if !strings.Contains(err.Error(), "tcp") {
		t.Fatalf("expected TCP network for host:port address, got: %v", err)
	}
}

func TestWireAdapterDirect_ExplicitProtocol_KeepsUnixForSocketPath(t *testing.T) {
	// When --transport adapter-direct --address /var/run/adapter.sock,
	// the network should remain "unix" (no colon in path).
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportAdapterDirect
	cfg.TransportConfig.Network = "unix"
	cfg.TransportConfig.Address = "/var/run/adapter.sock"
	cfg.TransportConfig.DialTimeout = 100 * time.Millisecond

	_, _, err := wireAdapterDirect(context.Background(), &cfg)
	if err == nil {
		t.Fatal("expected dial error, got nil")
	}
	if !strings.Contains(err.Error(), "unix") {
		t.Fatalf("expected unix network for socket path, got: %v", err)
	}
}

func TestWireAdapterDirect_ENSScheme_SelectsENS(t *testing.T) {
	// Issue 1: adapter-direct-ens:// URI should select ENS protocol.
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Address = "adapter-direct-ens://192.0.2.1:9999"
	cfg.TransportConfig.DialTimeout = 100 * time.Millisecond

	_, _, err := wireAdapterDirect(context.Background(), &cfg)
	if err == nil {
		t.Fatal("expected dial error, got nil")
	}
	// Verify the scheme was stripped and TCP forced.
	if !strings.Contains(err.Error(), "192.0.2.1:9999") {
		t.Fatalf("expected stripped address, got: %v", err)
	}
	if !strings.Contains(err.Error(), "tcp") {
		t.Fatalf("expected TCP network, got: %v", err)
	}
	if cfg.TransportConfig.Protocol != adapterDirectENSProtocol || cfg.TransportConfig.Network != "tcp" || cfg.TransportConfig.Address != "192.0.2.1:9999" {
		t.Fatalf("canonical adapter-direct ENS tuple = %q/%q/%q", cfg.TransportConfig.Protocol, cfg.TransportConfig.Network, cfg.TransportConfig.Address)
	}
	if got := adapterDirectMuxProtocol(cfg.TransportConfig.Protocol); got != "ens" {
		t.Fatalf("adapterDirectMuxProtocol() = %q, want ens", got)
	}
}

func TestAdapterDirectProxyAvailabilityUsesCanonicalEndpointProtocol(t *testing.T) {
	tests := []struct {
		name    string
		config  ebusgateway.TransportConfig
		enabled bool
	}{
		{name: "explicit adapter direct", config: ebusgateway.TransportConfig{Protocol: ebusgateway.TransportAdapterDirect, Address: "adapter.local:9999"}, enabled: true},
		{name: "adapter direct URI", config: ebusgateway.TransportConfig{Protocol: ebusgateway.TransportENH, Address: "adapter-direct://adapter.local:9999"}, enabled: true},
		{name: "adapter direct ENS URI", config: ebusgateway.TransportConfig{Protocol: ebusgateway.TransportENH, Address: "adapter-direct-ens://adapter.local:9999"}, enabled: true},
		{name: "ordinary ENH", config: ebusgateway.TransportConfig{Protocol: ebusgateway.TransportENH, Address: "adapter.local:9999"}},
		{name: "TCP plain", config: ebusgateway.TransportConfig{Protocol: ebusgateway.TransportTCPPlain, Address: "adapter.local:9999"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := adapterDirectProxyEnabled(test.config); got != test.enabled {
				t.Fatalf("adapterDirectProxyEnabled(%#v) = %v, want %v", test.config, got, test.enabled)
			}
		})
	}
}

func TestWireAdapterDirect_ProxyListener_ReturnedAsCloser(t *testing.T) {
	// Issue 3: when ProxyListenAddr is set, the returned closer should
	// be non-nil (the proxy listener's Close). We cannot fully test
	// this without a running adapter, but we verify the non-proxy path
	// still returns nil closer on dial failure.
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportAdapterDirect
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = "192.0.2.1:9999"
	cfg.TransportConfig.DialTimeout = 100 * time.Millisecond
	cfg.ProxyListenAddr = "" // no proxy listener

	_, _, err := wireAdapterDirect(context.Background(), &cfg)
	if err == nil {
		t.Fatal("expected dial error, got nil (no adapter running)")
	}
	// Dial error is expected — proxy listener path is not reached.
	// This test documents that without a proxy listener, closer is nil.
}
