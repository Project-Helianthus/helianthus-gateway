package main

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/adaptermux"
	"github.com/Project-Helianthus/helianthus-gateway/internal/adaptermux/v8classifier"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
)

const primaryEBusDriverID = primaryHeatingDriverID

const (
	defaultEBusDriverDrainTimeout     = 2 * time.Second
	defaultEBusRetryBudget            = 5
	defaultEBusRetryInitialDelay      = time.Second
	defaultEBusRetryMaxDelay          = 30 * time.Second
	defaultEBusRetryJitterRatio       = 0.2
	defaultEBusPersistentInitialDelay = time.Second
	defaultEBusPersistentMaxDelay     = 5 * time.Minute
)

// ebusDriverRetryPolicy is the native recovery policy of ebus.primary. Five
// fast attempts come first, the first after one second and each further
// delay doubled up to thirty seconds. While the driver is desired RUNNING,
// the series then continues without end: the delay restarts at one second
// and doubles up to five minutes. Every delay carries 20% jitter and stays
// within its phase's bounds. Only a retryable failure (a dial failure, a
// timeout, a transport close, a failed INIT handshake) continues the series;
// a failure that retrying cannot heal ends it FAILED with its own reason.
// Tests narrow the delays through this seam; production never reassigns it.
var ebusDriverRetryPolicy = drivermanager.RetryPolicy{
	Budget:       defaultEBusRetryBudget,
	InitialDelay: defaultEBusRetryInitialDelay,
	MaxDelay:     defaultEBusRetryMaxDelay,
	JitterRatio:  defaultEBusRetryJitterRatio,
	Persistent: drivermanager.PersistentRetry{
		Enabled:      true,
		InitialDelay: defaultEBusPersistentInitialDelay,
		MaxDelay:     defaultEBusPersistentMaxDelay,
	},
}

// ebusRetryClock is the clock, jitter source and retry wait of the
// ebus.primary DriverManager. The zero value keeps DriverManager's defaults.
type ebusRetryClock struct {
	now    func() time.Time
	jitter func(time.Duration) time.Duration
	wait   func(context.Context, time.Duration) bool
}

// ebusDriverRetryClock is a test-only seam that drives the retry schedule
// deterministically; production never sets it.
var ebusDriverRetryClock ebusRetryClock

type ebusDriverController struct {
	manager         *drivermanager.Manager
	runtime         *ebusDriverRuntime
	active          transport.RawTransport
	passive         transport.RawTransport
	classifier      activeTxnClassifier
	running         <-chan drivermanager.Correlation
	proxyConfigured bool
}

func newEBusDriverController(cfg ebusgateway.Config, sidecars ...drivermanager.DriverConfig) (*ebusDriverController, error) {
	protocol := configuredEBusDriverProtocol(cfg)
	needsPassive := cfg.BroadcastListen && (protocol == ebusgateway.TransportAdapterDirect || shouldStartPassiveObserveFirst(cfg))
	running := make(chan drivermanager.Correlation, 1)
	v8Counter := &ebusV8CumulativeCounter{}
	runtime := newEBusDriverRuntime(cfg, protocol, needsPassive, v8Counter, running)
	manager, err := drivermanager.New(drivermanager.Config{Drivers: append([]drivermanager.DriverConfig{{
		ID:      primaryEBusDriverID,
		Enabled: true,
		Runtime: runtime,
		Capabilities: []drivermanager.Capability{
			drivermanager.CapabilityDiscovery,
			drivermanager.CapabilityRawEvidence,
			drivermanager.CapabilityRead,
			drivermanager.CapabilitySemanticProjection,
			drivermanager.CapabilityWrite,
		},
		ClassifyError: classifyEBusDriverError,
		Retry:         ebusDriverRetryPolicy,
	}}, sidecars...),
		Now:         ebusDriverRetryClock.now,
		RetryJitter: ebusDriverRetryClock.jitter,
		RetryWait:   ebusDriverRetryClock.wait,
	})
	if err != nil {
		return nil, err
	}
	runtime.recovery.budget = ebusDriverRetryPolicy.Budget
	runtime.recovery.persistent = ebusDriverRetryPolicy.Persistent
	runtime.desiredRunning = func() bool {
		snapshot, ok := manager.Snapshot(primaryEBusDriverID)
		return ok && snapshot.DesiredState == drivermanager.DesiredRunning
	}
	reporter := func(correlation drivermanager.Correlation, rawErr error) {
		// The loss is recorded under the recovery log's lock together with
		// its acceptance, so the first replacement attempt always logs the
		// loss as its reason. A stale or repeated report is not logged.
		reason := ebusConnectionLossReason(rawErr)
		runtime.recovery.reportLoss(correlation.Generation, reason, func() bool {
			failure := classifyEBusDriverError(rawErr)
			if failure.Reason.Retryable {
				// The recovery view names the closed trigger of the loss.
				failure.Detail = ebusLossDetail(reason)
			}
			return manager.ReportFailure(primaryEBusDriverID, correlation, failure)
		})
	}
	runtime.reporter = reporter
	controller := &ebusDriverController{
		manager:         manager,
		runtime:         runtime,
		active:          newManagedEBusStableTransport(manager, protocol, reporter),
		running:         running,
		proxyConfigured: cfg.ProxyListenAddr != "",
	}
	if needsPassive {
		controller.passive = newEBusStablePassiveTransport(
			managedEBusSlotInvoker{manager: manager, id: primaryEBusDriverID},
			protocol,
			reporter,
		)
	}
	if protocol == ebusgateway.TransportAdapterDirect {
		controller.classifier = &ebusStableClassifier{
			invoker: managedEBusSlotInvoker{manager: manager, id: primaryEBusDriverID},
			counter: v8Counter,
		}
	}
	return controller, nil
}

// newEBusDriverRuntime builds the DriverManager runtime of ebus.primary. It
// constructs no endpoint: the native factory runs only when DriverManager
// starts a generation.
func newEBusDriverRuntime(cfg ebusgateway.Config, protocol ebusgateway.TransportProtocol, needsPassive bool, v8Counter *ebusV8CumulativeCounter, running chan<- drivermanager.Correlation) *ebusDriverRuntime {
	runtimeSeam := transport.NewDriverRuntime(
		newEBusDriverFactory(cfg, protocol, needsPassive, v8Counter),
		transport.DriverRuntimeConfig{DrainTimeout: defaultEBusDriverDrainTimeout},
	)
	return &ebusDriverRuntime{runtime: runtimeSeam, running: running}
}

func configuredEBusDriverProtocol(cfg ebusgateway.Config) ebusgateway.TransportProtocol {
	if cfg.Transport != nil {
		if _, ok := cfg.Transport.(transport.EscapeAware); !ok {
			return ebusgateway.TransportTCPPlain
		}
		if _, ok := cfg.Transport.(transport.StructuralWriteSignaler); ok {
			return ebusgateway.TransportAdapterDirect
		}
		return ebusgateway.TransportENH
	}
	return ebusgateway.EBusDriverTransportProtocol(cfg.TransportConfig)
}

func newEBusDriverFactory(cfg ebusgateway.Config, protocol ebusgateway.TransportProtocol, needsPassive bool, v8Counter *ebusV8CumulativeCounter) transport.DriverRuntimeFactory {
	var injectedUsed atomic.Bool
	var injectedPassiveUsed atomic.Bool
	return func(ctx context.Context) (*transport.ManagedRawTransport, error) {
		if protocol == ebusgateway.TransportAdapterDirect && cfg.Transport == nil {
			return buildManagedAdapterDirectGeneration(ctx, cfg, v8Counter)
		}
		if cfg.Transport != nil && !injectedUsed.CompareAndSwap(false, true) {
			return nil, transport.ErrDriverUnavailable
		}
		normalized, err := validateEBusDriverTransport(cfg)
		if err != nil {
			return nil, rejectEBusConfig(err)
		}
		generationCfg := cfg
		connected := observeEBusDial(&generationCfg.TransportConfig)
		active, activeClose, err := ebusgateway.OpenEBusDriverTransport(ctx, generationCfg)
		if err != nil {
			if cfg.Transport != nil {
				// The injected resource is consumed even when INIT fails;
				// this factory cannot construct a replacement for a retry.
				return nil, errors.Join(err, transport.ErrDriverUnavailable)
			}
			// After a successful dial of an ENH or ENS endpoint only the INIT
			// handshake can fail: the configuration passed validation.
			if connected.Load() && (normalized.Protocol == ebusgateway.TransportENH || normalized.Protocol == ebusgateway.TransportENS) {
				err = ebusProxyHandshakeFailure(err)
			}
			return nil, err
		}
		if active == nil {
			return nil, errors.New("eBUS provider unavailable")
		}
		var passive transport.RawTransport
		if needsPassive {
			if cfg.PassiveTransport != nil {
				// An injected passive transport is the same concrete resource
				// across config copies. Retirement closes it, so a replacement
				// must never publish the closed pointer as a fresh generation.
				if !injectedPassiveUsed.CompareAndSwap(false, true) {
					return newManagedEBusGenerationParts(ctx, active, nil, nil, activeClose), transport.ErrDriverUnavailable
				}
				passive = cfg.PassiveTransport
			} else {
				passive, err = ebusgateway.OpenEBusDriverPassiveTransport(ctx, cfg)
			}
			if err != nil {
				// Return the partially constructed generation with its error so
				// DriverRuntime retires it through the same CloseRequest/Closed
				// proof path; the factory never closes beneath lifecycle code.
				return newManagedEBusGenerationParts(ctx, active, nil, nil, activeClose), err
			}
		}
		closeFn := func() error {
			var passiveErr error
			if passive != nil {
				passiveErr = passive.Close()
			}
			return errors.Join(activeClose(), passiveErr)
		}
		return newManagedEBusGenerationParts(ctx, active, passive, nil, closeFn), nil
	}
}

func buildManagedAdapterDirectGeneration(factoryCtx context.Context, cfg ebusgateway.Config, v8Counter *ebusV8CumulativeCounter) (*transport.ManagedRawTransport, error) {
	// DriverRuntime owns factoryCtx for the admitted generation and cancels it
	// at the withdrawal boundary. Deriving the adapter context preserves that
	// fence for the proxy listener and mux; close proof still belongs to the
	// adapter-owned lifecycle worker below.
	adapterCtx, adapterCancel := context.WithCancel(factoryCtx)
	generationCfg := cfg
	health := &ebusGenerationHealth{}
	closer, classifier, err := wireAdapterDirectWithConnectionLost(adapterCtx, &generationCfg, health.connectionLostBecause, v8Counter.adapterStepMemory())
	if err != nil {
		adapterCancel()
		return nil, err
	}
	if generationCfg.Transport == nil || closer == nil {
		adapterCancel()
		return nil, errors.New("adapter-direct provider unavailable")
	}
	passiveBridge := generationCfg.PassiveTransport
	closeFn := func() error {
		adapterCancel()
		// The passive bridge is generation-owned but is not closed by Mux.Close:
		// the mux only retains its delivery callback. Close it before waiting on
		// the adapter-owned passive pump, otherwise a demanded ReadEvent can stay
		// parked forever after both Stop and loss-driven Replace.
		var passiveErr error
		if passiveBridge != nil {
			passiveErr = passiveBridge.Close()
		}
		err := errors.Join(passiveErr, closer())
		v8Counter.retire(classifier)
		return err
	}
	managed := newManagedEBusGenerationParts(factoryCtx, generationCfg.Transport, generationCfg.PassiveTransport, classifier, closeFn)
	if generation, ok := managed.Transport.(*managedEBusGeneration); ok {
		generation.health = health
		generation.adapterCancel = adapterCancel
		if lifecycle, ok := classifier.(managedEBusProxyLifecycle); ok {
			generation.proxyLifecycle = lifecycle
		}
		// The adapter-direct constructor returns successfully only after the
		// configured proxy listener has bound. Keep that fact generation-local;
		// readiness still has to acquire this generation through DriverManager.
		generation.proxyListenerBound = generationCfg.ProxyListenAddr != ""
	}
	if err := factoryCtx.Err(); err != nil {
		return managed, err
	}
	return managed, nil
}

// classifyEBusDriverError separates the failures that retrying cannot heal
// from the rest. Non-retryable, so terminal under the persistent policy, are
// only conditions that are provably local: a configuration that local
// validation rejected before any dial (CONFIG_INVALID), an unavailable or
// stale runtime (an explicit stop or restart superseded the attempt), a
// consumed one-shot injected transport, and a
// lifecycle identity mismatch (the hub source no longer carries the epoch and
// generation the bridge holds). Everything else is a retryable dependency
// loss: a dial failure, a timeout, a closed transport, and every answer of
// the peer, a failed or unconfirmed INIT handshake and a malformed payload
// included. A peer's answer is never evidence of a local configuration error.
func classifyEBusDriverError(err error) drivermanager.Failure {
	var rejection *ebusConfigRejection
	switch {
	case errors.As(err, &rejection):
		return drivermanager.Failure{Reason: drivermanager.Reason{Code: drivermanager.ReasonConfigInvalid}}
	case errors.Is(err, drivermanager.ErrUnavailable), errors.Is(err, transport.ErrDriverUnavailable):
		return drivermanager.Failure{Reason: drivermanager.Reason{Code: drivermanager.ReasonProviderUnavailable}}
	case errors.Is(err, errEBusControlHubNotLive):
		return drivermanager.Failure{Reason: drivermanager.Reason{Code: drivermanager.ReasonInternalError}}
	default:
		return drivermanager.Failure{Reason: drivermanager.Reason{Code: drivermanager.ReasonDependencyUnavailable, Retryable: true}, Detail: ebusFailureDetail(err)}
	}
}

func (controller *ebusDriverController) Start(ctx context.Context) error {
	if controller == nil || controller.manager == nil {
		return drivermanager.ErrUnavailable
	}
	return controller.manager.StartAsync(ctx, primaryEBusDriverID)
}

func (controller *ebusDriverController) Shutdown(ctx context.Context) error {
	if controller == nil || controller.manager == nil {
		return nil
	}
	return controller.manager.Shutdown(ctx)
}

func (controller *ebusDriverController) Snapshot() drivermanager.Snapshot {
	if controller == nil || controller.manager == nil {
		return drivermanager.Snapshot{DriverID: primaryEBusDriverID, ObservedState: drivermanager.ObservedFailed, Reason: drivermanager.Reason{Code: drivermanager.ReasonProviderUnavailable}}
	}
	snapshot, _ := controller.manager.Snapshot(primaryEBusDriverID)
	return snapshot
}

// SetLifecycleObserver binds the one process-owned consumer of exact eBUS
// driver activation and withdrawal events. The observer stays private to the
// gateway process; DriverManager remains the sole lifecycle authority.
func (controller *ebusDriverController) SetLifecycleObserver(observer ebusDriverLifecycleObserver) {
	if controller == nil || controller.runtime == nil {
		return
	}
	controller.runtime.setLifecycleObserver(observer)
}

// newManagedEBusSourceProvider intersects the builder-selected source with
// current DriverManager write admission. A configured or previously selected
// source is not operational authority while the driver is STARTING, BACKOFF,
// FAILED, withdrawn, or degraded without WRITE capability.
func newManagedEBusSourceProvider(controller *ebusDriverController, selectedSource func() (byte, bool)) func() (byte, bool) {
	return func() (byte, bool) {
		if controller == nil || controller.manager == nil || selectedSource == nil {
			return 0, false
		}
		source, selected := selectedSource()
		if !selected || source == 0 {
			return 0, false
		}
		_, err := controller.manager.Invoke(
			context.Background(),
			primaryEBusDriverID,
			drivermanager.CapabilityWrite,
			func(provider any) error {
				if provider == nil {
					return drivermanager.ErrUnavailable
				}
				return nil
			},
		)
		if err != nil {
			return 0, false
		}
		currentSource, stillSelected := selectedSource()
		if !stillSelected || currentSource == 0 || currentSource != source {
			return 0, false
		}
		return currentSource, true
	}
}

const (
	ebusProxyReadinessDisabled = "DISABLED"
	ebusProxyReadinessDegraded = "DEGRADED"
	ebusProxyReadinessReady    = "READY"
)

// ProxyReadiness resolves the listener through the current admitted driver
// generation. A configured address alone is never readiness authority: dial
// and bind failures have no admitted generation, and lifecycle withdrawal
// closes admission before the listener is torn down.
func (controller *ebusDriverController) ProxyReadiness() string {
	if controller == nil || !controller.proxyConfigured {
		return ebusProxyReadinessDisabled
	}
	if controller.manager == nil {
		return ebusProxyReadinessDegraded
	}
	_, err := controller.manager.Invoke(
		context.Background(),
		primaryEBusDriverID,
		drivermanager.CapabilityRead,
		func(provider any) error {
			generation, ok := provider.(*managedEBusGeneration)
			if !ok || generation == nil || !generation.proxyReady() {
				return drivermanager.ErrUnavailable
			}
			return nil
		},
	)
	if err != nil {
		return ebusProxyReadinessDegraded
	}
	return ebusProxyReadinessReady
}

// WaitRunning blocks eBUS-only startup work until a correlated generation is
// actually admitted. The process-owned HTTP/API shell is started before this
// wait, so a slow provider cannot delay control-plane availability.
func (controller *ebusDriverController) WaitRunning(ctx context.Context) bool {
	if controller == nil || controller.manager == nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if controller.Snapshot().ObservedState == drivermanager.ObservedRunning {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-controller.running:
			// Loss can race the RUNNING notification, so always recheck the
			// manager's correlated state before admitting startup work.
		}
	}
}

type ebusDriverRuntime struct {
	runtime  *transport.DriverRuntime
	reporter ebusFailureReporter
	running  chan<- drivermanager.Correlation
	current  atomic.Pointer[managedEBusGeneration]
	// recovery logs the manager-owned recovery after a reported connection
	// loss: the loss, every replacement attempt with its reason and outcome
	// (error class and cause), and the admitted recovered generation; and
	// every failed start attempt outside such a series.
	recovery ebusRecoveryLog
	// desiredRunning reports whether the manager still wants ebus.primary
	// RUNNING; it separates a manager-internal retirement from an explicit
	// stop. Unset means every Stop is explicit.
	desiredRunning func() bool

	// lifecycleMu orders activation and withdrawal for the private B503
	// observer. Observer callbacks are bounded local FSM mutations: they must
	// perform no I/O and must never re-enter DriverManager. Keeping the callback
	// under this mutex prevents a late activation from overtaking withdrawal.
	lifecycleMu            sync.Mutex
	lifecycleObserver      ebusDriverLifecycleObserver
	lifecycleCorrelation   drivermanager.Correlation
	lifecycleLastWithdrawn uint64
}

// ebusDriverLifecycleObserver is intentionally private. It projects the exact
// DriverManager generation boundary into process-local consumers without
// creating a public drivers API or a second lifecycle authority.
type ebusDriverLifecycleObserver interface {
	EBusDriverActivated(drivermanager.Correlation)
	EBusDriverWithdrawn(drivermanager.Correlation)
}

func (runtime *ebusDriverRuntime) setLifecycleObserver(observer ebusDriverLifecycleObserver) {
	if runtime == nil || observer == nil {
		return
	}
	runtime.lifecycleMu.Lock()
	defer runtime.lifecycleMu.Unlock()
	// The B503 runtime is process-owned and installed once. Refuse replacement
	// so a late registration cannot replay an activation to multiple owners.
	if runtime.lifecycleObserver != nil {
		return
	}
	runtime.lifecycleObserver = observer
	if runtime.lifecycleCorrelation.Generation != 0 {
		observer.EBusDriverActivated(runtime.lifecycleCorrelation)
	}
}

func (runtime *ebusDriverRuntime) activateLifecycle(correlation drivermanager.Correlation) {
	if runtime == nil || correlation.Generation == 0 {
		return
	}
	runtime.lifecycleMu.Lock()
	defer runtime.lifecycleMu.Unlock()
	if correlation.Generation <= runtime.lifecycleLastWithdrawn || runtime.lifecycleCorrelation == correlation {
		return
	}
	runtime.lifecycleCorrelation = correlation
	if runtime.lifecycleObserver != nil {
		runtime.lifecycleObserver.EBusDriverActivated(correlation)
	}
}

func (runtime *ebusDriverRuntime) withdrawLifecycle() {
	if runtime == nil {
		return
	}
	runtime.lifecycleMu.Lock()
	defer runtime.lifecycleMu.Unlock()
	correlation := runtime.lifecycleCorrelation
	if correlation.Generation == 0 || correlation.Generation <= runtime.lifecycleLastWithdrawn {
		return
	}
	runtime.lifecycleCorrelation = drivermanager.Correlation{}
	runtime.lifecycleLastWithdrawn = correlation.Generation
	if runtime.lifecycleObserver != nil {
		runtime.lifecycleObserver.EBusDriverWithdrawn(correlation)
	}
}

func (runtime *ebusDriverRuntime) Start(ctx context.Context) (uint64, error) {
	if runtime == nil || runtime.runtime == nil {
		return 0, drivermanager.ErrUnavailable
	}
	// A fresh start (process start, START, RESTART) is not a recovery; its
	// failures are logged as start attempts. A retryable failure under the
	// persistent policy opens a recovery series, as a connection loss does:
	// DriverManager keeps retrying while the driver is desired RUNNING. The
	// manager-owned retries of that series, and a retry after a refused
	// admission, arrive here while the series is open: each is the series'
	// next attempt.
	attempt := 0
	if runtime.recovery.continuing() {
		attempt = runtime.recovery.attemptStarted()
	} else {
		runtime.recovery.freshStart()
	}
	generation, err := runtime.runtime.Start(ctx)
	switch {
	case attempt != 0:
		runtime.recovery.attemptFinished(attempt, generation, err)
	case err != nil && runtime.startFailureRecovers(err):
		runtime.recovery.startRecovering(err)
	default:
		runtime.recovery.startFinished(err)
	}
	if err == nil {
		runtime.captureGeneration(generation)
	}
	return generation, mapEBusLifecycleError(err)
}

// startFailureRecovers reports whether DriverManager follows a failed fresh
// start with a persistent recovery series: the failure is retryable (a dial
// failure, a timeout, a transport close, a failed INIT handshake), nothing is
// quarantined, the policy is persistent and the driver is still desired
// RUNNING. Otherwise the failure ends the start with its own reason.
func (runtime *ebusDriverRuntime) startFailureRecovers(err error) bool {
	mapped := mapEBusLifecycleError(err)
	if !runtime.recovery.persistent.Enabled || runtime.desiredRunning == nil || !runtime.desiredRunning() ||
		errors.Is(mapped, drivermanager.ErrSafetyQuarantined) || runtime.SafetyQuarantined() {
		return false
	}
	return classifyEBusDriverError(mapped).Reason.Retryable
}

func (runtime *ebusDriverRuntime) Replace(ctx context.Context) (uint64, error) {
	if runtime == nil || runtime.runtime == nil {
		return 0, drivermanager.ErrUnavailable
	}
	runtime.FenceWithdrawal()
	runtime.current.Store(nil)
	attempt := runtime.recovery.attemptStarted()
	generation, err := runtime.runtime.Replace(ctx)
	runtime.recovery.attemptFinished(attempt, generation, err)
	if err == nil {
		runtime.captureGeneration(generation)
	}
	return generation, mapEBusLifecycleError(err)
}

func (runtime *ebusDriverRuntime) Stop(ctx context.Context) error {
	if runtime == nil || runtime.runtime == nil {
		return nil
	}
	runtime.FenceWithdrawal()
	runtime.current.Store(nil)
	// Only an explicit stop ends the series. The manager also calls Stop to
	// retire a constructed generation whose admission was refused while it
	// still wants RUNNING; recovery goes on through that retirement.
	if runtime.desiredRunning == nil || !runtime.desiredRunning() {
		runtime.recovery.reset()
	}
	return mapEBusLifecycleError(runtime.runtime.Stop(ctx))
}

// FenceWithdrawal implements drivermanager's private bounded withdrawal hook.
// It performs only process-local, manager-non-reentrant FSM mutations because
// DriverManager invokes it under the state lock before publishing withdrawal.
func (runtime *ebusDriverRuntime) FenceWithdrawal() {
	if runtime == nil {
		return
	}
	runtime.withdrawLifecycle()
	if generation := runtime.current.Load(); generation != nil {
		generation.fenceProxy()
	}
}

func (runtime *ebusDriverRuntime) captureGeneration(generation uint64) {
	if runtime == nil || runtime.runtime == nil || generation == 0 {
		return
	}
	lease, err := runtime.runtime.Admit(context.Background())
	if err != nil {
		return
	}
	defer func() { _ = lease.Release() }()
	if lease.Generation() != generation {
		return
	}
	_ = lease.Invoke(func(raw transport.RawTransport) error {
		managed, ok := raw.(*managedEBusGeneration)
		if ok {
			runtime.current.Store(managed)
		}
		return nil
	})
}

func (runtime *ebusDriverRuntime) Generation() uint64 {
	if runtime == nil || runtime.runtime == nil {
		return 0
	}
	return runtime.runtime.Generation()
}

func (runtime *ebusDriverRuntime) Revision() uint64 {
	if runtime == nil || runtime.runtime == nil {
		return 0
	}
	return runtime.runtime.Revision()
}

func (runtime *ebusDriverRuntime) SafetyQuarantined() bool {
	return runtime != nil && runtime.runtime != nil && runtime.runtime.SafetyQuarantined()
}

// ActivateCorrelation publishes the process-local generation lifecycle before
// DriverManager exposes RUNNING capabilities. It is bounded and never calls
// back into DriverManager; asynchronous health binding remains a separate
// post-publication operation below.
func (runtime *ebusDriverRuntime) ActivateCorrelation(correlation drivermanager.Correlation) {
	if runtime == nil || runtime.runtime == nil || correlation.Generation == 0 {
		return
	}
	if runtime.runtime.Generation() != correlation.Generation {
		return
	}
	runtime.activateLifecycle(correlation)
}

// BindCorrelation attaches asynchronous generation health after DriverManager
// has published RUNNING with a stable operation-zero correlation. If loss
// raced construction, the generation health object replays it exactly once
// here and may therefore re-enter DriverManager.
func (runtime *ebusDriverRuntime) BindCorrelation(correlation drivermanager.Correlation) {
	if runtime == nil || runtime.runtime == nil || correlation.Generation == 0 {
		return
	}
	lease, err := runtime.runtime.Admit(context.Background())
	if err != nil {
		return
	}
	defer func() { _ = lease.Release() }()
	if lease.Generation() != correlation.Generation {
		return
	}
	err = lease.Invoke(func(raw transport.RawTransport) error {
		generation, ok := raw.(*managedEBusGeneration)
		if ok {
			runtime.current.Store(generation)
			if runtime.reporter != nil {
				generation.bindFailureReporter(correlation, runtime.reporter)
			}
		}
		return nil
	})
	if err != nil {
		return
	}
	runtime.recovery.admitted(correlation.Generation)
	if runtime.running == nil {
		return
	}
	select {
	case runtime.running <- correlation:
	default:
		// One buffered wakeup is enough because WaitRunning rechecks the
		// authoritative manager snapshot after every notification.
	}
}

func (runtime *ebusDriverRuntime) Admit(ctx context.Context) (*drivermanager.Admission, error) {
	if runtime == nil || runtime.runtime == nil {
		return nil, drivermanager.ErrUnavailable
	}
	lease, err := runtime.runtime.Admit(ctx)
	if err != nil {
		return nil, mapEBusLifecycleError(err)
	}
	return &drivermanager.Admission{
		Correlation: drivermanager.Correlation{Generation: lease.Generation()},
		Invoke: func(callback func(any) error) error {
			return mapEBusLifecycleError(lease.Invoke(func(raw transport.RawTransport) error {
				if callback == nil {
					return transport.ErrDriverUnavailable
				}
				return callback(raw)
			}))
		},
		Release: lease.Release,
	}, nil
}

func mapEBusLifecycleError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, transport.ErrDriverSafetyQuarantined):
		return errors.Join(drivermanager.ErrSafetyQuarantined, err)
	case errors.Is(err, transport.ErrDriverStopTimeout):
		return errors.Join(drivermanager.ErrStopTimeout, err)
	case errors.Is(err, transport.ErrDriverUnavailable):
		return errors.Join(drivermanager.ErrUnavailable, err)
	default:
		return err
	}
}

type ebusSlotInvoker interface {
	Invoke(context.Context, drivermanager.Capability, func(transport.RawTransport) error) (drivermanager.Correlation, error)
}

type directEBusSlotInvoker struct {
	runtime *transport.DriverRuntime
}

func (invoker directEBusSlotInvoker) Invoke(ctx context.Context, _ drivermanager.Capability, callback func(transport.RawTransport) error) (drivermanager.Correlation, error) {
	if invoker.runtime == nil {
		return drivermanager.Correlation{}, transport.ErrDriverUnavailable
	}
	lease, err := invoker.runtime.Admit(ctx)
	if err != nil {
		return drivermanager.Correlation{Generation: invoker.runtime.Generation()}, err
	}
	defer func() { _ = lease.Release() }()
	correlation := drivermanager.Correlation{Generation: lease.Generation()}
	return correlation, lease.Invoke(callback)
}

type managedEBusSlotInvoker struct {
	manager *drivermanager.Manager
	id      string
}

func (invoker managedEBusSlotInvoker) Invoke(ctx context.Context, capability drivermanager.Capability, callback func(transport.RawTransport) error) (drivermanager.Correlation, error) {
	if invoker.manager == nil {
		return drivermanager.Correlation{}, transport.ErrDriverUnavailable
	}
	return invoker.manager.Invoke(ctx, invoker.id, capability, func(provider any) error {
		raw, ok := provider.(transport.RawTransport)
		if !ok || raw == nil {
			return transport.ErrDriverUnavailable
		}
		return callback(raw)
	})
}

type ebusFailureReporter func(drivermanager.Correlation, error)

type ebusStableTransport struct {
	invoker  ebusSlotInvoker
	reporter ebusFailureReporter
}

func newEBusStableTransport(runtime *transport.DriverRuntime, protocol ebusgateway.TransportProtocol, onFailure func(uint64, error)) transport.RawTransport {
	var reporter ebusFailureReporter
	if onFailure != nil {
		reporter = func(correlation drivermanager.Correlation, err error) {
			onFailure(correlation.Generation, err)
		}
	}
	return newEBusStableTransportWithInvoker(directEBusSlotInvoker{runtime: runtime}, protocol, reporter)
}

func newManagedEBusStableTransport(manager *drivermanager.Manager, protocol ebusgateway.TransportProtocol, reporter ebusFailureReporter) transport.RawTransport {
	return newEBusStableTransportWithInvoker(managedEBusSlotInvoker{manager: manager, id: primaryEBusDriverID}, protocol, reporter)
}

func newEBusStableTransportWithInvoker(invoker ebusSlotInvoker, protocol ebusgateway.TransportProtocol, reporter ebusFailureReporter) transport.RawTransport {
	base := &ebusStableTransport{invoker: invoker, reporter: reporter}
	switch ebusgateway.CanonicalTransportProtocol(protocol) {
	case ebusgateway.TransportENH, ebusgateway.TransportENS:
		return &ebusStableEnhancedTransport{ebusStableTransport: base}
	case ebusgateway.TransportAdapterDirect:
		return &ebusStableAdapterDirectTransport{ebusStableTransport: base}
	default:
		return base
	}
}

func (slot *ebusStableTransport) ReadByte() (value byte, err error) {
	err = slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		value, err = raw.ReadByte()
		return err
	})
	return value, err
}

func (slot *ebusStableTransport) Write(payload []byte) (written int, err error) {
	err = slot.invoke(drivermanager.CapabilityWrite, func(raw transport.RawTransport) error {
		written, err = raw.Write(payload)
		return err
	})
	return written, err
}

// Close is deliberately a no-op. DriverManager is the sole sender of the
// generation CloseRequest and therefore the sole lifecycle owner.
func (*ebusStableTransport) Close() error { return nil }

func (slot *ebusStableTransport) invoke(capability drivermanager.Capability, callback func(transport.RawTransport) error) error {
	if slot == nil || slot.invoker == nil {
		return transport.ErrDriverUnavailable
	}
	correlation, err := slot.invoker.Invoke(context.Background(), capability, callback)
	if errors.Is(err, drivermanager.ErrUnavailable) {
		err = errors.Join(transport.ErrDriverUnavailable, err)
	}
	if errors.Is(err, transport.ErrStaleDriverGeneration) || (correlation.Generation > 0 && errors.Is(err, transport.ErrDriverUnavailable)) {
		err = errors.Join(ebuserrors.ErrTransportClosed, err)
	}
	if err != nil && slot.reporter != nil && errors.Is(err, ebuserrors.ErrTransportClosed) {
		slot.reporter(correlation, err)
	}
	return err
}

type ebusStableEnhancedTransport struct {
	*ebusStableTransport
}

func (*ebusStableEnhancedTransport) BytesAreUnescaped() bool      { return true }
func (*ebusStableEnhancedTransport) ArbitrationSendsSource() bool { return true }

func (slot *ebusStableEnhancedTransport) ReadByteWithEscape() (value byte, escaped bool, err error) {
	err = slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		reader, ok := raw.(transport.EscapeFlaggedReader)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		value, escaped, err = reader.ReadByteWithEscape()
		return err
	})
	return value, escaped, err
}

func (slot *ebusStableEnhancedTransport) ReadEvent() (event transport.StreamEvent, err error) {
	err = slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		reader, ok := raw.(transport.StreamEventReader)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		event, err = reader.ReadEvent()
		return err
	})
	return event, err
}

func (slot *ebusStableEnhancedTransport) StartArbitration(initiator byte) error {
	return slot.invoke(drivermanager.CapabilityWrite, func(raw transport.RawTransport) error {
		starter, ok := raw.(interface{ StartArbitration(byte) error })
		if !ok {
			return transport.ErrDriverUnavailable
		}
		return starter.StartArbitration(initiator)
	})
}

func (slot *ebusStableEnhancedTransport) RequestInfo(id transport.AdapterInfoID) (data []byte, err error) {
	err = slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		requester, ok := raw.(transport.InfoRequester)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		data, err = requester.RequestInfo(id)
		return err
	})
	return data, err
}

func (slot *ebusStableEnhancedTransport) Reconnect() error {
	return slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		reconnectable, ok := raw.(transport.Reconnectable)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		return reconnectable.Reconnect()
	})
}

func (slot *ebusStableEnhancedTransport) SendResponderBytes(payload []byte) (written int, err error) {
	err = slot.invoke(drivermanager.CapabilityWrite, func(raw transport.RawTransport) error {
		responder, ok := raw.(transport.ResponderTransport)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		written, err = responder.SendResponderBytes(payload)
		return err
	})
	return written, err
}

func (slot *ebusStableEnhancedTransport) PostGrantWindowExpiredCount() (count uint64) {
	_ = slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		reporter, ok := raw.(transport.PostGrantWindowExpiredReporter)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		count = reporter.PostGrantWindowExpiredCount()
		return nil
	})
	return count
}

type ebusStableAdapterDirectTransport struct {
	*ebusStableTransport
	pendingStructuralSyn atomic.Bool
}

func (*ebusStableAdapterDirectTransport) BytesAreUnescaped() bool      { return true }
func (*ebusStableAdapterDirectTransport) ArbitrationSendsSource() bool { return true }

func (slot *ebusStableAdapterDirectTransport) ReadByteWithEscape() (value byte, escaped bool, err error) {
	err = slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		reader, ok := raw.(transport.EscapeFlaggedReader)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		value, escaped, err = reader.ReadByteWithEscape()
		return err
	})
	return value, escaped, err
}

func (slot *ebusStableAdapterDirectTransport) ReadEvent() (event transport.StreamEvent, err error) {
	err = slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		reader, ok := raw.(transport.StreamEventReader)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		event, err = reader.ReadEvent()
		return err
	})
	return event, err
}

func (slot *ebusStableAdapterDirectTransport) StartArbitration(initiator byte) error {
	return slot.invoke(drivermanager.CapabilityWrite, func(raw transport.RawTransport) error {
		starter, ok := raw.(interface{ StartArbitration(byte) error })
		if !ok {
			return transport.ErrDriverUnavailable
		}
		return starter.StartArbitration(initiator)
	})
}

func (slot *ebusStableAdapterDirectTransport) RequestInfo(id transport.AdapterInfoID) (data []byte, err error) {
	err = slot.invoke(drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		requester, ok := raw.(transport.InfoRequester)
		if !ok {
			return transport.ErrDriverUnavailable
		}
		data, err = requester.RequestInfo(id)
		return err
	})
	return data, err
}

// SignalNextWriteIsStructuralSyn is paired with the next Write inside one
// generation admission, so replacement cannot split the signal from its write.
func (slot *ebusStableAdapterDirectTransport) SignalNextWriteIsStructuralSyn() {
	slot.pendingStructuralSyn.Store(true)
}

func (slot *ebusStableAdapterDirectTransport) Write(payload []byte) (written int, err error) {
	structural := slot.pendingStructuralSyn.Swap(false)
	err = slot.invoke(drivermanager.CapabilityWrite, func(raw transport.RawTransport) error {
		if structural {
			signaler, ok := raw.(transport.StructuralWriteSignaler)
			if !ok {
				return transport.ErrDriverUnavailable
			}
			signaler.SignalNextWriteIsStructuralSyn()
		}
		written, err = raw.Write(payload)
		return err
	})
	return written, err
}

type ebusStablePassiveTransport struct {
	invoker  ebusSlotInvoker
	reporter ebusFailureReporter

	readMu  sync.Mutex
	readSeq uint64
	reads   map[uint64]context.CancelFunc
}

type ebusStableEnhancedPassiveTransport struct {
	*ebusStablePassiveTransport
}

func newEBusStablePassiveTransport(invoker ebusSlotInvoker, protocol ebusgateway.TransportProtocol, reporter ebusFailureReporter) transport.RawTransport {
	base := &ebusStablePassiveTransport{invoker: invoker, reporter: reporter}
	switch ebusgateway.CanonicalTransportProtocol(protocol) {
	case ebusgateway.TransportENH, ebusgateway.TransportENS, ebusgateway.TransportAdapterDirect:
		return &ebusStableEnhancedPassiveTransport{ebusStablePassiveTransport: base}
	default:
		return base
	}
}

func (slot *ebusStablePassiveTransport) withPassive(parent context.Context, callback func(context.Context, transport.RawTransport) error) error {
	if slot == nil || slot.invoker == nil {
		return transport.ErrDriverUnavailable
	}
	if parent == nil {
		parent = context.Background()
	}
	readCtx, finishRead := slot.beginRead(parent)
	defer finishRead()
	correlation, err := slot.invoker.Invoke(readCtx, drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		provider, ok := raw.(interface{ PassiveTransport() transport.RawTransport })
		if !ok {
			return transport.ErrDriverUnavailable
		}
		passive := provider.PassiveTransport()
		if passive == nil {
			return transport.ErrDriverUnavailable
		}
		return callback(readCtx, passive)
	})
	if errors.Is(err, drivermanager.ErrUnavailable) {
		err = errors.Join(transport.ErrDriverUnavailable, err)
	}
	if readCtx.Err() == nil && shouldReportPassiveFailure(err) && slot.reporter != nil {
		slot.reporter(correlation, err)
	}
	return err
}

func (slot *ebusStablePassiveTransport) beginRead(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	slot.readMu.Lock()
	slot.readSeq++
	id := slot.readSeq
	if slot.reads == nil {
		slot.reads = make(map[uint64]context.CancelFunc)
	}
	slot.reads[id] = cancel
	slot.readMu.Unlock()
	return ctx, func() {
		cancel()
		slot.readMu.Lock()
		delete(slot.reads, id)
		slot.readMu.Unlock()
	}
}

func shouldReportPassiveFailure(err error) bool {
	return err != nil &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, ebuserrors.ErrTimeout) &&
		!errors.Is(err, transport.ErrDriverUnavailable) &&
		!errors.Is(err, transport.ErrStaleDriverGeneration)
}

func (slot *ebusStablePassiveTransport) ReadByte() (value byte, err error) {
	return slot.ReadByteContext(context.Background())
}

func (slot *ebusStablePassiveTransport) ReadByteContext(parent context.Context) (value byte, err error) {
	err = slot.withPassive(parent, func(ctx context.Context, passive transport.RawTransport) error {
		reader, ok := passive.(interface {
			ReadByteContext(context.Context) (byte, error)
		})
		if !ok {
			return transport.ErrDriverUnavailable
		}
		value, err = reader.ReadByteContext(ctx)
		return err
	})
	return value, err
}

func (slot *ebusStableEnhancedPassiveTransport) ReadEvent() (event transport.StreamEvent, err error) {
	return slot.ReadEventContext(context.Background())
}

func (slot *ebusStableEnhancedPassiveTransport) ReadEventContext(parent context.Context) (event transport.StreamEvent, err error) {
	err = slot.withPassive(parent, func(ctx context.Context, passive transport.RawTransport) error {
		reader, ok := passive.(interface {
			ReadEventContext(context.Context) (transport.StreamEvent, error)
		})
		if !ok {
			return transport.ErrDriverUnavailable
		}
		event, err = reader.ReadEventContext(ctx)
		return err
	})
	return event, err
}

func (*ebusStablePassiveTransport) Write([]byte) (int, error) {
	return 0, transport.ErrDriverUnavailable
}

func (slot *ebusStablePassiveTransport) Close() error {
	if slot == nil {
		return nil
	}
	slot.readMu.Lock()
	cancels := make([]context.CancelFunc, 0, len(slot.reads))
	for _, cancel := range slot.reads {
		cancels = append(cancels, cancel)
	}
	slot.readMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	return nil
}

func (*ebusStableEnhancedPassiveTransport) BytesAreUnescaped() bool { return true }

type ebusStableClassifier struct {
	invoker ebusSlotInvoker
	counter *ebusV8CumulativeCounter
}

// ebusV8CumulativeCounter keeps the process-level Prometheus/expvar total
// monotonic while adapter-direct classifiers remain generation-owned. The
// live classifier is read only inside stable driver admission; retirement
// captures increments that happened between scrapes before it is discarded.
type ebusV8CumulativeCounter struct {
	mu      sync.Mutex
	retired uint64
	floor   uint64
	// generation counts retired generations; diagRetired and diagFloor
	// carry the cumulative mux transaction diagnostics the same way.
	generation  uint64
	diagRetired ebusMuxDiagTotals
	diagFloor   ebusMuxDiagTotals
	// stepMemory is the runtime's single out-of-step memory, shared by
	// every adapter-direct generation (created lazily).
	stepMemory *adaptermux.AdapterStepMemory
}

// adapterStepMemory returns the runtime's out-of-step memory, creating it on
// first use. A nil counter has none.
func (counter *ebusV8CumulativeCounter) adapterStepMemory() *adaptermux.AdapterStepMemory {
	if counter == nil {
		return nil
	}
	counter.mu.Lock()
	defer counter.mu.Unlock()
	if counter.stepMemory == nil {
		counter.stepMemory = adaptermux.NewAdapterStepMemory()
	}
	return counter.stepMemory
}

// ebusMuxDiagTotals is the set of lifetime mux counters exported as
// Prometheus totals and therefore required to stay monotone.
type ebusMuxDiagTotals struct {
	endings                  map[adaptermux.ActiveTxnInactiveReason]uint64
	staleBytes               uint64
	interWriteDrains         uint64
	foreignReleases          uint64
	escapePairLeadFailures   uint64
	escapePairSuffixFailures uint64
}

func muxDiagTotalsOf(snapshot adaptermux.ActiveTxnSnapshot) ebusMuxDiagTotals {
	endings := make(map[adaptermux.ActiveTxnInactiveReason]uint64, len(snapshot.InactiveReasonCounts))
	for reason, count := range snapshot.InactiveReasonCounts {
		endings[reason] = count
	}
	return ebusMuxDiagTotals{
		endings:                  endings,
		staleBytes:               snapshot.StaleActiveBytesDiscarded,
		interWriteDrains:         snapshot.InterWriteDrainTotal,
		foreignReleases:          snapshot.ForeignInitiatorReleases,
		escapePairLeadFailures:   snapshot.EscapePairLeadFailures,
		escapePairSuffixFailures: snapshot.EscapePairSuffixFailures,
	}
}

func (totals ebusMuxDiagTotals) plus(other ebusMuxDiagTotals) ebusMuxDiagTotals {
	sum := ebusMuxDiagTotals{
		endings:                  make(map[adaptermux.ActiveTxnInactiveReason]uint64, len(totals.endings)+len(other.endings)),
		staleBytes:               totals.staleBytes + other.staleBytes,
		interWriteDrains:         totals.interWriteDrains + other.interWriteDrains,
		foreignReleases:          totals.foreignReleases + other.foreignReleases,
		escapePairLeadFailures:   totals.escapePairLeadFailures + other.escapePairLeadFailures,
		escapePairSuffixFailures: totals.escapePairSuffixFailures + other.escapePairSuffixFailures,
	}
	for reason, count := range totals.endings {
		sum.endings[reason] += count
	}
	for reason, count := range other.endings {
		sum.endings[reason] += count
	}
	return sum
}

// raiseTo lifts every field of totals to at least the matching floor field.
func (totals ebusMuxDiagTotals) raiseTo(floor ebusMuxDiagTotals) ebusMuxDiagTotals {
	out := ebusMuxDiagTotals{
		endings:                  make(map[adaptermux.ActiveTxnInactiveReason]uint64, len(totals.endings)),
		staleBytes:               max(totals.staleBytes, floor.staleBytes),
		interWriteDrains:         max(totals.interWriteDrains, floor.interWriteDrains),
		foreignReleases:          max(totals.foreignReleases, floor.foreignReleases),
		escapePairLeadFailures:   max(totals.escapePairLeadFailures, floor.escapePairLeadFailures),
		escapePairSuffixFailures: max(totals.escapePairSuffixFailures, floor.escapePairSuffixFailures),
	}
	for reason, count := range totals.endings {
		out.endings[reason] = count
	}
	for reason, count := range floor.endings {
		if count > out.endings[reason] {
			out.endings[reason] = count
		}
	}
	return out
}

// retireDiag folds the retiring generation's mux counters into the
// retired offset and starts a new generation.
func (counter *ebusV8CumulativeCounter) retireDiag(classifier activeTxnClassifier) {
	var last adaptermux.ActiveTxnSnapshot
	if snapshotter, ok := classifier.(adaptermuxDiagSnapshotter); ok {
		last = snapshotter.ActiveTxnSnapshot()
	}
	counter.mu.Lock()
	counter.diagRetired = counter.diagRetired.plus(muxDiagTotalsOf(last))
	counter.diagFloor = counter.diagRetired.raiseTo(counter.diagFloor)
	counter.generation++
	counter.mu.Unlock()
}

// diagSnapshot returns current with its exported total fields replaced by
// process-lifetime cumulative values, and the generation they were read in.
// A zero current snapshot (no generation admitted) yields the last floor.
func (counter *ebusV8CumulativeCounter) diagSnapshot(current adaptermux.ActiveTxnSnapshot) (adaptermux.ActiveTxnSnapshot, uint64) {
	if counter == nil {
		return current, 0
	}
	return counter.diagSnapshotAt(current, counter.currentGeneration())
}

// diagSnapshotAt folds a live snapshot that was read while the counter was
// in generation readAt. If a retirement landed since, the live snapshot
// belongs to a generation already folded into diagRetired, so it is dropped
// instead of being summed a second time; the next read sees the new one.
func (counter *ebusV8CumulativeCounter) diagSnapshotAt(current adaptermux.ActiveTxnSnapshot, readAt uint64) (adaptermux.ActiveTxnSnapshot, uint64) {
	if counter == nil {
		return current, 0
	}
	counter.mu.Lock()
	defer counter.mu.Unlock()
	if counter.generation != readAt {
		current = adaptermux.ActiveTxnSnapshot{}
	}
	total := counter.diagRetired.plus(muxDiagTotalsOf(current)).raiseTo(counter.diagFloor)
	counter.diagFloor = total
	current.InactiveReasonCounts = total.endings
	current.StaleActiveBytesDiscarded = total.staleBytes
	current.InterWriteDrainTotal = total.interWriteDrains
	current.ForeignInitiatorReleases = total.foreignReleases
	current.EscapePairLeadFailures = total.escapePairLeadFailures
	current.EscapePairSuffixFailures = total.escapePairSuffixFailures
	return current, counter.generation
}

func (counter *ebusV8CumulativeCounter) retire(classifier activeTxnClassifier) {
	if counter == nil {
		return
	}
	current := v8ClassifierFor(classifier).ShadowWouldHaveDroppedTotal()
	counter.mu.Lock()
	counter.retired += current
	if counter.retired > counter.floor {
		counter.floor = counter.retired
	}
	counter.mu.Unlock()
	counter.retireDiag(classifier)
}

func (counter *ebusV8CumulativeCounter) total(current *v8classifier.Classifier) uint64 {
	if counter == nil {
		return current.ShadowWouldHaveDroppedTotal()
	}
	readAt := counter.currentGeneration()
	return counter.totalAt(current.ShadowWouldHaveDroppedTotal(), readAt)
}

// totalAt folds a live total read in generation readAt; a total read before
// a retirement that has since folded it is dropped, never added twice.
func (counter *ebusV8CumulativeCounter) totalAt(currentTotal, readAt uint64) uint64 {
	counter.mu.Lock()
	if counter.generation != readAt {
		currentTotal = 0
	}
	total := counter.retired + currentTotal
	if total > counter.floor {
		counter.floor = total
	} else {
		total = counter.floor
	}
	counter.mu.Unlock()
	return total
}

func v8ClassifierFor(classifier activeTxnClassifier) *v8classifier.Classifier {
	provider, ok := classifier.(interface {
		V8Classifier() *v8classifier.Classifier
	})
	if !ok {
		return nil
	}
	return provider.V8Classifier()
}

func (classifier *ebusStableClassifier) withClassifier(callback func(activeTxnClassifier)) {
	if classifier == nil || classifier.invoker == nil {
		return
	}
	_, _ = classifier.invoker.Invoke(context.Background(), drivermanager.CapabilityRead, func(raw transport.RawTransport) error {
		provider, ok := raw.(interface{ Classifier() activeTxnClassifier })
		if !ok {
			return nil
		}
		current := provider.Classifier()
		if current != nil {
			callback(current)
		}
		return nil
	})
}

// ActiveArbitrationHoldReason reports the runtime's active arbitration hold
// reason from the shared out-of-step memory, without a driver invoke.
func (classifier *ebusStableClassifier) ActiveArbitrationHoldReason() string {
	if classifier == nil {
		return ""
	}
	return classifier.counter.adapterStepMemory().ActiveArbitrationHoldReason()
}

func (classifier *ebusStableClassifier) LastTxnClass() (class string) {
	classifier.withClassifier(func(current activeTxnClassifier) { class = current.LastTxnClass() })
	return class
}

func (classifier *ebusStableClassifier) ActiveTxnSnapshotForScan() (id uint64, writePrefix, readPrefix []byte, class string) {
	classifier.withClassifier(func(current activeTxnClassifier) {
		snapshotter, ok := current.(activeTxnSnapshotter)
		if ok {
			id, writePrefix, readPrefix, class = snapshotter.ActiveTxnSnapshotForScan()
		}
	})
	return id, writePrefix, readPrefix, class
}

func (classifier *ebusStableClassifier) ActiveTxnSnapshot() (snapshot adaptermux.ActiveTxnSnapshot) {
	classifier.withClassifier(func(current activeTxnClassifier) {
		snapshotter, ok := current.(adaptermuxDiagSnapshotter)
		if ok {
			snapshot = snapshotter.ActiveTxnSnapshot()
		}
	})
	return snapshot
}

// CumulativeActiveTxnSnapshot is ActiveTxnSnapshot with the exported mux
// totals folded into process-owned cumulative state, so they never decrease
// across a driver replacement or while no generation is admitted.
func (classifier *ebusStableClassifier) CumulativeActiveTxnSnapshot() adaptermux.ActiveTxnSnapshot {
	if classifier.counter == nil {
		return classifier.ActiveTxnSnapshot()
	}
	readAt := classifier.counter.currentGeneration()
	snapshot, _ := classifier.counter.diagSnapshotAt(classifier.ActiveTxnSnapshot(), readAt)
	return snapshot
}

// LiveEscapePairFailures returns the admitted generation's own escape-pair
// failure counts (zero while none is admitted) and an identifier that
// changes with every generation retirement.
func (classifier *ebusStableClassifier) LiveEscapePairFailures() (lead, suffix, generation uint64) {
	if classifier.counter == nil {
		s := classifier.ActiveTxnSnapshot()
		return s.EscapePairLeadFailures, s.EscapePairSuffixFailures, 0
	}
	for attempt := 0; attempt < 3; attempt++ {
		classifier.counter.mu.Lock()
		before := classifier.counter.generation
		classifier.counter.mu.Unlock()
		s := classifier.ActiveTxnSnapshot()
		classifier.counter.mu.Lock()
		after := classifier.counter.generation
		classifier.counter.mu.Unlock()
		if before == after {
			return s.EscapePairLeadFailures, s.EscapePairSuffixFailures, after
		}
	}
	return 0, 0, classifier.counter.currentGeneration()
}

func (counter *ebusV8CumulativeCounter) currentGeneration() uint64 {
	if counter == nil {
		return 0
	}
	counter.mu.Lock()
	defer counter.mu.Unlock()
	return counter.generation
}

func (classifier *ebusStableClassifier) WithV8Classifier(callback func(*v8classifier.Classifier)) {
	if callback == nil {
		return
	}
	classifier.withClassifier(func(current activeTxnClassifier) {
		provider, ok := current.(interface {
			V8Classifier() *v8classifier.Classifier
		})
		if ok {
			if v8 := provider.V8Classifier(); v8 != nil {
				callback(v8)
			}
		}
	})
}

// V8ShadowWouldHaveDroppedTotal resolves the live generation under admission
// and folds it into a process-owned cumulative offset. During replacement,
// when no generation is admitted, the last monotonic floor is returned.
func (classifier *ebusStableClassifier) V8ShadowWouldHaveDroppedTotal() uint64 {
	if classifier == nil {
		return 0
	}
	var total uint64
	resolved := false
	readAt := classifier.counter.currentGeneration()
	classifier.withClassifier(func(current activeTxnClassifier) {
		resolved = true
		total = classifier.counter.totalAt(v8ClassifierFor(current).ShadowWouldHaveDroppedTotal(), readAt)
	})
	if !resolved {
		return classifier.counter.total(nil)
	}
	return total
}

type managedEBusReadResult struct {
	event transport.StreamEvent
	err   error
}

type managedEBusReadRequest struct {
	ctx    context.Context
	result chan managedEBusReadResult
}

type managedEBusEndpoint struct {
	ctx      context.Context
	raw      transport.RawTransport
	requests chan managedEBusReadRequest
	pumpDone chan struct{}
	closing  *atomic.Bool
}

// ebusGenerationHealth bridges adapter-owned asynchronous connection loss to
// the manager's exact stable generation. Loss may race construction, so it is
// retained until RUNNING correlation is bound. Each generation reports at most
// once; ordinary read timeouts never call connectionLost.
type ebusGenerationHealth struct {
	mu          sync.Mutex
	lost        bool
	reason      string
	reported    bool
	correlation drivermanager.Correlation
	reporter    ebusFailureReporter
}

type managedEBusProxyLifecycle interface {
	FenceManagedConnection()
	ManagedConnectionReady() bool
}

func (health *ebusGenerationHealth) connectionLost() {
	health.connectionLostBecause(ebusLossAdapterConnection)
}

// connectionLostBecause records the generation's terminal connection loss
// with its closed trigger category (adapter connection or proxy listener).
func (health *ebusGenerationHealth) connectionLostBecause(reason string) {
	health.mu.Lock()
	if !health.lost {
		health.lost = true
		health.reason = reason
	}
	reporter, correlation := health.pendingReportLocked()
	lossErr := health.lossErrorLocked()
	health.mu.Unlock()
	if reporter != nil {
		reporter(correlation, lossErr)
	}
}

// lossErrorLocked is the reported loss: an adapter reset carrying the
// trigger category, so classification stays a retryable dependency loss.
func (health *ebusGenerationHealth) lossErrorLocked() error {
	return &ebusConnectionLoss{reason: health.reason}
}

func (health *ebusGenerationHealth) bind(correlation drivermanager.Correlation, reporter ebusFailureReporter) {
	if health == nil || reporter == nil || correlation.Generation == 0 {
		return
	}
	health.mu.Lock()
	health.correlation = correlation
	health.reporter = reporter
	report, reportCorrelation := health.pendingReportLocked()
	lossErr := health.lossErrorLocked()
	health.mu.Unlock()
	if report != nil {
		report(reportCorrelation, lossErr)
	}
}

func (health *ebusGenerationHealth) pendingReportLocked() (ebusFailureReporter, drivermanager.Correlation) {
	if !health.lost || health.reported || health.reporter == nil || health.correlation.Generation == 0 {
		return nil, drivermanager.Correlation{}
	}
	health.reported = true
	return health.reporter, health.correlation
}

// managedEBusGeneration keeps blocking raw I/O adapter-owned. Stable
// provider callbacks block only on results and return as soon as generation
// context is canceled, allowing DriverRuntime to drain before CloseRequest.
type managedEBusGeneration struct {
	active             *managedEBusEndpoint
	passive            *managedEBusEndpoint
	classifier         activeTxnClassifier
	closeFn            func() error
	health             *ebusGenerationHealth
	proxyListenerBound bool
	proxyLifecycle     managedEBusProxyLifecycle
	adapterCancel      context.CancelFunc
	writes             generationWrites

	closeRequest chan struct{}
	closed       chan struct{}
	closing      atomic.Bool
	closeOnce    sync.Once
}

var errGenerationClosed = ebuserrors.ErrTransportClosed

type generationWrites struct {
	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	sealed  bool
	running sync.WaitGroup
}

func (writes *generationWrites) run(nativeCtx context.Context, write func() (int, error)) (int, error) {
	canceled := func() error {
		if nativeCtx.Err() != nil {
			return errGenerationClosed
		}
		return writes.ctx.Err()
	}
	writes.mu.Lock()
	if writes.sealed {
		writes.mu.Unlock()
		return 0, errGenerationClosed
	}
	if err := canceled(); err != nil {
		writes.mu.Unlock()
		return 0, err
	}
	writes.running.Add(1)
	writes.mu.Unlock()

	type result struct {
		written int
		err     error
	}
	done := make(chan result, 1)
	go func() {
		defer writes.running.Done()
		if writes.ctx.Err() == nil {
			written, err := write()
			done <- result{written, err}
		}
	}()
	select {
	case <-writes.ctx.Done():
		return 0, canceled()
	case result := <-done:
		if err := canceled(); err != nil {
			return 0, err
		}
		return result.written, result.err
	}
}

func (generation *managedEBusGeneration) fenceProxy() {
	if generation == nil {
		return
	}
	if generation.proxyLifecycle != nil {
		generation.proxyLifecycle.FenceManagedConnection()
	}
	if generation.adapterCancel != nil {
		generation.adapterCancel()
	}
}

func (generation *managedEBusGeneration) proxyReady() bool {
	return generation != nil && generation.proxyListenerBound && generation.proxyLifecycle != nil && generation.proxyLifecycle.ManagedConnectionReady()
}

func (generation *managedEBusGeneration) bindFailureReporter(correlation drivermanager.Correlation, reporter ebusFailureReporter) {
	if generation != nil && generation.health != nil {
		generation.health.bind(correlation, reporter)
	}
}

func newManagedEBusGeneration(ctx context.Context, raw transport.RawTransport, closeFn func() error) *transport.ManagedRawTransport {
	return newManagedEBusGenerationParts(ctx, raw, nil, nil, closeFn)
}

func newManagedEBusGenerationParts(ctx context.Context, active, passive transport.RawTransport, classifier activeTxnClassifier, closeFn func() error) *transport.ManagedRawTransport {
	if ctx == nil {
		ctx = context.Background()
	}
	generation := &managedEBusGeneration{
		classifier:   classifier,
		closeFn:      closeFn,
		closeRequest: make(chan struct{}),
		closed:       make(chan struct{}),
	}
	generation.writes.ctx, generation.writes.cancel = context.WithCancel(ctx)
	generation.active = newManagedEBusEndpoint(ctx, active, &generation.closing)
	if passive != nil {
		generation.passive = newManagedEBusEndpoint(ctx, passive, &generation.closing)
	}
	go generation.closeWorker()
	return &transport.ManagedRawTransport{
		Transport: generation,
		Lifecycle: transport.DriverLifecycleHandle{
			CloseRequest: generation.closeRequest,
			Closed:       generation.closed,
		},
	}
}

func newManagedEBusEndpoint(ctx context.Context, raw transport.RawTransport, closing *atomic.Bool) *managedEBusEndpoint {
	endpoint := &managedEBusEndpoint{
		ctx:      ctx,
		raw:      raw,
		requests: make(chan managedEBusReadRequest),
		pumpDone: make(chan struct{}),
		closing:  closing,
	}
	go endpoint.pump()
	return endpoint
}

func (endpoint *managedEBusEndpoint) pump() {
	defer close(endpoint.pumpDone)
	if endpoint.raw == nil {
		return
	}
	for {
		// Never prefetch from a live transport. ENH/ENS arbitration and INFO
		// exchanges consume control responses under their own read lock; an idle
		// pump must not race them and steal those bytes. The protocol-facing
		// ReadByte/ReadEvent call creates exactly one unit of demand instead.
		select {
		case <-endpoint.ctx.Done():
			return
		case request := <-endpoint.requests:
			if request.ctx.Err() != nil {
				continue
			}
			event, err := readManagedEBusEvent(endpoint.raw)
			// Generation withdrawal dominates a final raw result. These explicit
			// checks avoid relying on select ordering when cancellation and the
			// old connection's last byte become ready together.
			if endpoint.ctx.Err() != nil {
				return
			}
			if request.ctx.Err() != nil {
				continue
			}
			select {
			case request.result <- managedEBusReadResult{event: event, err: err}:
			case <-request.ctx.Done():
			case <-endpoint.ctx.Done():
				return
			}
			if err != nil && endpoint.closing.Load() {
				return
			}
		}
	}
}

func (generation *managedEBusGeneration) closeWorker() {
	<-generation.closeRequest
	generation.closing.Store(true)
	generation.writes.mu.Lock()
	generation.writes.sealed = true
	generation.writes.mu.Unlock()
	generation.closeOnce.Do(func() {
		if generation.closeFn != nil {
			_ = generation.closeFn()
		} else if generation.active != nil && generation.active.raw != nil {
			_ = generation.active.raw.Close()
		}
	})
	// Raw close can interrupt writes. Confirm retirement only after they exit.
	generation.writes.running.Wait()
	if generation.active != nil {
		<-generation.active.pumpDone
	}
	if generation.passive != nil {
		<-generation.passive.pumpDone
	}
	close(generation.closed)
}

func readManagedEBusEvent(raw transport.RawTransport) (transport.StreamEvent, error) {
	if reader, ok := raw.(transport.StreamEventReader); ok {
		return reader.ReadEvent()
	}
	value, err := raw.ReadByte()
	return transport.StreamEvent{Kind: transport.StreamEventByte, Byte: value}, err
}

func (endpoint *managedEBusEndpoint) nextByte() (byte, bool, error) {
	return endpoint.nextByteContext(context.Background())
}

func (endpoint *managedEBusEndpoint) nextByteContext(ctx context.Context) (byte, bool, error) {
	for {
		result := endpoint.readContext(ctx)
		if result.err != nil {
			return 0, false, result.err
		}
		switch result.event.Kind {
		case transport.StreamEventByte:
			return result.event.Byte, result.event.WasEscaped, nil
		case transport.StreamEventReset:
			return 0, false, ebuserrors.ErrAdapterReset
		}
	}
}

func (generation *managedEBusGeneration) ReadByte() (byte, error) {
	value, _, err := generation.active.nextByte()
	return value, err
}

func (generation *managedEBusGeneration) ReadByteWithEscape() (byte, bool, error) {
	return generation.active.nextByte()
}

func (generation *managedEBusGeneration) ReadEvent() (transport.StreamEvent, error) {
	return generation.active.readEvent()
}

func (endpoint *managedEBusEndpoint) readEvent() (transport.StreamEvent, error) {
	return endpoint.readEventContext(context.Background())
}

func (endpoint *managedEBusEndpoint) readEventContext(ctx context.Context) (transport.StreamEvent, error) {
	result := endpoint.readContext(ctx)
	return result.event, result.err
}

func (endpoint *managedEBusEndpoint) readContext(ctx context.Context) managedEBusReadResult {
	if endpoint == nil || endpoint.raw == nil {
		return managedEBusReadResult{err: transport.ErrDriverUnavailable}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	request := managedEBusReadRequest{ctx: ctx, result: make(chan managedEBusReadResult)}
	select {
	case <-endpoint.ctx.Done():
		return managedEBusReadResult{err: ebuserrors.ErrTransportClosed}
	case <-ctx.Done():
		return managedEBusReadResult{err: ctx.Err()}
	case endpoint.requests <- request:
	}
	if canceled, ok := endpoint.cancellationResult(ctx); ok {
		return canceled
	}
	select {
	case <-endpoint.ctx.Done():
		return managedEBusReadResult{err: ebuserrors.ErrTransportClosed}
	case <-ctx.Done():
		return managedEBusReadResult{err: ctx.Err()}
	case result := <-request.result:
		if canceled, ok := endpoint.cancellationResult(ctx); ok {
			return canceled
		}
		return result
	}
}

func (endpoint *managedEBusEndpoint) cancellationResult(ctx context.Context) (managedEBusReadResult, bool) {
	if endpoint.ctx.Err() != nil {
		return managedEBusReadResult{err: errGenerationClosed}, true
	}
	if ctx.Err() != nil {
		return managedEBusReadResult{err: ctx.Err()}, true
	}
	return managedEBusReadResult{}, false
}

func (generation *managedEBusGeneration) Write(payload []byte) (int, error) {
	if generation.active == nil || generation.active.raw == nil {
		return 0, transport.ErrDriverUnavailable
	}
	// The caller can reuse its buffer as soon as cancellation returns.
	payload = bytes.Clone(payload)
	return generation.writes.run(generation.active.ctx, func() (int, error) {
		return generation.active.raw.Write(payload)
	})
}

// Close never owns teardown; DriverRuntime's CloseRequest does.
func (*managedEBusGeneration) Close() error { return nil }

func (generation *managedEBusGeneration) BytesAreUnescaped() bool {
	escapeAware, ok := generation.active.raw.(transport.EscapeAware)
	return ok && escapeAware.BytesAreUnescaped()
}

func (generation *managedEBusGeneration) StartArbitration(initiator byte) error {
	starter, ok := generation.active.raw.(interface{ StartArbitration(byte) error })
	if !ok {
		return transport.ErrDriverUnavailable
	}
	_, err := generation.writes.run(generation.active.ctx, func() (int, error) {
		return 0, starter.StartArbitration(initiator)
	})
	return err
}

func (generation *managedEBusGeneration) ArbitrationSendsSource() bool {
	behavior, ok := generation.active.raw.(interface{ ArbitrationSendsSource() bool })
	return ok && behavior.ArbitrationSendsSource()
}

func (generation *managedEBusGeneration) RequestInfo(id transport.AdapterInfoID) ([]byte, error) {
	requester, ok := generation.active.raw.(transport.InfoRequester)
	if !ok {
		return nil, transport.ErrDriverUnavailable
	}
	return requester.RequestInfo(id)
}

func (generation *managedEBusGeneration) Reconnect() error {
	reconnectable, ok := generation.active.raw.(transport.Reconnectable)
	if !ok {
		return transport.ErrDriverUnavailable
	}
	return reconnectable.Reconnect()
}

func (generation *managedEBusGeneration) SendResponderBytes(payload []byte) (int, error) {
	responder, ok := generation.active.raw.(transport.ResponderTransport)
	if !ok {
		return 0, transport.ErrDriverUnavailable
	}
	payload = bytes.Clone(payload)
	return generation.writes.run(generation.active.ctx, func() (int, error) {
		return responder.SendResponderBytes(payload)
	})
}

func (generation *managedEBusGeneration) PostGrantWindowExpiredCount() uint64 {
	reporter, ok := generation.active.raw.(transport.PostGrantWindowExpiredReporter)
	if !ok {
		return 0
	}
	return reporter.PostGrantWindowExpiredCount()
}

func (generation *managedEBusGeneration) SignalNextWriteIsStructuralSyn() {
	if signaler, ok := generation.active.raw.(transport.StructuralWriteSignaler); ok {
		signaler.SignalNextWriteIsStructuralSyn()
	}
}

func (generation *managedEBusGeneration) PassiveTransport() transport.RawTransport {
	if generation == nil || generation.passive == nil {
		return nil
	}
	return &managedEBusPassiveTransport{endpoint: generation.passive}
}

func (generation *managedEBusGeneration) Classifier() activeTxnClassifier {
	if generation == nil {
		return nil
	}
	return generation.classifier
}

type managedEBusPassiveTransport struct {
	endpoint *managedEBusEndpoint
}

func (passive *managedEBusPassiveTransport) ReadByte() (byte, error) {
	value, _, err := passive.endpoint.nextByte()
	return value, err
}

func (passive *managedEBusPassiveTransport) ReadByteContext(ctx context.Context) (byte, error) {
	value, _, err := passive.endpoint.nextByteContext(ctx)
	return value, err
}

func (passive *managedEBusPassiveTransport) ReadEvent() (transport.StreamEvent, error) {
	return passive.endpoint.readEvent()
}

func (passive *managedEBusPassiveTransport) ReadEventContext(ctx context.Context) (transport.StreamEvent, error) {
	return passive.endpoint.readEventContext(ctx)
}

func (*managedEBusPassiveTransport) Write([]byte) (int, error) {
	return 0, transport.ErrDriverUnavailable
}

func (*managedEBusPassiveTransport) Close() error            { return nil }
func (*managedEBusPassiveTransport) BytesAreUnescaped() bool { return true }
