package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/releasecheck"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// gatewayProcessShellStepObserver receives the name of every process-shell
// step as it happens: "acquire:<name>" before a resource is acquired,
// "register:<name>" when its release joins the shutdown sequence and
// "release:<name>" before that release runs. It is nil in production; tests
// set it to assert the order.
var gatewayProcessShellStepObserver func(step string)

func observeGatewayProcessShellStep(phase, name string) {
	if observer := gatewayProcessShellStepObserver; observer != nil {
		observer(phase + ":" + name)
	}
}

// gatewayShutdownStep is one named release. It receives the process result
// accumulated so far and returns the result to pass on.
type gatewayShutdownStep struct {
	name    string
	release func(result error) error
}

// gatewayShutdownSequence holds the releases of the process in registration
// order and runs them last in, first out, with the semantics of deferred
// statements: a release that panics does not prevent the earlier releases from
// running.
type gatewayShutdownSequence struct {
	steps []gatewayShutdownStep
}

func (sequence *gatewayShutdownSequence) register(name string, release func(result error) error) {
	observeGatewayProcessShellStep("register", name)
	sequence.steps = append(sequence.steps, gatewayShutdownStep{name: name, release: release})
}

// run releases every registered step, last registered first, and returns the
// result after the last release. A sequence runs once.
func (sequence *gatewayShutdownSequence) run(result error) error {
	steps := sequence.steps
	sequence.steps = nil
	runGatewayShutdownSteps(steps, &result)
	return result
}

func runGatewayShutdownSteps(steps []gatewayShutdownStep, result *error) {
	if len(steps) == 0 {
		return
	}
	// The earlier steps run in a deferred call so that they still run when
	// this step panics, exactly as stacked deferred statements would.
	defer runGatewayShutdownSteps(steps[:len(steps)-1], result)
	step := steps[len(steps)-1]
	observeGatewayProcessShellStep("release", step.name)
	*result = step.release(*result)
}

// gatewayProcessShell owns the process resources that the gateway acquires
// before the HTTP control plane and the eBUS generation owners, and the
// shutdown sequence that releases them.
//
// Contract:
//   - Required collaborators: the process context and the gateway
//     configuration, which the shell updates in place while it prepares the
//     run configuration and the eBUS driver. newGatewayProcessShell rejects a
//     missing collaborator before any side effect.
//   - Startup: acquireResources acquires, in this order, the run
//     configuration, the semantic hub preflight, the release checker, the
//     synchronized evidence sidecar, the Portal contribution registry, the
//     runtime state, the Portal configuration, the stale eeBUS operator socket
//     clean-up, the managed sidecars, the semreg host, the eBUS driver, the
//     runtime control and the retained EVSE owner. acquireEEBusSurfaces then
//     creates the eeBUS adapter and admin handler and configures the
//     synchronized evidence sidecar. The first failure stops the acquisition
//     and is returned with
//     the same text as before; the releases registered until then still run.
//   - Defaults: an absent synchronized evidence sidecar or retained EVSE owner
//     registers no release; an eBUS control service that is unavailable or a
//     driver that is not running is logged and is not a process failure.
//   - Shutdown: every release joins one named sequence in acquisition order
//     and runs last in, first out when the caller runs the sequence. A release
//     either joins its error into the process result or logs it, as before.
//     The redaction of file-sourced Modbus endpoints is registered first, so
//     it applies last, to the complete result.
//   - Failure isolation: a release that fails or panics does not prevent the
//     releases registered before it from running.
type gatewayProcessShell struct {
	ctx      context.Context
	cfg      *ebusgateway.Config
	shutdown gatewayShutdownSequence

	buildInfo           gatewayBuildInfo
	semanticHub         *semhub.Hub
	releaseChecker      *releasecheck.Checker
	evidenceRuntime     *synchronizedEvidenceRuntime
	portalContributions *gatewayPortalCatalogContributions
	runtimeStateMgr     *runtimestate.Manager
	runtimeState        *runtimestate.State
	portalConfig        *gatewayPortalConfigRuntime
	primaryInstance     *driverInstanceView
	sidecars            *managedSidecars
	bindings            *managedSidecarBindings
	ebusDriver          *ebusDriverController
	adapterClassifier   activeTxnClassifier
	control             *gatewayRuntimeControl
	teslaHSCRetained    *teslaHSCRetainedOwner
	eebusAdapter        *eebusRuntimeAdapter
	eebusAdminHandler   http.HandlerFunc
	semregHost          *gatewayHost
	adapterStatus       adapterInstanceStatus
	heatingPublication  *ownedHeatingPublication
	broadcast           *graphql.BroadcastHub
	liveSemantic        *graphql.LiveSemanticProvider
	ownedObservability  *ebusgateway.BusObservabilityStore
	startupDiagnostics  *ownedStartupDiagnostics

	heatingIdentityError error
	identityPersistError error
}

// newGatewayProcessShell validates the collaborators and registers the
// endpoint redaction as the first release. It acquires nothing.
func newGatewayProcessShell(ctx context.Context, cfg *ebusgateway.Config) (*gatewayProcessShell, error) {
	if ctx == nil {
		return nil, errors.New("gateway process shell: process context is required")
	}
	if cfg == nil {
		return nil, errors.New("gateway process shell: gateway configuration is required")
	}
	shell := &gatewayProcessShell{ctx: ctx, cfg: cfg}
	// Registered first, so it runs last: no error leaving the process carries
	// an endpoint of the configuration v2 document.
	shell.onShutdown("endpoint redaction", func(result error) error {
		return redactFileSourcedModbusEndpoints(result, modbusTCPDocumentEndpoints(cfg.ModbusTCPConfig)...)
	})
	return shell, nil
}

// onShutdown registers a named release that may change the process result.
func (shell *gatewayProcessShell) onShutdown(name string, release func(result error) error) {
	shell.shutdown.register(name, release)
}

// onShutdownFunc registers a named release that leaves the process result
// unchanged. The function value is taken at registration, as a deferred call
// takes its receiver.
func (shell *gatewayProcessShell) onShutdownFunc(name string, release func()) {
	shell.shutdown.register(name, func(result error) error {
		release()
		return result
	})
}

// runShutdown runs the shutdown sequence and returns the final process result.
func (shell *gatewayProcessShell) runShutdown(result error) error {
	return shell.shutdown.run(result)
}

func (shell *gatewayProcessShell) acquire(name string) {
	observeGatewayProcessShellStep("acquire", name)
}

// acquireResources acquires the shell resources up to the retained EVSE owner.
func (shell *gatewayProcessShell) acquireResources() error {
	if err := shell.acquireRunConfiguration(); err != nil {
		return err
	}
	if err := shell.acquireEvidenceAndState(); err != nil {
		return err
	}
	if err := shell.acquireDriverAndControl(); err != nil {
		return err
	}
	return shell.acquireRetainedEVSEOwner()
}

func (shell *gatewayProcessShell) acquireRunConfiguration() error {
	shell.acquire("run configuration")
	resolvedBuildInfo, err := prepareGatewayRunConfig(shell.cfg)
	if err != nil {
		return err
	}
	shell.buildInfo = resolvedBuildInfo
	// Every static semantic identity is declared before any runtime starts; a
	// cross-family collision stops the process here, before any side effect.
	shell.acquire("semantic hub preflight")
	semanticHub, err := preflightSemanticHub(*shell.cfg)
	if err != nil {
		return err
	}
	shell.semanticHub = semanticHub
	// Release discovery is a public, read-only background task. Both status
	// APIs receive the same cache-only reader; their request handlers do not
	// trigger or wait for this network operation.
	shell.acquire("release checker")
	shell.releaseChecker = releasecheck.New(releasecheck.Options{CurrentVersion: resolvedBuildInfo.ReleaseVersion})
	if shell.cfg.HTTPAddr != "" {
		startGatewayReleaseChecker(shell.releaseChecker, shell.ctx)
	}
	return nil
}

func (shell *gatewayProcessShell) acquireEvidenceAndState() error {
	shell.acquire("synchronized evidence sidecar")
	evidenceRuntime, err := openSynchronizedEvidenceRuntime(shell.cfg.EvidenceRecorderConfig)
	if err != nil {
		return fmt.Errorf("synchronized evidence sidecar: %w", err)
	}
	shell.evidenceRuntime = evidenceRuntime
	if evidenceRuntime != nil {
		shell.onShutdown("synchronized evidence sidecar", func(result error) error {
			if err := evidenceRuntime.Close(); err != nil {
				result = errors.Join(result, fmt.Errorf("shutdown synchronized evidence sidecar: %w", err))
			}
			return result
		})
	}
	shell.acquire("portal contribution registry")
	portalContributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		return fmt.Errorf("create portal contribution registry: %w", err)
	}
	shell.portalContributions = portalContributions
	// Initialize the runtime-state Manager early so the cached
	// ebus.self.last_admitted_source can be passed as a hint to the source
	// address selector, and the Manager is available for post-admission
	// UpdateSelf and address-table-revalidate write-back. Errors during Load
	// are tolerated: Manager.Load returns an empty state on missing/corrupt
	// and the gateway continues without a hint.
	shell.acquire("runtime state")
	runtimeStateMgr, runtimeState, identityErr := loadGatewayRuntimeState(shell.ctx, *shell.cfg, shell.buildInfo)
	shell.identityPersistError = identityErr
	shell.runtimeStateMgr, shell.runtimeState = runtimeStateMgr, runtimeState
	shell.onShutdown("runtime state", func(result error) error {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := runtimeStateMgr.Stop(stopCtx); err != nil {
			log.Printf("runtime_state stop: %v", err)
		}
		return result
	})
	// Load the Portal desired record before any driver is registered, so its
	// accepted driver selections become configured eligibility. A record that
	// does not load keeps the shell up and withholds record-controlled drivers.
	shell.acquire("portal configuration")
	portalConfig := openGatewayPortalConfigRuntime(*shell.cfg)
	shell.portalConfig = portalConfig
	shell.onShutdown("portal configuration", func(result error) error {
		if err := portalConfig.Close(); err != nil {
			log.Printf("portal configuration close: %v", err)
		}
		return result
	})
	return nil
}

func (shell *gatewayProcessShell) acquireDriverAndControl() error {
	// Earlier builds created the eeBUS operator MCP socket inside the eeBUS
	// state root, whose store rejects any entry it does not own. Clear that
	// one stale socket before any eeBUS resource opens.
	shell.acquire("stale eeBUS operator socket clean-up")
	clearLegacyEEBusOperatorSocket(eebusEnabledStateRoot(*shell.cfg))
	// Construct the protocol-neutral manager and stable eBUS provider before
	// opening any eBUS resource. Driver-local construction failure is retained
	// as categorical state and never promoted to process failure.
	shell.acquire("managed sidecars")
	sidecars := prepareManagedSidecars(shell.ctx, *shell.cfg, shell.semanticHub, shell.runtimeStateMgr.State().Meta.InstanceGUID, shell.portalContributions, shell.portalConfig)
	shell.sidecars = sidecars
	shell.bindings = &managedSidecarBindings{sidecars: sidecars}
	var options gatewayRuntimeControlOptions
	if shell.ownsHeating() {
		manager, err := drivermanager.New(drivermanager.Config{Drivers: sidecars.driverConfigs()})
		if err != nil {
			return err
		}
		sidecars.bind(manager, nil)
		options = shell.runtimeControlOptions()
		// Register the existing sidecars before the managed adapter may write
		// during restoration. If it needs readback, its service can start with
		// the registered catalog and install the bounded resolver.
		storeConfigs, _ := options.Sidecars.serviceConfigs()
		options.registerControlDrivers(shell.ctx, storeConfigs)
		options.sidecarsRegistered = true
		recovery := newOwnedStartupRecovery(options.Recovery, sidecars)
		hostErr := shell.acquireSemRegHostWithRestore(recovery)
		options.Recovery = recovery
		shell.onShutdown("sidecar manager", func(result error) error {
			ctx, cancel := context.WithTimeout(context.Background(), 2*defaultEBusDriverDrainTimeout+time.Second)
			defer cancel()
			return errors.Join(result, manager.Shutdown(ctx), sidecars.shutdownError())
		})
		if hostErr != nil {
			return hostErr
		}
		options.publication = shell.heatingPublication
	} else {
		if err := shell.acquireSemRegHost(); err != nil {
			return err
		}
		shell.acquire("eBUS driver")
		legacy, err := prepareGatewayEBusDriver(shell.cfg, sidecars.driverConfigs()...)
		if err != nil {
			return err
		}
		shell.ebusDriver = legacy
		shell.onShutdown("eBUS driver", func(result error) error {
			stopCtx, cancel := context.WithTimeout(context.Background(), 2*defaultEBusDriverDrainTimeout+time.Second)
			defer cancel()
			if err := errors.Join(legacy.Shutdown(stopCtx), sidecars.shutdownError()); err != nil {
				result = errors.Join(result, fmt.Errorf("shutdown eBUS driver: %w", err))
			}
			return result
		})
		shell.adapterClassifier = legacy.classifier
		options = shell.runtimeControlOptions()
	}
	// The sidecar service uses the owning host's D5 result. For a lent
	// instance it still owns eBUS reconciliation and prepares the inert eBUS
	// source after restoring D5 material.
	shell.acquire("runtime control")
	control := startGatewayRuntimeControl(shell.ctx, options)
	if shell.ownsHeating() {
		control.withheld = shell.heatingIdentityError
	}
	shell.control = control
	gatewayRuntimeControlStarted(control)
	shell.onShutdown("runtime control", func(result error) error {
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultEBusGenerationJoinTimeout+defaultEBusControlCleanupTimeout)
		defer cancel()
		if err := control.CloseAdmission(closeCtx); err != nil {
			log.Printf("runtime control close: %v", err)
		}
		if err := control.CloseNative(closeCtx); err != nil {
			log.Printf("runtime control native close: %v", err)
		}
		return result
	})
	factory, lending := heatingFactory(), activeHeatingConnection != nil
	instanceView := shell.semregHost.bindPrimaryInstanceView(shell.primaryInstance.ID(), heatingStatusID, control.Service(), func(key string) bool {
		// The lending composition also owns readback before its first generation
		// is ready and between generations, when Lent reports false.
		if lending {
			return true
		}
		lent, _ := factory.Lent(key)
		return lent
	})
	shell.portalConfig.primaryInstance = instanceView
	if service := control.Service(); service == nil && !shell.ownsHeating() {
		log.Printf("eBUS control service unavailable; continuing without eBUS")
	} else if view, err := instanceView.Get(instanceView.ID()); err == nil && view.ObservedState != "RUNNING" {
		log.Printf("eBUS driver not running at startup; continuing desired=%s state=%s reason=%s", view.DesiredState, view.ObservedState, view.Reason)
	}
	return nil
}

// acquireSemRegHost opens the SemReg host on the runtime-state directory and
// passes the configured driver options through as host enablement. The shell
// logs and skips a state directory it cannot create or write, following the
// runtime-state loader.
func (shell *gatewayProcessShell) ownsHeating() bool {
	return heatingFactory() != nil && activeHeatingConnection == nil
}

func (shell *gatewayProcessShell) runtimeControlOptions() gatewayRuntimeControlOptions {
	return gatewayRuntimeControlOptionsFor(gatewayRuntimeControlOptions{
		Sidecars:     shell.sidecars,
		Driver:       shell.ebusDriver,
		Hub:          shell.semanticHub,
		Store:        shell.runtimeStateMgr,
		InstanceGUID: shell.runtimeStateMgr.State().Meta.InstanceGUID,
		PortalConfig: shell.portalConfig,
		ownedHeating: shell.ownsHeating(),
		publication:  shell.heatingPublication,
	})
}

func (shell *gatewayProcessShell) acquireSemRegHost() error {
	return shell.acquireSemRegHostWithRestore(nil)
}

func (shell *gatewayProcessShell) acquireSemRegHostWithRestore(startupRecovery *ownedStartupRecovery) error {
	shell.acquire("semreg host")
	status := &shell.adapterStatus
	status.key = heatingInstanceKey
	status.hostState = func() string { return shell.semregHost.heatingObservedState() }
	status.proxyConfigured = shell.cfg.ProxyListenAddr != ""
	status.lending = activeHeatingConnection != nil
	factory := heatingFactory()
	if factory != nil {
		status.factory = heatingStatusFactory{factory}
	}
	var instances []gatewayHostInstance
	if shell.sidecars != nil {
		instances = shell.sidecars.hostInstances
	}
	var source runtimecontrol.SourceID
	if shell.ownsHeating() && shell.runtimeStateMgr != nil {
		source, shell.heatingIdentityError = primaryHeatingSourceID(shell.runtimeStateMgr.State().Meta.InstanceGUID)
		if shell.identityPersistError != nil {
			shell.heatingIdentityError = errors.Join(errPrimarySourceIdentityUnavailable, shell.identityPersistError)
		}
		if shell.heatingIdentityError != nil {
			instances = slices.Clone(instances)
			for i := range instances {
				instance := &instances[i]
				if hostInstanceRef(*instance) == heatingRef {
					instance.Enabled = false
					instance.withheld = true
				}
			}
			log.Printf("primary source identity: %v", shell.heatingIdentityError)
		}
	}
	shell.primaryInstance = &driverInstanceView{id: primaryEBusDriverID}
	factories := gatewayDriverFactories()
	var recovery *recoveryLines
	if shell.ownsHeating() {
		shell.broadcast = graphql.NewBroadcastHub(nil)
		shell.liveSemantic = graphql.NewLiveSemanticProvider()
		shell.ownedObservability = newOwnedHeatingObservability(*shell.cfg, factory)
		selection, err := composeStartupSourceSelection(*shell.cfg, true)
		if err != nil {
			return err
		}
		shell.startupDiagnostics = newOwnedStartupDiagnostics(selection, shell.ownedObservability, shell.ctx, shell.cfg.StateMinStabilitySeconds)
		selection.startArtifactEmission(shell.ctx)
		shell.onShutdownFunc("final source-selection artifact", selection.emitFinalArtifact)
	}
	if shell.ownsHeating() && slices.ContainsFunc(instances, func(instance gatewayHostInstance) bool {
		return instance.Enabled && hostInstanceRef(instance) == heatingRef
	}) {
		recovery = newRecoveryLines(shell.primaryInstance, heatingRef, log.Printf)
		if shell.semanticHub != nil && source != "" {
			shell.heatingPublication = newOwnedHeatingPublication(shell.semanticHub, semreg.SourceID(source), string(shell.primaryInstance.ID()), heatingRef, &recovery.journal)
		}
		for index, candidate := range factories {
			if candidate == factory {
				factories[index] = recoveryLogFactory{Factory: candidate, lines: recovery, lent: func(key string) bool {
					lent, _ := factory.Lent(key)
					return lent
				}, publication: shell.heatingPublication, bind: func(key driver.InstanceKey) error {
					if shell.runtimeStateMgr == nil {
						return nil
					}
					return bindHeatingRuntimeState(factory, key, shell.runtimeStateMgr)
				}}
				break
			}
		}
	}
	var assembly *gatewayHost
	var restore func(context.Context) ([]life.Ref, error)
	var appRestoreErr error
	if startupRecovery != nil {
		store := &runtimeControlStore{m: shell.runtimeStateMgr}
		restore = func(ctx context.Context) ([]life.Ref, error) {
			refs, err := startupRecovery.restoreBeforeHostStart(ctx, store, assembly.declarations)
			appRestoreErr = err
			return refs, err
		}
	}
	assembly, err := openGatewayHostWithRestore(shell.ctx, shell.cfg.RuntimeStatePath, instances, restore, factories...)
	if err != nil {
		if gatewayHostStateDirUnavailable(err, gatewayRuntimeStateDir(shell.cfg.RuntimeStatePath)) {
			log.Printf("semreg host: %v", err)
			return nil
		}
		return fmt.Errorf("semreg host: %w", err)
	}
	shell.semregHost = assembly
	connection := activeHeatingConnection
	watchCtx, stopWatch := context.WithCancel(shell.ctx)
	var followed chan struct{}
	var publicationFollowed chan struct{}
	shell.onShutdown("semreg host", func(result error) error {
		stopWatch()
		if connection != nil {
			connection.busView.Store(nil)
		}
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := assembly.Close(closeCtx); err != nil {
			log.Printf("semreg host close: %v", err)
		}
		if publication := shell.heatingPublication; publication != nil {
			if publicationFollowed != nil {
				<-publicationFollowed
			}
			result = errors.Join(result, publication.close())
		}
		if recovery != nil {
			recovery.closeOut(followed)
		}
		return result
	})
	startCtx, err := shell.bindHeatingHostBeforeStart(assembly, connection, recovery)
	if err != nil {
		return err
	}
	if err := assembly.Start(startCtx); err != nil {
		switch {
		case assembly.controlStoreWithheld(err):
			log.Printf("semreg host: %v", err)
			return nil
		case assembly.applicationRecoveryWithheld(err, appRestoreErr):
			log.Printf("semreg host: %v", err)
		default:
			return fmt.Errorf("semreg host: %w", err)
		}
	}
	if publication := shell.heatingPublication; publication != nil {
		publicationFollowed = make(chan struct{})
		go func() {
			defer close(publicationFollowed)
			publication.follow(watchCtx, func(err error) { log.Printf("%v", err) })
		}()
	}
	if recovery != nil {
		followed = make(chan struct{})
		go func() {
			defer close(followed)
			recovery.follow(watchCtx, assembly.site)
		}()
	}
	return nil
}

func (shell *gatewayProcessShell) bindHeatingHostBeforeStart(assembly *gatewayHost, connection *heatingConnection, recovery *recoveryLines) (context.Context, error) {
	factory := heatingFactory()
	status := &shell.adapterStatus
	if factory != nil && assembly.hasHeatingDeclaration() {
		admission := new(instanceAdmissionState)
		if err := factory.AttachAdmissionTransition(heatingInstanceKey, func(phase string, source, companion byte, reason string) {
			admission.transition(phase, source, companion, reason)
			if diagnostics := shell.startupDiagnostics; diagnostics != nil {
				diagnostics.transition(phase, source, companion, reason)
			}
		}); err != nil {
			return nil, fmt.Errorf("semreg host admission: %w", err)
		}
		status.readAdmission = admission.current.Load
		if shell.ownsHeating() {
			if err := factory.AttachDocumentSink(heatingInstanceKey, &heatingDocumentSink{provider: shell.liveSemantic, hub: shell.broadcast}); err != nil {
				return nil, err
			}
			if err := factory.AttachStartupSelectionObserver(heatingInstanceKey, shell.startupDiagnostics); err != nil {
				return nil, err
			}
			if publication := shell.heatingPublication; publication != nil {
				if err := factory.AttachAdmittedSourceNotifier(heatingInstanceKey, func(source, companion byte, _ string) {
					publication.admitCurrent(source, companion)
				}); err != nil {
					return nil, err
				}
			}
			if shell.runtimeStateMgr != nil {
				if err := factory.AttachStartupSourceHint(heatingInstanceKey, runtimeSourceHint(shell.runtimeStateMgr)); err != nil {
					return nil, err
				}
			}
		}
		if connection != nil {
			if err := attachHeatingBusView(factory, connection); err != nil {
				return nil, fmt.Errorf("semreg host bus view: %w", err)
			}
		}
	}
	startCtx := shell.ctx
	if recovery != nil {
		if err := factory.AttachAttemptObserver(heatingRef.Instance, recovery); err != nil {
			return nil, fmt.Errorf("attach recovery log: %w", err)
		}
		startCtx = recovery.context(startCtx)
	}
	return startCtx, nil
}

func (shell *gatewayProcessShell) acquireRetainedEVSEOwner() error {
	shell.acquire("retained EVSE owner")
	teslaHSCRetained, err := startTeslaHSCRetainedOwner(shell.cfg.ModbusTCPConfig.TeslaGen3HSC, shell.semanticHub)
	if err != nil {
		return fmt.Errorf("tesla HSC retained owner: %w", err)
	}
	if teslaHSCRetained == nil {
		return nil
	}
	if err := attachGatewayPortalEVSEContribution(teslaHSCRetained, shell.portalContributions); err != nil {
		_ = teslaHSCRetained.Close()
		return fmt.Errorf("publish EVSE portal contribution: %w", err)
	}
	shell.teslaHSCRetained = teslaHSCRetained
	shell.onShutdown("retained EVSE owner", func(result error) error {
		if err := teslaHSCRetained.Close(); err != nil {
			result = errors.Join(result, fmt.Errorf("shutdown Tesla HSC retained owner: %w", err))
		}
		return result
	})
	return nil
}

// acquireEEBusSurfaces creates the eeBUS adapter and admin handler over the
// managed bindings and configures the synchronized evidence sidecar. It runs
// after the caller has composed the Portal catalog source and the M2M runtime.
func (shell *gatewayProcessShell) acquireEEBusSurfaces() error {
	shell.acquire("eeBUS adapter")
	shell.eebusAdapter = &eebusRuntimeAdapter{managed: shell.bindings}
	shell.acquire("eeBUS admin handler")
	shell.eebusAdminHandler = http.HandlerFunc(shell.bindings.serveEEBusAdmin)
	shell.acquire("evidence configuration")
	if shell.evidenceRuntime != nil {
		if err := shell.evidenceRuntime.Configure(shell.bindings.eebusEvidenceCapture(), shell.buildInfo.EvidenceVersion(), newSynchronizedEvidenceClock(), synchronizedEvidenceEntropy); err != nil {
			return fmt.Errorf("configure synchronized evidence sidecar: %w", err)
		}
	}
	return nil
}
