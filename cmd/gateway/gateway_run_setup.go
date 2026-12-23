package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	vaillantproviders "github.com/Project-Helianthus/helianthus-ebusreg/providers/vaillant"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// prepareGatewayRunConfig preserves run's pre-lifecycle configuration order.
// It intentionally owns no resource, goroutine, timer, or cleanup.
func prepareGatewayRunConfig(cfg *ebusgateway.Config) (gatewayBuildInfo, error) {
	resolvedBuildInfo, err := resolveGatewayBuildInfo(buildVersion, buildID)
	if err != nil {
		return gatewayBuildInfo{}, fmt.Errorf("gateway build identity: %w", err)
	}

	cfg.PreserveEBusConfigurationPresence()
	applyTransportSourcePolicy(cfg)
	if err := cfg.ValidatePortalPV(); err != nil {
		return gatewayBuildInfo{}, fmt.Errorf("validate Portal PV configuration: %w", err)
	}
	if err := cfg.ValidatePortalStorage(); err != nil {
		return gatewayBuildInfo{}, fmt.Errorf("validate Portal storage configuration: %w", err)
	}
	if len(cfg.Providers) == 0 {
		cfg.Providers = vaillantproviders.Default()
	}
	return resolvedBuildInfo, nil
}

// --- G5 runtime control composition ---
//
// startGatewayRuntimeControl composes the frozen driver registry and the
// durable desired-state service of the managed sidecars before
// reconciliation. The driver instances of the semreg host are started,
// stopped and recovered by that host, not here.
//
// Order:
//  1. use the complete frozen registry;
//  2. register the configured drivers in the durable store (one-time seed
//     when a GUID exists, mark-only registration otherwise);
//  3. start the service: D5 restoration first, then the reconcilers.
//
// Every failure is categorical driver state: the composition never returns
// a process error, so HTTP, health, MCP, GraphQL and status start even when
// a driver is stopped, failing or withheld. There is no authorization (D4)
// and no MCP lifecycle mutator here.

const gatewayControlStartBudget = 5 * time.Second

// gatewayRuntimeControlOptionsFor and gatewayRuntimeControlStarted are test
// seams around the production composition; production leaves the options
// unchanged and observes nothing.
var (
	gatewayRuntimeControlOptionsFor = func(opts gatewayRuntimeControlOptions) gatewayRuntimeControlOptions { return opts }
	gatewayRuntimeControlStarted    = func(*gatewayRuntimeControl) {}
)

// gatewayRuntimeControlOptions is the composition input. Recovery and OnError
// are test seams; production supplies none of them.
type gatewayRuntimeControlOptions struct {
	Sidecars *managedSidecars
	// Declarations reads and decides the instances the host owns.
	Declarations       *declaredInstanceSnapshots
	Hub                *semhub.Hub
	Store              *runtimestate.Manager
	InstanceGUID       string
	publication        *ownedHeatingPublication
	sidecarsRegistered bool
	// PortalConfig is the Portal record loaded before registration; nil
	// applies none.
	PortalConfig *gatewayPortalConfigRuntime
	// Recovery is an optional managed D5 adapter; nil selects the
	// lifecycle-only composition.
	Recovery    runtimecontrol.RecoveryAdapter
	Incarnation string
	OnError     func(error)
}

// gatewayRuntimeControl is the composed control path of one process.
type gatewayRuntimeControl struct {
	publication *ownedHeatingPublication
	hub         *semhub.Hub
	service     *runtimecontrol.Service
	registry    *runtimecontrol.Registry
	store       *runtimestate.Manager
	// portalConfig is the startup-applied Portal record, nil when none.
	portalConfig *gatewayPortalConfigRuntime

	closeOnce sync.Once
	// modbusRetry re-issues failed Modbus host starts; nil without any.
	modbusRetry *modbusStartRetry
}

// newGatewayIncarnation returns a fresh process incarnation name, so source
// epochs never repeat across processes.
func newGatewayIncarnation() string {
	var entropy [6]byte
	_, _ = rand.Read(entropy[:])
	return "gw-" + strconv.FormatInt(time.Now().UTC().UnixNano(), 36) + "-" + hex.EncodeToString(entropy[:])
}

// controlHubOwnership is the registry's read-only view of hub source
// ownership.
type controlHubOwnership struct{ hub *semhub.Hub }

func (view controlHubOwnership) SourceOwner(source runtimecontrol.SourceID) (runtimecontrol.DriverID, bool) {
	if view.hub == nil {
		return "", false
	}
	info, ok := view.hub.Source(semreg.SourceID(source))
	if !ok {
		return "", false
	}
	return runtimecontrol.DriverID(info.Driver), true
}

func (opts gatewayRuntimeControlOptions) reportError(err error) {
	if opts.OnError != nil {
		opts.OnError(err)
		return
	}
	log.Printf("runtime control: %v", err)
}

func (opts gatewayRuntimeControlOptions) registerControlDrivers(ctx context.Context, configs []runtimestate.ControlDriverConfig) {
	if _, err := opts.Store.BootstrapControl(ctx, configs); err != nil {
		opts.reportError(fmt.Errorf("register drivers in runtime_control: %w (load=%s)", err, opts.Store.ControlLoad().Disposition))
	}
}

func startGatewayRuntimeControl(ctx context.Context, opts gatewayRuntimeControlOptions) *gatewayRuntimeControl {
	report := opts.reportError
	incarnation := opts.Incarnation
	if incarnation == "" {
		incarnation = newGatewayIncarnation()
	}
	control := &gatewayRuntimeControl{
		hub:          opts.Hub,
		registry:     runtimecontrol.NewRegistry(controlHubOwnership{hub: opts.Hub}),
		store:        opts.Store,
		portalConfig: opts.PortalConfig,
		publication:  opts.publication,
	}
	if opts.Sidecars != nil {
		control.registry = opts.Sidecars.registry
	}

	// 1 + 2: frozen registration. A Portal record that did not load withholds
	// the drivers it names, failed and unopened.
	storeConfigs, serviceConfigs := opts.Sidecars.serviceConfigs()
	recovery := &controlRecovery{inner: opts.Recovery, withheld: opts.Sidecars.portalWithheld()}
	if !opts.sidecarsRegistered {
		opts.registerControlDrivers(ctx, storeConfigs)
	}

	for _, d := range serviceConfigs {
		recovery.drivers = append(recovery.drivers, d.DriverID)
	}
	service, err := runtimecontrol.New(runtimecontrol.Options{
		Store:       &runtimeControlStore{m: opts.Store},
		Recovery:    recovery,
		Drivers:     serviceConfigs,
		Incarnation: incarnation,
		OnError:     report,
	})
	if err != nil {
		// Configuration of the service itself is static; this cannot happen
		// with the inputs above, and is still never a process error.
		report(fmt.Errorf("construct control service: %w", err))
		return control
	}
	control.service = service

	// 3: restore, publish the first view and start reconcilers.
	startCtx, cancel := context.WithTimeout(ctx, gatewayControlStartBudget)
	defer cancel()
	if err := service.Start(startCtx); err != nil {
		report(fmt.Errorf("start control service: %w", err))
	}
	control.modbusRetry = startModbusStartRetry(opts.Declarations, opts.Sidecars.lateStarts(), gatewayModbusStartRetryPolicy)
	return control
}

func primaryHeatingSourceID(instanceGUID string) (runtimecontrol.SourceID, error) {
	return ebusPrimarySourceID(instanceGUID)
}

// Service returns the control service, nil only when it could not be built.
func (control *gatewayRuntimeControl) Service() *runtimecontrol.Service {
	if control == nil {
		return nil
	}
	return control.service
}

// Registry returns the frozen driver registry.
func (control *gatewayRuntimeControl) Registry() *runtimecontrol.Registry {
	if control == nil {
		return nil
	}
	return control.registry
}

// PortalConfig returns the Portal record applied at startup, nil when none.
func (control *gatewayRuntimeControl) PortalConfig() *gatewayPortalConfigRuntime {
	if control == nil {
		return nil
	}
	return control.portalConfig
}

// CloseAdmission ends the control path on process exit. Mutation admission
// closes first: the service accepts no further decision and its reconcilers
// stop without writing, so durable desired RUNNING or STOPPED and in-flight
// work stay exactly as committed and no synthetic STOP is created. Cached
// list/get views stay readable.
func (control *gatewayRuntimeControl) CloseAdmission(context.Context) error {
	if control == nil {
		return nil
	}
	control.closeOnce.Do(func() {
		// No start retry is decided once admission closes.
		control.modbusRetry.Close()
		if control.service != nil {
			control.service.Close()
		}
	})
	return nil
}
