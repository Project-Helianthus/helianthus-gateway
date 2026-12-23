package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/releasecheck"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
)

// startGatewayReleaseChecker starts the cache-only release discovery task.
var startGatewayReleaseChecker = func(checker *releasecheck.Checker, ctx context.Context) {
	checker.Start(ctx)
}

// runGatewayLifecycle is the entry of the gateway process. It acquires the
// process shell, composes the API, binds the writers of the driver instance,
// waits for the process context and runs the shutdown sequence. The contracts
// of these owners and the complete shutdown sequence are documented in
// docs/architecture/gateway-composition-owners.md.
func runGatewayLifecycle(ctx context.Context, cfg ebusgateway.Config) (result error) {
	shell, err := newGatewayProcessShell(ctx, &cfg)
	if err != nil {
		return err
	}
	// Every release of this function joins the shell's shutdown sequence in
	// acquisition order; the sequence runs them last in, first out and applies
	// the endpoint redaction last.
	defer func() {
		result = shell.runShutdown(result)
	}()
	if err := shell.acquireResources(); err != nil {
		return err
	}
	portalContributions, bindings, teslaHSCRetained := shell.portalContributions, shell.bindings, shell.teslaHSCRetained
	portalCatalogSource := newGatewayPortalCatalogSource(nil, nil, teslaHSCRetained, portalContributions, bindings)
	m2mRuntime, err := newProfileM2MRuntime(cfg, teslaHSCRetained, portalCatalogSource, bindings)
	if err != nil {
		return fmt.Errorf("M2M GraphQL sidecar: %w", err)
	}
	if m2mRuntime != nil {
		shell.onShutdown("M2M sidecar", func(result error) error {
			if err := m2mRuntime.Close(); err != nil {
				result = errors.Join(result, fmt.Errorf("shutdown M2M GraphQL sidecar: %w", err))
			}
			return result
		})
	}

	// The API composition builds the GraphQL builder and the semantic runtime
	// with their late-bound eBUS surfaces before the listener starts.
	api, err := newGatewayAPIComposition(ctx, shell, &cfg, portalCatalogSource)
	if err != nil {
		return err
	}
	if err := api.compose(); err != nil {
		return err
	}
	retained, err := newRetainedEBusConsumers(api.retainedConsumerOptions())
	if err != nil {
		return err
	}
	// The control plane serves through stable fail-closed bindings; the
	// writers refuse until the driver instance admits a source.
	if err := api.serve(retained); err != nil {
		return err
	}

	control := shell.control
	// Revoke operator mutation admission before closing the process consumers.
	shell.onShutdown("generation tasks", func(result error) error {
		closeCtx, cancel := context.WithTimeout(context.Background(), runtimeControlJoinTimeout+time.Second)
		defer cancel()
		if err := control.CloseAdmission(closeCtx); err != nil {
			log.Printf("runtime control close: %v", err)
		}
		return result
	})
	<-ctx.Done()
	return nil
}

// publishManagedTransportRetirement records final statuses after the managed
// transport observers have joined, before HTTP admission and observability close.
func publishManagedTransportRetirement(store *ebusgateway.BusObservabilityStore, cfg ebusgateway.Config) {
	if store == nil {
		return
	}
	if cfg.ModbusTCPConfig.Enabled {
		store.SetTransportRuntimeStatus(retiredModbusRuntimeTransportStatus())
	}
	if activePeer.enabled() {
		// Observers have joined and this store is about to close. A terminal
		// revision supersedes every status published during its lifetime.
		store.SetTransportRuntimeStatus(peerTransportStatus(runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedStopped}, ^uint64(0)))
	}
}
