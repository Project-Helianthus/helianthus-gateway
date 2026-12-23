package main

import (
	"context"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
)

func modbusRuntimeTransportStatus(config ebusgateway.ModbusTCPConfig, started bool) ebusgateway.TransportRuntimeStatus {
	status := ebusgateway.TransportRuntimeStatus{Protocol: ebusgateway.TransportRuntimeProtocolModbusTCP}
	if !config.Enabled {
		status.State = ebusgateway.TransportRuntimeStateDisabled
		status.Reason = ebusgateway.TransportRuntimeReasonNotConfigured
		status.Outcome = ebusgateway.TransportRuntimeOutcomeUnavailable
		return status
	}
	if started {
		status.State = ebusgateway.TransportRuntimeStateReady
		status.Reason = ebusgateway.TransportRuntimeReasonNone
		status.Outcome = ebusgateway.TransportRuntimeOutcomeAvailable
		return status
	}
	status.State = ebusgateway.TransportRuntimeStateDegraded
	status.Reason = ebusgateway.TransportRuntimeReasonStartupFailed
	status.Outcome = ebusgateway.TransportRuntimeOutcomeUnavailable
	return status
}

func retiredModbusRuntimeTransportStatus() ebusgateway.TransportRuntimeStatus {
	return ebusgateway.TransportRuntimeStatus{
		Protocol: ebusgateway.TransportRuntimeProtocolModbusTCP,
		State:    ebusgateway.TransportRuntimeStateRetired,
		Reason:   ebusgateway.TransportRuntimeReasonShutdown,
		Outcome:  ebusgateway.TransportRuntimeOutcomeUnavailable,
	}
}

// peerTransportStatus is the transport status of the peer instance. revision
// orders the updates: the store ignores one that is older than the last.
func peerTransportStatus(instance runtimecontrol.DriverStatus, revision uint64) ebusgateway.TransportRuntimeStatus {
	status := ebusgateway.TransportRuntimeStatus{
		Protocol: ebusgateway.TransportRuntimeProtocol(peerMetricLabel), Revision: revision,
		State:  ebusgateway.TransportRuntimeStateDegraded,
		Reason: ebusgateway.TransportRuntimeReasonStartupFailed, Outcome: ebusgateway.TransportRuntimeOutcomeUnavailable,
	}
	switch {
	case !instance.Enabled:
		status.State, status.Reason = ebusgateway.TransportRuntimeStateDisabled, ebusgateway.TransportRuntimeReasonNotConfigured
	case instance.ObservedState == drivermanager.ObservedStarting:
		status.State, status.Reason, status.Outcome = ebusgateway.TransportRuntimeStateStarting, ebusgateway.TransportRuntimeReasonNone, ebusgateway.TransportRuntimeOutcomePending
	case instance.ObservedState == drivermanager.ObservedRunning:
		status.State, status.Reason, status.Outcome = ebusgateway.TransportRuntimeStateReady, ebusgateway.TransportRuntimeReasonNone, ebusgateway.TransportRuntimeOutcomeAvailable
	case instance.ObservedState == drivermanager.ObservedStopped:
		status.State, status.Reason = ebusgateway.TransportRuntimeStateRetired, ebusgateway.TransportRuntimeReasonShutdown
	}
	return status
}

// observePeerTransport publishes the peer transport status now and after every
// host lifecycle change, until the returned function is called.
func (shell *gatewayProcessShell) observePeerTransport(ctx context.Context, store *ebusgateway.BusObservabilityStore) func() {
	store.DeclareTransportRuntime(peerMetricLabel)
	if !shell.semregHost.hasPeerInstance() {
		store.SetTransportRuntimeStatus(peerTransportStatus(shell.peerStatus(), 0))
		return func() {}
	}
	watchCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			catalog, changed := shell.semregHost.declarations.watch()
			store.SetTransportRuntimeStatus(peerTransportStatus(shell.peerStatus(), uint64(catalog.Revision)))
			select {
			case <-watchCtx.Done():
				return
			case <-changed:
			}
		}
	}()
	return func() { cancel(); <-done }
}
