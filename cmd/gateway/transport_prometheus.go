package main

import ebusgateway "github.com/Project-Helianthus/helianthus-gateway"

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
