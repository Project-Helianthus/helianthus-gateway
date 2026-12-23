package ebusgateway

import ()

// EBusDriverTransportProtocol resolves URI scheme overrides through the same
// normalization used by transport construction. Invalid endpoints retain the
// canonical configured fallback so their error remains driver-local.
func EBusDriverTransportProtocol(config TransportConfig) TransportProtocol {
	normalized, err := NormalizeEBusDriverTransportConfig(config)
	if err == nil {
		if isAdapterDirectTransportProtocol(normalized.Protocol) {
			return TransportAdapterDirect
		}
		return normalized.Protocol
	}
	protocol := canonicalTransportProtocol(config.Protocol)
	if isAdapterDirectTransportProtocol(protocol) {
		return TransportAdapterDirect
	}
	return protocol
}

// NormalizeEBusDriverTransportConfig resolves a valid endpoint URI into the
// canonical protocol/network/address tuple used by both the process shell and
// transport construction. Callers must retain an invalid descriptor unchanged
// so its failure remains isolated to the eBUS driver lifecycle.
func NormalizeEBusDriverTransportConfig(config TransportConfig) (TransportConfig, error) {
	return normalizeTransportConfig(config)
}
