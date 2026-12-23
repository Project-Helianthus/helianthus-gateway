package ebusgateway

import "fmt"

// TransportAdmissionPath is the source-selection dispatch decision for a given
// transport kind per the startup source-selection plan's transport
// capability matrix (see plan AD11 and
// helianthus-docs-ebus/architecture/startup-admission-and-discovery.md §10).
type TransportAdmissionPath uint8

const (
	// TransportAdmissionSourceSelectionCapable denotes a direct transport on which the
	// gateway runs the source-address selector warmup before any
	// non-explicit active frame. Applies to ENH, ENS, UDP-plain, TCP-plain.
	TransportAdmissionSourceSelectionCapable TransportAdmissionPath = iota + 1

	// TransportAdmissionStaticFallback denotes the ebusd-tcp path, where the
	// gateway does NOT instantiate source-address selection and uses the configured
	// ScanSource on the ebusd-owned transport path per AD13.
	TransportAdmissionStaticFallback
)

// ClassifyTransportAdmission returns the admission path dispatch for the
// given TransportProtocol per the startup-admission-discovery plan's
// transport capability matrix. Unknown or empty values return (zero, error).
func ClassifyTransportAdmission(kind TransportProtocol) (TransportAdmissionPath, error) {
	switch kind {
	case TransportENH, TransportENS, TransportUDPPlain, TransportTCPPlain:
		return TransportAdmissionSourceSelectionCapable, nil
	case TransportEbusdTCP:
		return TransportAdmissionStaticFallback, nil
	case TransportAdapterDirect:
		return 0, fmt.Errorf("source-selection bus: adapter-direct is a multiplexer, classify its underlying transport")
	case "":
		return 0, fmt.Errorf("source-selection bus: empty transport protocol")
	default:
		return 0, fmt.Errorf("source-selection bus: unknown transport protocol %q", kind)
	}
}

// ResolveAdmissionPath returns the admission-path dispatch with adapter-direct
// special-cased to JoinCapable. Adapter-direct multiplexer mode always wraps a
// source-selection-capable underlying transport (ENH or ENS in practice; UDP/TCP-plain are
// not configurations the multiplexer is built for), so adapter-direct
// deployments MUST run source-address selection.
//
// This helper exists because ClassifyTransportAdmission is intentionally pure
// (one transport at a time, no multiplexer-context awareness) and rejects
// adapter-direct as needing inner-transport unwrap. Callers that have access to
// the full Config (and therefore know about the multiplexer wrapper) should use
// this helper instead of ClassifyTransportAdmission directly.
//
// Returns the resolved admission path. The boolean indicates whether the
// adapter-direct special case fired (so the caller can log the multiplexer
// detection once, not twice). Empty/unknown protocols fall back to
// StaticFallback with the second return false.
func ResolveAdmissionPath(kind TransportProtocol) (path TransportAdmissionPath, adapterDirectSpecialCase bool) {
	if isAdapterDirectTransportProtocol(kind) {
		return TransportAdmissionSourceSelectionCapable, true
	}
	resolved, err := ClassifyTransportAdmission(kind)
	if err != nil {
		return TransportAdmissionStaticFallback, false
	}
	return resolved, false
}
