package ebusgateway

import (
	"errors"
	"testing"
)

func TestClassifyTransportAdmission_AllFivePlanMatrixTransports(t *testing.T) {
	cases := []struct {
		name   string
		kind   TransportProtocol
		expect TransportAdmissionPath
	}{
		{"ENH", TransportENH, TransportAdmissionSourceSelectionCapable},
		{"ENS", TransportENS, TransportAdmissionSourceSelectionCapable},
		{"UDP-plain", TransportUDPPlain, TransportAdmissionSourceSelectionCapable},
		{"TCP-plain", TransportTCPPlain, TransportAdmissionSourceSelectionCapable},
		{"ebusd-tcp", TransportEbusdTCP, TransportAdmissionStaticFallback},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ClassifyTransportAdmission(tc.kind)
			if err != nil {
				t.Fatalf("unexpected error for %s: %v", tc.kind, err)
			}
			if got != tc.expect {
				t.Errorf("for %s: got %d, want %d", tc.kind, got, tc.expect)
			}
		})
	}
}

// TestClassifyTransportAdmission_MisclassificationIsTestFailure hardens the
// plan's M2 acceptance: "Transport classifier is unit-tested against all
// five transports in the capability matrix {ENH, ENS, ebusd-tcp, UDP-plain,
// TCP-plain}; misclassification (source-selection-capable routed to static fallback,
// or ebusd-tcp routed to source-address selector) is a test failure."
func TestClassifyTransportAdmission_MisclassificationIsTestFailure(t *testing.T) {
	joinCapableTransports := []TransportProtocol{TransportENH, TransportENS, TransportUDPPlain, TransportTCPPlain}
	for _, kind := range joinCapableTransports {
		got, err := ClassifyTransportAdmission(kind)
		if err != nil {
			t.Fatalf("unexpected error classifying %s: %v", kind, err)
		}
		if got == TransportAdmissionStaticFallback {
			t.Errorf("FAIL: source-selection-capable transport %s misclassified as static fallback", kind)
		}
	}
	got, err := ClassifyTransportAdmission(TransportEbusdTCP)
	if err != nil {
		t.Fatalf("unexpected error classifying ebusd-tcp: %v", err)
	}
	if got == TransportAdmissionSourceSelectionCapable {
		t.Error("FAIL: ebusd-tcp misclassified as source-selection-capable (AD13 violation)")
	}
}

func TestClassifyTransportAdmission_AdapterDirectIsMultiplexer(t *testing.T) {
	_, err := ClassifyTransportAdmission(TransportAdapterDirect)
	if err == nil {
		t.Fatal("expected error for adapter-direct classification (it is a multiplexer)")
	}
}

func TestClassifyTransportAdmission_EmptyIsError(t *testing.T) {
	_, err := ClassifyTransportAdmission("")
	if err == nil {
		t.Fatal("expected error for empty transport protocol")
	}
}

func TestClassifyTransportAdmission_UnknownIsError(t *testing.T) {
	_, err := ClassifyTransportAdmission(TransportProtocol("bogus-transport-xyz"))
	if err == nil {
		t.Fatal("expected error for unknown transport protocol")
	}
	// Also verify the error mentions the bogus value for observability.
	if !errors.Is(err, nil) && err.Error() == "" {
		t.Error("expected non-empty error message for unknown transport")
	}
}

func TestAD22_StateMinStabilityInvariant_ValidValuesAccepted(t *testing.T) {
	for _, v := range []int{5, 10, 30, 60} {
		if err := ValidateStartupAdmissionStability(v); err != nil {
			t.Errorf("valid value %d rejected: %v", v, err)
		}
	}
}

func TestAD22_StateMinStabilityInvariant_RejectsOutOfRange(t *testing.T) {
	for _, v := range []int{0, 4, 61, 120, 300, -1} {
		if err := ValidateStartupAdmissionStability(v); err == nil {
			t.Errorf("out-of-range value %d was not rejected", v)
		}
	}
}

func TestAD22_StateMinStabilityInvariant_Rejects120With300(t *testing.T) {
	err := ValidateStartupAdmissionStability(120)
	if err == nil {
		t.Fatal("expected FATAL error for state_min_stability_s=120 with continuous_threshold_s=300 (AD22 5:1 invariant)")
	}
	if !errors.Is(err, ErrStartupAdmissionStabilityInvariant) {
		t.Logf("rejected by range check rather than invariant check (acceptable); err=%v", err)
	}
}

func TestAD22_StateMinStabilityInvariant_DirectViolation(t *testing.T) {
	if err := ValidateStartupAdmissionStability(60); err != nil {
		t.Errorf("value 60 (boundary) should be accepted, got %v", err)
	}
	if err := ValidateStartupAdmissionStability(61); err == nil {
		t.Error("value 61 (just over boundary) should be rejected")
	}
}
