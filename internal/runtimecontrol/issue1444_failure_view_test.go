package runtimecontrol

import (
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
)

// The failure view exists in FAILED with a named class only. Every field it
// reads is varied alone from a status that has one.
func TestIssue1444FailureViewVariesEveryField(t *testing.T) {
	base := DriverStatus{ObservedState: drivermanager.ObservedFailed, LastFailureClass: drivermanager.FailureDialFailed, LastFailureCause: "the connection was refused"}
	want := FailureView{FailureClass: drivermanager.FailureDialFailed, FailureCause: "the connection was refused"}
	if got, ok := base.Failure(); !ok || got != want {
		t.Fatalf("Failure() = %+v, %t", got, ok)
	}
	for _, state := range []drivermanager.ObservedState{
		drivermanager.ObservedDisabled, drivermanager.ObservedStopped, drivermanager.ObservedStarting, drivermanager.ObservedRunning,
		drivermanager.ObservedDegraded, drivermanager.ObservedBackoff, drivermanager.ObservedStopping,
	} {
		s := base
		s.ObservedState = state
		if got, ok := s.Failure(); ok {
			t.Errorf("%s has a failure view %+v", state, got)
		}
	}
	for _, class := range []drivermanager.FailureClass{"", "UNLISTED"} {
		s := base
		s.LastFailureClass = class
		if got, ok := s.Failure(); ok {
			t.Errorf("class %q has a failure view %+v", class, got)
		}
	}
	for _, class := range []drivermanager.FailureClass{drivermanager.FailureTimeout, drivermanager.FailureTransportClosed, drivermanager.FailureOther} {
		s := base
		s.LastFailureClass = class
		if got, ok := s.Failure(); !ok || got.FailureClass != class {
			t.Errorf("class %s: %+v, %t", class, got, ok)
		}
	}
	s := base
	s.LastFailureCause = "open /dev/synthetic for host.example.invalid"
	if got, ok := s.Failure(); !ok || got.FailureCause != "open <redacted> for <redacted>" {
		t.Errorf("an address reached the failure view: %+v, %t", got, ok)
	}
	s.LastFailureCause = ""
	if got, ok := s.Failure(); !ok || got.FailureCause != "" {
		t.Errorf("a failure without text: %+v, %t", got, ok)
	}
}
