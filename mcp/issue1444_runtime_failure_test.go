package mcp

import (
	"encoding/json"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol/contractcheck"
)

// The driver object carries failure in FAILED with a known class, last and
// closed, and in no other state.
func TestIssue1444DriverObjectFailureMember(t *testing.T) {
	status := runtimecontrol.DriverStatus{
		DriverID: "synthetic.one", Enabled: true, DesiredState: runtimecontrol.DesiredRunning, DesiredRevision: 7,
		ObservedState: drivermanager.ObservedFailed, Reason: drivermanager.ReasonInternalError, Revision: 31,
		LastFailureClass: drivermanager.FailureDialFailed, LastFailureCause: "the connection was refused",
	}
	render := func(status runtimecontrol.DriverStatus) string {
		t.Helper()
		raw, err := json.Marshal(runtimeControlDriver(status))
		if err != nil {
			t.Fatal(err)
		}
		value, err := contractcheck.Decode(raw)
		if err != nil || !contractcheck.Driver(value) {
			t.Fatalf("the contract refuses %s (%v)", raw, err)
		}
		return string(raw)
	}
	const members = `{"driver_id":"synthetic.one","enabled":true,"desired_state":"RUNNING","desired_revision":"7",`
	want := members + `"observed_state":"FAILED","reason":"INTERNAL_ERROR","safety_quarantined":false,"revision":"31",` +
		`"failure":{"class":"DIAL_FAILED","cause":"the connection was refused"}}`
	if got := render(status); got != want {
		t.Fatalf("driver = %s\nwant %s", got, want)
	}
	without := members + `"observed_state":"FAILED","reason":"INTERNAL_ERROR","safety_quarantined":false,"revision":"31"}`
	unnamed := status
	unnamed.LastFailureClass, unnamed.LastFailureCause = "", ""
	if got := render(unnamed); got != without {
		t.Fatalf("driver without detail = %s", got)
	}
	running := status
	running.ObservedState, running.Reason = drivermanager.ObservedRunning, drivermanager.ReasonNone
	if got := render(running); got != members+`"observed_state":"RUNNING","reason":"NONE","safety_quarantined":false,"revision":"31"}` {
		t.Fatalf("running driver = %s", got)
	}
}
