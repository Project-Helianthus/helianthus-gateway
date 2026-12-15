package main

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	gateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

func TestEbusregEntryShowsRetryFields(t *testing.T) {
	fixture := newInstanceViewFixture(t)
	want := &portal.ConfigDriverRecovery{
		Attempt: 3, NextAttemptAt: "2000-01-01T00:00:08Z",
		LastFailureClass: "DIAL_FAILED", LastFailureCause: "connect: connection refused",
	}
	status := instanceViewBackoff(t, want)
	status.SafetyQuarantined = true
	fixture.statuses[fixture.ref] = status
	fixture.bind()

	row := fixture.requireReadback(t, fixture.id, want)
	if !row.Enabled || row.DesiredState != "RUNNING" || row.DesiredRevision != "23" ||
		row.ObservedState != "BACKOFF" || row.Reason != "RETRY_SCHEDULED" || !row.SafetyQuarantined {
		t.Fatalf("readback = %+v, want the host's backoff and quarantine", row)
	}
	fixture.requirePortal(t, "error", "safety_quarantined", want)
}

func TestLossRetryShowsClassAndCause(t *testing.T) {
	fixture := newInstanceViewFixture(t)
	fixture.bind()
	sidecars := fixture.control.Service().List()
	if sidecars.Revision == 0 || len(sidecars.Drivers) == 0 {
		t.Fatalf("want a nonempty committed sidecar view, got %+v", sidecars)
	}
	var prior uint64
	for _, want := range []*portal.ConfigDriverRecovery{
		{Attempt: 1, NextAttemptAt: "2000-01-01T00:00:01Z", LastFailureClass: "TRANSPORT_CLOSED", LastFailureCause: "connection lost (adapter_connection_lost)"},
		{Attempt: 2, NextAttemptAt: "2000-01-01T00:00:03Z", LastFailureClass: "DIAL_FAILED", LastFailureCause: "connect: connection refused"},
		{Attempt: 3, NextAttemptAt: "2000-01-01T00:00:08Z", LastFailureClass: "DIAL_FAILED", LastFailureCause: "connect: connection refused"},
	} {
		fixture.statuses[fixture.ref] = instanceViewBackoff(t, want)
		if fixture.call != nil {
			fixture.publishHost()
			waitForCatalog(t, func() bool {
				var readback struct {
					Driver struct {
						Recovery *portal.ConfigDriverRecovery `json:"recovery"`
					}
				}
				result := fixture.call(mcp.RuntimeControlGetTool, fmt.Sprintf(`{"DriverID":%q}`, fixture.id))
				return !result.isError && json.Unmarshal(result.data, &readback) == nil &&
					readback.Driver.Recovery != nil && *readback.Driver.Recovery == *want
			})
		}
		row := fixture.requireReadback(t, fixture.id, want)
		revision := rctlRevision(t, row.Revision)
		if row.ObservedState != "BACKOFF" || row.Reason != "RETRY_SCHEDULED" || row.DesiredRevision != "23" || revision <= prior {
			t.Fatalf("attempt %d readback = %+v", want.Attempt, row)
		}
		prior = revision
		if got := fixture.control.Service().List(); !sameRuntimeCatalog(got, sidecars) {
			t.Fatalf("retry changed the sidecar view: %+v -> %+v", sidecars, got)
		}
		alias := fixture.requireReadback(t, fixture.hostID, want)
		alias.DriverID = row.DriverID
		if alias != row {
			t.Fatalf("host and compatibility entries differ: %+v / %+v", alias, row)
		}
		fixture.requirePortal(t, "pending", "backoff", want)
	}
}

func TestEbusregEntryShowsRejectedConfiguration(t *testing.T) {
	fixture := newInstanceViewFixture(t)
	fixture.statuses[fixture.ref] = life.Status{
		Enabled: true, DesiredState: life.DesiredRunning, DesiredRevision: 7,
		ObservedState: life.ObservedFailed, Reason: life.ReasonConfigInvalid,
	}
	fixture.bind()
	fixture.register(t)

	row := fixture.requireReadback(t, fixture.id, nil)
	if row.ObservedState != "FAILED" || row.Reason != "CONFIG_INVALID" {
		t.Fatalf("readback = %+v, want failed configuration", row)
	}
	fixture.requirePortal(t, "error", "config_invalid", nil)
}

// Driver differs in fieldbusRef while the key matches. Instance differs in
// otherRef while the driver matches. A projection using either partial ref
// would return the wrong status for one of the declarations.
func TestOtherDeclaredInstancesKeepTheirAnswers(t *testing.T) {
	fixture := newInstanceViewFixture(t)
	fieldbusRef := life.Ref{Driver: "fieldbus", Instance: fixture.ref.Instance}
	otherRef := life.Ref{Driver: fixture.ref.Driver, Instance: "other"}
	fieldbusID := runtimecontrol.DriverID("fieldbus.profile." + string(fieldbusRef.Instance))
	otherID := declaredHostStatusID(otherRef)
	fixture.host.declarations.refs[fieldbusID] = fieldbusRef
	fixture.host.declarations.refs[otherID] = otherRef
	fixture.statuses[fieldbusRef] = life.Status{
		Enabled: true, DesiredState: life.DesiredRunning, DesiredRevision: 11,
		ObservedState: life.ObservedRunning, Reason: life.ReasonNone,
	}
	fixture.statuses[otherRef] = life.Status{
		Enabled: true, DesiredState: life.DesiredStopped, DesiredRevision: 12,
		ObservedState: life.ObservedStopped, Reason: life.ReasonOperatorStopped,
	}
	fixture.statuses[fixture.ref] = life.Status{
		Enabled: true, DesiredState: life.DesiredRunning, DesiredRevision: 13,
		ObservedState: life.ObservedStarting, Reason: life.ReasonStartRequested,
	}

	fixture.register(t)
	beforeFieldbus := fixture.requireReadback(t, fieldbusID, nil)
	beforeOther := fixture.requireReadback(t, otherID, nil)
	if beforeFieldbus.ObservedState != "RUNNING" || beforeOther.ObservedState != "STOPPED" {
		t.Fatalf("baseline entries = %+v / %+v", beforeFieldbus, beforeOther)
	}
	fixture.bind()
	fixture.register(t)
	if got := fixture.requireReadback(t, fixture.id, nil); got.ObservedState != "STARTING" {
		t.Fatalf("primary readback = %+v, want STARTING", got)
	}
	if got := fixture.requireReadback(t, fieldbusID, nil); !sameRuntimeEntry(got, beforeFieldbus) {
		t.Errorf("fieldbus readback = %+v, want %+v", got, beforeFieldbus)
	}
	if got := fixture.requireReadback(t, otherID, nil); !sameRuntimeEntry(got, beforeOther) {
		t.Errorf("declared readback = %+v, want %+v", got, beforeOther)
	}
}

func TestEbusregEntryUsesGatewayReadbackWhileLent(t *testing.T) {
	fixture := newInstanceViewFixture(t)
	fixture.statuses[fixture.ref] = life.Status{
		Enabled: true, DesiredState: life.DesiredRunning, ObservedState: life.ObservedRunning,
	}
	fixture.lentKey = string(fixture.ref.Instance)
	fixture.bind()
	legacy, err := fixture.control.Service().Get(fixture.id)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := fixture.host.declarations.primary.Get(fixture.id); err != nil || got != legacy {
		t.Fatalf("view = %+v, %v, want gateway readback %+v", got, err, legacy)
	}
	if got := fixture.requireReadback(t, fixture.id, nil); got.ObservedState != "DISABLED" || got.Enabled {
		t.Fatalf("readback = %+v, want the gateway's disabled entry", got)
	}
	fixture.requirePortal(t, "withheld", "evidence_unavailable", nil)
	// Instance is the Lent key. An unrelated key must not keep this view lent.
	fixture.lentKey = "other"
	fixture.register(t)
	if got := fixture.requireReadback(t, fixture.id, nil); got.ObservedState != "RUNNING" || !got.Enabled {
		t.Fatalf("readback after lending ends = %+v, want the host's running entry", got)
	}
	fixture.requirePortal(t, "effective", "running", nil)
}

type instanceViewFixture struct {
	host     *gatewayHost
	control  *gatewayRuntimeControl
	portal   *gatewayPortalConfigRuntime
	ref      life.Ref
	hostID   runtimecontrol.DriverID
	id       runtimecontrol.DriverID
	statuses map[life.Ref]life.Status
	lentKey  string
	call     func(string, string) rctlToolResult
	source   *syntheticCatalogSource
}

func newInstanceViewFixture(t *testing.T) *instanceViewFixture {
	t.Helper()
	ref := life.Ref{Driver: "ebusreg", Instance: "selected"}
	hostID := runtimecontrol.DriverID(string(ref.Driver) + "." + string(ref.Instance))
	id := runtimecontrol.DriverID("gateway." + string(ref.Instance))
	service := newRuntimeCatalogSidecar(t, id, false)
	statuses := map[life.Ref]life.Status{}
	source := newSyntheticCatalogSource(t)
	declarations := &declaredInstanceSnapshots{
		refs:  map[runtimecontrol.DriverID]life.Ref{hostID: ref},
		watch: source.watch,
		snapshot: func(ref life.Ref) (life.Status, error) {
			status, ok := statuses[ref]
			if !ok {
				t.Fatalf("unexpected host ref: %+v", ref)
			}
			return status, nil
		},
	}
	return &instanceViewFixture{
		host: &gatewayHost{declarations: declarations}, control: &gatewayRuntimeControl{service: service},
		portal: &gatewayPortalConfigRuntime{applied: map[runtimecontrol.DriverID]portalConfigApplication{id: {host: true, enabled: true}}},
		ref:    ref, id: id, hostID: hostID, statuses: statuses, source: source,
	}
}

func (f *instanceViewFixture) bind() {
	f.portal.primaryInstance = f.host.bindPrimaryInstanceView(f.id, f.hostID, f.control.Service(), func(key string) bool { return key == f.lentKey })
}

func (f *instanceViewFixture) register(t *testing.T) {
	t.Helper()
	f.publishHost()
	previous := gatewayComposedSurfaceState.Swap(&gatewayComposedSurface{declarations: f.host.declarations})
	t.Cleanup(func() { gatewayComposedSurfaceState.Store(previous) })
	f.call = serveDeclaredInstanceTools(t, f.control)
}

func (f *instanceViewFixture) publishHost() {
	var statuses []life.DriverStatus
	for ref, status := range f.statuses {
		status.InstanceID = ref.ID()
		statuses = append(statuses, status)
	}
	f.source.publish(statuses)
}

func (f *instanceViewFixture) requireReadback(t *testing.T, id runtimecontrol.DriverID, want *portal.ConfigDriverRecovery) rctlWireDriver {
	t.Helper()
	if f.call == nil {
		f.register(t)
	}
	type row struct {
		rctlWireDriver
		Recovery *portal.ConfigDriverRecovery `json:"recovery"`
	}
	var list struct {
		CatalogRevision string `json:"catalog_revision"`
		Drivers         []row
	}
	var get struct {
		CatalogRevision string `json:"catalog_revision"`
		Driver          row
	}
	for _, request := range []struct {
		name, args string
		out        any
	}{
		{mcp.RuntimeControlListTool, `{}`, &list},
		{mcp.RuntimeControlGetTool, fmt.Sprintf(`{"DriverID":%q}`, id), &get},
	} {
		result := f.call(request.name, request.args)
		if result.isError {
			t.Fatalf("%s: %s %s", request.name, result.code, result.message)
		}
		if err := json.Unmarshal(result.data, request.out); err != nil {
			t.Fatal(err)
		}
	}
	if get.CatalogRevision != list.CatalogRevision || get.Driver.Revision != list.CatalogRevision {
		t.Fatalf("list/get catalog revisions %q / %q and entry revision %q",
			list.CatalogRevision, get.CatalogRevision, get.Driver.Revision)
	}
	for i, entry := range list.Drivers {
		if entry.Revision != list.CatalogRevision || (i > 0 && list.Drivers[i-1].DriverID >= entry.DriverID) {
			t.Fatalf("incoherent or unordered list: %+v", list)
		}
	}
	index := slices.IndexFunc(list.Drivers, func(row row) bool { return row.DriverID == string(id) })
	if index < 0 || slices.ContainsFunc(list.Drivers[index+1:], func(row row) bool { return row.DriverID == string(id) }) {
		t.Fatalf("want exactly one row for %s in %+v", id, list.Drivers)
	}
	if list.Drivers[index].rctlWireDriver != get.Driver.rctlWireDriver {
		t.Fatalf("list entry = %+v, get entry = %+v", list.Drivers[index], get.Driver)
	}
	requireInstanceViewRecovery(t, "list", list.Drivers[index].Recovery, want)
	requireInstanceViewRecovery(t, "get", get.Driver.Recovery, want)
	return get.Driver.rctlWireDriver
}

func (f *instanceViewFixture) requirePortal(t *testing.T, status, reason string, want *portal.ConfigDriverRecovery) {
	t.Helper()
	record := &portalconfig.Record{Revision: "1", Drivers: []portalconfig.Driver{{ID: string(f.id), Enabled: true}}}
	rows := f.portal.callbacks(gateway.DefaultConfig(), f.control).Drivers(context.Background(), record)
	if len(rows) != 1 || rows[0].DriverID != string(f.id) || rows[0].Status != status ||
		rows[0].Reason != reason || rows[0].Effective != (status == "effective") {
		t.Fatalf("Portal rows = %+v, want %s %s / %s", rows, f.id, status, reason)
	}
	requireInstanceViewRecovery(t, "Portal", rows[0].Recovery, want)
}

func requireInstanceViewRecovery(t *testing.T, surface string, got, want *portal.ConfigDriverRecovery) {
	t.Helper()
	if (got == nil) != (want == nil) || (got != nil && *got != *want) {
		t.Fatalf("%s recovery = %+v, want %+v", surface, got, want)
	}
}

func instanceViewBackoff(t *testing.T, recovery *portal.ConfigDriverRecovery) life.Status {
	t.Helper()
	due, err := time.Parse(time.RFC3339, recovery.NextAttemptAt)
	if err != nil {
		t.Fatal(err)
	}
	return life.Status{
		Enabled: true, DesiredState: life.DesiredRunning, DesiredRevision: 23,
		ObservedState: life.ObservedBackoff, Reason: life.ReasonRetryScheduled,
		NextAttempt: recovery.Attempt, NextAttemptUTC: due,
		LastFailureClass: life.FailureClass(recovery.LastFailureClass), LastFailureCause: recovery.LastFailureCause,
	}
}
