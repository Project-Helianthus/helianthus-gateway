package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/pv"
)

var (
	m28SidecarIDs = []runtimecontrol.DriverID{managedGrowattID, managedSunSpecID}
	m28DriverIDs  = append([]runtimecontrol.DriverID{peerStatusID}, m28SidecarIDs...)
)

// m28Natives replaces the two sidecar adapters with inert counting runtimes.
// Every sidecar and the registered peer on the loopback interface are
// host-enabled, so only the Portal record can narrow them.
type m28Natives struct {
	runtimes   map[runtimecontrol.DriverID]*m06Runtime
	constructs map[runtimecontrol.DriverID]*atomic.Int32
}

func m28Sidecars(t *testing.T) *m28Natives {
	t.Helper()
	usePeerFlags(t, peerOnLoopback(t, peerDir(t))...)
	original := gatewayManagedSidecarDescriptorsFor
	t.Cleanup(func() { gatewayManagedSidecarDescriptorsFor = original })
	natives := &m28Natives{runtimes: map[runtimecontrol.DriverID]*m06Runtime{}, constructs: map[runtimecontrol.DriverID]*atomic.Int32{}}
	for _, id := range m28SidecarIDs {
		natives.runtimes[id] = &m06Runtime{}
		natives.constructs[id] = new(atomic.Int32)
	}
	gatewayManagedSidecarDescriptorsFor = func(descriptors []runtimecontrol.Descriptor) []runtimecontrol.Descriptor {
		for i := range descriptors {
			id := descriptors[i].DriverID
			if _, selected := natives.runtimes[id]; !selected {
				continue
			}
			descriptors[i].Disposition = runtimecontrol.DispositionEnabled
			descriptors[i].Adapter = runtimecontrol.NewAdapter(func(context.Context, runtimecontrol.Construction) (*m06Runtime, error) {
				natives.constructs[id].Add(1)
				return natives.runtimes[id], nil
			})
		}
		return descriptors
	}
	return natives
}

// m28Counts snapshots construction and start counts per sidecar.
func (natives *m28Natives) counts() map[runtimecontrol.DriverID][2]int32 {
	out := map[runtimecontrol.DriverID][2]int32{}
	for _, id := range m28SidecarIDs {
		out[id] = [2]int32{natives.constructs[id].Load(), natives.runtimes[id].starts.Load()}
	}
	return out
}

func m28Options(root string) rctlProcessOptions {
	return rctlProcessOptions{mcp: true, config: func(c *ebusgateway.Config) {
		c.PortalConfigRoot = root
		// This fixture verifies configured eligibility and durable intent.
		// The enabled driver connects without an admitted source at the site.
		c.ScanSource = 0
	}}
}

func m28WaitObserved(t *testing.T, process *rctlProcess, id runtimecontrol.DriverID, want drivermanager.ObservedState) runtimecontrol.DriverStatus {
	t.Helper()
	deadline := time.Now().Add(rctlBound)
	for {
		status, err := process.lifecycle.Get(id)
		if err != nil {
			t.Fatalf("Get(%s) = %v", id, err)
		}
		if status.ObservedState == want {
			return status
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s observed %s/%s; want %s", id, status.ObservedState, status.Reason, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type m28View struct {
	Desired    *portalconfig.Record `json:"desired"`
	Historical bool                 `json:"historical"`
	Error      *portalconfig.Error  `json:"error"`
	State      struct {
		Drivers []portal.ConfigDriverState `json:"drivers"`
	} `json:"state"`
}

// m28Config performs one Portal configuration request against the process's
// production HTTP composition.
func m28Config(t *testing.T, process *rctlProcess, method string, body []byte) (int, m28View) {
	t.Helper()
	request, err := http.NewRequest(method, strings.TrimSuffix(process.mcpURL, "/mcp")+"/portal/api/v1/config", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	response, err := rctlHTTPClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte("private_marker")) {
		t.Fatalf("record content leaked: %s", data)
	}
	var view m28View
	if err := json.Unmarshal(data, &view); err != nil {
		t.Fatalf("config view %s: %v", data, err)
	}
	return response.StatusCode, view
}

type m28Row struct {
	desired   *bool
	effective bool
	status    string
	reason    string
}

func m28Bool(v bool) *bool { return &v }

func m28RequireRows(t *testing.T, view m28View, want map[runtimecontrol.DriverID]m28Row) {
	t.Helper()
	if len(view.State.Drivers) != len(want) {
		t.Fatalf("driver rows %+v; want %d rows", view.State.Drivers, len(want))
	}
	for _, row := range view.State.Drivers {
		w, ok := want[runtimecontrol.DriverID(row.DriverID)]
		if !ok || (w.desired == nil) != (row.Desired == nil) || (w.desired != nil && *w.desired != *row.Desired) || w.effective != row.Effective || w.status != row.Status || w.reason != row.Reason {
			got := "null"
			if row.Desired != nil {
				got = map[bool]string{true: "true", false: "false"}[*row.Desired]
			}
			t.Fatalf("driver %s row desired=%s effective=%t status=%s reason=%s; want %+v", row.DriverID, got, row.Effective, row.Status, row.Reason, w)
		}
	}
}

func m28Select(t *testing.T, record *portalconfig.Record, id runtimecontrol.DriverID, enabled bool) {
	t.Helper()
	for i := range record.Drivers {
		if record.Drivers[i].ID == string(id) {
			record.Drivers[i].Enabled = enabled
			return
		}
	}
	t.Fatalf("record has no driver %s", id)
}

func m28Marshal(t *testing.T, record portalconfig.Record) []byte {
	t.Helper()
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// m28AdoptedRecord is a synthetic record with one accepted local edit.
func m28AdoptedRecord(enabled bool) portalconfig.Record {
	record := portalconfig.Record{Format: portalconfig.Format, Revision: "1"}
	for _, id := range portalConfigDriverIDs {
		record.Drivers = append(record.Drivers, portalconfig.Driver{ID: string(id), Enabled: enabled})
	}
	return record
}

// TestM28SyntheticRestartAppliesRetainedSelectionsOnce: retained driver
// selections become configured eligibility at the next start. Each selected
// driver is constructed and reconciled once; a deselected one is neither
// constructed nor started and keeps its durable lifecycle intent. Edits saved
// while running are reported as restart_required and stop nothing.
func TestM28SyntheticRestartAppliesRetainedSelectionsOnce(t *testing.T) {
	natives := m28Sidecars(t)
	root := t.TempDir()
	env := newRCtlEnv(t)

	// First start: no record. The host-supplied initial record (revision 0)
	// carries no local adoption, so host configuration stays in force even
	// where the seed differs from it.
	first := env.start(m28Options(root))
	first.waitObserved(drivermanager.ObservedRunning)
	intent := map[runtimecontrol.DriverID]runtimecontrol.DesiredRevision{}
	for _, id := range m28DriverIDs {
		intent[id] = m28WaitObserved(t, first, id, drivermanager.ObservedRunning).DesiredRevision
	}
	code, view := m28Config(t, first, http.MethodGet, nil)
	if code != http.StatusOK || view.Desired == nil || view.Desired.Revision != "0" {
		t.Fatalf("initial GET %d %+v", code, view)
	}
	m28RequireRows(t, view, map[runtimecontrol.DriverID]m28Row{
		primaryHeatingDriverID: {m28Bool(true), true, "effective", "running"},
		peerStatusID:           {m28Bool(true), true, "effective", "running"},
		managedGrowattID:       {m28Bool(false), true, "withheld", "record_not_adopted"},
		managedSunSpecID:       {m28Bool(false), true, "withheld", "record_not_adopted"},
	})

	// Adopt locally: select Growatt, deselect the peer that the host flags
	// enable, and keep SunSpec deselected.
	record := *view.Desired
	m28Select(t, &record, peerStatusID, false)
	m28Select(t, &record, managedGrowattID, true)
	code, view = m28Config(t, first, http.MethodPut, m28Marshal(t, record))
	if code != http.StatusOK || view.Desired == nil || view.Desired.Revision != "1" {
		t.Fatalf("adopting PUT %d %+v", code, view)
	}
	m28RequireRows(t, view, map[runtimecontrol.DriverID]m28Row{
		primaryHeatingDriverID: {m28Bool(true), true, "effective", "running"},
		peerStatusID:           {m28Bool(false), true, "restart_required", "restart_required"},
		managedGrowattID:       {m28Bool(true), true, "effective", "running"},
		managedSunSpecID:       {m28Bool(false), true, "restart_required", "restart_required"},
	})
	time.Sleep(50 * time.Millisecond)
	for _, id := range m28SidecarIDs {
		if stops := natives.runtimes[id].stops.Load(); stops != 0 {
			t.Fatalf("saving a selection stopped %s %d times; enablement is not STOP", id, stops)
		}
	}
	first.stop()

	// Restart: the retained selections narrow configured eligibility before
	// registration.
	before, dials := natives.counts(), env.dials.Load()
	second := env.start(m28Options(root))
	second.waitObserved(drivermanager.ObservedRunning)
	m28WaitObserved(t, second, managedGrowattID, drivermanager.ObservedRunning)
	time.Sleep(100 * time.Millisecond) // A repeated reconciliation would surface here.
	after := natives.counts()
	if got := env.dials.Load() - dials; got != 1 {
		t.Fatalf("selected ebus.primary opened %d endpoints after restart; want 1", got)
	}
	if after[managedGrowattID][0]-before[managedGrowattID][0] != 1 || after[managedGrowattID][1]-before[managedGrowattID][1] != 1 {
		t.Fatalf("selected Growatt constructed/started %v -> %v; want once each", before[managedGrowattID], after[managedGrowattID])
	}
	for _, id := range []runtimecontrol.DriverID{peerStatusID, managedSunSpecID} {
		if after[id] != before[id] { // The peer has no counts; its state follows.
			t.Fatalf("deselected %s constructed/started %v -> %v; want neither", id, before[id], after[id])
		}
		status := m28WaitObserved(t, second, id, drivermanager.ObservedDisabled)
		if status.Enabled || status.DesiredState != runtimecontrol.DesiredRunning || status.DesiredRevision != intent[id] {
			t.Fatalf("deselected %s view %+v; want disabled with durable RUNNING intent at revision %d", id, status, intent[id])
		}
		if id == peerStatusID {
			if _, owned := second.lifecycle.declarations.refs[id]; !owned {
				t.Fatal("the host does not own the deselected peer instance")
			}
			continue
		}
		entry, err := second.control.Registry().Get(id)
		if err != nil || entry.Driver.Disposition != runtimecontrol.DispositionDisabled {
			t.Fatalf("deselected %s registered as %+v (%v); want disabled", id, entry.Driver, err)
		}
	}
	code, view = m28Config(t, second, http.MethodGet, nil)
	if code != http.StatusOK || view.Desired == nil || view.Desired.Revision != "1" {
		t.Fatalf("restart GET %d %+v", code, view)
	}
	m28RequireRows(t, view, map[runtimecontrol.DriverID]m28Row{
		primaryHeatingDriverID: {m28Bool(true), true, "effective", "running"},
		peerStatusID:           {m28Bool(false), false, "disabled", "not_selected"},
		managedGrowattID:       {m28Bool(true), true, "effective", "running"},
		managedSunSpecID:       {m28Bool(false), false, "disabled", "not_selected"},
	})

	// Reselect SunSpec: pending the next start, nothing is constructed now.
	record = *view.Desired
	m28Select(t, &record, managedSunSpecID, true)
	code, view = m28Config(t, second, http.MethodPut, m28Marshal(t, record))
	if code != http.StatusOK || view.Desired.Revision != "2" {
		t.Fatalf("reselecting PUT %d %+v", code, view)
	}
	m28RequireRows(t, view, map[runtimecontrol.DriverID]m28Row{
		primaryHeatingDriverID: {m28Bool(true), true, "effective", "running"},
		peerStatusID:           {m28Bool(false), false, "disabled", "not_selected"},
		managedGrowattID:       {m28Bool(true), true, "effective", "running"},
		managedSunSpecID:       {m28Bool(true), false, "restart_required", "restart_required"},
	})
	if got := natives.counts(); got[managedSunSpecID] != after[managedSunSpecID] {
		t.Fatalf("reselection constructed or started SunSpec before restart: %v -> %v", after[managedSunSpecID], got[managedSunSpecID])
	}
	second.stop()

	// The retained durable RUNNING intent makes the reselected driver start
	// once, without a START decision.
	before = natives.counts()
	third := env.start(m28Options(root))
	status := m28WaitObserved(t, third, managedSunSpecID, drivermanager.ObservedRunning)
	time.Sleep(100 * time.Millisecond)
	after = natives.counts()
	if after[managedSunSpecID][0]-before[managedSunSpecID][0] != 1 || after[managedSunSpecID][1]-before[managedSunSpecID][1] != 1 || status.DesiredRevision != intent[managedSunSpecID] {
		t.Fatalf("reselected SunSpec %v -> %v at revision %d; want one construction and start at revision %d", before[managedSunSpecID], after[managedSunSpecID], status.DesiredRevision, intent[managedSunSpecID])
	}
	if peer := m28WaitObserved(t, third, peerStatusID, drivermanager.ObservedDisabled); peer.Enabled || peer.DesiredRevision != intent[peerStatusID] {
		t.Fatalf("deselected peer instance runs: %+v", peer)
	}
}

// TestM28RetainedPrimaryDeselectionDisablesWithoutRewritingIntent: a retained
// record that deselects ebus.primary keeps it disabled and unopened at the
// next start, leaves its durable RUNNING intent untouched and starts each
// selected sidecar once.
func TestM28RetainedPrimaryDeselectionDisablesWithoutRewritingIntent(t *testing.T) {
	natives := m28Sidecars(t)
	root := t.TempDir()
	env := newRCtlEnv(t)
	first := env.start(m28Options(root))
	intent := first.waitObserved(drivermanager.ObservedRunning).DesiredRevision
	for _, id := range m28DriverIDs {
		m28WaitObserved(t, first, id, drivermanager.ObservedRunning)
	}
	first.stop()

	record := m28AdoptedRecord(true)
	m28Select(t, &record, primaryHeatingDriverID, false)
	if err := os.WriteFile(filepath.Join(root, portalConfigRecordFile), m28Marshal(t, record), 0o600); err != nil {
		t.Fatal(err)
	}
	before, dials := natives.counts(), env.dials.Load()
	second := env.start(m28Options(root))
	status := second.waitObserved(drivermanager.ObservedDisabled)
	for _, id := range m28DriverIDs {
		m28WaitObserved(t, second, id, drivermanager.ObservedRunning)
	}
	time.Sleep(100 * time.Millisecond)
	if opened := env.dials.Load() - dials; opened != 0 || status.Enabled || status.DesiredState != runtimecontrol.DesiredRunning || status.DesiredRevision != intent {
		t.Fatalf("deselected ebus.primary opened %d endpoints with view %+v; want disabled, unopened, RUNNING intent at revision %d", opened, status, intent)
	}
	declarations := second.lifecycle.declarations
	declared, err := declarations.snapshot(heatingRef)
	if err != nil || declared.Enabled || declared.ObservedState != life.ObservedDisabled {
		t.Fatalf("deselected driver registered as %+v (%v); want a disabled declaration", declared, err)
	}
	after := natives.counts()
	for _, id := range m28SidecarIDs {
		if after[id][0]-before[id][0] != 1 || after[id][1]-before[id][1] != 1 {
			t.Fatalf("selected %s constructed/started %v -> %v; want once each", id, before[id], after[id])
		}
	}
	code, view := m28Config(t, second, http.MethodGet, nil)
	if code != http.StatusOK {
		t.Fatalf("GET %d %+v", code, view)
	}
	m28RequireRows(t, view, map[runtimecontrol.DriverID]m28Row{
		primaryHeatingDriverID: {m28Bool(false), false, "disabled", "not_selected"},
		peerStatusID:           {m28Bool(true), true, "effective", "running"},
		managedGrowattID:       {m28Bool(true), true, "effective", "running"},
		managedSunSpecID:       {m28Bool(true), true, "effective", "running"},
	})
	second.stop()
	cfg := env.config()
	cfg.TransportConfig.Address = "127.0.0.1:0"
	host, err := openGatewayHost(context.Background(), cfg.RuntimeStatePath, []gatewayHostInstance{heatingHostInstance(cfg, false)}, newOwningHeatingFactory())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if err := host.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stored, err := host.site.Snapshot(heatingRef)
	if err != nil || stored.DesiredState != life.DesiredRunning || runtimecontrol.DesiredRevision(stored.DesiredRevision) != intent {
		t.Fatalf("durable intent rewritten: %+v (%v); want RUNNING at revision %d", stored, err, intent)
	}
}

// TestM28CorruptStoreKeepsShellAndWithholdsRecordControlledDrivers: a record
// that exists but does not load leaves HTTP, Portal and MCP available,
// reports an explicit closed error for every governed driver, withholds those
// drivers failed and unopened, and is never rewritten. Host-only CAN continues
// independently of the Portal record.
func TestM28CorruptStoreKeepsShellAndWithholdsRecordControlledDrivers(t *testing.T) {
	adopted := m28AdoptedRecord(true)
	for _, tc := range []struct {
		name   string
		record func(t *testing.T) []byte
		code   string
		status int
		lock   bool
	}{
		{name: "corrupt", record: func(*testing.T) []byte { return []byte(`{"private_marker":true}`) }, code: "invalid_record", status: http.StatusBadRequest},
		{name: "passive_member", record: func(t *testing.T) []byte {
			return bytes.Replace(m28Marshal(t, adopted), []byte(`{"format"`), []byte(`{"passive_observation":false,"format"`), 1)
		}, code: "invalid_record", status: http.StatusBadRequest},
		{name: "unsupported_format", record: func(t *testing.T) []byte {
			record := adopted
			record.Format = "helianthus.portal-config/v9"
			return m28Marshal(t, record)
		}, code: "unsupported_format", status: http.StatusBadRequest},
		{name: "unknown_driver", record: func(t *testing.T) []byte {
			record := adopted
			record.Drivers = append(append([]portalconfig.Driver{}, adopted.Drivers...), portalconfig.Driver{ID: "family.unmanaged", Enabled: true})
			return m28Marshal(t, record)
		}, code: "unsupported_selection", status: http.StatusBadRequest},
		{name: "locked", record: func(t *testing.T) []byte { return m28Marshal(t, adopted) }, code: "persistence_failed", status: http.StatusServiceUnavailable, lock: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			natives := m28Sidecars(t)
			root := t.TempDir()
			path := filepath.Join(root, portalConfigRecordFile)
			stored := tc.record(t)
			if err := os.WriteFile(path, stored, 0o600); err != nil {
				t.Fatal(err)
			}
			if tc.lock {
				ids := make([]string, 0, len(portalConfigDriverIDs))
				for _, id := range portalConfigDriverIDs {
					ids = append(ids, string(id))
				}
				holder, err := portalconfig.Open(root, portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{Drivers: ids})
				if err != nil {
					t.Fatalf("lock holder: %v", err)
				}
				defer func() { _ = holder.Close() }()
			}
			env := newRCtlEnv(t)
			cfg := useGatewayFlags(t, familyFlagArgs(t, "v104")...)
			cfg.PortalConfigRoot = root
			portalRuntime := openGatewayPortalConfigRuntime(cfg)
			sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), env.guid, nil, portalRuntime)
			_ = portalRuntime.Close()
			instances, refused := configuredFieldbusInstances(declaredFieldbusInstances(flag.CommandLine))
			if len(instances) != 1 || len(refused) != 0 {
				t.Fatalf("host instances = %v, refusals = %v", instances, refused)
			}
			instance := instances[0]
			started := make(chan driver.InstanceKey, 1)
			ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
			defer cancel()
			ref := life.Ref{Driver: driver.DriverKind(instance.Kind), Instance: driver.InstanceKey(instance.Instance)}
			host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), sidecars.hostInstances, fieldbusTestFactory{
				gatewayHostTestFactory{kind: ref.Driver}, started,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = host.Close(context.Background()) })
			if err := host.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if err := host.site.WaitInitial(ctx); err != nil {
				t.Fatal(err)
			}
			status, err := host.site.Snapshot(ref)
			if err != nil || status.ObservedState != life.ObservedRunning || status.SafetyQuarantined || len(started) != 1 {
				t.Fatalf("host-only instance = %+v, starts=%d, err=%v; want one running generation", status, len(started), err)
			}
			if key := <-started; key != ref.Instance {
				t.Fatalf("started instance = %s, want %s", key, ref.Instance)
			}
			opts := m28Options(root)
			process := env.start(opts)

			// Shell and APIs stay up.
			bootstrap, err := rctlHTTPClient.Get(strings.TrimSuffix(process.mcpURL, "/mcp") + "/portal/api/v1/bootstrap")
			if err != nil {
				t.Fatal(err)
			}
			_ = bootstrap.Body.Close()
			if bootstrap.StatusCode != http.StatusOK {
				t.Fatalf("Portal bootstrap status %d", bootstrap.StatusCode)
			}
			listed := process.mcpList()
			wantWithheld := map[string]bool{string(heatingStatusID): true}
			for _, id := range portalConfigDriverIDs {
				wantWithheld[string(id)] = true
			}
			for _, row := range listed.Drivers {
				if !wantWithheld[row.DriverID] {
					continue
				}
				if row.ObservedState != string(drivermanager.ObservedFailed) {
					t.Fatalf("MCP runtime driver %+v; want failed while Portal configuration is unavailable", row)
				}
				delete(wantWithheld, row.DriverID)
			}
			if len(wantWithheld) != 0 {
				t.Fatalf("MCP runtime list %+v; missing withheld drivers %v", listed, wantWithheld)
			}
			code, view := m28Config(t, process, http.MethodGet, nil)
			if code != tc.status || view.Desired != nil || view.Error == nil || view.Error.Code != tc.code {
				t.Fatalf("GET %d %+v; want %d with %s and no desired record", code, view, tc.status, tc.code)
			}
			rows := map[runtimecontrol.DriverID]m28Row{}
			for _, id := range portalConfigDriverIDs {
				rows[id] = m28Row{nil, false, "error", tc.code}
			}
			// The host-only instance is outside the record. Where its interface
			// gives a failure cause, it also has one read-only diagnostic row.
			// Whether it does depends on the platform and on the retry step.
			diagnostics := 0
			view.State.Drivers = slices.DeleteFunc(view.State.Drivers, func(row portal.ConfigDriverState) bool {
				if row.DriverID != string(instance.statusID) {
					return false
				}
				diagnostics++
				if row.Desired != nil || row.Effective || (row.Recovery == nil && row.Failure == nil) {
					t.Fatalf("host-only diagnostic row %+v; want read-only with a failure cause", row)
				}
				return true
			})
			if diagnostics > 1 {
				t.Fatalf("host-only diagnostic rows = %d, want at most one", diagnostics)
			}
			m28RequireRows(t, view, rows)

			// Every Portal-governed driver is withheld: failed, never
			// constructed, never started and never opened.
			process.waitObserved(drivermanager.ObservedFailed)
			for _, id := range m28DriverIDs {
				m28WaitObserved(t, process, id, drivermanager.ObservedFailed)
			}
			time.Sleep(50 * time.Millisecond)
			if env.dials.Load() != 0 {
				t.Fatalf("withheld ebus.primary opened %d endpoints", env.dials.Load())
			}
			for id, count := range natives.counts() {
				if count != [2]int32{} {
					t.Fatalf("withheld %s constructed/started %v; want neither", id, count)
				}
			}
			if code, _ := m28Config(t, process, http.MethodPut, m28Marshal(t, adopted)); code == http.StatusOK {
				t.Fatal("a record that did not load accepted an edit")
			}
			process.stop()
			if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, stored) {
				t.Fatalf("stored record rewritten (%v)", err)
			}
		})
	}
}

// TestM28AbsentRecordLeavesHostConfiguration: without any record file (here an
// unprovisioned root) nothing is record-controlled; host configuration stays in
// force, the error is explicit and the root is not created.
func TestM28AbsentRecordLeavesHostConfiguration(t *testing.T) {
	natives := m28Sidecars(t)
	root := filepath.Join(t.TempDir(), "unprovisioned")
	env := newRCtlEnv(t)
	process := env.start(m28Options(root))
	process.waitObserved(drivermanager.ObservedRunning)
	for _, id := range m28DriverIDs {
		m28WaitObserved(t, process, id, drivermanager.ObservedRunning)
	}
	code, view := m28Config(t, process, http.MethodGet, nil)
	if code != http.StatusServiceUnavailable || view.Desired != nil || view.Error == nil || view.Error.Code != "persistence_failed" {
		t.Fatalf("GET %d %+v", code, view)
	}
	rows := map[runtimecontrol.DriverID]m28Row{}
	for _, id := range portalConfigDriverIDs {
		rows[id] = m28Row{nil, true, "error", "persistence_failed"}
	}
	m28RequireRows(t, view, rows)
	for id, count := range natives.counts() {
		if count != [2]int32{1, 1} {
			t.Fatalf("host-enabled %s constructed/started %v; want once each", id, count)
		}
	}
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unprovisioned root was created: %v", err)
	}
}

// TestM28ConfigureNarrowsHostEligibilityOnlyAfterAdoption varies every input
// of the startup application: runtime presence, load outcome, adoption, the
// record selection and host eligibility.
func TestM28ConfigureNarrowsHostEligibilityOnlyAfterAdoption(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		runtime                     *gatewayPortalConfigRuntime
		host, wantEnabled, withheld bool
	}{
		{"no_runtime_host_enabled", nil, true, true, false},
		{"no_runtime_host_disabled", nil, false, false, false},
		{"absent_record", &gatewayPortalConfigRuntime{loadErr: errors.New("absent")}, true, true, false},
		{"failed_load_host_enabled", &gatewayPortalConfigRuntime{failClosed: true}, true, true, true},
		{"failed_load_host_disabled", &gatewayPortalConfigRuntime{failClosed: true}, false, false, false},
		{"unadopted_deselected", &gatewayPortalConfigRuntime{selected: map[runtimecontrol.DriverID]bool{managedSunSpecID: false}}, true, true, false},
		{"adopted_deselected", &gatewayPortalConfigRuntime{adopted: true, selected: map[runtimecontrol.DriverID]bool{managedSunSpecID: false}}, true, false, false},
		{"adopted_selected", &gatewayPortalConfigRuntime{adopted: true, selected: map[runtimecontrol.DriverID]bool{managedSunSpecID: true}}, true, true, false},
		{"adopted_selected_host_disabled", &gatewayPortalConfigRuntime{adopted: true, selected: map[runtimecontrol.DriverID]bool{managedSunSpecID: true}}, false, false, false},
		{"adopted_without_entry", &gatewayPortalConfigRuntime{adopted: true, selected: map[runtimecontrol.DriverID]bool{}}, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.runtime != nil {
				tc.runtime.applied = map[runtimecontrol.DriverID]portalConfigApplication{}
			}
			enabled, err := tc.runtime.configure(managedSunSpecID, tc.host)
			if enabled != tc.wantEnabled || (err != nil) != tc.withheld {
				t.Fatalf("configure = %t, %v; want %t, withheld %t", enabled, err, tc.wantEnabled, tc.withheld)
			}
			if tc.withheld {
				var coded interface {
					ReasonCode() drivermanager.ReasonCode
				}
				if !errors.Is(err, errPortalConfigWithheld) || !errors.As(err, &coded) || coded.ReasonCode() != drivermanager.ReasonConfigInvalid {
					t.Fatalf("withholding error %v; want CONFIG_INVALID", err)
				}
			}
			if tc.runtime != nil {
				got := tc.runtime.applied[managedSunSpecID]
				if got != (portalConfigApplication{host: tc.host, enabled: tc.wantEnabled, withheld: tc.withheld}) {
					t.Fatalf("recorded application %+v", got)
				}
			}
		})
	}
}

// TestM28DriverStatesNeverClaimUnstartedDriversEffective covers every rule of
// the driver rows and every observed state of a configured-enabled driver.
func TestM28DriverStatesNeverClaimUnstartedDriversEffective(t *testing.T) {
	id := managedSunSpecID
	record := func(revision string, desired bool) *portalconfig.Record {
		return &portalconfig.Record{Format: portalconfig.Format, Revision: revision, Drivers: []portalconfig.Driver{{ID: string(id), Enabled: desired}}}
	}
	running := runtimecontrol.DriverStatus{DriverID: id, Enabled: true, DesiredState: runtimecontrol.DesiredRunning, ObservedState: drivermanager.ObservedRunning}
	disabled := runtimecontrol.DriverStatus{DriverID: id, DesiredState: runtimecontrol.DesiredRunning, ObservedState: drivermanager.ObservedDisabled, Reason: drivermanager.ReasonConfigDisabled}
	for _, tc := range []struct {
		name        string
		record      *portalconfig.Record
		application *portalConfigApplication
		status      runtimecontrol.DriverStatus
		observed    bool
		loadErr     error
		want        m28Row
	}{
		{"no_record", nil, nil, running, true, &portalconfig.Error{Code: "unsupported_format"}, m28Row{nil, true, "error", "unsupported_format"}},
		{"no_record_unknown_error", nil, nil, running, false, errors.New("private"), m28Row{nil, false, "error", "persistence_failed"}},
		{"not_composed", record("1", true), nil, running, true, nil, m28Row{m28Bool(true), true, "withheld", "evidence_unavailable"}},
		{"withheld", record("1", true), &portalConfigApplication{host: true, enabled: true, withheld: true}, running, true, &portalconfig.Error{Code: "invalid_record"}, m28Row{m28Bool(true), true, "error", "invalid_record"}},
		{"deselected_after_start", record("2", false), &portalConfigApplication{host: true, enabled: true}, running, true, nil, m28Row{m28Bool(false), true, "restart_required", "restart_required"}},
		{"selected_after_start", record("2", true), &portalConfigApplication{host: true}, disabled, true, nil, m28Row{m28Bool(true), false, "restart_required", "restart_required"}},
		{"adopted_host_disabled", record("1", true), &portalConfigApplication{}, disabled, true, nil, m28Row{m28Bool(true), false, "withheld", "unsupported_selection"}},
		{"unadopted_host_disabled", record("0", true), &portalConfigApplication{}, disabled, true, nil, m28Row{m28Bool(true), false, "withheld", "unsupported_selection"}},
		{"unadopted_host_enabled", record("0", false), &portalConfigApplication{host: true, enabled: true}, running, true, nil, m28Row{m28Bool(false), true, "withheld", "record_not_adopted"}},
		{"no_readback", record("1", true), &portalConfigApplication{host: true, enabled: true}, running, false, nil, m28Row{m28Bool(true), false, "withheld", "evidence_unavailable"}},
		{"deselected", record("1", false), &portalConfigApplication{host: true}, disabled, true, nil, m28Row{m28Bool(false), false, "disabled", "not_selected"}},
		{"deselected_inconsistent_readback", record("1", false), &portalConfigApplication{host: true}, running, true, nil, m28Row{m28Bool(false), true, "withheld", "evidence_unavailable"}},
		{"selected_running", record("1", true), &portalConfigApplication{host: true, enabled: true}, running, true, nil, m28Row{m28Bool(true), true, "effective", "running"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := &gatewayPortalConfigRuntime{loadErr: tc.loadErr, applied: map[runtimecontrol.DriverID]portalConfigApplication{}}
			if tc.application != nil {
				runtime.applied[id] = *tc.application
			}
			states := runtime.driverStates(tc.record, func(got runtimecontrol.DriverID) (runtimecontrol.DriverStatus, bool) {
				if tc.record == nil && got != id {
					return runtimecontrol.DriverStatus{}, false
				}
				return tc.status, tc.observed
			})
			want := map[runtimecontrol.DriverID]m28Row{id: tc.want}
			if tc.record == nil {
				for _, other := range portalConfigDriverIDs {
					if other != id {
						want[other] = m28Row{nil, false, "error", tc.want.reason}
					}
				}
			}
			m28RequireRows(t, m28View{State: struct {
				Drivers []portal.ConfigDriverState `json:"drivers"`
			}{states}}, want)
		})
	}

	// A configured-enabled driver is effective only with a RUNNING readback
	// that is enabled and not quarantined.
	runtime := &gatewayPortalConfigRuntime{applied: map[runtimecontrol.DriverID]portalConfigApplication{id: {host: true, enabled: true}}}
	for _, observed := range []drivermanager.ObservedState{drivermanager.ObservedDisabled, drivermanager.ObservedStopped, drivermanager.ObservedStarting, drivermanager.ObservedRunning, drivermanager.ObservedDegraded, drivermanager.ObservedBackoff, drivermanager.ObservedStopping, drivermanager.ObservedFailed} {
		for _, quarantined := range []bool{false, true} {
			for _, enabled := range []bool{false, true} {
				for _, desired := range []runtimecontrol.DesiredState{runtimecontrol.DesiredRunning, runtimecontrol.DesiredStopped} {
					status := runtimecontrol.DriverStatus{DriverID: id, Enabled: enabled, DesiredState: desired, ObservedState: observed, Reason: drivermanager.ReasonProviderUnavailable, SafetyQuarantined: quarantined}
					states := runtime.driverStates(record("1", true), func(runtimecontrol.DriverID) (runtimecontrol.DriverStatus, bool) { return status, true })
					healthy := observed == drivermanager.ObservedRunning && enabled && !quarantined
					got := states[0]
					if got.Effective != healthy || (got.Status == "effective") != healthy {
						t.Fatalf("readback %+v reported effective=%t status=%s reason=%s", status, got.Effective, got.Status, got.Reason)
					}
					switch {
					case !enabled:
						if got.Status != "withheld" || got.Reason != "evidence_unavailable" {
							t.Fatalf("disabled readback for an enabled application: %+v", got)
						}
					case quarantined:
						if got.Status != "error" || got.Reason != "safety_quarantined" {
							t.Fatalf("quarantined readback: %+v", got)
						}
					case observed == drivermanager.ObservedFailed:
						if got.Status != "error" || got.Reason != "provider_unavailable" {
							t.Fatalf("failed readback: %+v", got)
						}
					case healthy:
					case desired == runtimecontrol.DesiredStopped:
						if got.Status != "withheld" || got.Reason != "lifecycle_stopped" {
							t.Fatalf("stopped intent: %+v", got)
						}
					default:
						if got.Status != "pending" || got.Reason != strings.ToLower(string(observed)) {
							t.Fatalf("unstarted readback: %+v", got)
						}
					}
				}
			}
		}
	}
}

// TestM28PortalDriverSetMatchesManagedComposition keeps the editable driver
// set and its host seed aligned with the managed composition.
func TestM28PortalDriverSetMatchesManagedComposition(t *testing.T) {
	original := gatewayManagedSidecarDescriptorsFor
	t.Cleanup(func() { gatewayManagedSidecarDescriptorsFor = original })
	gatewayManagedSidecarDescriptorsFor = func(descriptors []runtimecontrol.Descriptor) []runtimecontrol.Descriptor {
		for i := range descriptors {
			descriptors[i].Adapter = runtimecontrol.NewAdapter(func(context.Context, runtimecontrol.Construction) (*m06Runtime, error) { return &m06Runtime{}, nil })
		}
		return descriptors
	}
	if !sort.SliceIsSorted(portalConfigDriverIDs, func(i, j int) bool { return portalConfigDriverIDs[i] < portalConfigDriverIDs[j] }) {
		t.Fatalf("Portal driver set %v is not bytewise sorted", portalConfigDriverIDs)
	}
	for _, enabled := range []bool{false, true} {
		var args []string
		if enabled {
			args = familyFlagArgs(t, "v104")
		}
		cfg := useGatewayFlags(t, args...)
		cfg.ModbusTCPConfig.Enabled = enabled
		cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled = enabled
		if enabled {
			usePeerFlags(t, peerOnLoopback(t, peerDir(t))...)
		}
		sidecars := prepareManagedSidecars(context.Background(), cfg, nil, rctlGUID, nil, nil)
		composed := []runtimecontrol.DriverID{primaryHeatingDriverID}
		if !portalConfigHostEnabled(cfg, primaryHeatingDriverID) {
			t.Fatal("ebus.primary seed must follow its always-enabled descriptor")
		}
		for _, entry := range sidecars.entries {
			id := entry.descriptor.DriverID
			composed = append(composed, id)
			if got := portalConfigHostEnabled(cfg, id); got != (entry.descriptor.Disposition == runtimecontrol.DispositionEnabled) {
				t.Fatalf("host seed for %s = %t; composed disposition %s", id, got, entry.descriptor.Disposition)
			}
		}
		for _, instance := range sidecars.hostInstances {
			if instance.statusID != peerStatusID {
				continue
			}
			composed = append(composed, instance.statusID)
			if got := portalConfigHostEnabled(cfg, peerStatusID); got != instance.Enabled || got != enabled {
				t.Fatalf("host seed for the peer instance = %t; composed enabled %t", got, instance.Enabled)
			}
		}
		sort.Slice(composed, func(i, j int) bool { return composed[i] < composed[j] })
		want := portalConfigDriverIDs
		if !reflect.DeepEqual(composed, want) {
			t.Fatalf("composed drivers %v; want Portal driver set %v", composed, want)
		}
		instances, refused := configuredFieldbusInstances(declaredFieldbusInstances(flag.CommandLine))
		if len(refused) != 0 || (len(instances) == 1) != enabled {
			t.Fatalf("host instances = %v, refusals = %v, enabled = %t", instances, refused, enabled)
		}
	}
}

// TestM28PassiveObservationAndCacheAreNotPortalOptions: the closed record has no
// passive observation or cache member, and an edit that tries to add one is
// rejected without changing the stored record.
func TestM28PassiveObservationAndCacheAreNotPortalOptions(t *testing.T) {
	var members []string
	var walk func(reflect.Type, string)
	walk = func(typ reflect.Type, prefix string) {
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			name := prefix + strings.Split(field.Tag.Get("json"), ",")[0]
			members = append(members, name)
			inner := field.Type
			if inner.Kind() == reflect.Slice {
				inner = inner.Elem()
			}
			if inner.Kind() == reflect.Struct {
				walk(inner, name+".")
			}
		}
	}
	walk(reflect.TypeOf(portalconfig.Record{}), "")
	want := []string{"format", "revision", "drivers", "drivers.driver_id", "drivers.enabled", "sharing", "sharing.graphql", "sharing.mcp", "adapter_proxy", "output_bindings", "output_bindings.matter"}
	if !reflect.DeepEqual(members, want) {
		t.Fatalf("record members %v; want the closed set %v", members, want)
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.PortalConfigRoot = t.TempDir()
	runtime := openGatewayPortalConfigRuntime(cfg)
	defer func() { _ = runtime.Close() }()
	path := filepath.Join(cfg.PortalConfigRoot, portalConfigRecordFile)
	stored, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	base, err := runtime.store.Read()
	if err != nil {
		t.Fatal(err)
	}
	body := m28Marshal(t, base)
	handler := portal.NewHandler(portal.Options{Config: runtime.callbacks(cfg, nil)})
	for _, edit := range []struct{ old, new string }{
		{`{"format"`, `{"passive_observation":false,"format"`},
		{`{"format"`, `{"cache":false,"format"`},
		{`"sharing":{`, `"sharing":{"passive_observation":false,`},
		{`"output_bindings":{`, `"output_bindings":{"cache":false,`},
	} {
		attempt := bytes.Replace(body, []byte(edit.old), []byte(edit.new), 1)
		if bytes.Equal(attempt, body) {
			t.Fatalf("edit %q did not apply", edit.new)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewReader(attempt)))
		var view m28View
		if err := json.Unmarshal(response.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		if response.Code != http.StatusBadRequest || view.Error == nil || view.Error.Code != "invalid_record" {
			t.Fatalf("PUT with %q: %d %s", edit.new, response.Code, response.Body.String())
		}
		if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, stored) {
			t.Fatalf("rejected edit %q changed the stored record (%v)", edit.new, err)
		}
	}
	if accepted, err := runtime.store.Read(); err != nil || accepted.Revision != "0" {
		t.Fatalf("revision after rejected edits: %+v, %v", accepted, err)
	}
}

// TestM28PartialRecordFailsClosedWithoutRewrite: a record that omits a
// compiled driver does not load, and startup never rewrites or completes it,
// whether the omitted driver is host-enabled or host-disabled.
func TestM28PartialRecordFailsClosedWithoutRewrite(t *testing.T) {
	m28Sidecars(t)
	root := t.TempDir()
	record := m28AdoptedRecord(true)
	record.Revision = "3"
	record.Drivers = record.Drivers[:2]
	path := filepath.Join(root, portalConfigRecordFile)
	if err := os.WriteFile(path, m28Marshal(t, record), 0o600); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(path)
	process := newRCtlEnv(t).start(m28Options(root))
	code, view := m28Config(t, process, http.MethodGet, nil)
	if code != http.StatusBadRequest || view.Error == nil || view.Error.Code != "unsupported_selection" {
		t.Fatalf("GET %d %+v; want the partial record reported as a load error", code, view)
	}
	for _, row := range view.State.Drivers {
		if row.Status != "error" || row.Effective {
			t.Fatalf("driver row %+v; a partial record must withhold drivers", row)
		}
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("partial record was rewritten")
	}
}

// TestM28RetainedStoppedIntentStillPresentsWithheldSidecarsFailed: a
// host-enabled sidecar whose durable intent is STOPPED is failed closed when
// the record did not load, instead of reading as merely stopped.
func TestM28RetainedStoppedIntentStillPresentsWithheldSidecarsFailed(t *testing.T) {
	natives := m28Sidecars(t)
	root := t.TempDir()
	path := filepath.Join(root, portalConfigRecordFile)
	stored := []byte(`{"private_marker":true}`)
	if err := os.WriteFile(path, stored, 0o600); err != nil {
		t.Fatal(err)
	}
	env := newRCtlEnv(t)
	ctx := context.Background()
	manager := runtimestate.New(runtimestate.Options{Path: env.statePath})
	if _, err := manager.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := manager.EagerPersistInstanceGUID(ctx, env.guid, runtimestate.IdentitySourceRuntimeState); err != nil {
		t.Fatal(err)
	}
	configs := []runtimestate.ControlDriverConfig{{DriverID: primaryHeatingDriverID, Enabled: true}}
	for _, id := range m28SidecarIDs {
		configs = append(configs, runtimestate.ControlDriverConfig{DriverID: string(id), Enabled: true})
	}
	if _, err := manager.BootstrapControl(ctx, configs); err != nil {
		t.Fatal(err)
	}
	for _, id := range m28SidecarIDs {
		view, err := manager.ControlDriver(string(id))
		if err != nil {
			t.Fatal(err)
		}
		decideCtx, cancel := context.WithTimeout(ctx, rctlBound)
		_, err = manager.DecideControl(decideCtx, runtimestate.ControlStop, runtimestate.ControlRequest{DriverID: string(id), ExpectedRevision: view.DesiredRevision},
			func(runtimestate.ControlPlanInput) (runtimestate.ControlPlan, *runtimestate.ControlRefusal) {
				return runtimestate.ControlPlan{Current: &runtimestate.ControlTransition{Kind: runtimestate.TransitionStop, Phase: runtimestate.PhasePending}}, nil
			})
		cancel()
		if err != nil {
			t.Fatalf("seed STOP %s = %v", id, err)
		}
		if err := manager.CommitControlWork(ctx, string(id), nil, nil); err != nil {
			t.Fatalf("settle STOP %s = %v", id, err)
		}
	}
	if err := manager.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	process := env.start(m28Options(root))
	for _, id := range m28SidecarIDs {
		status := m28WaitObserved(t, process, id, drivermanager.ObservedFailed)
		if status.DesiredState != runtimecontrol.DesiredStopped {
			t.Fatalf("%s desired %s; want retained STOPPED intent", id, status.DesiredState)
		}
	}
	for id, count := range natives.counts() {
		if count != [2]int32{} {
			t.Fatalf("withheld %s constructed/started %v; want neither", id, count)
		}
	}
	process.stop()
	if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, stored) {
		t.Fatalf("stored record rewritten (%v)", err)
	}
}

// TestM28RegistrationRefusalKeepsPortalWithholdMarker: a host-enabled sidecar
// whose registration is refused while the Portal record did not load keeps
// both errors, so recovery still blocks it and readback presents it failed.
func TestM28RegistrationRefusalKeepsPortalWithholdMarker(t *testing.T) {
	m28Sidecars(t)
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, portalConfigRecordFile), []byte(`{"private_marker":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := ebusgateway.DefaultConfig()
	cfg.PortalConfigRoot = root
	portalConfig := openGatewayPortalConfigRuntime(cfg)
	defer func() { _ = portalConfig.Close() }()
	sidecars := prepareManagedSidecars(context.Background(), cfg, nil, rctlGUID, nil, portalConfig)
	withheld := sidecars.portalWithheld()
	if _, ok := withheld[managedGrowattID]; !ok {
		t.Fatalf("withheld %v; want the refused Growatt registration to keep the Portal marker", withheld)
	}
}

// opr27Runtime opens a Portal configuration runtime over a synthetic store
// with no editable driver; the operator-record section is its only content.
func opr27Runtime(t *testing.T) *gatewayPortalConfigRuntime {
	t.Helper()
	store, err := portalconfig.Open(t.TempDir(), portalconfig.Record{Format: portalconfig.Format, Revision: "0", Drivers: []portalconfig.Driver{}}, portalconfig.Constraints{})
	if err != nil {
		t.Fatal(err)
	}
	runtime := &gatewayPortalConfigRuntime{store: store, applied: map[runtimecontrol.DriverID]portalConfigApplication{}}
	t.Cleanup(func() {
		if err := runtime.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})
	return runtime
}

func opr27Definition(id string) *semreg.DefinitionRef {
	return &semreg.DefinitionRef{Pack: oprPVPack, ID: semreg.DefinitionID(id), Version: "1.0.0"}
}

func opr27Relation(home semreg.AssetID, definition string, from, to semreg.ResourceID) portalconfig.OperatorRecord {
	return portalconfig.OperatorRecord{Form: portalconfig.OperatorFormRelation, Home: string(home), Definition: opr27Definition(definition), From: string(from), To: string(to), BasisClass: string(semreg.RelationConfiguration)}
}

// opr27Set is one record of each form: the array the operator anchored in
// the provider's home asset, the relation from the driver's inverter to it,
// and a pairing of two views of one PV system whose second home no owner has
// declared.
func opr27Set(revision string) portalconfig.OperatorRecordSet {
	return portalconfig.OperatorRecordSet{Format: portalconfig.OperatorRecordsFormat, Revision: revision, Records: []portalconfig.OperatorRecord{
		{Form: portalconfig.OperatorFormAnchor, Home: string(oprHomeAsset), ResourceID: string(oprArray), Kind: "resource.pv_array", Slot: "array-south"},
		opr27Relation(oprDriverAsset, "pv.relation.inverter_array", oprInverter, oprArray),
		{Form: portalconfig.OperatorFormPairing, Kind: "resource.pv_system", Slot: "system-main", Views: []portalconfig.OperatorView{
			{Home: string(oprHomeAsset), ResourceID: "resource:opr:system-a"},
			{Home: "asset:opr-undeclared", ResourceID: "resource:opr:system-b"},
		}},
	}}
}

func opr27States(t *testing.T, callbacks *portal.ConfigOperatorRecords, set portalconfig.OperatorRecordSet) []string {
	t.Helper()
	out := []string{}
	for i, state := range callbacks.States(context.Background(), set) {
		if state.Index != i || state.Form != set.Records[i].Form {
			t.Fatalf("state %d=%+v does not name its record", i, state)
		}
		out = append(out, state.Status+":"+state.Reason)
	}
	return out
}

func opr27Await(t *testing.T, callbacks *portal.ConfigOperatorRecords, set portalconfig.OperatorRecordSet, want []string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !reflect.DeepEqual(opr27States(t, callbacks, set), want) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := opr27States(t, callbacks, set); !reflect.DeepEqual(got, want) {
		t.Fatalf("states=%v, want %v", got, want)
	}
}

// The Portal section feeds the configuration provider through the runtime
// control's hub. Each record shows published, waiting (home asset not
// declared, or starting end not yet published by its owner) or refused with
// the kernel's stable error; a waiting record is published once its owner
// publishes, and a cleared section withdraws what was published.
func TestOperatorRecordRuntimeFeedsThePublisherAndShowsEachStatus(t *testing.T) {
	f := newOprFixture(t)
	runtime := opr27Runtime(t)
	callbacks := runtime.callbacks(ebusgateway.Config{}, &gatewayRuntimeControl{hub: f.hub}).OperatorRecords
	if callbacks == nil || callbacks.Read == nil || callbacks.Replace == nil || callbacks.States == nil {
		t.Fatal("the runtime serves no operator-record section")
	}

	saved, err := callbacks.Replace(context.Background(), opr27Set("0"))
	if err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, saved, []string{"published:", "published:", "waiting:home_not_declared"})
	relation := oprInverterArray(oprArray)
	held, ok := oprRelationIn(f.snapshot(t, oprDriverAsset), relation)
	if !ok || held.BasisClass != semreg.RelationConfiguration || held.Origin.Kind != semreg.OriginOperator {
		t.Fatalf("relation=%+v present=%v, want the configured relation on the driver asset", held, ok)
	}
	home := f.snapshot(t, oprHomeAsset)
	for _, id := range []semreg.ResourceID{oprArray, "resource:opr:system-a"} {
		resource, ok := oprResourceIn(home, id)
		if !ok || resource.State != semreg.ResourceCurrent || resource.Anchor.Basis != semreg.AnchorOperatorSlot || resource.Origin.Kind != semreg.OriginOperator {
			t.Fatalf("resource %s=%+v present=%v, want a current operator-slot resource", id, resource, ok)
		}
	}
	if resource, _ := oprResourceIn(home, oprArray); resource.Anchor.Class != semreg.AnchorFunction || *resource.Anchor.Slot != "array-south" {
		t.Fatalf("array anchor=%+v, want the catalog class and the declared slot", resource.Anchor)
	}

	// A starting end the driver has not published yet keeps the driver
	// asset's records waiting until it does.
	late := saved
	late.Records = append(append([]portalconfig.OperatorRecord{}, saved.Records...), opr27Relation(oprDriverAsset, "pv.relation.inverter_array", oprMissing, oprArray))
	late, err = callbacks.Replace(context.Background(), late)
	if err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, late, []string{"published:", "waiting:starting_end_unresolved", "waiting:home_not_declared", "waiting:starting_end_unresolved"})
	if err := f.publishDriver(t, func(batch *semreg.PublicationBatch, current semreg.Snapshot) {
		resource := current.Resources[0]
		resource.ResourceID = oprMissing
		slot := "inverter-9"
		resource.Anchor.Slot = &slot
		resource.Origin.OriginID = "origin:opr-driver:inverter-9"
		resource.Revision = "1"
		batch.ResourceUpserts = []semreg.Resource{resource}
	}); err != nil {
		t.Fatalf("driver publication of the late resource: %v", err)
	}
	opr27Await(t, callbacks, late, []string{"published:", "published:", "waiting:home_not_declared", "published:"})

	// A record the kernel refuses is shown with the kernel's stable error;
	// the refused set changes nothing that was published.
	refused := late
	refused.Records = append(append([]portalconfig.OperatorRecord{}, late.Records[:3]...), opr27Relation(oprDriverAsset, "pv.relation.system_inverter", oprInverter, oprArraySecond))
	refused, err = callbacks.Replace(context.Background(), refused)
	if err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, refused, []string{"published:", "refused:identity_drift", "waiting:home_not_declared", "refused:identity_drift"})
	if _, ok := oprRelationIn(f.snapshot(t, oprDriverAsset), operatorRelation{Definition: relation.Definition, From: oprMissing, To: oprArray}); !ok {
		t.Fatal("a refused set withdrew a published relation")
	}

	// Clearing the section withdraws the provider's records.
	cleared, err := callbacks.Replace(context.Background(), portalconfig.OperatorRecordSet{Format: portalconfig.OperatorRecordsFormat, Revision: refused.Revision, Records: []portalconfig.OperatorRecord{}})
	if err != nil || len(callbacks.States(context.Background(), cleared)) != 0 {
		t.Fatalf("clear: %+v %v", cleared, err)
	}
	if _, ok := oprRelationIn(f.snapshot(t, oprDriverAsset), relation); ok {
		t.Fatal("the cleared relation is still published")
	}
	if resource, _ := oprResourceIn(f.snapshot(t, oprHomeAsset), oprArray); resource.State != semreg.ResourceWithdrawn {
		t.Fatalf("cleared resource=%+v, want withdrawn", resource)
	}
}

// A section stored before the runtime binds is applied when it binds; a
// runtime without a hub keeps every record waiting and publishes nothing.
func TestOperatorRecordRuntimeAppliesTheStoredSectionWhenBound(t *testing.T) {
	f := newOprFixture(t)
	runtime := opr27Runtime(t)
	unbound := runtime.callbacks(ebusgateway.Config{}, nil).OperatorRecords
	saved, err := unbound.Replace(context.Background(), opr27Set("0"))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"waiting:publisher_unavailable", "waiting:publisher_unavailable", "waiting:publisher_unavailable"}
	if got := opr27States(t, unbound, saved); !reflect.DeepEqual(got, want) {
		t.Fatalf("unbound states=%v, want %v", got, want)
	}
	if info, ok := f.hub.Source(operatorRecordSource); ok && info.Live {
		t.Fatalf("an unbound runtime admitted the configuration source: %+v", info)
	}
	bound := runtime.callbacks(ebusgateway.Config{}, &gatewayRuntimeControl{hub: f.hub}).OperatorRecords
	opr27Await(t, bound, saved, []string{"published:", "published:", "waiting:home_not_declared"})
	// Binding again keeps the one provider and its outcomes.
	again := runtime.callbacks(ebusgateway.Config{}, &gatewayRuntimeControl{hub: f.hub}).OperatorRecords
	opr27Await(t, again, saved, []string{"published:", "published:", "waiting:home_not_declared"})
}

// The audit digest of a home's records follows every record field: two sets
// that differ in one field never share a declaration digest.
func TestOperatorRecordRuntimeAuditFollowsTheDeclaration(t *testing.T) {
	base := opr27Set("0").Records[1]
	seen := map[semreg.Digest]string{portalOperatorAudit(oprDriverAsset, []portalconfig.OperatorRecord{base}).Declaration: "base"}
	for name, edit := range map[string]func(*portalconfig.OperatorRecord){
		"definition": func(r *portalconfig.OperatorRecord) { r.Definition = opr27Definition("pv.relation.system_inverter") },
		"from":       func(r *portalconfig.OperatorRecord) { r.From = string(oprMissing) },
		"to":         func(r *portalconfig.OperatorRecord) { r.To = string(oprArraySecond) },
	} {
		record := base
		record.Definition = opr27Definition(string(base.Definition.ID))
		edit(&record)
		digest := portalOperatorAudit(oprDriverAsset, []portalconfig.OperatorRecord{record}).Declaration
		if previous, ok := seen[digest]; ok {
			t.Fatalf("%s shares the declaration digest of %s", name, previous)
		}
		seen[digest] = name
	}
	if other := portalOperatorAudit(oprHomeAsset, []portalconfig.OperatorRecord{base}).Declaration; seen[other] != "" {
		t.Fatal("the home asset is not part of the declaration digest")
	}
	if (operatorAudit{Declaration: portalOperatorAudit(oprDriverAsset, nil).Declaration}).evidence().Validate() != nil {
		t.Fatal("the audit of an empty home is not valid evidence")
	}
}

// A home declared without the configuration provider waits as not admitted.
// Declarations are static, so later hub events do not retry it: the provider
// is not admitted and withdrawn again after every event of another source.
func TestOperatorRecordRuntimeDoesNotChurnOnAHomeThatDoesNotAdmitTheProvider(t *testing.T) {
	f := newOprFixture(t)
	const closed semreg.AssetID = "asset:opr-closed"
	if _, err := f.hub.Declare(semhub.AssetSpec{AssetID: closed, SourceID: "source:opr-closed", Driver: "driver-opr-closed", Validators: []semreg.PackValidator{pv.New()}, Graph: true}); err != nil {
		t.Fatal(err)
	}
	runtime := opr27Runtime(t)
	callbacks := runtime.callbacks(ebusgateway.Config{}, &gatewayRuntimeControl{hub: f.hub}).OperatorRecords
	set := portalconfig.OperatorRecordSet{Format: portalconfig.OperatorRecordsFormat, Revision: "0", Records: []portalconfig.OperatorRecord{
		{Form: portalconfig.OperatorFormAnchor, Home: string(closed), ResourceID: string(oprArray), Kind: "resource.pv_array", Slot: "array-south"},
	}}
	saved, err := callbacks.Replace(context.Background(), set)
	if err != nil {
		t.Fatal(err)
	}
	opr27Await(t, callbacks, saved, []string{"waiting:home_not_admitted"})
	cursor := f.hub.Cursor()
	for i := 0; i < 3; i++ {
		if err := f.publishDriver(t, func(batch *semreg.PublicationBatch, current semreg.Snapshot) {
			resource := current.Resources[0]
			resource.ResourceID = semreg.ResourceID("resource:opr:inverter-extra-" + string(rune('a'+i)))
			slot := "inverter-extra-" + string(rune('a'+i))
			resource.Anchor.Slot = &slot
			resource.Origin.OriginID = semreg.OriginID("origin:opr-driver:" + slot)
			resource.Revision = "1"
			batch.ResourceUpserts = []semreg.Resource{resource}
		}); err != nil {
			t.Fatalf("driver publication %d: %v", i, err)
		}
	}
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		events, err := f.hub.Since(cursor)
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events {
			if event.Source == operatorRecordSource {
				t.Fatalf("the provider was retried on a home that does not admit it: %+v", event)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	opr27Await(t, callbacks, saved, []string{"waiting:home_not_admitted"})
	if info, ok := f.hub.Source(operatorRecordSource); ok && info.Live {
		t.Fatalf("the provider stayed admitted without a publication: %+v", info)
	}
}

// TestPortalConfigProfileSurface varies every input of the output's view: the
// withheld application and its load code, the shown selection, the applied
// selection, the observation and the observed status.
func TestPortalConfigProfileSurface(t *testing.T) {
	running := runtimecontrol.DriverStatus{Enabled: true, DesiredState: runtimecontrol.DesiredRunning, ObservedState: drivermanager.ObservedRunning}
	change := func(edit func(*runtimecontrol.DriverStatus)) runtimecontrol.DriverStatus {
		status := running
		edit(&status)
		return status
	}
	on := portalConfigApplication{enabled: true}
	for _, tc := range []struct {
		name          string
		application   portalConfigApplication
		desired       bool
		status        runtimecontrol.DriverStatus
		observed      bool
		effective     bool
		state, reason string
	}{
		{name: "running", application: on, desired: true, status: running, observed: true, effective: true, state: "effective", reason: "running"},
		{name: "turned off while running", application: on, status: running, observed: true, effective: true, state: "restart_required", reason: "restart_required"},
		{name: "turned on while off", desired: true, state: "restart_required", reason: "restart_required"},
		{name: "off", state: "disabled", reason: "not_selected"},
		{name: "withheld", application: portalConfigApplication{withheld: true}, desired: true, state: "error", reason: "invalid_record"},
		{name: "not observed", application: on, desired: true, status: running, state: "withheld", reason: "evidence_unavailable"},
		{name: "not enabled", application: on, desired: true, status: change(func(s *runtimecontrol.DriverStatus) { s.Enabled = false }), observed: true, state: "withheld", reason: "evidence_unavailable"},
		{name: "quarantined", application: on, desired: true, status: change(func(s *runtimecontrol.DriverStatus) { s.SafetyQuarantined = true }), observed: true, state: "error", reason: "safety_quarantined"},
		{name: "refused", application: on, desired: true, status: change(func(s *runtimecontrol.DriverStatus) {
			s.ObservedState, s.Reason = drivermanager.ObservedFailed, drivermanager.ReasonConfigInvalid
		}), observed: true, state: "error", reason: "config_invalid"},
		{name: "stopped", application: on, desired: true, status: change(func(s *runtimecontrol.DriverStatus) {
			s.DesiredState, s.ObservedState = runtimecontrol.DesiredStopped, drivermanager.ObservedStopped
		}), observed: true, state: "withheld", reason: "lifecycle_stopped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := portalConfigProfile{application: tc.application}.surface(portalconfig.PlannedSurface{Desired: tc.desired}, tc.status, tc.observed, "invalid_record")
			if got != (portalconfig.PlannedSurface{Desired: tc.desired, Effective: tc.effective, Status: tc.state, Reason: tc.reason}) {
				t.Fatalf("surface = %+v", got)
			}
		})
	}
}
