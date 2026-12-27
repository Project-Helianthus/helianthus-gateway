package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol/contractcheck"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	issue1432ID   = managedSunSpecID
	issue1432Name = string(issue1432ID)
	issue1432Roof = issue1432ID + ".roof"
)

// issue1444Lines lists the failure lines the log holds for one driver, each
// from its class on.
func issue1444Lines(text string, id runtimecontrol.DriverID) []string {
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if _, rest, found := strings.Cut(line, "driver failure driver="+string(id)+" "); found {
			lines = append(lines, rest)
		}
	}
	return lines
}

// issue1444Get reads one driver over helianthus_runtime_get, holds the driver
// object to the contract's rule and returns it.
func issue1444Get(t *testing.T, process *rctlProcess, id runtimecontrol.DriverID) map[string]any {
	t.Helper()
	result := process.tool(mcp.RuntimeControlGetTool, `{"DriverID":"`+string(id)+`"}`)
	if result.isError {
		t.Fatalf("get %s: %s %s", id, result.code, result.message)
	}
	value, err := contractcheck.Decode(result.data)
	if err != nil {
		t.Fatal(err)
	}
	object := value.(map[string]any)["driver"]
	if !contractcheck.Driver(object) {
		t.Fatalf("the contract refuses the driver object: %s", result.data)
	}
	t.Logf("helianthus_runtime_get data: %s", result.data)
	return object.(map[string]any)
}

// issue1444Retried waits for a later scheduled attempt that failed with class.
func issue1444Retried(t *testing.T, process *rctlProcess, id runtimecontrol.DriverID, class drivermanager.FailureClass, after int) int {
	t.Helper()
	var attempt int
	m06Wait(t, func() bool {
		status, err := process.lifecycle.Get(id)
		attempt = status.NextAttempt
		return err == nil && status.ObservedState == drivermanager.ObservedBackoff && status.LastFailureClass == class && attempt > after
	})
	return attempt
}

// An endpoint that refuses the connection is in BACKOFF with its cause, the
// log states each cause once however often the host retries it, and the driver
// runs without any decision of the gateway when the endpoint answers.
func TestIssue1444UnreachableEndpointShowsItsCauseAndRecoversByItself(t *testing.T) {
	h08FakeSiblings(t)
	output := h08CaptureLog(t)
	offline := h08OfflineAddress(t)
	pacing := h08Pacing()
	pacing.BackoffFloor, pacing.BackoffCeiling = time.Second, 5*time.Second
	process := newRCtlEnv(t).start(rctlProcessOptions{mcp: true, config: func(cfg *ebusgateway.Config) {
		cfg.ModbusTCPConfig = h08V2(ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: "tcp://" + offline, Pacing: pacing})
	}})
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{issue1432ID: drivermanager.ObservedBackoff})
	first := h08Status(t, process, issue1432ID)
	attempt := issue1444Retried(t, process, issue1432ID, drivermanager.FailureDialFailed, 1)

	recovery, _ := issue1444Get(t, process, issue1432ID)["recovery"].(map[string]any)
	if recovery["last_failure_class"] != "DIAL_FAILED" || recovery["last_failure_cause"] != "the connection was refused" {
		t.Fatalf("recovery = %v", recovery)
	}
	want := []string{`class=DIAL_FAILED cause="the connection was refused"`}
	expect := func() {
		t.Helper()
		m06Wait(t, func() bool { return len(issue1444Lines(output(), issue1432ID)) >= len(want) })
		if got := issue1444Lines(output(), issue1432ID); !slices.Equal(got, want) {
			t.Fatalf("failure lines = %q; want %q", got, want)
		}
	}
	expect()

	// The endpoint now takes the connection and closes it: one new line.
	listener, err := net.Listen("tcp4", offline)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	attempt = issue1444Retried(t, process, issue1432ID, drivermanager.FailureTransportClosed, attempt)
	want = append(want, `class=TRANSPORT_CLOSED cause="the device closed the connection"`)
	expect()
	attempt = issue1444Retried(t, process, issue1432ID, drivermanager.FailureTransportClosed, attempt)
	expect()

	// The first cause returns, which is a change again.
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	issue1444Retried(t, process, issue1432ID, drivermanager.FailureDialFailed, attempt)
	want = append(want, want[0])
	expect()

	h08ServePeer(t, offline)
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{issue1432ID: drivermanager.ObservedRunning})
	running := h08Status(t, process, issue1432ID)
	if running.DesiredRevision != first.DesiredRevision || running.DesiredState != runtimecontrol.DesiredRunning {
		t.Fatalf("recovery needed a decision: %+v -> %+v", first, running)
	}
	object := issue1444Get(t, process, issue1432ID)
	if object["recovery"] != nil || object["failure"] != nil {
		t.Fatalf("running driver = %v", object)
	}
	expect()
	process.stop()
	if strings.Contains(output(), offline) {
		t.Fatalf("the endpoint reached the log:\n%s", output())
	}
}

// issue1444Factory is a synthetic driver whose start fails for good.
type issue1444Factory struct{ gatewayHostTestFactory }

func (issue1444Factory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return issue1444Instance{}, nil
}

type issue1444Instance struct{ gatewayHostTestInstance }

func (issue1444Instance) Start(context.Context, driver.Session) error { return issue1444Failure{} }

type issue1444Failure struct{}

func (issue1444Failure) Error() string { return "synthetic start failure" }

func (issue1444Failure) FailureDetail() driver.FailureDetail {
	return driver.FailureDetail{Class: driver.FailureDialFailed, Cause: "the connection to 192.0.2.7:502 was refused"}
}

// A driver in FAILED shows class and cause in the runtime tools, in the Portal
// driver row and in the log, without the address the driver named.
func TestIssue1444FailedDriverShowsItsCause(t *testing.T) {
	h08FakeSiblings(t)
	output := h08CaptureLog(t)
	previous := activeProfileDriver
	t.Cleanup(func() { activeProfileDriver = previous })
	instance := gatewayHostInstance{Kind: "synthetic", Instance: "primary", Enabled: true}
	activeProfileDriver = &profileDriver{factory: issue1444Factory{gatewayHostTestFactory{kind: "synthetic"}}, instance: instance}
	id := declaredHostStatusID(hostInstanceRef(instance))
	process := newRCtlEnv(t).start(rctlProcessOptions{mcp: true})
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{id: drivermanager.ObservedFailed})

	object := issue1444Get(t, process, id)
	failure, _ := object["failure"].(map[string]any)
	cause, _ := failure["cause"].(string)
	if failure["class"] != "DIAL_FAILED" || cause != "the connection to <redacted> was refused" || object["recovery"] != nil {
		t.Fatalf("driver = %v", object)
	}
	code, view := m28Config(t, process, http.MethodGet, nil)
	if code != http.StatusOK {
		t.Fatalf("Portal configuration GET = %d, %+v", code, view)
	}
	state := issue1444PortalRow(t, view, id)
	row, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(row), `"failure":{"class":"DIAL_FAILED","cause":"the connection to \u003credacted\u003e was refused"}`) {
		t.Fatalf("Portal driver row = %s", row)
	}
	want := []string{`class=DIAL_FAILED cause="the connection to <redacted> was refused"`}
	m06Wait(t, func() bool { return len(issue1444Lines(output(), id)) > 0 })
	if got := issue1444Lines(output(), id); !slices.Equal(got, want) {
		t.Fatalf("failure lines = %q; want %q", got, want)
	}
	process.stop()
}

func issue1444PortalRow(t *testing.T, view m28View, id runtimecontrol.DriverID) portal.ConfigDriverState {
	t.Helper()
	if view.Desired == nil {
		t.Fatalf("Portal configuration GET has no desired record: %+v", view)
	}
	if slices.ContainsFunc(view.Desired.Drivers, func(driver portalconfig.Driver) bool { return driver.ID == string(id) }) {
		t.Fatalf("%s appeared in the editable driver record", id)
	}
	for _, row := range view.State.Drivers {
		if row.DriverID == string(id) {
			if row.Desired != nil || row.Effective {
				t.Fatalf("Portal diagnostic row = %+v", row)
			}
			return row
		}
	}
	t.Fatalf("Portal configuration GET has no row for %s: %+v", id, view.State.Drivers)
	return portal.ConfigDriverState{}
}

func TestIssue1444UnreachableNamedEndpointShowsItsCauseInPortal(t *testing.T) {
	h08FakeSiblings(t)
	fixture := issue1444ReadFixture(t)
	endpoint := "tcp://" + h08OfflineAddress(t)
	var configured ebusgateway.Config
	process := newRCtlEnv(t).start(rctlProcessOptions{mcp: true, config: func(cfg *ebusgateway.Config) {
		fixture.configure(t, cfg, endpoint)
		configured = *cfg
	}})
	// The gateway assigns the ID from its family table: read it from the record
	// the same composition forms.
	records := h08HostRecords(prepareManagedSidecars(context.Background(), configured, newTestSemanticHub(t), rctlGUID, nil, nil))
	if len(records) != 1 {
		t.Fatalf("configured endpoint records = %+v", records)
	}
	id := records[0].statusID
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{id: drivermanager.ObservedBackoff})

	recovery, _ := issue1444Get(t, process, id)["recovery"].(map[string]any)
	const wantClass, wantCause = "DIAL_FAILED", "the connection was refused"
	if recovery["last_failure_class"] != wantClass || recovery["last_failure_cause"] != wantCause {
		t.Fatalf("MCP recovery = %v", recovery)
	}
	code, view := m28Config(t, process, http.MethodGet, nil)
	if code != http.StatusOK {
		t.Fatalf("Portal configuration GET = %d, %+v", code, view)
	}
	row := issue1444PortalRow(t, view, id)
	if row.Failure != nil || row.Recovery == nil ||
		row.Recovery.LastFailureClass != wantClass || row.Recovery.LastFailureCause != wantCause ||
		row.Recovery.Attempt < 1 || row.Recovery.NextAttemptAt == "" {
		t.Fatalf("Portal diagnostic row = %+v, recovery = %+v", row, row.Recovery)
	}
	process.stop()
}

func TestIssue1444NamedEndpointShowsItsCauseInPortal(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.PortalConfigRoot = t.TempDir()
	fixture := issue1444ReadFixture(t)
	fixture.configure(t, &cfg, "tcp://192.0.2.7:502")
	ctx := context.Background()
	runtime := openGatewayPortalConfigRuntime(cfg)
	t.Cleanup(func() { _ = runtime.Close() })
	sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), rctlGUID, nil, runtime)
	records := h08HostRecords(sidecars)
	if len(records) != 1 {
		t.Fatalf("configured endpoint records = %+v", records)
	}
	id := records[0].statusID
	host, err := openGatewayHost(ctx, filepath.Join(cfg.PortalConfigRoot, "runtime_state.json"), records,
		issue1444Factory{gatewayHostTestFactory{kind: driver.DriverKind(records[0].Kind)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Close(ctx) })
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	ref := hostInstanceRef(records[0])
	m06Wait(t, func() bool {
		status, err := host.site.Snapshot(ref)
		return err == nil && status.ObservedState == life.ObservedFailed
	})

	service := newRuntimeCatalogSidecar(t, primaryHeatingDriverID, false)
	control := &gatewayRuntimeControl{service: service}
	read := func(runtime *gatewayPortalConfigRuntime, cfg ebusgateway.Config, code int) m28View {
		t.Helper()
		runtime.primaryInstance = host.bindPrimaryInstanceView(primaryHeatingDriverID, heatingStatusID, service)
		mux := http.NewServeMux()
		registerHTTPPortalRoutes(mux, "/portal", portal.Options{Config: runtime.callbacks(cfg, control)}, nil)
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/portal/api/v1/config", nil))
		var view m28View
		if err := json.Unmarshal(response.Body.Bytes(), &view); err != nil || response.Code != code {
			t.Fatalf("Portal configuration GET = %d, want %d, %s, %v", response.Code, code, response.Body, err)
		}
		return view
	}
	check := func(row portal.ConfigDriverState) {
		t.Helper()
		want := portal.ConfigDriverFailure{Class: "DIAL_FAILED", Cause: "the connection to <redacted> was refused"}
		if row.Desired != nil || row.Effective || row.Status != "error" || row.Recovery != nil || row.Failure == nil || *row.Failure != want {
			t.Fatalf("Portal diagnostic row = %+v, failure = %+v", row, row.Failure)
		}
	}
	check(issue1444PortalRow(t, read(runtime, cfg, http.StatusOK), id))

	cfg.PortalConfigRoot = filepath.Join(cfg.PortalConfigRoot, "unprovisioned")
	unavailable := openGatewayPortalConfigRuntime(cfg)
	t.Cleanup(func() { _ = unavailable.Close() })
	view := read(unavailable, cfg, http.StatusServiceUnavailable)
	if view.Desired != nil || view.Error == nil || view.Error.Code != "persistence_failed" {
		t.Fatalf("unavailable Portal configuration = %+v", view)
	}
	for _, row := range view.State.Drivers {
		if row.DriverID == string(id) {
			check(row)
			return
		}
	}
	t.Fatalf("Portal configuration GET has no row for %s", id)
}

// The log follows one failure per driver: its class and its text. Each case
// states what the next status adds to the log.
func TestIssue1444FailureLogStatesEachChangeOnce(t *testing.T) {
	output := h08CaptureLog(t)
	follower := &driverFailureLog{logged: map[runtimecontrol.DriverID]runtimecontrol.FailureView{}}
	status := func(id runtimecontrol.DriverID, state drivermanager.ObservedState, class drivermanager.FailureClass, cause string) runtimecontrol.DriverStatus {
		s := runtimecontrol.DriverStatus{DriverID: id, ObservedState: state, LastFailureClass: class, LastFailureCause: cause}
		if state == drivermanager.ObservedBackoff {
			s.NextAttempt, s.NextAttemptUTC = 1, time.Unix(100, 0)
		}
		return s
	}
	const one, two = runtimecontrol.DriverID("one"), runtimecontrol.DriverID("two")
	backoff := status(one, drivermanager.ObservedBackoff, drivermanager.FailureTimeout, "first")
	step := func(name string, s runtimecontrol.DriverStatus, added int) {
		t.Helper()
		count := func() int { return strings.Count(output(), "driver failure ") }
		before := count()
		follower.observe(s)
		if got := count() - before; got != added {
			t.Fatalf("%s: added %d lines, want %d:\n%s", name, got, added, output())
		}
	}
	step("first failure", backoff, 1)
	step("the same failure", backoff, 0)
	step("another driver", status(two, drivermanager.ObservedBackoff, drivermanager.FailureTimeout, "first"), 1)
	step("another class", status(one, drivermanager.ObservedBackoff, drivermanager.FailureOther, "first"), 1)
	step("another cause", status(one, drivermanager.ObservedBackoff, drivermanager.FailureOther, "second"), 1)
	step("starting between retries", status(one, drivermanager.ObservedStarting, "", ""), 0)
	step("stopping", status(one, drivermanager.ObservedStopping, "", ""), 0)
	step("the same cause in FAILED", status(one, drivermanager.ObservedFailed, drivermanager.FailureOther, "second"), 0)
	for _, ended := range []drivermanager.ObservedState{
		drivermanager.ObservedRunning, drivermanager.ObservedDegraded, drivermanager.ObservedStopped, drivermanager.ObservedDisabled,
	} {
		step("ended "+string(ended), status(one, ended, "", ""), 0)
		step("back after "+string(ended), status(one, drivermanager.ObservedFailed, drivermanager.FailureOther, "second"), 1)
	}
	step("no detail in BACKOFF", status("three", drivermanager.ObservedBackoff, "", ""), 0)
	step("no detail in FAILED", status("three", drivermanager.ObservedFailed, "", ""), 0)
}

// issue1444ServeReplies answers every request of the recorded set and any other
// with the standard exception for an address outside the map.
func issue1444ServeReplies(t *testing.T, replies map[string][]byte, requests *atomic.Int64) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				header := make([]byte, 7)
				for {
					if _, err := io.ReadFull(conn, header); err != nil {
						return
					}
					request := make([]byte, int(binary.BigEndian.Uint16(header[4:6]))-1)
					if _, err := io.ReadFull(conn, request); err != nil {
						return
					}
					requests.Add(1)
					response, known := replies[string(header[6:7])+string(request)]
					if !known {
						response = []byte{request[0] | 0x80, 2}
					}
					binary.BigEndian.PutUint16(header[4:6], uint16(1+len(response)))
					if _, err := conn.Write(append(slices.Clone(header), response...)); err != nil {
						return
					}
				}
			}()
		}
	}()
	return listener.Addr().String()
}

type issue1444Fixture struct {
	Document struct {
		Contract  string           `json:"contract"`
		Endpoints []map[string]any `json:"endpoints"`
	} `json:"document"`
	Replies []struct {
		Unit     byte   `json:"unit"`
		Request  string `json:"request"`
		Response string `json:"response"`
	} `json:"replies"`
}

func issue1444ReadFixture(t *testing.T) issue1444Fixture {
	t.Helper()
	raw, err := os.ReadFile("testdata/address_only_replay.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture issue1444Fixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func (fixture issue1444Fixture) configure(t *testing.T, cfg *ebusgateway.Config, endpoint string) {
	t.Helper()
	if len(fixture.Document.Endpoints) != 1 {
		t.Fatalf("want one endpoint, got %v", fixture.Document.Endpoints)
	}
	record := fixture.Document.Endpoints[0]
	if len(record) != 4 || record["label"] == nil || record["family"] == nil || record["units"] == nil || record["endpoint"] != "ADDRESS" {
		t.Fatalf("the record names more than label, family, address and units: %v", fixture.Document.Endpoints)
	}
	record["endpoint"] = endpoint
	document, err := json.Marshal(fixture.Document)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "endpoints.json")
	if err := os.WriteFile(path, document, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := resolveModbusEndpointsDocument(&cfg.ModbusTCPConfig, path, false); err != nil {
		t.Fatal(err)
	}
}

// One endpoint record that names only its label, family, address and units
// publishes inverter, battery and meter values and the relation from the system
// to the inverter in the shared graph.
func TestIssue1444AddressAlonePublishesInverterBatteryAndMeter(t *testing.T) {
	fixture := issue1444ReadFixture(t)
	replies := map[string][]byte{}
	for _, reply := range fixture.Replies {
		request, requestErr := hex.DecodeString(reply.Request)
		response, responseErr := hex.DecodeString(reply.Response)
		if requestErr != nil || responseErr != nil {
			t.Fatal(requestErr, responseErr)
		}
		replies[string([]byte{reply.Unit})+string(request)] = response
	}
	var requests atomic.Int64
	cfg := ebusgateway.DefaultConfig()
	fixture.configure(t, &cfg, "tcp://"+issue1444ServeReplies(t, replies, &requests))

	// The first read cycle runs inside the start, at the device's request
	// rhythm: about 50 seconds here, past the host's default of 30.
	ctx, cancel := context.WithTimeout(context.Background(), 18*rctlBound)
	defer cancel()
	open := func() *gatewayHost {
		t.Helper()
		sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), rctlGUID, nil, nil)
		host, err := openGatewayHost(ctx, t.TempDir()+"/runtime_state.json", h08HostRecords(sidecars), gatewayDriverFactories()...)
		if err != nil {
			t.Fatal(err)
		}
		if err := host.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return host
	}

	// Shutdown does not wait for a first read that is still running.
	interrupted := open()
	m06Wait(t, func() bool { return requests.Load() > 2 })
	closing, done := context.WithTimeout(ctx, rctlBound)
	defer done()
	if err := interrupted.Close(closing); err != nil {
		t.Fatalf("close during the first read: %v", err)
	}

	host := open()
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	tree := host.site.Tree()
	// Keys name a component by the kind it belongs to and its slot.
	want := map[string]string{
		"inverter pv.ac.aggregate_active_power":   "51e2 unit.watt",
		"battery_pack storage.state.soc":          "6e-1 unit.ratio",
		"battery_pack storage.pack.voltage":       "512e0 unit.volt",
		"meter/phase_a infrastructure.ac.voltage": "23001e-2 unit.volt",
		"meter/phase_a infrastructure.ac.current": "114e-1 unit.ampere",
	}
	var values map[string]string
	var relations []string
	read := func() bool {
		values, relations = map[string]string{}, nil
		cut, err := tree.SemanticInput(driver.Filter{}).Capture(ctx, driver.Filter{})
		if err != nil {
			return false
		}
		for _, snapshot := range cut.Snapshots {
			kinds, resources := map[semreg.ResourceID]string{}, map[semreg.ResourceID]string{}
			for _, resource := range snapshot.Resources {
				kinds[resource.ResourceID] = strings.TrimPrefix(string(resource.Kind), "resource.")
			}
			for _, resource := range snapshot.Resources {
				resources[resource.ResourceID] = kinds[resource.ResourceID]
				if parent, slot := resource.Anchor.Parent, resource.Anchor.Slot; parent != nil && slot != nil {
					resources[resource.ResourceID] = kinds[*parent] + "/" + *slot
				}
			}
			for _, fact := range snapshot.Facts {
				if len(fact.Key.Dimensions) == 0 || fact.Key.Dimensions[0].Value.Text == nil {
					continue
				}
				key := resources[semreg.ResourceID(*fact.Key.Dimensions[0].Value.Text)] + " " + string(fact.Key.FactID)
				for _, candidate := range fact.Candidates {
					if candidate.Value != nil && candidate.Value.Quantity != nil {
						quantity := candidate.Value.Quantity
						values[key] = quantity.Number.Coefficient + "e" + strconv.FormatInt(int64(quantity.Number.Exponent10), 10) + " " + string(quantity.Unit)
					}
				}
			}
			for _, relation := range snapshot.Relations {
				relations = append(relations, string(relation.Definition.ID)+" "+resources[relation.From]+" > "+resources[relation.To])
			}
		}
		for key := range want {
			if values[key] == "" {
				return false
			}
		}
		return slices.Contains(relations, "pv.relation.system_inverter pv_system > inverter")
	}
	for !read() {
		select {
		case <-ctx.Done():
			t.Fatalf("values %v\nrelations %v", values, relations)
		case <-time.After(100 * time.Millisecond):
		}
	}
	for key, value := range want {
		if value != "" && values[key] != value {
			t.Errorf("%s = %q, want %q", key, values[key], value)
		}
	}
}

// A failed START is superseded by a later generation of its epoch or by the
// epoch of a later decision; every other variation of the correlation, and a
// START that has not completed or did not fail, is refused.
func TestIssue1432SupersedesFailedVariesEveryField(t *testing.T) {
	failed := runtimecontrol.LifecycleCorrelation{DriverID: issue1432ID, SourceID: "source:fixture", Epoch: "epoch:fixture-1", Generation: 2, Sequence: 3}
	sidecar := func(done, failedStart bool) *managedSidecar {
		s := &managedSidecar{key: failed, started: make(chan struct{})}
		if done {
			close(s.started)
		}
		if failedStart {
			s.startErr = errors.New("synthetic failed start")
		}
		return s
	}
	cases := []struct {
		name   string
		mutate func(*runtimecontrol.LifecycleCorrelation)
		want   bool
	}{
		{"later generation, same epoch", func(c *runtimecontrol.LifecycleCorrelation) { c.Generation = 3 }, true},
		{"same generation, same epoch", func(*runtimecontrol.LifecycleCorrelation) {}, false},
		{"earlier generation, same epoch", func(c *runtimecontrol.LifecycleCorrelation) { c.Generation = 1 }, false},
		{"new epoch, later sequence", func(c *runtimecontrol.LifecycleCorrelation) {
			c.Epoch, c.Generation, c.Sequence = "epoch:fixture-2", 1, 4
		}, true},
		{"new epoch, same sequence", func(c *runtimecontrol.LifecycleCorrelation) { c.Epoch, c.Generation = "epoch:fixture-2", 1 }, false},
		{"new epoch, earlier sequence", func(c *runtimecontrol.LifecycleCorrelation) {
			c.Epoch, c.Generation, c.Sequence = "epoch:fixture-2", 1, 2
		}, false},
		{"other driver", func(c *runtimecontrol.LifecycleCorrelation) { c.DriverID, c.Generation = managedGrowattID, 3 }, false},
		{"other source", func(c *runtimecontrol.LifecycleCorrelation) { c.SourceID, c.Generation = "source:other", 3 }, false},
	}
	for _, tc := range cases {
		c := failed
		tc.mutate(&c)
		if got := sidecar(true, true).supersedesFailedLocked(c); got != tc.want {
			t.Fatalf("%s: supersedes=%v, want %v", tc.name, got, tc.want)
		}
		if tc.want {
			if sidecar(false, true).supersedesFailedLocked(c) {
				t.Fatalf("%s: superseded a START still in flight", tc.name)
			}
			if sidecar(true, false).supersedesFailedLocked(c) {
				t.Fatalf("%s: superseded a START that succeeded", tc.name)
			}
		}
	}
}

type issue1432RetirementRuntime struct {
	m06Runtime
	stopErr     error
	quarantined bool
	binds       int
}

func (r *issue1432RetirementRuntime) Stop(context.Context) error { return r.stopErr }
func (r *issue1432RetirementRuntime) SafetyQuarantined() bool    { return r.quarantined }
func (r *issue1432RetirementRuntime) BindLifecycle(runtimecontrol.LifecycleCorrelation) error {
	r.binds++
	return nil
}

func TestIssue1432FailedRetirementRefusesSuccessor(t *testing.T) {
	for _, quarantined := range []bool{false, true} {
		name := "stop error"
		if quarantined {
			name = "quarantined"
		}
		t.Run(name, func(t *testing.T) {
			native := &issue1432RetirementRuntime{quarantined: quarantined}
			if !quarantined {
				native.stopErr = errors.New("synthetic close failure")
			}
			runtime := &managedSidecarRuntime{Runtime: native}
			manager, err := drivermanager.New(drivermanager.Config{Drivers: []drivermanager.DriverConfig{{ID: string(issue1432ID), Enabled: true, Runtime: runtime}}})
			if err != nil {
				t.Fatal(err)
			}
			predecessor := runtimecontrol.LifecycleCorrelation{DriverID: issue1432ID, SourceID: "source:fixture", Epoch: "epoch:failed", Generation: 1, Sequence: 1}
			done := make(chan struct{})
			close(done)
			sidecar := &managedSidecar{descriptor: runtimecontrol.Descriptor{DriverID: issue1432ID, Sources: []runtimecontrol.SourceID{predecessor.SourceID}}, runtime: runtime, manager: manager, key: predecessor, started: done, startErr: errors.New("synthetic start failure")}
			successor := predecessor
			successor.Epoch, successor.Sequence = "epoch:retry", 2
			err = sidecar.Start(context.Background(), successor)
			var failure *managedSidecarStartError
			if !errors.As(err, &failure) || failure.ReasonCode() != drivermanager.ReasonCloseUnconfirmed {
				t.Fatalf("unproven retirement error = %v, want a close failure", err)
			}
			if native.binds != 0 || native.starts.Load() != 0 || sidecar.key != predecessor || sidecar.started != done || sidecar.retired[sidecarGenerationKey(predecessor)] {
				t.Fatal("unproven predecessor was retired or successor was admitted")
			}
		})
	}
}
