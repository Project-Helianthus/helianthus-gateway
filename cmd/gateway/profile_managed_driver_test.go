//go:build !nomatter

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const profileTestKind driver.DriverKind = "family.profile"

var errProfileTestStart = errors.New("synthetic start failure")

// profileTestFactory binds two options of its own, as a profile driver does.
// Its plan claims the store directory; its first start fails.
type profileTestFactory struct {
	gatewayHostTestFactory
	planned []driver.Config
	events  chan string
	starts  int
}

func (f *profileTestFactory) bindFlags(fs *flag.FlagSet) func() (bool, driver.Config) {
	enabled := fs.Bool("family-enabled", false, "")
	store := fs.String("family-store", "", "")
	return func() (bool, driver.Config) {
		options, _ := json.Marshal(map[string]string{"store": *store})
		return *enabled, driver.Config{Instance: "bridge-one", Enabled: *enabled, Transport: json.RawMessage(`{"line":"one"}`), Options: options}
	}
}

func (f *profileTestFactory) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	f.planned = append(f.planned, config)
	var options struct{ Store string }
	if err := json.Unmarshal(config.Options, &options); err != nil {
		return nil, err
	}
	if !config.Enabled {
		return nil, nil
	}
	if options.Store == "" {
		return nil, errors.New("synthetic store is not set")
	}
	return []driver.InstancePlan{{Driver: f.kind, Instance: driver.InstanceKey(config.Instance), Transports: []driver.TransportClaim{{
		Provider: "synthetic.store", ConfigKey: options.Store, AccessDomain: "filesystem", Share: driver.ShareExclusive,
	}}}}, nil
}

func (f *profileTestFactory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return &profileTestInstance{factory: f}, nil
}

type profileTestInstance struct {
	gatewayHostTestInstance
	factory *profileTestFactory
}

func (i *profileTestInstance) Start(context.Context, driver.Session) error {
	i.factory.starts++
	i.factory.events <- "start"
	if i.factory.starts == 1 {
		return errProfileTestStart
	}
	return nil
}

func (i *profileTestInstance) Stop(ctx context.Context) driver.CloseReport {
	i.factory.events <- "stop"
	return i.gatewayHostTestInstance.Stop(ctx)
}

// runProfileTest parses args with the factory's own options bound beside the
// gateway flags and runs inspect as the gateway lifecycle.
func runProfileTest(t *testing.T, factory *profileTestFactory, inspect func(*managedSidecars), args ...string) {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	configured := factory.bindFlags(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	previous := flag.CommandLine
	flag.CommandLine = fs
	defer func() { flag.CommandLine = previous }()
	result := errors.New("lifecycle result")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	calls := 0
	err := runWithProfileDriver(ctx, cfg, factory, configured, func(got context.Context, _ ebusgateway.Config) error {
		calls++
		if got != ctx {
			t.Error("the profile replaced the lifecycle context")
		}
		inspect(prepareManagedSidecars(got, cfg, newTestSemanticHub(t), "", nil, nil))
		return result
	})
	if calls != 1 || !errors.Is(err, result) {
		t.Fatalf("lifecycle calls = %d, result = %v", calls, err)
	}
	if activeProfileDriver != nil || len(gatewayDriverFactories()) != 3 {
		t.Fatal("the profile driver stayed registered after the lifecycle")
	}
}

func newProfileTestFactory() *profileTestFactory {
	return &profileTestFactory{gatewayHostTestFactory: gatewayHostTestFactory{kind: profileTestKind}, events: make(chan string, 16)}
}

func TestProfileDriverLifecycleUnderTheHost(t *testing.T) {
	factory := newProfileTestFactory()
	store := filepath.Join(t.TempDir(), "store")
	ref := life.Ref{Driver: profileTestKind, Instance: "bridge-one"}
	runProfileTest(t, factory, func(sidecars *managedSidecars) {
		factories := gatewayDriverFactories()
		if len(factories) != 4 || factories[3] != driver.Factory(factory) {
			t.Fatalf("registered factories = %d, want the profile driver last of four", len(factories))
		}
		index := slices.IndexFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool { return hostInstanceRef(instance) == ref })
		if index < 0 || sidecars.hostInstances[index].statusID != declaredHostStatusID(ref) {
			t.Fatalf("host instances = %+v, want %s with its status", sidecars.hostInstances, ref)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), sidecars.hostInstances, factories...)
		if err != nil {
			t.Fatal(err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = host.Close(context.Background())
			}
		}()
		planned := factory.planned[len(factory.planned)-1]
		if planned.Instance != "bridge-one" || !planned.Enabled || !bytes.Equal(planned.Transport, []byte(`{"line":"one"}`)) ||
			!bytes.Equal(planned.Options, []byte(`{"store":"`+store+`"}`)) {
			t.Fatalf("the host planned %+v, want the parsed options", planned)
		}
		if got := enabledHostRefs(host); !slices.Equal(got, []string{ref.String()}) || len(host.Unmatched()) != 0 {
			t.Fatalf("enabled plan = %v, unmatched = %v", got, host.Unmatched())
		}
		if err := host.Start(ctx); err != nil {
			t.Fatal(err)
		}
		waitProfileTestStart(t, ctx, factory)
		status := waitForGatewayHostState(t, ctx, host, ref, life.ObservedFailed)
		for _, step := range []struct {
			method life.Method
			want   life.ObservedState
		}{
			{life.MethodRestart, life.ObservedRunning}, // recovery from the failed start
			{life.MethodRestart, life.ObservedRunning},
			{life.MethodStop, life.ObservedStopped},
			{life.MethodStart, life.ObservedRunning},
		} {
			starts := factory.starts
			requestProfileTestState(t, ctx, host, ref, step.method, status.DesiredRevision)
			if step.want == life.ObservedRunning {
				waitProfileTestStart(t, ctx, factory)
			}
			status = waitForGatewayHostState(t, ctx, host, ref, step.want)
			if step.want == life.ObservedRunning && factory.starts != starts+1 {
				t.Fatalf("%s started the driver %d times, want once", step.method, factory.starts-starts)
			}
		}
		if err := host.Close(ctx); err != nil {
			t.Fatal(err)
		}
		closed = true
		close(factory.events)
		last := ""
		for event := range factory.events {
			last = event
		}
		if last != "stop" {
			t.Fatalf("last driver event = %q, want the host to stop the driver on close", last)
		}
	}, "-family-enabled", "-family-store", store)
}

// requestProfileTestState repeats a decision only while the host reports the
// previous transition as still busy.
func requestProfileTestState(t *testing.T, ctx context.Context, host *gatewayHost, ref life.Ref, method life.Method, revision life.DesiredRevision) {
	t.Helper()
	for {
		_, err := host.site.SetDesired(ctx, ref, method, revision)
		if err == nil {
			return
		}
		var refusal *life.Refusal
		if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy {
			t.Fatalf("%s: %v", method, err)
		}
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatalf("%s stayed busy: %v", method, err)
		}
	}
}

// waitProfileTestStart consumes driver events up to the next start.
func waitProfileTestStart(t *testing.T, ctx context.Context, factory *profileTestFactory) {
	t.Helper()
	for {
		select {
		case event := <-factory.events:
			if event == "start" {
				return
			}
		case <-ctx.Done():
			t.Fatal("the driver did not start")
		}
	}
}

func TestProfileDriverRefusedOptionsKeepTheGateway(t *testing.T) {
	factory := newProfileTestFactory()
	runProfileTest(t, factory, func(sidecars *managedSidecars) {
		assertHostConfigurationRefusal(t, sidecars, string(profileTestKind), "bridge-one")
		host := openPlannedHostForTest(t, sidecars.hostInstances, gatewayDriverFactories()...)
		if got := enabledHostRefs(host); len(got) != 0 {
			t.Fatalf("enabled plan = %v, want none", got)
		}
	}, "-family-enabled")
}

func TestProfileDriverDisabledIsNotRegistered(t *testing.T) {
	factory := newProfileTestFactory()
	runProfileTest(t, factory, func(sidecars *managedSidecars) {
		if len(gatewayDriverFactories()) != 3 || len(factory.planned) != 0 {
			t.Fatal("the disabled profile driver reached the host")
		}
		if slices.ContainsFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool { return instance.Kind == string(profileTestKind) }) {
			t.Fatal("the disabled profile driver has a host instance")
		}
	}, "-family-store", "unused")
}

// TestProfileDriverStartupSelection varies the record's presence, revision,
// stored selection and loadability, each with the flag on and off.
func TestProfileDriverStartupSelection(t *testing.T) {
	stored := func(revision string, selected bool) []byte {
		record := m28AdoptedRecord(true)
		record.Revision, record.OutputBindings = revision, portalConfigOutputs(selected)
		return m28Marshal(t, record)
	}
	follow := func(flagValue bool) bool { return flagValue }
	always := func(bool) bool { return true }
	never := func(bool) bool { return false }
	for _, tc := range []struct {
		name     string
		record   []byte // nil: nothing is stored under an unprovisioned root
		want     func(bool) bool
		withheld bool
	}{
		{name: "no record", want: follow},
		{name: "revision 0 stored off", record: stored("0", false), want: follow},
		{name: "revision 0 stored on", record: stored("0", true), want: follow},
		{name: "saved on", record: stored("1", true), want: always},
		{name: "saved off", record: stored("1", false), want: never},
		{name: "did not load", record: []byte(`{"private_marker":true}`), want: never, withheld: true},
	} {
		for _, flagValue := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/flag %t", tc.name, flagValue), func(t *testing.T) {
				cfg := ebusgateway.DefaultConfig()
				cfg.PortalConfigRoot = filepath.Join(t.TempDir(), "unprovisioned")
				if tc.record != nil {
					cfg.PortalConfigRoot = t.TempDir()
					if err := os.WriteFile(filepath.Join(cfg.PortalConfigRoot, portalConfigRecordFile), tc.record, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				portalRuntime := openGatewayPortalConfigRuntime(cfg)
				defer func() { _ = portalRuntime.Close() }()
				factory := newProfileTestFactory()
				configured := profileTestConfigured(flagValue, filepath.Join(t.TempDir(), "store"))
				want := tc.want(flagValue)
				if err := runWithProfileDriver(t.Context(), cfg, factory, configured, func(ctx context.Context, _ ebusgateway.Config) error {
					sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), "", nil, portalRuntime)
					factories := gatewayDriverFactories()
					declared := slices.ContainsFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool {
						return instance.Kind == string(profileTestKind) && instance.Enabled
					})
					if registered := slices.Contains(factories, driver.Factory(factory)); registered != want || declared != want {
						t.Fatalf("registered = %t, declared = %t, want %t", registered, declared, want)
					}
					if got := portalRuntime.profile.application; got != (portalConfigApplication{host: flagValue, enabled: want, withheld: tc.withheld}) {
						t.Fatalf("recorded application %+v", got)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func profileTestConfigured(flagValue bool, store string) func() (bool, driver.Config) {
	return func() (bool, driver.Config) {
		options, _ := json.Marshal(map[string]string{"store": store})
		return flagValue, driver.Config{Instance: "bridge-one", Enabled: flagValue, Options: options}
	}
}

// profileProcess is one gateway process with the profile driver, served by the
// production Portal configuration route.
type profileProcess struct {
	*rctlProcess
	factory *profileTestFactory
	id      runtimecontrol.DriverID
}

// startProfileProcess starts the process as the enabled profile does: the
// lifecycle runs inside runWithProfileDriver. M2M GraphQL is not configured.
func startProfileProcess(t *testing.T, env *rctlEnv, root string, flagValue bool) profileProcess {
	t.Helper()
	factory := newProfileTestFactory()
	factory.starts = 1 // No synthetic start failure.
	configured := profileTestConfigured(flagValue, filepath.Join(filepath.Dir(env.statePath), "store"))
	process := env.start(rctlProcessOptions{
		mcp: true,
		config: func(c *ebusgateway.Config) {
			c.PortalConfigRoot = root
			// The primary instance stays on the fixture's in-memory plain
			// connection; these tests use no adapter endpoint.
			c.TransportConfig.Address, c.ScanOnStart = "192.0.2.1:9999", false
			if !c.M2MGraphQL.Disabled() {
				t.Fatal("the fixture configures M2M GraphQL")
			}
		},
		run: func(ctx context.Context, cfg ebusgateway.Config) error {
			return runWithProfileDriver(ctx, cfg, factory, configured, run)
		},
	})
	return profileProcess{rctlProcess: process, factory: factory, id: declaredHostStatusID(life.Ref{Driver: profileTestKind, Instance: "bridge-one"})}
}

// running waits for the declared host instance, read by its status id.
func (p profileProcess) running() runtimecontrol.DriverStatus {
	p.env.t.Helper()
	waitProfileTestStart(p.env.t, p.env.t.Context(), p.factory)
	return m28WaitObserved(p.env.t, p.rctlProcess, p.id, drivermanager.ObservedRunning)
}

// absent requires that the process neither declares nor started the driver.
func (p profileProcess) absent() {
	t := p.env.t
	t.Helper()
	if status, err := p.lifecycle.Get(p.id); err == nil {
		t.Fatalf("the driver that is off has a status: %+v", status)
	}
	if len(p.factory.events) != 0 || len(p.factory.planned) != 0 {
		t.Fatalf("the driver that is off was planned %d times with %d events", len(p.factory.planned), len(p.factory.events))
	}
}

// unchanged requires the running instance to be in the state it was in, with
// no further driver call.
func (p profileProcess) unchanged(before runtimecontrol.DriverStatus) {
	t := p.env.t
	t.Helper()
	after, err := p.lifecycle.Get(p.id)
	if err != nil || after.ObservedState != before.ObservedState || after.DesiredState != before.DesiredState || after.DesiredRevision != before.DesiredRevision {
		t.Fatalf("instance changed from %+v to %+v (%v)", before, after, err)
	}
	if len(p.factory.events) != 0 {
		t.Fatalf("a saved choice called the driver: %s", <-p.factory.events)
	}
}

type profileView struct {
	Desired *portalconfig.Record      `json:"desired"`
	Error   *portalconfig.Error       `json:"error"`
	Plan    portalconfig.ListenerPlan `json:"listener_plan"`
	State   struct {
		Output map[string]portalconfig.PlannedSurface `json:"output_bindings"`
	} `json:"state"`
}

func (p profileProcess) config(method string, record *portalconfig.Record, wantCode int) profileView {
	t := p.env.t
	t.Helper()
	var body []byte
	if record != nil {
		body = m28Marshal(t, *record)
	}
	request, err := http.NewRequest(method, strings.TrimSuffix(p.mcpURL, "/mcp")+"/portal/api/v1/config", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	response, err := rctlHTTPClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var view profileView
	if err := json.NewDecoder(response.Body).Decode(&view); err != nil || response.StatusCode != wantCode {
		t.Fatalf("%s config: status %d, %+v, %v", method, response.StatusCode, view, err)
	}
	return view
}

func (p profileProcess) get() profileView {
	p.env.t.Helper()
	return p.config(http.MethodGet, nil, http.StatusOK)
}

// choose saves the shown record with the given output selection.
func (p profileProcess) choose(view profileView, selected bool) profileView {
	p.env.t.Helper()
	record := *view.Desired
	record.OutputBindings = portalConfigOutputs(selected)
	return p.config(http.MethodPut, &record, http.StatusOK)
}

func requireProfileOutput(t *testing.T, view profileView, desired, effective bool, status, reason string) {
	t.Helper()
	if view.Desired == nil || (view.Desired.OutputBindings != (portalconfig.Outputs{})) != desired {
		t.Fatalf("shown record %+v, want selection %t", view.Desired, desired)
	}
	if len(view.State.Output) != 1 || len(view.Plan.Surfaces) != 5 {
		t.Fatalf("view = %+v", view)
	}
	for _, got := range view.State.Output {
		if got != view.Plan.Surfaces[4] {
			t.Fatalf("state %+v differs from the listener plan %+v", got, view.Plan.Surfaces[4])
		}
		if got.Desired != desired || got.Effective != effective || got.Status != status || got.Reason != reason {
			t.Fatalf("output = %+v, want desired %t, effective %t, %s/%s", got, desired, effective, status, reason)
		}
	}
}

func storedProfileRecord(t *testing.T, root string) portalconfig.Record {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, portalConfigRecordFile))
	if err != nil {
		t.Fatal(err)
	}
	record, err := portalconfig.Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

// A saved true starts the driver although the flag is off. A changed choice
// waits for the next start, and M2M GraphQL is not needed to save it. A driver
// turned on again runs at that start, and an operator's STOP then stays.
func TestProfileDriverSavedChoiceUnderTheHost(t *testing.T) {
	root := t.TempDir()
	saved := m28AdoptedRecord(true)
	saved.OutputBindings = portalConfigOutputs(true)
	if err := os.WriteFile(filepath.Join(root, portalConfigRecordFile), m28Marshal(t, saved), 0o600); err != nil {
		t.Fatal(err)
	}
	env := newRCtlEnv(t)

	process := startProfileProcess(t, env, root, false)
	before := process.running()
	view := process.get()
	requireProfileOutput(t, view, true, true, "effective", "running")
	view = process.choose(view, false)
	requireProfileOutput(t, view, false, true, "restart_required", "restart_required")
	process.unchanged(before)
	requireProfileOutput(t, process.get(), false, true, "restart_required", "restart_required")
	view = process.choose(view, true)
	requireProfileOutput(t, view, true, true, "effective", "running")
	process.choose(view, false)
	process.unchanged(before)
	process.stop()
	if event := <-process.factory.events; event != "stop" {
		t.Fatalf("shutdown event = %q", event)
	}

	process = startProfileProcess(t, env, root, false)
	view = process.get()
	requireProfileOutput(t, view, false, false, "disabled", "not_selected")
	process.absent()
	requireProfileOutput(t, process.choose(view, true), true, false, "restart_required", "restart_required")
	process.absent()
	process.stop()

	process = startProfileProcess(t, env, root, false)
	running := process.running()
	requireProfileOutput(t, process.get(), true, true, "effective", "running")
	revision := strconv.FormatUint(uint64(running.DesiredRevision), 10)
	if result := process.tool(mcp.RuntimeControlStopTool, rctlMutationArgs(process.id, revision)); result.isError {
		t.Fatalf("STOP: %s %s", result.code, result.message)
	}
	m28WaitObserved(t, process.rctlProcess, process.id, drivermanager.ObservedStopped)
	if event := <-process.factory.events; event != "stop" {
		t.Fatalf("STOP event = %q", event)
	}
	process.stop()

	process = startProfileProcess(t, env, root, false)
	stopped := m28WaitObserved(t, process.rctlProcess, process.id, drivermanager.ObservedStopped)
	requireProfileOutput(t, process.get(), true, false, "withheld", "lifecycle_stopped")
	if len(process.factory.events) != 0 {
		t.Fatal("the stopped instance was started")
	}
	revision = strconv.FormatUint(uint64(stopped.DesiredRevision), 10)
	if result := process.tool(mcp.RuntimeControlStartTool, rctlMutationArgs(process.id, revision)); result.isError {
		t.Fatalf("START: %s %s", result.code, result.message)
	}
	process.running()
	requireProfileOutput(t, process.get(), true, true, "effective", "running")
}

// An installation whose first start had the driver off, without the flag or a
// saved choice, runs it at the start after the choice is turned on.
func TestProfileDriverFirstTurnOnStartsIt(t *testing.T) {
	root := t.TempDir()
	env := newRCtlEnv(t)

	process := startProfileProcess(t, env, root, false)
	view := process.get()
	requireProfileOutput(t, view, false, false, "disabled", "not_selected")
	requireProfileOutput(t, process.choose(view, true), true, false, "restart_required", "restart_required")
	process.absent()
	process.stop()

	process = startProfileProcess(t, env, root, false)
	process.running()
	requireProfileOutput(t, process.get(), true, true, "effective", "running")
}

// On a new installation the view shows the flag's value, so saving another
// setting keeps the driver on.
func TestProfileDriverUnsavedChoiceFollowsTheFlag(t *testing.T) {
	root := t.TempDir()
	env := newRCtlEnv(t)

	process := startProfileProcess(t, env, root, true)
	process.running()
	view := process.get()
	requireProfileOutput(t, view, true, true, "effective", "running")
	if view.Desired.Revision != "0" || storedProfileRecord(t, root).OutputBindings != (portalconfig.Outputs{}) {
		t.Fatalf("a choice was saved before an edit: %+v", view.Desired)
	}
	record := *view.Desired
	record.Sharing.GraphQL = true
	view = process.config(http.MethodPut, &record, http.StatusOK)
	requireProfileOutput(t, view, true, true, "effective", "running")
	if got := storedProfileRecord(t, root); got.Revision != "1" || !got.Sharing.GraphQL || got.OutputBindings == (portalconfig.Outputs{}) {
		t.Fatalf("stored record %+v", got)
	}
	process.stop()

	process = startProfileProcess(t, env, root, false)
	process.running()
	requireProfileOutput(t, process.get(), true, true, "effective", "running")
}

// Turning off only the driver on a new installation with the flag on saves the
// choice, although the stored record already holds the same bytes.
func TestProfileDriverFirstChoiceOffIsSaved(t *testing.T) {
	root := t.TempDir()
	env := newRCtlEnv(t)

	process := startProfileProcess(t, env, root, true)
	before := process.running()
	view := process.choose(process.get(), false)
	requireProfileOutput(t, view, false, true, "restart_required", "restart_required")
	if got := storedProfileRecord(t, root); got.Revision == "0" || got.Revision != view.Desired.Revision || got.OutputBindings != (portalconfig.Outputs{}) {
		t.Fatalf("stored record %+v", got)
	}
	process.unchanged(before)
	process.stop()

	process = startProfileProcess(t, env, root, true)
	requireProfileOutput(t, process.get(), false, false, "disabled", "not_selected")
	process.absent()
}

// A record that did not load keeps the driver off and the view shows the error.
// Without any record the flag decides, and the view still reports the running
// instance.
func TestProfileDriverRecordThatDidNotLoadStaysOff(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		record       []byte
		code         int
	}{
		{name: "did not load", reason: "invalid_record", record: []byte(`{"private_marker":true}`), code: http.StatusBadRequest},
		{name: "no record", reason: "persistence_failed", code: http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "unprovisioned")
			if tc.record != nil {
				root = t.TempDir()
				if err := os.WriteFile(filepath.Join(root, portalConfigRecordFile), tc.record, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			process := startProfileProcess(t, newRCtlEnv(t), root, true)
			running := tc.record == nil
			if running {
				process.running()
			}
			view := process.config(http.MethodGet, nil, tc.code)
			if view.Desired != nil || view.Error == nil || view.Error.Code != tc.reason || len(view.State.Output) != 1 {
				t.Fatalf("view = %+v", view)
			}
			for _, got := range view.State.Output {
				if got.Effective != running || got.Status != "error" || got.Reason != tc.reason {
					t.Fatalf("output = %+v, want effective %t, error/%s", got, running, tc.reason)
				}
			}
			if !running {
				process.absent()
			}
		})
	}
}
