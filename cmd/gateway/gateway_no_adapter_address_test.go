package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/releasecheck"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// noAddressChildArgv carries the argv of a gateway process that the test
// binary runs through main.
const noAddressChildArgv = "HELIANTHUS_NO_ADAPTER_ADDRESS_ARGV"

const (
	noAddressStartLine = "no adapter address is set (-address is empty): " + string(primaryHeatingDriverID) + " is listed and not started"
	// lostAdapterLine is part of the recovery lines of a driver that tries to
	// reach its adapter.
	lostAdapterLine = string(primaryHeatingDriverID) + ": connection"
	// instanceFlagsFixture holds the flags of one other configured instance;
	// its endpoint is the value of the last one.
	instanceFlagsFixture = "testdata/no_adapter_address_instance_flags.json"
)

type processOutput struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *processOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *processOutput) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

type gatewayChild struct {
	t      *testing.T
	base   string
	output *processOutput
	stop   func()
}

// startGatewayChild starts the gateway process over the state directory and
// waits until its HTTP listener answers.
func startGatewayChild(t *testing.T, dir string, args ...string) *gatewayChild {
	t.Helper()
	listen := h08OfflineAddress(t)
	argv := append([]string{"gateway",
		"-http-addr", listen, "-mdns=false", "-instance-guid", "00000000-0000-4000-8000-000000000001",
		"-runtime-state-path", filepath.Join(dir, "runtime_state.json"),
		"-portal-config-root", dir,
		"-semantic-cache-path", filepath.Join(dir, "semantic_cache.json"),
	}, args...)
	raw, err := json.Marshal(argv)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGatewayWithoutAdapterAddressProcess$")
	command.Env = append(os.Environ(), noAddressChildArgv+"="+string(raw))
	command.Dir = dir
	child := &gatewayChild{t: t, base: "http://" + listen, output: &processOutput{}}
	command.Stdout, command.Stderr = child.output, child.output
	if err := command.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	var once sync.Once
	child.stop = func() {
		once.Do(func() {
			defer cancel()
			if err := command.Process.Signal(os.Interrupt); err != nil {
				t.Errorf("stop gateway: %v\n%s", err, child.output)
			}
			if err := command.Wait(); err != nil {
				t.Errorf("gateway exit: %v\n%s", err, child.output)
			}
		})
	}
	t.Cleanup(child.stop)
	child.await("the HTTP listener", func() bool {
		response, err := http.Get(child.base + "/portal/")
		if err != nil {
			return false
		}
		_ = response.Body.Close()
		return true
	})
	return child
}

func (c *gatewayChild) await(what string, done func() bool) {
	c.t.Helper()
	for deadline := time.Now().Add(processBound); !done(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			c.t.Fatalf("gateway did not reach %s:\n%s", what, c.output)
		}
	}
}

func (c *gatewayChild) request(method, path, body string) (int, string) {
	c.t.Helper()
	request, err := http.NewRequest(method, c.base+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := (&http.Client{Timeout: processBound}).Do(request)
	if err != nil {
		c.t.Fatalf("%s %s: %v\n%s", method, path, err, c.output)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return response.StatusCode, string(data)
}

// drivers reads the runtime driver list by driver id.
func (c *gatewayChild) drivers() map[string]rctlWireDriver {
	c.t.Helper()
	status, body := c.request(http.MethodPost, "/mcp", rctlRPCBody("tools/call", rctlCallParams(mcp.RuntimeControlListTool, `{}`)))
	if status != http.StatusOK {
		c.t.Fatalf("/mcp = %d %s", status, body)
	}
	result, rpcErr := rctlDecodeRPC(c.t, []byte(body))
	if rpcErr != nil {
		c.t.Fatalf("/mcp runtime list: %+v", rpcErr)
	}
	tool := rctlDecodeTool(c.t, result)
	var list rctlWireList
	if tool.isError || json.Unmarshal(tool.data, &list) != nil {
		c.t.Fatalf("/mcp runtime list = %s", body)
	}
	drivers := make(map[string]rctlWireDriver, len(list.Drivers))
	for _, entry := range list.Drivers {
		drivers[entry.DriverID] = entry
	}
	return drivers
}

type portalDriverRow struct {
	DriverID  string `json:"driver_id"`
	Desired   *bool  `json:"desired"`
	Effective bool   `json:"effective"`
	Status    string `json:"status"`
	Reason    string `json:"reason"`
}

// portalRow reads one driver row of the Portal configuration view.
func (c *gatewayChild) portalRow(id string) portalDriverRow {
	c.t.Helper()
	status, body := c.request(http.MethodGet, "/portal/api/v1/config", "")
	var view struct {
		State struct {
			Drivers []portalDriverRow `json:"drivers"`
		} `json:"state"`
	}
	if status != http.StatusOK || json.Unmarshal([]byte(body), &view) != nil {
		c.t.Fatalf("Portal configuration = %d %s", status, body)
	}
	for _, row := range view.State.Drivers {
		if row.DriverID == id {
			return row
		}
	}
	c.t.Fatalf("Portal configuration has no row %s: %s", id, body)
	return portalDriverRow{}
}

// countingAdapter is a loopback listener that counts the connections a gateway
// opens to it and closes each one.
func countingAdapter(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	accepted := new(atomic.Int32)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = conn.Close()
		}
	}()
	return listener.Addr().String(), accepted
}

// stopDriver records the STOP of an operator. While the decision path is busy
// with a start attempt, the answer is retriable and the STOP is sent again.
func (c *gatewayChild) stopDriver(entry rctlWireDriver) {
	c.t.Helper()
	c.await("an accepted STOP of "+entry.DriverID, func() bool {
		current := c.drivers()[entry.DriverID]
		arguments := fmt.Sprintf(`{"DriverID":%q,"ExpectedRevision":%q}`, current.DriverID, current.DesiredRevision)
		_, body := c.request(http.MethodPost, "/mcp", rctlRPCBody("tools/call", rctlCallParams(mcp.RuntimeControlStopTool, arguments)))
		result, rpcErr := rctlDecodeRPC(c.t, []byte(body))
		if rpcErr != nil {
			c.t.Fatalf("STOP %s: %s", entry.DriverID, body)
		}
		tool := rctlDecodeTool(c.t, result)
		if tool.isError && !strings.Contains(body, "TRANSITION_BUSY") {
			c.t.Fatalf("STOP %s: %s", entry.DriverID, body)
		}
		return !tool.isError
	})
}

func requireNoAdapter(t *testing.T, gateway *gatewayChild) {
	t.Helper()
	for path, probe := range map[string]struct{ method, body, want string }{
		"/portal/": {http.MethodGet, "", "<html"},
		"/graphql": {http.MethodPost, `{"query":"{__typename}"}`, `"__typename"`},
		"/mcp":     {http.MethodPost, rctlRPCBody("tools/list", `{}`), mcp.RuntimeControlListTool},
	} {
		if status, body := gateway.request(probe.method, path, probe.body); status != http.StatusOK || !strings.Contains(body, probe.want) {
			t.Errorf("%s = %d %.200s", path, status, body)
		}
	}
	drivers := gateway.drivers()
	for _, id := range []string{string(primaryHeatingDriverID), string(heatingStatusID)} {
		entry, listed := drivers[id]
		if !listed || entry.Enabled || entry.ObservedState != "DISABLED" || entry.Reason != string(reasonAddressNotSet) {
			t.Errorf("driver list %s = %+v (listed %v); want not started, %s", id, entry, listed, reasonAddressNotSet)
		}
	}
	row := gateway.portalRow(string(primaryHeatingDriverID))
	if row.Desired == nil || !*row.Desired || row.Effective || row.Status != "disabled" || row.Reason != portalReasonAddressNotSet {
		t.Errorf("Portal row = %+v; want the saved selection, not effective, disabled/%s", row, portalReasonAddressNotSet)
	}
}

func requireOneStartMessage(t *testing.T, gateway *gatewayChild) {
	t.Helper()
	output := gateway.output.String()
	if got := strings.Count(output, noAddressStartLine); got != 1 {
		t.Errorf("start message written %d times; want once:\n%s", got, output)
	}
	for _, unwanted := range []string{lostAdapterLine, "driver not running at startup", "capabilities.responder", gatewaycore.DefaultConfig().TransportConfig.Address} {
		if strings.Contains(output, unwanted) {
			t.Errorf("output holds %q:\n%s", unwanted, output)
		}
	}
}

// The gateway process that has no adapter address serves its surfaces and every
// other configured device, and does not start the heating instance.
func TestGatewayWithoutAdapterAddressProcess(t *testing.T) {
	if raw := os.Getenv(noAddressChildArgv); raw != "" {
		if err := json.Unmarshal([]byte(raw), &os.Args); err != nil {
			t.Fatal(err)
		}
		startGatewayReleaseChecker = func(*releasecheck.Checker, context.Context) {}
		main()
		return
	}

	// Alone, and with the proxy listener and the direct adapter transport
	// that would start a listener beside a configured adapter.
	t.Run("no other device", func(t *testing.T) {
		gateway := startGatewayChild(t, t.TempDir(), "-address", "")
		requireNoAdapter(t, gateway)
		gateway.stop()
		requireOneStartMessage(t, gateway)
	})
	t.Run("no proxy listener", func(t *testing.T) {
		proxy := h08OfflineAddress(t)
		gateway := startGatewayChild(t, t.TempDir(), "-address=", "-transport=adapter-direct", "-proxy-listen", proxy)
		requireNoAdapter(t, gateway)
		if conn, err := net.DialTimeout("tcp4", proxy, time.Second); err == nil {
			_ = conn.Close()
			t.Error("the proxy listener for adapter clients is open")
		}
		gateway.stop()
		requireOneStartMessage(t, gateway)
	})
	// The runtime list reports the instance where no lifecycle records can be
	// kept.
	t.Run("state directory unavailable", func(t *testing.T) {
		dir := t.TempDir()
		blocker := filepath.Join(dir, "blocked")
		if err := os.WriteFile(blocker, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		gateway := startGatewayChild(t, dir, "-address", "", "-runtime-state-path", filepath.Join(blocker, "runtime_state.json"))
		requireNoAdapter(t, gateway)
		gateway.stop()
		requireOneStartMessage(t, gateway)
	})
	t.Run("another configured instance", func(t *testing.T) {
		data, err := os.ReadFile(instanceFlagsFixture)
		if err != nil {
			t.Fatal(err)
		}
		var flags []string
		if err := json.Unmarshal(data, &flags); err != nil {
			t.Fatal(err)
		}
		peer := h08ServePeer(t, "127.0.0.1:0")
		args := append([]string{"-address", ""}, append(flags, peer.endpoint())...)
		gateway := startGatewayChild(t, t.TempDir(), args...)
		gateway.await("the other instance running", func() bool {
			return gateway.drivers()[string(managedSunSpecID)].ObservedState == "RUNNING"
		})
		if peer.accepted.Load() == 0 {
			t.Error("the other instance opened no connection")
		}
		if row := gateway.portalRow(string(managedSunSpecID)); !row.Effective || row.Status != "effective" || row.Reason != "running" {
			t.Errorf("Portal row of the other instance = %+v", row)
		}
		requireNoAdapter(t, gateway)
		gateway.stop()
		requireOneStartMessage(t, gateway)
	})

	// An adapter that does not answer is retried, and it is still started
	// after a first start that had no address. A later STOP of an operator
	// stays, also over a start without an address.
	t.Run("adapter set later", func(t *testing.T) {
		dir := t.TempDir()
		withoutAddress := func() {
			gateway := startGatewayChild(t, dir, "-address", "")
			requireNoAdapter(t, gateway)
			gateway.stop()
		}
		address, accepted := countingAdapter(t)
		withAddress := func() (*gatewayChild, rctlWireDriver) {
			gateway := startGatewayChild(t, dir, "-network", "tcp", "-address", address)
			return gateway, gateway.drivers()[string(primaryHeatingDriverID)]
		}
		withoutAddress()

		second, _ := withAddress()
		second.await("a second connection attempt", func() bool { return accepted.Load() >= 2 })
		entry := second.drivers()[string(primaryHeatingDriverID)]
		if !entry.Enabled || entry.DesiredState != "RUNNING" || entry.Reason == string(reasonAddressNotSet) {
			t.Fatalf("configured adapter = %+v; want enabled and desired RUNNING", entry)
		}
		second.stopDriver(entry)
		second.stop()
		if strings.Contains(second.output.String(), noAddressStartLine) {
			t.Errorf("configured adapter reports no address:\n%s", second.output)
		}

		withoutAddress()
		third, entry := withAddress()
		if !entry.Enabled || entry.DesiredState != "STOPPED" {
			t.Errorf("after the STOP of an operator = %+v; want desired STOPPED", entry)
		}
		third.stop()
	})
}

// restoreProbe runs at the restore step of the host start.
type restoreProbe func()

func (probe restoreProbe) Restore(context.Context, *runtimecontrol.RecoveryMaterial) error {
	probe()
	return nil
}

func (probe restoreProbe) RestoreEmpty(context.Context) error {
	probe()
	return nil
}

func (restoreProbe) Secure(context.Context, runtimecontrol.DriverID, runtimecontrol.Transition) (*runtimecontrol.RecoveryMaterial, error) {
	return nil, nil
}

// A start that is interrupted on either side of the lifecycle records still
// starts the instance at a later start with an address.
func TestNeverStartedHeatingSurvivesInterruption(t *testing.T) {
	previous := activeHeatingFactory
	t.Cleanup(func() { activeHeatingFactory = previous })

	cfg := gatewaycore.DefaultConfig()
	cfg.TransportConfig.Network = "unix"
	cfg.TransportConfig.Address = filepath.Join(t.TempDir(), "absent.sock")
	unset := cfg
	unset.TransportConfig.Address, unset.HeatingAdapterUnset = "", true

	open := func(t *testing.T, ctx context.Context, statePath string) *gatewayHost {
		t.Helper()
		opened, err := openGatewayHost(ctx, statePath, []gatewayHostInstance{heatingHostInstance(cfg, true)}, gatewayDriverFactories()...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = opened.Close(context.Background()) })
		if err := opened.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return opened
	}
	desired := func(t *testing.T, opened *gatewayHost) life.DesiredState {
		t.Helper()
		status, err := opened.site.Snapshot(heatingRef)
		if err != nil {
			t.Fatal(err)
		}
		return status.DesiredState
	}
	// firstStart starts the shell without an address. atRecords runs where the
	// host has its first lifecycle records and has not finished its start.
	firstStart := func(t *testing.T, statePath string, atRecords func()) {
		t.Helper()
		// Each process has its own factory.
		activeHeatingFactory = newOwningHeatingFactory()
		defer func() { activeHeatingFactory = newOwningHeatingFactory() }()
		config := unset
		config.RuntimeStatePath = statePath
		sidecars := &managedSidecars{hostInstances: []gatewayHostInstance{heatingHostInstance(unset, false)}}
		shell := &gatewayProcessShell{ctx: context.Background(), cfg: &config, sidecars: sidecars, runtimeStateMgr: runtimestate.New(runtimestate.Options{Path: statePath})}
		recovery := newOwnedStartupRecovery(restoreProbe(atRecords), sidecars)
		if err := shell.acquireSemRegHost(recovery); err != nil {
			t.Fatal(err)
		}
		if err := shell.runShutdown(nil); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("after the first records", func(t *testing.T) {
		statePath := filepath.Join(t.TempDir(), "runtime_state.json")
		probed := false
		firstStart(t, statePath, func() {
			probed = true
			// What a process that ends here leaves behind.
			if _, err := os.Stat(filepath.Join(filepath.Dir(statePath), "lifecycle", "runtime-control.json")); err != nil {
				t.Errorf("lifecycle records: %v", err)
			}
			if _, err := os.Stat(filepath.Join(filepath.Dir(statePath), neverStartedNote)); err != nil {
				t.Errorf("lifecycle records without the never-started note: %v", err)
			}
		})
		if !probed {
			t.Fatal("the start never reached its restore step")
		}
		opened := open(t, context.Background(), statePath)
		if err := startNeverStartedHeating(context.Background(), opened); err != nil {
			t.Fatal(err)
		}
		if got := desired(t, opened); got != life.DesiredRunning {
			t.Fatalf("desired = %s, want RUNNING", got)
		}
	})
	t.Run("before the first START is accepted", func(t *testing.T) {
		statePath := filepath.Join(t.TempDir(), "runtime_state.json")
		firstStart(t, statePath, func() {})
		cancelled, cancel := context.WithCancel(context.Background())
		cancel()
		opened := open(t, context.Background(), statePath)
		if err := startNeverStartedHeating(cancelled, opened); err != nil {
			t.Fatal(err)
		}
		if got := desired(t, opened); got != life.DesiredStopped {
			t.Fatalf("desired after the interrupted START = %s, want STOPPED", got)
		}
		if err := opened.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		opened = open(t, context.Background(), statePath)
		if err := startNeverStartedHeating(context.Background(), opened); err != nil {
			t.Fatal(err)
		}
		if got := desired(t, opened); got != life.DesiredRunning {
			t.Fatalf("desired at the next start = %s, want RUNNING", got)
		}
	})

	t.Run("cannot write the first note", func(t *testing.T) {
		dir := t.TempDir()
		statePath := filepath.Join(dir, "runtime_state.json")
		blocker := filepath.Join(dir, neverStartedNote)
		if err := os.Mkdir(blocker, 0o700); err != nil {
			t.Fatal(err)
		}
		firstStart(t, statePath, func() {
			if _, err := os.Stat(filepath.Join(dir, "lifecycle", "runtime-control.json")); err != nil {
				t.Fatalf("lifecycle records: %v", err)
			}
		})
		if err := os.Rename(blocker, filepath.Join(dir, "previous-blocker")); err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		opened := open(t, ctx, statePath)
		if err := startNeverStartedHeating(ctx, opened); err != nil {
			t.Fatal(err)
		}
		if got := desired(t, opened); got != life.DesiredRunning {
			t.Fatalf("desired after the note write failed = %s, want RUNNING", got)
		}
	})

	t.Run("both note paths blocked", func(t *testing.T) {
		dir := t.TempDir()
		statePath := filepath.Join(dir, "runtime_state.json")
		dirs := neverStartedNoteDirs(dir)
		if err := os.Mkdir(dirs[1], 0o700); err != nil {
			t.Fatal(err)
		}
		for _, path := range dirs {
			if err := os.Mkdir(filepath.Join(path, neverStartedNote), 0o700); err != nil {
				t.Fatal(err)
			}
		}
		firstStart(t, statePath, func() {
			t.Error("lifecycle registration ran without a durable note")
		})
		if _, err := os.Stat(filepath.Join(dirs[1], "runtime-control.json")); !os.IsNotExist(err) {
			t.Fatalf("lifecycle records without a durable note: stat error = %v", err)
		}
		ctx := context.Background()
		opened := open(t, ctx, statePath)
		if got := desired(t, opened); got != life.DesiredRunning {
			t.Fatalf("configured adapter after the failed notes = %s, want RUNNING", got)
		}
	})

	t.Run("cannot bind the pending note before admitting decisions", func(t *testing.T) {
		dir := t.TempDir()
		statePath := filepath.Join(dir, "runtime_state.json")
		firstStart(t, statePath, func() {})
		ctx := context.Background()
		opened := open(t, ctx, statePath)
		status, err := opened.site.Snapshot(heatingRef)
		if err != nil {
			t.Fatal(err)
		}
		bound := fmt.Sprintf("%s.%d", filepath.Join(dir, neverStartedNote), status.DesiredRevision)
		if err := os.Mkdir(bound, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := opened.Close(ctx); err != nil {
			t.Fatal(err)
		}
		activeHeatingFactory = newOwningHeatingFactory()
		config := cfg
		config.RuntimeStatePath = statePath
		shell := &gatewayProcessShell{ctx: ctx, cfg: &config, sidecars: &managedSidecars{
			hostInstances: []gatewayHostInstance{heatingHostInstance(cfg, true)},
		}}
		defer func() { _ = shell.runShutdown(nil) }()
		if err := shell.acquireSemRegHost(nil); err == nil || !strings.Contains(err.Error(), "bind unstarted note") {
			t.Fatalf("host startup error = %v, want the pending note bind failure before serving decisions", err)
		}
	})

	t.Run("reuse the fallback after an interrupted boot", func(t *testing.T) {
		dir := t.TempDir()
		note := filepath.Join(dir, neverStartedNote)
		if err := os.Mkdir(note, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := noteNeverStartedHeating(dir); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(note, filepath.Join(dir, "previous-blocker")); err != nil {
			t.Fatal(err)
		}
		firstStart(t, filepath.Join(dir, "runtime_state.json"), func() {
			if _, err := os.Stat(note); !os.IsNotExist(err) {
				t.Errorf("a second pending note was created: stat error = %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "lifecycle", neverStartedNote)); err != nil {
				t.Errorf("fallback note: %v", err)
			}
		})
	})

	t.Run("START accepted before note cleanup", func(t *testing.T) {
		statePath := filepath.Join(t.TempDir(), "runtime_state.json")
		firstStart(t, statePath, func() {})
		ctx, finish := context.WithTimeout(context.Background(), 10*time.Second)
		defer finish()
		opened := open(t, ctx, statePath)
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if err := startNeverStartedHeating(cancelled, opened); err != nil {
			t.Fatal(err)
		}

		// Commit START through the same lifecycle API without cleaning up the
		// note, as if the gateway were interrupted just after acceptance.
		decide := func(method life.Method) life.DesiredView {
			t.Helper()
			status, err := opened.site.Snapshot(heatingRef)
			if err != nil {
				t.Fatal(err)
			}
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				view, err := opened.site.SetDesired(ctx, heatingRef, method, status.DesiredRevision)
				if err == nil {
					return view
				}
				// BACKOFF is published before the START's work slot is pruned,
				// and the admitted instance's report is then published under
				// the decision guard. Neither refusal accepts anything, and
				// nothing is published when the guard ends: send the same
				// revision again until it is accepted or the deadline passes.
				var refusal *life.Refusal
				if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy || refusal.Row != 8 ||
					(refusal.Reason != "terminal work slot is being pruned" &&
						refusal.Reason != "previous decision outcome is being resolved") {
					t.Fatalf("%s: %v", method, err)
				}
				select {
				case <-ctx.Done():
					t.Fatalf("%s: %v (last refusal: %v)", method, ctx.Err(), err)
				case <-ticker.C:
				}
			}
		}
		if got := decide(life.MethodStart).DesiredState; got != life.DesiredRunning {
			t.Fatalf("accepted START desired = %s, want RUNNING", got)
		}
		waitForGatewayHostState(t, ctx, opened, heatingRef, life.ObservedBackoff)
		stopped := decide(life.MethodStop)
		if stopped.DesiredState != life.DesiredStopped {
			t.Fatalf("accepted STOP desired = %s, want STOPPED", stopped.DesiredState)
		}
		waitForGatewayHostState(t, ctx, opened, heatingRef, life.ObservedStopped)
		if err := opened.Close(ctx); err != nil {
			t.Fatal(err)
		}
		activeHeatingFactory = newOwningHeatingFactory()
		opened = open(t, ctx, statePath)
		if err := startNeverStartedHeating(ctx, opened); err != nil {
			t.Fatal(err)
		}
		status, err := opened.site.Snapshot(heatingRef)
		if err != nil {
			t.Fatal(err)
		}
		if status.DesiredState != life.DesiredStopped || status.DesiredRevision != stopped.DesiredRevision {
			t.Fatalf("after the operator STOP = %s at revision %d, want STOPPED at revision %d",
				status.DesiredState, status.DesiredRevision, stopped.DesiredRevision)
		}
	})
}

// Only an -address flag that is given and empty leaves the adapter unset.
func TestAdapterAddressFlagPresence(t *testing.T) {
	socket := gatewaycore.DefaultConfig().TransportConfig.Address
	for _, tc := range []struct {
		name    string
		args    []string
		unset   bool
		address string
	}{
		{"flag absent", nil, false, socket},
		{"another flag empty", []string{"-proxy-listen="}, false, socket},
		{"flag empty", []string{"-address", ""}, true, ""},
		{"flag empty after a value", []string{"-address=fixture.invalid:101", "-address="}, true, ""},
		{"flag set", []string{"-address=fixture.invalid:101"}, false, "fixture.invalid:101"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, flags := parseGatewayFlagSet(t, tc.args...)
			applyAdapterAddressPresence(flags, &cfg)
			if cfg.HeatingAdapterUnset != tc.unset || cfg.TransportConfig.Address != tc.address {
				t.Fatalf("unset = %v, address = %q; want %v, %q", cfg.HeatingAdapterUnset, cfg.TransportConfig.Address, tc.unset, tc.address)
			}
			instance := heatingHostInstance(cfg, true)
			var transport heatingTransportOptions
			if err := json.Unmarshal(instance.Transport, &transport); err != nil {
				t.Fatal(err)
			}
			if transport.Address != tc.address {
				t.Fatalf("instance address = %q, want %q", transport.Address, tc.address)
			}

			// The composed instance: an unset adapter plans nothing, so
			// nothing is built that could open a connection.
			previous := activeHeatingFactory
			activeHeatingFactory = newOwningHeatingFactory()
			t.Cleanup(func() { activeHeatingFactory = previous })
			sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), "", nil)
			index := slices.IndexFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool {
				return hostInstanceRef(instance) == heatingRef
			})
			if index < 0 {
				t.Fatal("the heating instance is not listed")
			}
			composed := sidecars.hostInstances[index]
			plans, err := activeHeatingFactory.Plan(driver.Config{
				Instance: composed.Instance, Enabled: composed.Enabled, Transport: composed.Transport, Options: composed.Options,
			})
			if err != nil {
				t.Fatal(err)
			}
			if composed.Enabled == tc.unset || composed.addressUnset != tc.unset || (len(plans) == 0) != tc.unset {
				t.Fatalf("enabled = %v, unset = %v, planned = %d", composed.Enabled, composed.addressUnset, len(plans))
			}
		})
	}
}
