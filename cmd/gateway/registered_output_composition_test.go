package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// peerFlag spells one command line option of the peer driver.
func peerFlag(option string) string { return "-ee" + "bus-" + option }

// usePeerFlags binds a fresh peer driver to the given options, as main binds
// the one of the process to its command line, for the duration of the test.
func usePeerFlags(t *testing.T, options ...string) {
	t.Helper()
	original := activePeer
	t.Cleanup(func() { activePeer = original })
	fs := flag.NewFlagSet("registered-peer", flag.ContinueOnError)
	bound := bindPeerDriver(fs)
	args := make([]string, len(options))
	for i, option := range options {
		args[i] = peerFlag(option)
	}
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	activePeer = bound
}

// peerDir returns a new directory for the state of a peer. Its path is short,
// because the peer opens a unix socket below it, and has no symbolic link,
// because the peer refuses a state root reached through one.
func peerDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "peer")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if dir, err = filepath.EvalSymlinks(dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

// peerOnLoopback returns the options of an enabled peer that listens on the
// loopback interface and keeps its state below dir. Later options override.
func peerOnLoopback(t *testing.T, dir string, later ...string) []string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return append([]string{
		"enabled=true",
		"listen-port=" + strconv.Itoa(port),
		"interfaces=" + peerLoopbackInterface(t),
		"subnets=127.0.0.1/32",
		"state-root=" + filepath.Join(dir, "peer-state"),
	}, later...)
}

// peerAddress is the listener address that the options name.
func peerAddress(t *testing.T, options []string) string {
	t.Helper()
	for _, option := range options {
		if port, ok := strings.CutPrefix(option, "listen-port="); ok {
			return net.JoinHostPort("127.0.0.1", port)
		}
	}
	t.Fatal("the options name no listener port")
	return ""
}

func peerListens(address string) bool {
	connection, err := net.DialTimeout("tcp4", address, time.Second)
	if err != nil {
		return false
	}
	_ = connection.Close()
	return true
}

// peerFiles reports whether the peer below dir created its state root and the
// directory in which its output keeps the addresses it publishes.
func peerFiles(t *testing.T, dir string) (state, output bool) {
	t.Helper()
	exists := func(name string) bool {
		_, err := os.Stat(filepath.Join(dir, name))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return err == nil
	}
	return exists("peer-state"), exists(".peer-state-output-addresses")
}

// The gateway runs one peer instance. Enabled, it opens its runtime and starts
// its output; disabled, the host lists it and nothing of it starts. Both build
// profiles compose it the same way.
func TestRegisteredOutputComposition(t *testing.T) {
	for _, tc := range []struct {
		name      string
		enabled   bool
		observed  drivermanager.ObservedState
		readiness string
		transport ebusgateway.TransportRuntimeState
	}{
		{"enabled", true, drivermanager.ObservedRunning, "READY", ebusgateway.TransportRuntimeStateReady},
		{"disabled", false, drivermanager.ObservedDisabled, "DISABLED", ebusgateway.TransportRuntimeStateDisabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := peerDir(t)
			options := peerOnLoopback(t, dir, "enabled="+strconv.FormatBool(tc.enabled))
			usePeerFlags(t, options...)
			env := newRCtlEnv(t)
			process := env.start(rctlProcessOptions{})
			process.waitObserved(drivermanager.ObservedRunning)
			status := m28WaitObserved(t, process, peerStatusID, tc.observed)
			if status.Enabled != tc.enabled {
				t.Fatalf("peer status = %+v; want enabled=%t", status, tc.enabled)
			}
			instances := 0
			for _, driver := range process.lifecycle.List().Drivers {
				if driver.DriverID == peerStatusID {
					instances++
				}
			}
			if instances != 1 {
				t.Fatalf("the gateway lists %d peer instances; want one", instances)
			}
			if tc.enabled {
				env.waitFor("the output of the peer starts", func() bool { _, output := peerFiles(t, dir); return output })
			}
			state, output := peerFiles(t, dir)
			if listens := peerListens(peerAddress(t, options)); state != tc.enabled || output != tc.enabled || listens != tc.enabled {
				t.Fatalf("state root=%t output=%t listener=%t; want all %t", state, output, listens, tc.enabled)
			}
			readiness := projectGatewayReadiness(nil, status)
			encoded, err := json.Marshal(readiness)
			if err != nil {
				t.Fatal(err)
			}
			var keys map[string]string
			if err := json.Unmarshal(encoded, &keys); err != nil || keys[peerReadinessKey] != tc.readiness {
				t.Fatalf("readiness %s = %q (%v); want %s", peerReadinessKey, keys[peerReadinessKey], err, tc.readiness)
			}
			transport := peerTransportStatus(status, 1)
			if string(transport.Protocol) != peerMetricLabel || transport.State != tc.transport {
				t.Fatalf("transport status = %+v; want %s %s", transport, peerMetricLabel, tc.transport)
			}
			t.Logf("%s: observed=%s state root=%t output=%t readiness=%s", tc.name, status.ObservedState, state, output, tc.readiness)
			process.stop()
			if peerListens(peerAddress(t, options)) {
				t.Fatal("the peer still listens after the process stopped")
			}
		})
	}
}

// Every spelling the gateway accepted before the driver bound the flags is
// still bound, and none is bound twice: a second binding would panic.
func TestRegisteredOutputCompositionKeepsEveryFlag(t *testing.T) {
	_, flags := parseGatewayFlagSet(t)
	bindPeerDriver(flags)
	for _, option := range []string{
		"enabled", "listen-port", "interfaces", "subnets", "state-root", "discovery-enabled", "certificate-path",
		"private-key-path", "trust-store-path", "remote-ski-allowlist", "pairing-window-mode", "operator-socket-dir",
	} {
		if flags.Lookup(strings.TrimPrefix(peerFlag(option), "-")) == nil {
			t.Errorf("flag %s is gone", peerFlag(option))
		}
	}
}

// A record that the Portal saved before the switch names the same four
// drivers. It loads, and one that deselects the peer keeps the instance from
// starting although the flags enable it.
func TestRegisteredOutputCompositionHonoursSavedRecord(t *testing.T) {
	for _, selected := range []bool{true, false} {
		t.Run("selected="+strconv.FormatBool(selected), func(t *testing.T) {
			dir, root := peerDir(t), t.TempDir()
			options := peerOnLoopback(t, dir)
			usePeerFlags(t, options...)
			record := m28AdoptedRecord(false)
			m28Select(t, &record, primaryHeatingDriverID, true)
			m28Select(t, &record, runtimecontrol.DriverID("ee"+"bus.primary"), selected)
			if err := os.WriteFile(filepath.Join(root, portalConfigRecordFile), m28Marshal(t, record), 0o600); err != nil {
				t.Fatal(err)
			}
			process := newRCtlEnv(t).start(m28Options(root))
			process.waitObserved(drivermanager.ObservedRunning)
			want := drivermanager.ObservedDisabled
			if selected {
				want = drivermanager.ObservedRunning
			}
			m28WaitObserved(t, process, peerStatusID, want)
			code, view := m28Config(t, process, http.MethodGet, nil)
			if code != http.StatusOK || view.Desired == nil || view.Desired.Revision != record.Revision {
				t.Fatalf("saved record = %d %+v", code, view)
			}
			if state, _ := peerFiles(t, dir); state != selected || peerListens(peerAddress(t, options)) != selected {
				t.Fatalf("a record with selected=%t left state root=%t", selected, state)
			}
		})
	}
}

// A start that fails is tried again by the retry policy of the driver's plan,
// without a decision by the operator.
func TestRegisteredOutputCompositionRetriesFailedStart(t *testing.T) {
	dir := peerDir(t)
	options := peerOnLoopback(t, dir)
	usePeerFlags(t, options...)
	blocker, err := net.Listen("tcp4", peerAddress(t, options))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Close() }()
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{})
	env.waitFor("the first attempt opens the state root", func() bool { state, _ := peerFiles(t, dir); return state })
	time.Sleep(time.Second) // The attempt fails on the occupied port.
	failed := m28WaitObserved(t, process, peerStatusID, drivermanager.ObservedStarting)
	if err := blocker.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		status, err := process.lifecycle.Get(peerStatusID)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == drivermanager.ObservedRunning {
			if status.DesiredRevision != failed.DesiredRevision {
				t.Fatalf("the retry changed the intent: %+v, before %+v", status, failed)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the peer did not start again: %+v", status)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// peerWithoutAddress makes the active peer answer its next plans as it does
// while the interface, or the configured address on it, is not there. It
// returns the number of plans left to answer that way.
func peerWithoutAddress(t *testing.T, plans int32, missing string) *atomic.Int32 {
	t.Helper()
	left := new(atomic.Int32)
	left.Store(plans)
	fs := flag.NewFlagSet("peer-without-address", flag.ContinueOnError)
	absent := bindPeerDriver(fs)
	for _, option := range peerOnLoopback(t, peerDir(t), missing) {
		if err := fs.Parse([]string{peerFlag(option)}); err != nil {
			t.Fatal(err)
		}
	}
	_, options := absent.configured()
	plan := activePeer.factory.plan
	activePeer.factory.plan = func(config driver.Config) ([]driver.InstancePlan, error) {
		if left.Add(-1) >= 0 {
			config.Options = options.Options
			return absent.factory.Factory.Plan(config)
		}
		return plan(config)
	}
	return left
}

// An interface that is absent, or has no address yet, when the gateway boots is
// looked up again by each start attempt. The gateway is not restarted.
func TestRegisteredOutputCompositionRetriesMissingAddress(t *testing.T) {
	for name, missing := range map[string]string{
		"interface": "interfaces=absent-interface",
		"address":   "subnets=192.0.2.0/24",
	} {
		t.Run(name, func(t *testing.T) {
			options := peerOnLoopback(t, peerDir(t))
			usePeerFlags(t, options...)
			// The composition and the host plan once each, then the first
			// start attempt plans.
			left := peerWithoutAddress(t, 3, missing)
			env := newRCtlEnv(t)
			process := env.start(rctlProcessOptions{})
			env.waitFor("the first attempt looks for the address", func() bool { return left.Load() <= 0 })
			waiting := m28WaitObserved(t, process, peerStatusID, drivermanager.ObservedStarting)
			if peerListens(peerAddress(t, options)) {
				t.Fatal("the peer listens without its address")
			}
			deadline := time.Now().Add(20 * time.Second)
			for {
				status, err := process.lifecycle.Get(peerStatusID)
				if err != nil {
					t.Fatal(err)
				}
				if status.ObservedState == drivermanager.ObservedRunning {
					if status.DesiredRevision != waiting.DesiredRevision {
						t.Fatalf("the retry changed the intent: %+v, before %+v", status, waiting)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("the peer did not start again: %+v", status)
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !peerListens(peerAddress(t, options)) {
				t.Fatal("the running peer does not listen")
			}
		})
	}
}

// An instance without its address keeps the retry policy of the driver, and
// its operator socket opens with the address and stops once.
func TestRegisteredOutputCompositionMissingAddressPlan(t *testing.T) {
	usePeerFlags(t, peerOnLoopback(t, peerDir(t))...)
	factory := activePeer.factory
	instance := activePeer.hostInstance(true)
	config := driver.Config{Instance: instance.Instance, Enabled: true, Options: instance.Options}
	want, err := factory.Factory.Plan(config)
	if err != nil {
		t.Fatal(err)
	}
	peerWithoutAddress(t, 2, "interfaces=absent-interface")
	var served, stopped int
	factory.serve = func(driver.InstanceKey, http.Handler) (func(context.Context) error, error) {
		served++
		return func(context.Context) error { stopped++; return nil }, nil
	}
	plans, err := factory.Plan(config)
	if err != nil || !reflect.DeepEqual(plans, want) || plans[0].RetryPolicy.Budget == 0 {
		t.Fatalf("plan without an address = %+v (%v); want %+v", plans, err, want)
	}
	stop, err := factory.serveOperator(peerRef.Instance, http.NotFoundHandler())
	if err != nil || served != 0 {
		t.Fatalf("operator socket before the address: served %d times, %v", served, err)
	}
	var retry interface{ Retryable() bool }
	if _, err := factory.Construct(context.Background(), plans[0]); !errors.As(err, &retry) || !retry.Retryable() || served != 0 {
		t.Fatalf("attempt without an address = %v, socket served %d times", err, served)
	}
	for range 2 {
		if _, err := factory.Construct(context.Background(), plans[0]); err != nil || served != 1 {
			t.Fatalf("attempt with an address = %v, socket served %d times", err, served)
		}
	}
	if err := errors.Join(stop(context.Background()), stop(context.Background())); err != nil || stopped != 1 {
		t.Fatalf("operator socket stopped %d times, %v", stopped, err)
	}
}

// The Portal has no administration path of its own, also while the peer is
// ready: the pairing page calls the driver namespace.
func TestRegisteredOutputCompositionHidesAdministration(t *testing.T) {
	handler := portal.NewHandler(portal.Options{Readiness: func() portal.RuntimeReadiness {
		return projectGatewayReadiness(nil, runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedRunning})
	}})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil))
	encoded := response.Body.String()
	if response.Code != http.StatusOK || strings.Contains(encoded, "_admin") {
		t.Fatalf("bootstrap = %d %s; want no administration capability or endpoint", response.Code, encoded)
	}
}

// The control plane hands its MCP handler to the operator socket of the driver
// once and stops the socket once. A disabled peer has no socket.
func TestRegisteredOutputCompositionOperatorSocket(t *testing.T) {
	usePeerFlags(t, "enabled=true")
	if peerOperatorServer([]gatewayHostInstance{activePeer.hostInstance(false)}) != nil {
		t.Fatal("a disabled peer has an operator socket")
	}
	if peerOperatorServer([]gatewayHostInstance{activePeer.hostInstance(true)}) == nil {
		t.Fatal("an enabled peer has no operator socket")
	}
	var served, stopped atomic.Int32
	operator := func(handler http.Handler) (func(context.Context) error, error) {
		if handler == nil {
			t.Error("the operator socket got no handler")
		}
		served.Add(1)
		return func(context.Context) error { stopped.Add(1); return nil }, nil
	}
	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr, cfg.MDNSAdvertise = "127.0.0.1:0", false
	server, _, err := startHTTPControlPlaneListener(context.Background(), cfg, http.NewServeMux(), nil, new(mcp.Server), operator)
	if err != nil {
		t.Fatal(err)
	}
	if served.Load() != 1 || stopped.Load() != 0 {
		t.Fatalf("operator socket served %d and stopped %d times while running", served.Load(), stopped.Load())
	}
	if err := shutdownHTTPControlPlane(server); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for stopped.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // A second stop would surface here.
	if stopped.Load() != 1 {
		t.Fatalf("operator socket stopped %d times; want once", stopped.Load())
	}
	refused := func(http.Handler) (func(context.Context) error, error) { return nil, errors.New("synthetic refusal") }
	if _, _, err := startHTTPControlPlaneListener(context.Background(), cfg, http.NewServeMux(), nil, new(mcp.Server), refused); err == nil {
		t.Fatal("the control plane started without the operator socket it was given")
	}
}
