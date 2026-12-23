package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

// h08FakeSiblings keeps the host records and replaces only the listed serial
// sidecar with an always-healthy enabled runtime.
func h08FakeSiblings(t *testing.T) map[runtimecontrol.DriverID]*m06Runtime {
	t.Helper()
	original := gatewayManagedSidecarDescriptorsFor
	t.Cleanup(func() { gatewayManagedSidecarDescriptorsFor = original })
	runtimes := map[runtimecontrol.DriverID]*m06Runtime{managedGrowattID: {}}
	gatewayManagedSidecarDescriptorsFor = func(descriptors []runtimecontrol.Descriptor) []runtimecontrol.Descriptor {
		for i := range descriptors {
			runtime, ok := runtimes[descriptors[i].DriverID]
			if !ok {
				continue
			}
			descriptors[i].Disposition = runtimecontrol.DispositionEnabled
			descriptors[i].Adapter = runtimecontrol.NewAdapter(func(context.Context, runtimecontrol.Construction) (*m06Runtime, error) {
				return runtime, nil
			})
		}
		return descriptors
	}
	return runtimes
}

// h08CaptureLog records every standard log line for the test's duration.
func h08CaptureLog(t *testing.T) func() string {
	t.Helper()
	var mu sync.Mutex
	var buffer bytes.Buffer
	writer := log.Writer()
	log.SetOutput(h08LockedWriter{mu: &mu, buffer: &buffer})
	t.Cleanup(func() { log.SetOutput(writer) })
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		return buffer.String()
	}
}

type h08LockedWriter struct {
	mu     *sync.Mutex
	buffer *bytes.Buffer
}

func (w h08LockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buffer.Write(p)
}

func h08V2(entries ...ebusgateway.ModbusTCPEndpointConfig) ebusgateway.ModbusTCPConfig {
	for i := range entries {
		if entries[i].DialTimeout == 0 {
			entries[i].DialTimeout = defaultModbusTCPDialTimeout
		}
		if entries[i].Pacing == (ebusgateway.ModbusTCPPacing{}) {
			entries[i].Pacing = defaultModbusTCPPacing(modbusTCPFamily(entries[i].Family))
		}
	}
	return ebusgateway.ModbusTCPConfig{Enabled: true, Endpoints: entries}
}

// h08Pair configures two endpoints of one family: the v1 slot and roof.
func h08Pair(slot, roof string) ebusgateway.ModbusTCPConfig {
	return h08V2(
		ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: slot, Pacing: h08Pacing()},
		ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: "sunspec", Endpoint: roof, Pacing: h08Pacing()},
	)
}

// h08Pacing is the shortest rhythm the contract admits, so that a loopback
// start ends well inside the test bound.
func h08Pacing() ebusgateway.ModbusTCPPacing {
	return ebusgateway.ModbusTCPPacing{Gap: 50 * time.Millisecond, Cycle: 15 * time.Second, BackoffFloor: 5 * time.Second, BackoffCeiling: 300 * time.Second}
}

func h08Status(t *testing.T, process *rctlProcess, id runtimecontrol.DriverID) runtimecontrol.DriverStatus {
	t.Helper()
	status, err := process.lifecycle.Get(id)
	if err != nil {
		t.Fatalf("%s: %v", id, err)
	}
	return status
}

func h08AwaitStates(t *testing.T, process *rctlProcess, want map[runtimecontrol.DriverID]drivermanager.ObservedState) {
	t.Helper()
	service := process.control.Service()
	ctx, cancel := context.WithTimeout(context.Background(), 6*rctlBound)
	defer cancel()
	refresh := time.NewTicker(5 * time.Millisecond)
	defer refresh.Stop()
	for {
		changed := service.EventNotify()
		done := true
		for id, state := range want {
			status, err := process.lifecycle.Get(id)
			if err != nil || status.ObservedState != state {
				done = false
			}
		}
		if done {
			return
		}
		select {
		case <-changed:
		case <-refresh.C:
		case <-ctx.Done():
			got := map[runtimecontrol.DriverID]string{}
			for id := range want {
				status, _ := process.lifecycle.Get(id)
				got[id] = string(status.ObservedState) + "/" + string(status.Reason)
			}
			t.Fatalf("states = %v, want %v", got, want)
		}
	}
}

// h08HostRecords returns the composed host records of the Modbus driver.
func h08HostRecords(sidecars *managedSidecars) []gatewayHostInstance {
	var records []gatewayHostInstance
	for _, instance := range sidecars.hostInstances {
		if instance.Kind == managedHostKind() {
			records = append(records, instance)
		}
	}
	return records
}

// h08RenderComposition is the characterization of one composition: the listed
// sidecars, the durable registrations and the host records with their operands.
// Native versions and the instance GUID are normalized.
func h08RenderComposition(t *testing.T, cfg ebusgateway.Config) string {
	t.Helper()
	sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), rctlGUID, nil, nil)
	var b strings.Builder
	for _, s := range sidecars.entries {
		d := s.descriptor
		fmt.Fprintf(&b, "descriptor %s %s %s sources=%v native=%s/%s withheld=%t constructed=%t\n", d.DriverID, d.Direction, d.Disposition, d.Sources, d.NativeContract.Owner, d.NativeContract.Contract, s.withheld != nil, s.runtime != nil)
	}
	for _, d := range sidecars.registry.List().Drivers {
		fmt.Fprintf(&b, "registered %s\n", d.DriverID)
	}
	for _, record := range h08HostRecords(sidecars) {
		fmt.Fprintf(&b, "host %s status=%s enabled=%t transport=%s options=%s\n", record.Instance, record.statusID, record.Enabled, record.Transport, record.Options)
	}
	fmt.Fprintf(&b, "retried %v\n", sidecars.lateStarts())
	return strings.ReplaceAll(b.String(), rctlGUID, "<guid>")
}

// TestH08V1CompositionIsGoldenEquivalent characterizes configuration v1: the
// single endpoint keeps its driver ID and becomes one host record.
func TestH08V1CompositionIsGoldenEquivalent(t *testing.T) {
	enabled := ebusgateway.DefaultConfig()
	enabled.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: "tcp://192.0.2.40:502", DialTimeout: 3 * time.Second}
	const listed = "github.com/Project-Helianthus/helianthus-modbusreg/HostInstances withheld=false constructed=false\n"
	battery := "descriptor growatt.bms.rs485 southbound disabled sources=[growatt.bms.rs485:<guid>] native=" + listed
	for name, tc := range map[string]struct {
		cfg  ebusgateway.Config
		want string
	}{
		"enabled": {enabled, battery + `registered ebus.primary
registered growatt.bms.rs485
host modbus.sunspec status=modbus.sunspec enabled=true transport={"endpoint":"tcp://192.0.2.40:502","dial_timeout":3000000000} options={"label":"default","family":"sunspec"}
retried [modbus.sunspec]
`},
		"disabled": {ebusgateway.DefaultConfig(), "descriptor modbus.sunspec southbound disabled sources=[modbus.sunspec:<guid>] native=" + listed + battery + `registered ebus.primary
registered growatt.bms.rs485
registered modbus.sunspec
retried []
`},
	} {
		t.Run(name, func(t *testing.T) {
			if got := h08RenderComposition(t, tc.cfg); got != tc.want {
				t.Fatalf("v1 composition changed:\n%s\nwant:\n%s", got, tc.want)
			}
		})
	}
}

func h08Selected(_ runtimecontrol.DriverID, enabled bool) (bool, error) { return enabled, nil }

// TestH08PortalSelectionNarrowsTheRecords: a deselected driver never starts
// and is listed as disabled, and a record that did not load withholds it. The
// record is asked once about each enabled instance of the driver, by its name.
func TestH08PortalSelectionNarrowsTheRecords(t *testing.T) {
	cfg := withSerialBlocks(h08Pair(h08EndpointA, h08EndpointB))
	serial, _ := serialRecords()
	declared := []gatewayHostInstance{
		{Kind: managedHostKind(), Instance: "other", Enabled: true},
		{Kind: managedHostKind(), Instance: "off"},
		{Kind: "foreign", Instance: "foreign", Enabled: true},
	}
	want := []runtimecontrol.DriverID{issue1432ID, issue1432Roof, serial[0].statusID, serial[1].statusID, "other"}
	for name, tc := range map[string]struct {
		selected          bool
		err               error
		enabled, withheld bool
	}{
		"selected":   {true, nil, true, false},
		"deselected": {false, nil, false, false},
		"withheld":   {true, errPortalConfigWithheld, false, true},
	} {
		var asked []runtimecontrol.DriverID
		composed := composeModbusHost(cfg, declared, func(id runtimecontrol.DriverID, enabled bool) (bool, error) {
			asked = append(asked, id)
			if id != managedSunSpecID {
				return enabled, nil
			}
			return tc.selected, tc.err
		})
		first, second := composed.instances[0], composed.instances[1]
		if first.Enabled != tc.enabled || first.withheld != tc.withheld || !second.Enabled || second.withheld {
			t.Fatalf("%s: records = %+v", name, composed.instances)
		}
		if !slices.Equal(asked, want) {
			t.Fatalf("%s: the record was asked about %v; want %v", name, asked, want)
		}
	}
}

// TestH08UnloadedPortalRecordWithholdsEveryInstance configures two endpoints
// labelled apart from the v1 slot, the slot, the battery, the charger and a
// declared instance. A record that does not load fails each of them without a
// connection or a retry; an absent record changes nothing.
func TestH08UnloadedPortalRecordWithholdsEveryInstance(t *testing.T) {
	page, err := os.ReadFile("../../docs/architecture/managed-sidecar-composition.md")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(string(page), "\ngateway -host-instances='")
	raw, _, found := strings.Cut(rest, "'\n```\n")
	if !found {
		t.Fatal("operator page is missing the host declaration")
	}
	entry := strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(raw), "["), "]")
	// The charger block names its own station and connector.
	charger := strings.NewReplacer(`"instance": "evse-east"`, `"instance": "`+string(managedChargerID)+`"`, "evse-east", "evse-a", "connector-east", "connector-a").Replace(entry)
	other := strings.Replace(entry, "/dev/synthetic-serial", "/dev/synthetic-other", 1)
	if charger == entry || other == entry {
		t.Fatal("the documented declaration changed")
	}
	_, flags := parseGatewayFlagSet(t, "-host-instances=["+charger+","+other+"]")
	previous := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = previous })

	yard := runtimecontrol.DriverID(strings.Replace(string(h08Roof(dongleFamily)), "roof", "yard", 1))
	serial, _ := serialRecords()
	battery := serial[0].statusID
	configured := []string{issue1432Name, string(issue1432Roof), string(yard), string(battery), string(managedChargerID), "evse-east"}
	for name, tc := range map[string]struct {
		record   string
		withheld bool
	}{
		"unloaded": {`{"private_marker":true}`, true},
		"absent":   {"", false},
	} {
		t.Run(name, func(t *testing.T) {
			var peers []*h08Peer
			for range 3 {
				peers = append(peers, h08ServePeer(t, "127.0.0.1:0"))
			}
			cfg := ebusgateway.DefaultConfig()
			cfg.PortalConfigRoot = t.TempDir()
			endpoints := h08Pair(peers[0].endpoint(), peers[1].endpoint())
			third := endpoints.Endpoints[1]
			third.Label, third.Family, third.Endpoint, third.Units = "yard", dongleFamily, peers[2].endpoint(), []byte{1}
			endpoints.Endpoints = append(endpoints.Endpoints, third)
			cfg.ModbusTCPConfig = withSerialBlocks(endpoints)
			if tc.record != "" {
				if err := os.WriteFile(filepath.Join(cfg.PortalConfigRoot, portalConfigRecordFile), []byte(tc.record), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			portalConfig := openGatewayPortalConfigRuntime(cfg)
			defer func() { _ = portalConfig.Close() }()
			sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), rctlGUID, nil, portalConfig)
			records := h08HostRecords(sidecars)
			var instances []string
			for _, record := range records {
				instances = append(instances, record.Instance)
				if record.Enabled == tc.withheld || record.withheld != tc.withheld {
					t.Fatalf("%s: enabled=%t withheld=%t", record.Instance, record.Enabled, record.withheld)
				}
			}
			if !slices.Equal(instances, configured) {
				t.Fatalf("host records = %v; want %v", instances, configured)
			}
			for _, instance := range declaredHostInstances(flags) {
				if !instance.Enabled || instance.withheld {
					t.Fatalf("the command line declaration changed: %+v", instance)
				}
			}
			if !tc.withheld {
				if ids := sidecars.lateStarts(); !slices.Equal(ids, []runtimecontrol.DriverID{issue1432ID, issue1432Roof, yard, battery}) {
					t.Fatalf("retried %v", ids)
				}
				return
			}
			if ids := sidecars.lateStarts(); len(ids) != 0 {
				t.Fatalf("withheld instances are retried: %v", ids)
			}
			ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
			defer cancel()
			host, err := openGatewayHost(ctx, t.TempDir()+"/runtime_state.json", records, gatewayDriverFactories()...)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := host.Close(context.Background()); err != nil {
					t.Error(err)
				}
			}()
			if err := host.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if err := host.site.WaitInitial(ctx); err != nil {
				t.Fatal(err)
			}
			for _, record := range records {
				status := host.declarations.status(record.statusID, hostInstanceRef(record), 0)
				if status.ObservedState != drivermanager.ObservedFailed || status.Reason != drivermanager.ReasonConfigInvalid {
					t.Fatalf("%s: %s/%s", record.Instance, status.ObservedState, status.Reason)
				}
			}
			for i, peer := range peers {
				if peer.accepted.Load() != 0 {
					t.Fatalf("endpoint %d was opened", i)
				}
			}
		})
	}
}

// TestH08DialFailureOnOneInstanceLeavesTheOtherRunning composes the real
// lifecycle: one sunspec endpoint is offline, the other runs, and eBUS, the
// peer, HTTP and MCP are unaffected. No endpoint reaches a log line or a
// runtime surface.
func TestH08DialFailureOnOneInstanceLeavesTheOtherRunning(t *testing.T) {
	offline, peer := h08OfflineAddress(t), h08ServePeer(t, "127.0.0.1:0")
	siblings := h08FakeSiblings(t)
	output := h08CaptureLog(t)
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{mcp: true, config: func(cfg *ebusgateway.Config) {
		cfg.ModbusTCPConfig = h08V2(
			ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: "tcp://" + offline, Pacing: h08Pacing()},
			ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: "sunspec", Endpoint: peer.endpoint(), Pacing: h08Pacing()},
		)
	}})
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{
		managedSunSpecID:       drivermanager.ObservedFailed,
		"modbus.sunspec.roof":  drivermanager.ObservedRunning,
		managedGrowattID:       drivermanager.ObservedRunning,
		primaryHeatingDriverID: drivermanager.ObservedRunning,
	})
	if peer.accepted.Load() == 0 || peer.writes.Load() != 0 {
		t.Fatalf("connections=%d writes=%d", peer.accepted.Load(), peer.writes.Load())
	}
	for _, serial := range siblings {
		if serial.stops.Load() != 0 || !serial.running.Load() {
			t.Fatal("the serial sidecar was affected by the Modbus instance failure")
		}
	}
	if process.adapterStatus() == "" {
		t.Fatal("HTTP/GraphQL shell lost its status")
	}
	list := process.tool(mcp.RuntimeControlListTool, `{}`)
	var wire rctlWireList
	if list.isError || json.Unmarshal(list.data, &wire) != nil {
		t.Fatalf("MCP list unavailable: %+v", list)
	}
	listed := map[string]rctlWireDriver{}
	for _, d := range wire.Drivers {
		listed[d.DriverID] = d
	}
	if len(wire.Drivers) != 6 || listed["modbus.sunspec"].ObservedState != "FAILED" || listed["modbus.sunspec.roof"].ObservedState != "RUNNING" {
		t.Fatalf("MCP list = %+v", wire.Drivers)
	}
	process.stop()
	for _, secret := range []string{offline, peer.address} {
		if strings.Contains(output(), secret) {
			t.Fatalf("an endpoint reached the log (%q):\n%s", secret, output())
		}
		if strings.Contains(string(list.data), secret) {
			t.Fatalf("an endpoint reached the runtime list (%q)", secret)
		}
	}
}

// TestH08RestartingOneInstanceLeavesTheOtherGenerationUnchanged drives the
// existing helianthus_runtime_restart tool with the instance's driver ID. The
// other instance keeps its desired revision and its connection.
func TestH08RestartingOneInstanceLeavesTheOtherGenerationUnchanged(t *testing.T) {
	first, second := h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0")
	h08FakeSiblings(t)
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{mcp: true, config: func(cfg *ebusgateway.Config) {
		cfg.ModbusTCPConfig = h08V2(
			ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: first.endpoint(), Pacing: h08Pacing()},
			ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: "sunspec", Endpoint: second.endpoint(), Pacing: h08Pacing()},
		)
	}})
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{
		managedSunSpecID: drivermanager.ObservedRunning, "modbus.sunspec.roof": drivermanager.ObservedRunning,
	})
	before, roof := h08Status(t, process, managedSunSpecID), h08Status(t, process, "modbus.sunspec.roof")
	connections := first.accepted.Load()
	result := process.tool(mcp.RuntimeControlRestartTool, rctlMutationArgs("modbus.sunspec.roof", strconv.FormatUint(uint64(roof.DesiredRevision), 10)))
	if result.isError {
		t.Fatalf("restart refused: %s %s", result.code, result.message)
	}
	m06Wait(t, func() bool {
		after, err := process.lifecycle.Get("modbus.sunspec.roof")
		return err == nil && after.ObservedState == drivermanager.ObservedRunning && after.DesiredRevision > roof.DesiredRevision && second.accepted.Load() >= 2
	})
	after := h08Status(t, process, managedSunSpecID)
	if after.ObservedState != drivermanager.ObservedRunning || after.DesiredRevision != before.DesiredRevision || first.accepted.Load() != connections {
		t.Fatalf("restart of roof changed default: %+v -> %+v, connections %d -> %d", before, after, connections, first.accepted.Load())
	}
	process.stop()
}

// TestH08MigrationKeepsTheDurableStateOfTheV1Driver moves a stopped v1 driver
// to configuration v2: the default entry keeps the desired state and revision
// of modbus.sunspec.
func TestH08MigrationKeepsTheDurableStateOfTheV1Driver(t *testing.T) {
	peer := h08ServePeer(t, "127.0.0.1:0")
	h08FakeSiblings(t)
	env := newRCtlEnv(t)
	v1 := env.start(rctlProcessOptions{mcp: true, config: func(cfg *ebusgateway.Config) {
		cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: peer.endpoint(), DialTimeout: time.Second}
	}})
	h08AwaitStates(t, v1, map[runtimecontrol.DriverID]drivermanager.ObservedState{managedSunSpecID: drivermanager.ObservedRunning})
	running := h08Status(t, v1, managedSunSpecID)
	if result := v1.tool(mcp.RuntimeControlStopTool, rctlMutationArgs(managedSunSpecID, strconv.FormatUint(uint64(running.DesiredRevision), 10))); result.isError {
		t.Fatalf("stop refused: %s %s", result.code, result.message)
	}
	h08AwaitStates(t, v1, map[runtimecontrol.DriverID]drivermanager.ObservedState{managedSunSpecID: drivermanager.ObservedStopped})
	stopped := h08Status(t, v1, managedSunSpecID)
	v1.stop()
	connections := peer.accepted.Load()

	// The second start restores the stored photovoltaic publication before
	// control composition. Under -race that took 18.3 to 19.1 seconds in three
	// runs on a 12-core machine with a load average of 190 to 205.
	v2 := env.start(rctlProcessOptions{startBound: 3 * rctlBound, config: func(cfg *ebusgateway.Config) {
		cfg.ModbusTCPConfig = h08V2(ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: peer.endpoint()})
	}})
	h08AwaitStates(t, v2, map[runtimecontrol.DriverID]drivermanager.ObservedState{managedSunSpecID: drivermanager.ObservedStopped, managedGrowattID: drivermanager.ObservedRunning})
	migrated := h08Status(t, v2, managedSunSpecID)
	if migrated.DesiredState != runtimecontrol.DesiredStopped || migrated.DesiredRevision != stopped.DesiredRevision || peer.accepted.Load() != connections {
		t.Fatalf("migrated default = %+v, v1 record = %+v, connections %d -> %d", migrated, stopped, connections, peer.accepted.Load())
	}
	v2.stop()
}

// TestH08TransportStatusAggregatesEveryInstance: the one Modbus TCP transport
// status is ready only while every configured record runs.
func TestH08TransportStatusAggregatesEveryInstance(t *testing.T) {
	first, second := h08ServePeer(t, "127.0.0.1:0"), h08OfflineAddress(t)
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = h08Pair(first.endpoint(), "tcp://"+second)
	bindings, _ := h08OpenBindings(t, cfg, nil)
	if bindings.modbusTCPStarted() {
		t.Fatal("ready while the roof instance failed")
	}
	if status := modbusRuntimeTransportStatus(cfg.ModbusTCPConfig, bindings.modbusTCPStarted()); status.State != ebusgateway.TransportRuntimeStateDegraded {
		t.Fatalf("aggregate with a failed instance = %+v", status)
	}
	h08ServePeer(t, second)
	retry := startModbusStartRetry(bindings.declarations(), bindings.sidecars.lateStarts(), modbusStartRetryPolicy{Initial: 20 * time.Millisecond, Max: 40 * time.Millisecond})
	defer retry.Close()
	m06Wait(t, bindings.modbusTCPStarted)
}

// h08OpenBindings opens the composed host of cfg and waits until every record
// reached its first outcome. mutate may add operands an installation declares.
func h08OpenBindings(t *testing.T, cfg ebusgateway.Config, mutate func(*gatewayHostInstance)) (*managedSidecarBindings, *gatewayPortalCatalogContributions) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*rctlBound)
	t.Cleanup(cancel)
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), rctlGUID, contributions, nil)
	records := h08HostRecords(sidecars)
	if mutate != nil {
		for i := range records {
			mutate(&records[i])
		}
	}
	host, err := openGatewayHost(ctx, t.TempDir()+"/runtime_state.json", records, gatewayDriverFactories()...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	contributions.bindHostTree(host.site.Tree())
	bindings := &managedSidecarBindings{sidecars: sidecars, host: host}
	m06Wait(t, func() bool {
		for _, record := range records {
			state := bindings.declarations().status(record.statusID, hostInstanceRef(record), 0).ObservedState
			if state != drivermanager.ObservedRunning && state != drivermanager.ObservedFailed {
				return false
			}
		}
		return true
	})
	return bindings, contributions
}

// TestH08SingleEndpointSurfacesAddressTheV1SlotOnly: the single-endpoint tools
// and the Portal PV panel stay bound to the v1 endpoint or the v2 sunspec
// entry labelled default, and are unavailable otherwise.
func TestH08SingleEndpointSurfacesAddressTheV1SlotOnly(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg  ebusgateway.ModbusTCPConfig
		want bool
	}{
		"v1 enabled":         {ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: h08EndpointA, DialTimeout: time.Second}, true},
		"v1 disabled":        {ebusgateway.ModbusTCPConfig{}, false},
		"v2 default sunspec": {h08V2(ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: h08EndpointA}), true},
		"v2 roof only":       {h08V2(ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: "sunspec", Endpoint: h08EndpointB}), false},
		"v2 default emma":    {h08V2(ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "huawei.emma", Endpoint: h08EndpointA}), false},
	} {
		t.Run(name, func(t *testing.T) {
			full := ebusgateway.DefaultConfig()
			full.ModbusTCPConfig = tc.cfg
			provider := hostModbusMCPProvider{cfg: tc.cfg}
			if provider.ModbusV1CoreAvailable() != tc.want || portalConfigHostEnabled(full, managedSunSpecID) != tc.want {
				t.Fatalf("v1 slot availability = %t / %t, want %t", provider.ModbusV1CoreAvailable(), portalConfigHostEnabled(full, managedSunSpecID), tc.want)
			}
		})
	}
}

// TestH08OneEntryDefaultDocumentMatchesV1ExceptPacing: a one-entry default
// document and the v1 configuration give the same listed drivers, instance
// key, endpoint and dial timeout; only the document states a pacing.
func TestH08OneEntryDefaultDocumentMatchesV1ExceptPacing(t *testing.T) {
	v1 := ebusgateway.DefaultConfig()
	v1.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: h08EndpointA, DialTimeout: 5 * time.Second}
	v2 := ebusgateway.DefaultConfig()
	v2.ModbusTCPConfig = h08V2(ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: h08EndpointA})
	const pacing = `,"pacing":{"gap":200000000,"settle":1000000000,"cycle":15000000000,"backoff_floor":5000000000,"backoff_ceiling":300000000000}`
	gotV1, gotV2 := h08RenderComposition(t, v1), h08RenderComposition(t, v2)
	if !strings.Contains(gotV2, pacing) || gotV1 != strings.Replace(gotV2, pacing, "", 1) {
		t.Fatalf("identity, state or registration differ:\nv1:\n%s\nv2:\n%s", gotV1, gotV2)
	}
}

// TestH08DuplicateRefusesTheSetAndKeepsTheSerialRecords covers duplicate
// label, endpoint and driver ID, and an entry outside its bounds, in a
// programmatic configuration that bypassed the document: the whole Modbus TCP
// set is refused, while the battery and charger blocks still reach the driver.
func TestH08DuplicateRefusesTheSetAndKeepsTheSerialRecords(t *testing.T) {
	for name, entries := range map[string][]ebusgateway.ModbusTCPEndpointConfig{
		"label":     {{Label: "roof", Family: "sunspec", Endpoint: h08EndpointA}, {Label: "roof", Family: "huawei.emma", Endpoint: h08EndpointB}},
		"endpoint":  {{Label: "default", Family: "sunspec", Endpoint: h08EndpointA}, {Label: "roof", Family: "sunspec", Endpoint: "tcp://SUNSPEC-A.example.invalid.:0502"}},
		"driver ID": {{Label: "default", Family: "sunspec", Endpoint: h08EndpointA}, {Label: "default", Family: "sunspec", Endpoint: h08EndpointB}},
		"invalid":   {{Label: "default", Family: "sunspec", Endpoint: h08EndpointA}, {Label: "roof", Family: "sunspec", Endpoint: h08EndpointB, DialTimeout: time.Hour}},
	} {
		t.Run(name, func(t *testing.T) {
			composed := composeModbusHost(withSerialBlocks(h08V2(entries...)), nil, h08Selected)
			var ids []runtimecontrol.DriverID
			for _, record := range composed.instances {
				ids = append(ids, record.statusID)
			}
			if !slices.Equal(ids, []runtimecontrol.DriverID{managedGrowattID, managedChargerID}) || len(composed.endpoints) != 0 || len(composed.refused) != 0 {
				t.Fatalf("composition = %+v", composed)
			}
		})
	}
}

// h08RoofConfig configures one entry labelled roof for each family. Two of
// them make an invalid set.
func h08RoofConfig(families ...string) ebusgateway.Config {
	cfg := ebusgateway.DefaultConfig()
	var entries []ebusgateway.ModbusTCPEndpointConfig
	for _, family := range families {
		entries = append(entries, ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: family, Endpoint: h08EndpointA, Units: []byte{1}})
	}
	cfg.ModbusTCPConfig = h08V2(entries...)
	return cfg
}

// h08Roof is the driver ID of the entry labelled roof.
func h08Roof(family string) runtimecontrol.DriverID {
	return runtimecontrol.DriverID("modbus." + family + ".roof")
}

func h08Provider(bindings *managedSidecarBindings, cfg ebusgateway.Config) hostModbusMCPProvider {
	return newHostModbusMCPProvider(bindings, cfg.ModbusTCPConfig).(hostModbusMCPProvider)
}

// h08ListsTool reports whether tool is listed for the configured families.
func h08ListsTool(tool string, families ...string) bool {
	return h08Provider(nil, h08RoofConfig(families...)).ModbusV1OptionalToolAvailable(tool)
}
