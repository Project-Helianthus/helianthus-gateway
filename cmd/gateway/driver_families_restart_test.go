package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// TestEveryDriverServesRecordedValuesAfterFortyRestarts: one gateway host holds
// one instance each of the heating driver, a TCP inverter driver, a CAN driver and
// a network peer driver, fed by recorded data, over one state directory, and
// the bridge of a build that contains it, over one store directory. After each of
// 40 restarts every instance serves again every value that it served at the
// first start: the inverter, CAN and peer values as facts that the driver
// published as available and that were received in that run, the heating value
// by a register read of the hosted driver. How long a received value stays
// current depends on the time since its receipt, which is not asserted here.
// The bridge serves again every endpoint of the first start under the same
// number.
func TestEveryDriverServesRecordedValuesAfterFortyRestarts(t *testing.T) {
	if testing.Short() {
		t.Skip("measured slow test: 41 starts of the drivers; runs in the full suite (docs/testing/slow-test-inventory.md)")
	}
	// Inverter: a recorded register image on a loopback endpoint, configured by
	// the recorded endpoint document.
	fixture := loadInverterFixture(t)
	inverter, second := h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0")
	setInverterImage(inverter, h08Words(map[int]float32{20: 4_321.5, 22: 50, 30: 7_200}))
	cfg := fixture.configured(t, "native_mcp", "tcp://"+inverter.address, "tcp://"+second.address)

	// CAN: the recorded frames of one declared interface.
	zones := loadZonesFixture(t)
	declared, err := json.Marshal([]zonesDeclaration{zones.Primary})
	if err != nil {
		t.Fatal(err)
	}
	_, flags := parseGatewayFlagSet(t, "-host-instances="+string(declared))
	previousFlags := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = previousFlags })

	// Peer: a recorded partner that answers every connection with the same values.
	var peerRecords energyPeerFixture
	raw, err := os.ReadFile("testdata/offline_acceptance/energy_peer.json")
	energyPeerRequire(t, err)
	energyPeerRequire(t, json.Unmarshal(raw, &peerRecords))
	watts := [2]int{3711, 4857}
	partner := startEnergyPeerWire(t, &peerRecords, "synthetic-energy-peer", watts, watts)
	usePeerFlags(t, energyPeerOptions(t, partner)...)

	// Bridge: the driver of the build profile, enabled by its own flags.
	profileLifecycle := restartProfileFlags(t, flags, filepath.Join(t.TempDir(), "endpoint-store"))

	// Heating: a synthetic bus behind one endpoint.
	bus := namespaceWire{newConnectedPublicationWire(), newNamespacePrograms()}
	endpoint := newScriptedEndpoint(t, false)
	endpoint.mu.Lock()
	endpoint.busReply = bus.serve
	endpoint.mu.Unlock()
	site := newNamespaceSite(bus)
	heatingConfig := rccOwnedConfig()
	heatingConfig.TransportConfig.Address = endpoint.bound()
	heatingConfig.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	heatingConfig.ScanSource = connectedSiteAddresses.initiator
	heatingConfig.ScanSourceAuto = false
	heatingConfig.ScanOnStart = false
	heatingConfig.BroadcastListen = false
	previousHeating := activeHeatingFactory
	t.Cleanup(func() { activeHeatingFactory = previousHeating })

	// The endpoint lines that the bridge serves for these recorded data.
	const recordedEndpointLines = 19

	// The values that the recorded data of each instance holds.
	recordedCounts := map[string]int{"modbusreg": 46, string(zones.Primary.ref().Driver): 7, string(peerRef.Driver): 2}

	statePath := filepath.Join(t.TempDir(), "runtime.json")
	var first map[life.Ref]map[string]bool
	var firstEndpoints map[string]bool
	run := func(t *testing.T, restart int) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		begun := time.Now().UnixNano()

		activeHeatingFactory = newOwningHeatingFactory()
		heating := heatingFactory()
		bench := &namespaceHost{ctx: ctx, site: site, companion: heatingConfig.StartupCompanionTarget, stepped: make(chan connectedRefresh, 1)}
		sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), rctlGUID, nil)
		instances := slices.DeleteFunc(slices.Clone(sidecars.hostInstances), func(instance gatewayHostInstance) bool {
			return hostInstanceRef(instance) == heatingRef
		})
		var bridge *restartProfile
		var bridgeRef life.Ref
		startBridge := make(chan struct{})
		if restart < 0 {
			close(startBridge)
		}
		if profile := activeProfileDriver; profile != nil {
			bridgeRef = hostInstanceRef(profile.instance)
			bridge = &restartProfile{Factory: profile.factory, startAfter: startBridge, runDone: ctx.Done()}
			profile.factory = bridge
		}
		if (bridge != nil) != restartHasProfile {
			t.Fatalf("driver of the build profile = %v, want %v", bridge != nil, restartHasProfile)
		}
		// The host gets one instance of each driver: the first enabled one.
		var publishing []life.Ref
		instances = slices.DeleteFunc(instances, func(instance gatewayHostInstance) bool {
			ref := hostInstanceRef(instance)
			if bridge != nil && ref == bridgeRef {
				return false
			}
			if !instance.Enabled || slices.ContainsFunc(publishing, func(held life.Ref) bool { return held.Driver == ref.Driver }) {
				return true
			}
			publishing = append(publishing, ref)
			return false
		})
		if len(publishing) != 3 {
			t.Fatalf("drivers beside heating = %v, want the inverter, CAN and peer drivers", publishing)
		}
		instances = append(instances, heatingHostInstance(heatingConfig, true))

		input := newRecordedFieldbusInput(5)
		sources := &recordedFieldbusSources{
			inputs: map[string][]*recordedFieldbusInput{zones.Primary.Transport.Interface: {input}},
			opens:  map[string]int{},
		}
		origin := time.Now().Add(-time.Second)
		recorded, err := newRecordedFieldbusFactory(origin, sources.open)
		if err != nil {
			t.Fatal(err)
		}
		factories := gatewayDriverFactories()
		for i, factory := range factories {
			switch {
			case factory == driver.Factory(heating):
				factories[i] = connectedSteppedFactory{Factory: heating, ready: bench.stepped, now: time.Now, awaitAdmission: heating.AwaitAdmission}
			case slices.Contains(factory.Descriptor().Kinds, zones.Primary.ref().Driver):
				factories[i] = recorded
			}
		}

		host, err := openGatewayHost(ctx, statePath, instances, factories...)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() {
			cancel()
			resetGatewayComposedSurfaces()
			if err := host.Close(context.Background()); err != nil {
				t.Errorf("close: %v", err)
			}
		}()
		bench.host = host
		if err := host.Start(ctx); err != nil {
			t.Fatalf("start: %v", err)
		}
		bench.admit(t)
		for _, ref := range publishing {
			waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)
		}
		// The commissioning start only pairs the peer. The trust is
		// kept in the state of the driver for the starts that follow.
		if restart < 0 {
			if bridge != nil {
				waitForGatewayHostState(t, ctx, host, bridgeRef, life.ObservedRunning)
			}
			pairPeerTestPartner(t, ctx, host.site, partner.ski)
			return
		}
		waitRecordedFieldbusEvent(t, ctx, input.waiting, "source receive")
		for sequence, name := range zones.Publication {
			frame, err := hex.DecodeString(zones.Records[name])
			if err != nil || len(frame) == 0 {
				t.Fatalf("recorded frame %q: %v", name, err)
			}
			input.deliver(t, ctx, recordedFieldbusRecord{raw: frame, sequence: uint64(sequence + 1), offset: time.Since(origin)})
		}

		// The first start waits for the number of values that the recorded
		// data of each instance holds; each later start waits for those values.
		var served map[life.Ref]map[string]bool
		for {
			values, readError := hostServedValues(ctx, host, begun)
			served = map[life.Ref]map[string]bool{}
			complete := true
			for _, ref := range publishing {
				served[ref] = values[host.declarations.assets.of(ref)]
				complete = complete && (first != nil || len(served[ref]) == recordedCounts[string(ref.Driver)])
				for value := range first[ref] {
					complete = complete && served[ref][value]
				}
			}
			if complete {
				break
			}
			select {
			case <-ctx.Done():
				for _, ref := range publishing {
					missing := 0
					for value := range first[ref] {
						if !served[ref][value] {
							missing++
							t.Log("not served again:", ref.ID(), value)
						}
					}
					t.Logf("%s served %d values, %d of the first start are missing", ref.ID(), len(served[ref]), missing)
				}
				t.Fatalf("the instances did not serve their values; read error %v", readError)
			case <-time.After(50 * time.Millisecond):
			}
		}

		// Start the registered bridge on the populated cut. Its initial capture
		// can compose the endpoints together without projecting each partial cut
		// produced while the inputs are starting.
		if bridge != nil {
			close(startBridge)
			waitForGatewayHostState(t, ctx, host, bridgeRef, life.ObservedRunning)
			for {
				endpoints := restartServedEndpoints(bridge.built)
				complete := firstEndpoints != nil || len(endpoints) == recordedEndpointLines
				for line := range firstEndpoints {
					complete = complete && endpoints[line]
				}
				if complete {
					if firstEndpoints == nil {
						firstEndpoints = endpoints
					}
					t.Logf("bridge serves all %d recorded endpoint and number entries", len(firstEndpoints))
					break
				}
				select {
				case <-ctx.Done():
					for line := range firstEndpoints {
						if !endpoints[line] {
							t.Logf("not served again: %q", line)
						}
					}
					for line := range endpoints {
						t.Logf("served: %q", line)
					}
					t.Fatalf("the bridge did not serve its endpoints: %d lines, first start %d", len(endpoints), len(firstEndpoints))
				case <-time.After(50 * time.Millisecond):
				}
			}
		}

		// Heating: the register holds a new value at every start.
		bindGatewayComposedSurfaces(host, nil)
		temperature := 15 + float64(restart)/2
		site.setZoneTemperature(temperature)
		answer := driverDocument[struct {
			OK     bool `json:"ok"`
			Result struct {
				Payload struct {
					Value []byte
					Valid bool
				} `json:"payload"`
			} `json:"result"`
		}](t, driverMethod(t, driverTools(t), "invoke", map[string]any{
			"address": 21, "plane": "system", "method": "get_ext_register",
			"params": map[string]any{"opcode": 2, "group": 3, "instance": 0, "addr": 0x000F},
			"intent": "READ_ONLY", "allow_dangerous": false,
		}))
		if payload := answer.Result.Payload; !answer.OK || !payload.Valid || !bytes.HasSuffix(payload.Value, siteF32(temperature)) {
			t.Fatalf("heating register read = %+v, want %v", answer, temperature)
		}

		if first == nil {
			first = served
			for _, ref := range publishing {
				t.Logf("%s serves %d values", ref.ID(), len(first[ref]))
			}
		}
	}
	start := func(t *testing.T, restart int) {
		err := profileLifecycle(func(context.Context, ebusgateway.Config) error {
			run(t, restart)
			return nil
		})(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
	}
	// The commissioning start, the first start and 40 restarts.
	for restart := -1; restart <= 40; restart++ {
		if !t.Run(strconv.Itoa(restart), func(t *testing.T) { start(t, restart) }) {
			return
		}
	}
}

// hostServedValues lists, per asset, the values that the host holds as
// available with a receipt since begun.
func hostServedValues(ctx context.Context, host *gatewayHost, begun int64) (map[semreg.AssetID]map[string]bool, error) {
	snapshots, _, _, err := captureHostRead(ctx, host.site.Tree().SemanticInput(driver.Filter{}))
	if err != nil {
		return nil, err
	}
	out := map[semreg.AssetID]map[string]bool{}
	for _, snapshot := range snapshots {
		values := map[string]bool{}
		for _, envelope := range snapshot.Facts {
			for _, candidate := range envelope.Candidates {
				received, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
				if err != nil {
					return nil, err
				}
				if candidate.Value == nil || candidate.Quality.Availability != semreg.AvailabilityAvailable || received < begun {
					continue
				}
				value, err := json.Marshal([]any{envelope.Key.FactID, envelope.Key.Dimensions, candidate.Value})
				if err != nil {
					return nil, fmt.Errorf("encode %s: %w", envelope.Key.FactID, err)
				}
				values[string(value)] = true
			}
		}
		out[snapshot.AssetID] = values
	}
	return out, nil
}
