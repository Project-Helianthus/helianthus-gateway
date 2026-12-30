package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func (s nativeScrape) requireAge(t *testing.T, point string, min, max time.Duration) {
	t.Helper()
	if age, ok := s.ages[point]; !ok || age < min.Seconds() || age > max.Seconds() {
		t.Errorf("native age of %s = %g s (held=%t), want [%s, %s]", point, age, ok, min, max)
	}
}

func nativeReceiptTime(t *testing.T, nanoseconds string) time.Time {
	t.Helper()
	received, err := strconv.ParseInt(nanoseconds, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return time.Unix(0, received)
}

func nativeRTUInverter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		fixture := startInverterRegisters(t)
		primary := fixture.line(t, inverterPrimaryLine, 1)
		sibling := fixture.line(t, inverterSiblingLine, 1)
		synctest.Wait()
		fixture.requireWire(t, inverterPrimaryLine, primary, 1, 0)
		fixture.requireWire(t, inverterSiblingLine, sibling, 1, 0)
		first := fixture.requirePower(t, fixture.snapshot(t, fixture.primary, false), "325", primary.started)
		second := fixture.requirePower(t, fixture.snapshot(t, fixture.sibling, false), "619", sibling.started)
		traffic := func() string {
			fixture.mu.Lock()
			defer fixture.mu.Unlock()
			var state []string
			for _, path := range []string{inverterPrimaryLine, inverterSiblingLine} {
				state = append(state, fmt.Sprintf("opens=%d", len(fixture.lines[path])))
				for _, line := range fixture.lines[path] {
					line.mu.Lock()
					state = append(state, fmt.Sprintf("requests=%d pending=%d closed=%t", len(line.requests), len(line.pending), line.closed))
					line.mu.Unlock()
				}
			}
			return fmt.Sprint(state)
		}
		composed := composedNativeRoute(t)
		time.Sleep(time.Second)
		synctest.Wait()
		want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[1]), started: started, instances: []string{"inverter-a", "inverter-b"}}
		at := time.Now()
		served := requireQuietScrape(t, composed, want, traffic, synctest.Wait)
		for _, inverter := range []struct {
			instance, power, received string
		}{{"inverter-a", "32.5", string(first.received.UnixNanoseconds)}, {"inverter-b", "61.9", string(second.received.UnixNanoseconds)}} {
			id := "inverter/" + inverter.instance + "/"
			values := map[string]string{
				"power/" + id + "/aggregate_output_power":     inverter.power,
				"energy/" + id + "/generated_energy_total":    "9000000",
				"temperature/" + id + "/inverter_temperature": "298.65",
				"voltage/" + id + "1/pv_input_voltage":        "10.1",
				"voltage/" + id + "2/pv_input_voltage":        "0",
			}
			served.require(t, values)
			age := at.Sub(nativeReceiptTime(t, inverter.received))
			for series := range values {
				_, point, _ := strings.Cut(series, "/")
				served.requireAge(t, point, age, age)
			}
			for _, point := range []string{"inverter_run_state", "inverter_ipm_temperature", "pv_isolation"} {
				if _, present := served.ages[id+"/"+point]; present {
					t.Errorf("unadmitted inverter point %s holds an observation", id+"/"+point)
				}
			}
		}
		fixture.requireWire(t, inverterPrimaryLine, primary, 1, 0)
		fixture.requireWire(t, inverterSiblingLine, sibling, 1, 0)
	})
}

func nativeGen3Charger(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	// Vitals with 64 s of uptime, 25.5 °C board temperature, and a present
	// power wrapper with no scalar. The reply omits the other numeric members.
	frames[4] = managedRTUSeal(decodeWallConnectorFrame(t, "1064123210120e0a0c084020012d0000cc41b20100"))
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		_, _, _, wire := startWallConnector(t, endpoint, fixture.flags(t, nil), map[string][][]byte{fixture.Primary.Path: frames}, "")
		time.Sleep(time.Second)
		synctest.Wait()
		stream := wire.opened(t, fixture.Primary.Path, 1)
		stream.requireInitialRequests(t, frames)
		acquiredBy := time.Now()
		traffic := func() string {
			wire.mu.Lock()
			defer wire.mu.Unlock()
			stream.mu.Lock()
			defer stream.mu.Unlock()
			return fmt.Sprintf("opens=%d requests=%d bytes=%d", wire.attempts[fixture.Primary.Path], len(stream.requests), stream.readBytes)
		}
		composed := composedNativeRoute(t)
		time.Sleep(time.Second)
		synctest.Wait()
		instance := string(fixture.Primary.Instance)
		want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[1]), started: started, instances: []string{instance}}
		at := time.Now()
		served := requireQuietScrape(t, composed, want, traffic, synctest.Wait)
		id := "charger/" + instance + "//"
		values := map[string]string{
			"time/" + id + "vitals.uptime":                  "64",
			"temperature/" + id + "vitals.pcba_temperature": "298.65",
			"power/" + id + "vitals.instantaneous_power":    "0",
			"energy/" + id + "lifetime.charging_energy":     "45000000",
			"energy/" + id + "lifetime.discharging_energy":  "900000",
		}
		served.requireExactly(t, values)
		for point := range served.ages {
			served.requireAge(t, point, at.Sub(acquiredBy), at.Sub(stream.started))
		}
		stream.requireInitialRequests(t, frames)
	})
}

func nativeVariableRefrigerant(t *testing.T) {
	fixture := loadZonesFixture(t)
	runZones(t, func(t *testing.T, ctx context.Context) {
		started := time.Now()
		primary := fixture.Primary
		h := startZonesHost(t, ctx, fixture, map[string]int{primary.Transport.Interface: 1}, nil, primary)
		input := h.opened(primary, 1)
		traffic := fieldbusTraffic(h.sources)
		composed := composedNativeRoute(t)
		instance := string(primary.Instance)
		want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[2]), started: started, instances: []string{instance}}
		// Traffic from an unconfigured unit supplies no eligible observation.
		h.deliver(input, "unconfigured_unit")
		requireQuietScrape(t, composed, want, traffic, synctest.Wait).requireExactly(t, nil)
		h.deliver(input, "identity_room", "identity_second", "identity_module_a", "identity_module_b")
		h.deliver(input, "air", "wired_humidity", "module_a_pressure")
		time.Sleep(time.Second)
		h.deliver(input, "second_humidity", "module_capacity")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		indoor, outdoor := "indoor_unit/"+instance+"/", "outdoor_unit/"+instance+"/"
		served := requireQuietScrape(t, composed, want, traffic, synctest.Wait)
		served.requireExactly(t, map[string]string{
			"temperature/" + indoor + "1/indoor_air_temperature": "296.15",
			"ratio/" + indoor + "1/wired_remote_humidity":        "0.47",
			"ratio/" + indoor + "2/wired_remote_humidity":        "0.81",
			"ratio/" + outdoor + "1/module_running_capacity":     "0.001",
		})
		served.requireAge(t, indoor+"1/indoor_air_temperature", 3*time.Second, 3*time.Second)
		served.requireAge(t, indoor+"1/wired_remote_humidity", 3*time.Second, 3*time.Second)
		served.requireAge(t, indoor+"2/wired_remote_humidity", 2*time.Second, 2*time.Second)
		served.requireAge(t, outdoor+"1/module_running_capacity", 2*time.Second, 2*time.Second)
		requireExpiredValues(t, composed, want, traffic, fixture.CacheAge, served)
	})
}

func nativeEnergyManager(t *testing.T) {
	started := time.Now()
	h := startComposedEnergyPeer(t, "prometheus_native")
	link := h.requireWire(0)
	entities := h.acquisition(false, [2]int{3711, 4857}, started)
	// The independently acquired semantic reading and the native sample
	// must carry the same receipt for each entity.
	var receipts [2]time.Time
	snapshot := h.read(false).Snapshot
	if snapshot == nil {
		t.Fatal("peer lost its acquired readings")
	}
	for _, fact := range snapshot.Facts {
		if fact.Key.FactID != "evse.ac.total_active_power" || len(fact.Key.Dimensions) != 1 || len(fact.Candidates) != 1 {
			continue
		}
		if dimension := fact.Key.Dimensions[0].Value.Text; dimension != nil {
			for i, entity := range entities {
				if *dimension == string(entity) {
					receipts[i] = nativeReceiptTime(t, string(fact.Candidates[0].Times.ReceivedAt.UnixNanoseconds))
				}
			}
		}
	}
	traffic := func() string {
		return fmt.Sprintf("connections=%d requests=%d replies=%d/%d", h.wire.connections.Load(),
			link.requests.Load(), link.measurements[0].Load(), link.measurements[1].Load())
	}
	instance := string(h.ref.Instance)
	want := nativeExpectation{protocol: peerMetricLabel, started: started, instances: []string{instance}}
	// The fixture's only allowlisted peer is configured first, so its point
	// name has no peer prefix. The entity addresses supply distinct indices.
	first, second := "evse/"+instance+"/1/power", "evse/"+instance+"/2/power"
	composed := composedNativeRoute(t)
	before := time.Now()
	served := requireQuietScrape(t, composed, want, traffic, func() {})
	after := time.Now()
	served.requireExactly(t, map[string]string{"power/" + first: "3711", "power/" + second: "4857"})
	for i, point := range []string{first, second} {
		if receipts[i].Before(started) || receipts[i].After(before) {
			t.Fatalf("no acquisition receipt for peer entity %d", i+1)
		}
		served.requireAge(t, point, before.Sub(receipts[i]), after.Sub(receipts[i]))
	}
}
