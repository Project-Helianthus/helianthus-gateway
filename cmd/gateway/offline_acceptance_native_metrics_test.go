package main

import (
	"context"
	"fmt"
	"maps"
	"math"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

// composedNative is one composed metrics route and the transport handler of the
// store it wraps.
type composedNative struct{ route, transport http.Handler }

// composedNativeRoute starts the HTTP server over the bound driver host, on an
// in-memory listener, and returns the handler that the server serves.
func composedNativeRoute(t *testing.T) composedNative {
	t.Helper()
	// A family fixture can hold the metric store for surfaces of its own.
	closeGatewayMetricStore()
	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr, cfg.MDNSAdvertise, cfg.PortalPath = "127.0.0.1:0", false, ""
	builder, broadcast := composedSurfaceHTTPParts()
	store := newSyntheticHostStore(cfg)
	listen := listenHTTPControlPlane
	defer func() { listenHTTPControlPlane = listen }()
	listenHTTPControlPlane = func(string, string) (net.Listener, error) { return newM57Listener(), nil }
	server, _, err := startHTTPServer(t.Context(), cfg, builder, broadcast, nil, nil, nil, store,
		nil, nil, nil, nil, gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil,
		&gatewayRuntimeControl{hub: newTestSemanticHub(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := shutdownHTTPControlPlane(server); err != nil {
			t.Errorf("shut down the HTTP server: %v", err)
		}
	})
	return composedNative{route: server.Handler, transport: store.MetricsHandler()}
}

// nativeSeriesUnits is the constant unit label of each native value family.
var nativeSeriesUnits = map[string]string{
	"temperature": "kelvin", "temperature_difference": "kelvin", "pressure": "pascals",
	"volume_flow": "cubic_meters_per_second", "energy": "joules", "power": "watts",
	"time": "seconds", "ratio": "ratio", "count": "count", "rotational_speed": "hertz",
	"frequency": "hertz", "current": "amperes", "voltage": "volts",
}

var (
	nativeSampleLine  = regexp.MustCompile(`^helianthus_native_([a-z_]+)\{([^}]*)\} (\S+)$`)
	nativeSampleLabel = regexp.MustCompile(`([a-z_]+)="([^"]*)"`)
)

// nativeScrape is the native section of one scrape. A value is keyed by
// family/device/instance/index/point and an age by device/instance/index/point.
type nativeScrape struct {
	values map[string]string
	ages   map[string]float64
}

// nativeExpectation is what every native series of one family has to carry.
type nativeExpectation struct {
	protocol  string
	instances []string
	started   time.Time
}

// read parses the native section and checks the labels, the family unit and the
// validity of every series.
func (want nativeExpectation) read(t *testing.T, body string) nativeScrape {
	t.Helper()
	out := nativeScrape{values: map[string]string{}, ages: map[string]float64{}}
	// A record source can date its first receipt shortly before the start.
	bound := time.Since(want.started) + 2*time.Second
	overflow := 0
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "helianthus_native_") {
			continue
		}
		if line == "helianthus_native_render_overflow 0" {
			overflow++
			continue
		}
		match := nativeSampleLine.FindStringSubmatch(line)
		if match == nil {
			t.Fatalf("unreadable native sample %q", line)
		}
		family, sample := match[1], match[3]
		labels := map[string]string{}
		for _, label := range nativeSampleLabel.FindAllStringSubmatch(match[2], -1) {
			if _, duplicate := labels[label[1]]; duplicate {
				t.Fatalf("duplicate label in native sample %q", line)
			}
			labels[label[1]] = label[2]
		}
		if index, indexed := labels["index"]; indexed {
			n, err := strconv.ParseUint(index, 10, 64)
			if err != nil || strconv.FormatUint(n, 10) != index {
				t.Fatalf("invalid point index in native sample %q", line)
			}
		}
		names := slices.Sorted(maps.Keys(labels))
		names = slices.DeleteFunc(names, func(name string) bool { return name == "index" })
		unit := nativeSeriesUnits[family]
		if family == "point_age" {
			unit = "seconds"
		}
		if !slices.Equal(names, []string{"device", "driver_instance", "point", "protocol", "unit"}) ||
			unit == "" || labels["unit"] != unit || labels["protocol"] != want.protocol ||
			!slices.Contains(want.instances, labels["driver_instance"]) {
			t.Fatalf("native series outside its contract: %q", line)
		}
		point := strings.Join([]string{labels["device"], labels["driver_instance"], labels["index"], labels["point"]}, "/")
		if family == "point_age" {
			age, err := strconv.ParseFloat(sample, 64)
			if _, duplicate := out.ages[point]; duplicate || err != nil || math.IsNaN(age) || age < 0 || age > bound.Seconds() {
				t.Fatalf("native age %q: duplicate=%t error=%v bound=%s", line, duplicate, err, bound)
			}
			out.ages[point] = age
			continue
		}
		key := family + "/" + point
		if _, duplicate := out.values[key]; duplicate {
			t.Fatalf("duplicate native series %q", line)
		}
		out.values[key] = sample
	}
	if overflow != 1 {
		t.Fatalf("scrape did not report zero withheld series: %d", overflow)
	}
	for key := range out.values {
		_, point, _ := strings.Cut(key, "/")
		if _, held := out.ages[point]; !held {
			t.Fatalf("value %s has no observation age", key)
		}
	}
	return out
}

// require checks that each wanted series is served with exactly its value.
func (s nativeScrape) require(t *testing.T, want map[string]string) {
	t.Helper()
	for _, key := range slices.Sorted(maps.Keys(want)) {
		if got, ok := s.values[key]; !ok || got != want[key] {
			t.Errorf("native series %s = %q (served=%t), want %q", key, got, ok, want[key])
		}
	}
}

// requireExactly additionally checks that no other value is served, and that no
// age is held for anything but the wanted values.
func (s nativeScrape) requireExactly(t *testing.T, want map[string]string) {
	t.Helper()
	s.require(t, want)
	for _, key := range slices.Sorted(maps.Keys(s.values)) {
		if _, ok := want[key]; !ok {
			t.Errorf("unexpected native series %s = %q", key, s.values[key])
		}
	}
	if len(s.ages) != len(want) {
		t.Errorf("scrape holds %d observation ages for %d values", len(s.ages), len(want))
	}
}

// requireQuietScrape scrapes the composed route twice. The scrapes serve the
// same values beside the transport families and samples, and leave the source
// traffic as it was after settle.
func requireQuietScrape(t *testing.T, composed composedNative, want nativeExpectation, traffic func() string, settle func()) nativeScrape {
	t.Helper()
	core := m38Scrape(t, composed.transport)
	settle()
	before := traffic()
	body := m38Scrape(t, composed.route)
	first := want.read(t, body)
	second := want.read(t, m38Scrape(t, composed.route))
	settle()
	if after := traffic(); after != before {
		t.Fatalf("scrape changed the source traffic: %s -> %s", before, after)
	}
	if !maps.Equal(first.values, second.values) {
		t.Fatal("repeated scrapes of the same acquisition served different values")
	}
	served := map[string]bool{}
	for _, line := range strings.Split(body, "\n") {
		served[prometheusSeriesKey(line)] = true
	}
	declared, sampled := 0, 0
	for _, line := range strings.Split(core, "\n") {
		if strings.HasPrefix(line, "# TYPE ") {
			declared++
			if !strings.Contains(body, line+"\n") {
				t.Errorf("composed scrape lost the transport declaration %q", line)
			}
		}
		if key := prometheusSeriesKey(line); key != "" {
			sampled++
			if !served[key] {
				t.Errorf("composed scrape lost the transport sample %q", line)
			}
		}
	}
	if declared == 0 || sampled == 0 {
		t.Fatalf("no transport exposition to compare: %d families, %d samples", declared, sampled)
	}
	return first
}

// fieldbusTraffic reports every open, close, receive observation and queued
// record of the receive-only sources. Each report empties the one-slot receive
// notification of every input into a running count, so a receive that enters
// after a report changes the next one.
func fieldbusTraffic(sources *recordedFieldbusSources) func() string {
	receives := map[*recordedFieldbusInput]int{}
	return func() string {
		sources.mu.Lock()
		defer sources.mu.Unlock()
		var out []string
		for name, inputs := range sources.inputs {
			for i, input := range inputs {
				select {
				case <-input.waiting:
					receives[input]++
				default:
				}
				out = append(out, fmt.Sprintf("%s/%d closes=%d receives=%d queued=%d",
					name, i, input.closes.Load(), receives[input], len(input.records)))
			}
		}
		slices.Sort(out)
		return fmt.Sprint(out, sources.opens)
	}
}

// requireReceiveDetected receives once while the notification of an earlier
// receive is still pending: the traffic report has to change.
func requireReceiveDetected(t *testing.T) {
	input := newRecordedFieldbusInput(0)
	traffic := fieldbusTraffic(&recordedFieldbusSources{
		inputs: map[string][]*recordedFieldbusInput{"source": {input}},
	})
	receive := func() {
		input.enqueue(t, t.Context(), recordedFieldbusRecord{})
		if _, _, _, err := input.receive(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	receive()
	before := traffic()
	receive()
	if after := traffic(); after == before {
		t.Fatalf("receive went undetected: %s", after)
	}
}

// requireExpiredValues waits out the freshness window of receive-only points:
// every age stays and no value is served.
func requireExpiredValues(t *testing.T, composed composedNative, want nativeExpectation, traffic func() string, window time.Duration, fresh nativeScrape) {
	t.Helper()
	if window <= 0 {
		t.Fatalf("no configured freshness window: %s", window)
	}
	time.Sleep(window)
	synctest.Wait()
	expired := requireQuietScrape(t, composed, want, traffic, synctest.Wait)
	if len(expired.values) != 0 {
		t.Errorf("values served past their window: %v", expired.values)
	}
	if !slices.Equal(slices.Sorted(maps.Keys(expired.ages)), slices.Sorted(maps.Keys(fresh.ages))) {
		t.Errorf("held ages after the window = %v, want the points of %v", expired.ages, fresh.ages)
	}
}

// requireWithdrawnPoints stops the running instances that acquired the points and
// scrapes the same route: neither a value nor an age is left, the transport
// families stay and the scrapes read no source.
func requireWithdrawnPoints(t *testing.T, composed composedNative, want nativeExpectation, traffic func() string, settle func(), opened *gatewayHost, refs ...life.Ref) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	for _, ref := range refs {
		state, err := opened.site.Snapshot(ref)
		if err != nil || state.ObservedState != life.ObservedRunning {
			t.Fatalf("%s before the stop: %+v, %v", ref, state, err)
		}
		requireRecoveryFixtureDecision(t, ctx, opened.site, ref, life.MethodStop, state.DesiredRevision)
		waitForGatewayHostState(t, ctx, opened, ref, life.ObservedStopped)
	}
	left := requireQuietScrape(t, composed, want, traffic, settle)
	if len(left.values) != 0 || len(left.ages) != 0 {
		t.Errorf("withdrawn points still served: values %v, ages %v", left.values, left.ages)
	}
}

// awaitAcquiredSource waits until the acquiring instances run and then until
// the source has been idle for longer than one request gap. It does not scrape,
// so the traffic baseline precedes the first scrape of the metrics route.
func awaitAcquiredSource(t *testing.T, opened *gatewayHost, traffic func() string, gap time.Duration, refs ...life.Ref) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	for _, ref := range refs {
		waitForGatewayHostState(t, ctx, opened, ref, life.ObservedRunning)
	}
	last, since := traffic(), time.Now()
	awaitConnectedCondition(t, ctx, "an idle source", func() bool {
		if now := traffic(); now != last {
			last, since = now, time.Now()
		}
		return time.Since(since) > gap
	})
}

func nativeSolarInverter(t *testing.T) {
	want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[1]), started: time.Now()}
	fixture := loadInverterFixture(t)
	want.instances = fixture.Instances[:]
	first, second := h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0")
	// Inverter model offsets: 14 and 16 are two phase voltages, 20 power, 22
	// frequency, 30 lifetime energy in watt-hours and 38 cabinet temperature.
	// The second phase voltage is the not-implemented float.
	setInverterImage(first, h08Words(map[int]float32{
		14: 230.5, 16: float32(math.NaN()), 20: 4_321.5, 22: 50, 30: 7_200, 38: 25.5,
	}))
	fixture.Images["sibling"].Measurements[30] = 3_600
	setInverterImage(second, fixture.image(t, "sibling"))
	wires := []*inverterReadWire{
		observeInverterWire(t, first, fixture.MeasurementBlock),
		observeInverterWire(t, second, fixture.MeasurementBlock),
	}
	traffic := func() string {
		var out []string
		for _, wire := range wires {
			wire.mu.Lock()
			out = append(out, fmt.Sprintf("connections=%d requests=%d", wire.accepted, len(wire.requests)))
			wire.mu.Unlock()
		}
		return strings.Join(out, "; ")
	}
	cfg := fixture.configured(t, "native_mcp", wires[0].endpoint, wires[1].endpoint)
	bindings, _ := h08OpenBindings(t, cfg, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(bindings.host, nil)
	composed := composedNativeRoute(t)
	const gap = 500 * time.Millisecond
	settle := func() { time.Sleep(gap) }
	refs := bindings.declarations().refs
	acquiring := []life.Ref{refs[runtimecontrol.DriverID(fixture.Instances[0])], refs[runtimecontrol.DriverID(fixture.Instances[1])]}
	awaitAcquiredSource(t, bindings.host, traffic, gap, acquiring...)
	for _, wire := range wires {
		fixture.assertAcquired(t, wire.snapshot())
	}

	served := requireQuietScrape(t, composed, want, traffic, settle)
	primary, sibling := "inverter/"+fixture.Instances[0]+"//m113.", "inverter/"+fixture.Instances[1]+"//m113."
	served.require(t, map[string]string{
		"power/" + primary + "W":            "4321.5",
		"frequency/" + primary + "Hz":       "50",
		"energy/" + primary + "WH":          "25920000",
		"voltage/" + primary + "PhVphA":     "230.5",
		"temperature/" + primary + "TmpCab": "298.65",
		"power/" + sibling + "W":            "812.25",
		"frequency/" + sibling + "Hz":       "59.5",
		"energy/" + sibling + "WH":          "12960000",
		"temperature/" + sibling + "TmpCab": "273.15",
	})
	// An unimplemented register holds neither a value nor an age.
	if _, held := served.ages[primary+"PhVphB"]; held {
		t.Error("the unimplemented phase voltage holds an observation")
	}
	requireWithdrawnPoints(t, composed, want, traffic, settle, bindings.host, acquiring...)
}

func nativePlantLogger(t *testing.T) {
	want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[1]), started: time.Now()}
	scenario := loadPlantLoggerScenario(t)
	peer := scenario.serve(t, "127.0.0.1:0", scenario.shortListing(t, nil))
	reads := scenario.open(t, map[string]string{"array": peer.listener.Addr().String()})
	plantLoggerRequireState(t, reads, "array", life.ObservedRunning)
	instance := string(scenario.InstanceIDs["array"])
	want.instances = []string{instance}
	traffic := func() string {
		connections, frames := peer.traffic()
		return fmt.Sprintf("connections=%d requests=%d", connections, len(frames))
	}
	composed := composedNativeRoute(t)
	const gap = plantLoggerGap + 500*time.Millisecond
	settle := func() { time.Sleep(gap) }
	acquiring := reads.bindings.declarations().refs[scenario.InstanceIDs["array"]]
	awaitAcquiredSource(t, reads.bindings.host, traffic, gap, acquiring)

	served := requireQuietScrape(t, composed, want, traffic, settle)
	inverter := "inverter/" + instance + "/"
	served.require(t, map[string]string{
		"energy/" + inverter + "/energy_accumulated":     "151200000000",
		"energy/" + inverter + "/p2.energy_accumulated":  "156600000000",
		"power/" + inverter + "/rated_power":             "8000",
		"power/" + inverter + "/p2.active_limit":         "8800",
		"voltage/" + inverter + "1/pv_string_voltage":    "612.8",
		"current/" + inverter + "1/pv_string_current":    "1.1",
		"voltage/" + inverter + "3/pv_string_voltage":    "620.4",
		"voltage/" + inverter + "7/p2.pv_string_voltage": "485",
		"current/" + inverter + "8/p2.pv_string_current": "0.88",
	})
	requireWithdrawnPoints(t, composed, want, traffic, settle, reads.bindings.host, acquiring)
}

func nativeInverterDongle(t *testing.T) {
	want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[1]), started: time.Now()}
	scenario := loadInverterDongleScenario(t)
	peer := scenario.serve(t, "127.0.0.1:0", nil)
	// The bound covers the spaced first cycle and the reads after it.
	host := scenario.open(t, map[string]string{"roof": peer.listener.Addr().String()}, 3*scenario.acquisition())
	host.await(t, "roof", life.ObservedRunning)
	instance := string(scenario.InstanceIDs["roof"])
	want.instances = []string{instance}
	traffic := func() string {
		connections, frames := peer.traffic()
		return fmt.Sprintf("connections=%d requests=%d", connections, len(frames))
	}
	// A request that a scrape caused would follow within one spacing.
	gap := scenario.gap() + time.Second
	composed := composedNativeRoute(t)
	settle := func() { time.Sleep(gap) }
	acquiring := host.bindings.declarations().refs[scenario.InstanceIDs["roof"]]
	awaitAcquiredSource(t, host.bindings.host, traffic, gap, acquiring)

	served := requireQuietScrape(t, composed, want, traffic, settle)
	inverter, battery, meter := "inverter/"+instance+"/", "battery/"+instance+"/", "meter/"+instance+"/"
	served.require(t, map[string]string{
		"power/" + inverter + "/active_power":                 "466",
		"power/" + inverter + "/input_power":                  "486",
		"power/" + inverter + "/plant_ac_power":               "6900",
		"energy/" + inverter + "/energy_accumulated":          "54000000000",
		"voltage/" + inverter + "1/pv_string_voltage":         "655",
		"current/" + inverter + "1/pv_string_current":         "0.71",
		"voltage/" + battery + "1/storage_unit_bus_voltage":   "512",
		"ratio/" + battery + "1/storage_unit_state_of_charge": "0.6",
		"voltage/" + meter + "/phase_a_voltage":               "230.1",
		"current/" + meter + "/phase_c_current":               "5.14",
		"power/" + meter + "/active_power":                    "3400",
		"power/" + meter + "/plant_grid_exchange_power":       "-3400",
		"ratio/" + meter + "/power_factor":                    "0.987",
		"energy/" + meter + "/export_active_energy":           "4444416000",
	})
	requireWithdrawnPoints(t, composed, want, traffic, settle, host.bindings.host, acquiring)
}

func nativeBatterySerial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[1]), started: time.Now()}
		fixture := startBatterySerialFixture(t, false)
		fixture.line(t, fixture.primaryPath, 1)
		synctest.Wait()
		primary, sibling := string(fixture.primary.Instance), string(fixture.sibling.Instance)
		want.instances = []string{primary, sibling}
		traffic := func() string {
			fixture.mu.Lock()
			defer fixture.mu.Unlock()
			var out []string
			for path, lines := range fixture.lines {
				for i, line := range lines {
					line.mu.Lock()
					out = append(out, fmt.Sprintf("%s/%d requests=%d closed=%t", path, i, len(line.requests), line.closed))
					line.mu.Unlock()
				}
			}
			slices.Sort(out)
			return strings.Join(out, "; ")
		}

		// The cells are numbered from 1. Cell 19 is the zero placeholder word
		// and so has no series.
		cells := []string{
			"3.301", "3.302", "3.3", "3.305", "3.31", "3.299", "3.308", "3.307",
			"3.306", "3.304", "3.303", "3.309", "3.311", "3.312", "3.313", "3.314",
			"3.295", "3.296", "", "3.35", "3.31", "3.31", "3.31", "3.31",
			"3.31", "3.31", "3.31", "3.31", "3.31", "3.31", "3.31", "3.31",
		}
		values := map[string]string{}
		for instance, soc := range map[string]string{primary: "0.75", sibling: "0.41"} {
			pack := "battery/" + instance + "/"
			values["ratio/"+pack+"/soc"] = soc
			values["voltage/"+pack+"/voltage"] = "52"
			values["current/"+pack+"/current"] = "-1"
			values["temperature/"+pack+"/temperature"] = "298.15"
			values["count/"+pack+"/cycle_count"] = "47"
			values["time/"+pack+"/charge_time"] = "3600"
			values["voltage/"+pack+"/average_cell_voltage"] = "3.321"
			values["voltage/"+pack+"/floating_pack_voltage"] = "54.8"
			for i, volts := range cells {
				if volts != "" {
					values["voltage/"+pack+strconv.Itoa(i+1)+"/cell_voltage"] = volts
				}
			}
		}
		composed := composedNativeRoute(t)
		requireQuietScrape(t, composed, want, traffic, synctest.Wait).requireExactly(t, values)
		requireWithdrawnPoints(t, composed, want, traffic, synctest.Wait, fixture.host, fixture.primary, fixture.sibling)
	})
}

func nativeBatteryModules(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[2]), started: time.Now()}
		fixture := startBatteryModules(t, false, false)
		fixture.deliver(t, fixture.input, "initial")
		fixture.deliver(t, fixture.peer, "peer")
		synctest.Wait()
		primary, sibling := string(fixture.primary.Instance), string(fixture.sibling.Instance)
		want.instances = []string{primary, sibling}
		values := map[string]string{}
		for instance, soc := range map[string]string{primary: "0.8", sibling: "0.41"} {
			pack := "battery_pack/" + instance + "//"
			values["ratio/"+pack+"soc"] = soc
			values["ratio/"+pack+"soh"] = "0.95"
			values["voltage/"+pack+"pack_voltage"] = "50"
			values["current/"+pack+"pack_current"] = "-12.5"
			values["temperature/"+pack+"maximum_cell_temperature"] = "298.25"
		}
		traffic := fieldbusTraffic(fixture.sources)
		composed := composedNativeRoute(t)
		served := requireQuietScrape(t, composed, want, traffic, synctest.Wait)
		served.requireExactly(t, values)
		requireExpiredValues(t, composed, want, traffic, fixture.maxAge, served)
		requireWithdrawnPoints(t, composed, want, traffic, synctest.Wait, fixture.host, fixture.primary, fixture.sibling)
	})
}

func nativePowerConversion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[2]), started: time.Now()}
		fixture := startPowerConversionFixture(t, powerConversionSetup{})
		fixture.acquire(t)
		synctest.Wait()
		primary, sibling := string(fixture.ref.Instance), string(fixture.peer.Instance)
		want.instances = []string{primary, sibling}
		first, second := "battery_pack/"+primary+"//", "battery_pack/"+sibling+"//"
		traffic := fieldbusTraffic(fixture.sources)
		composed := composedNativeRoute(t)
		served := requireQuietScrape(t, composed, want, traffic, synctest.Wait)
		served.requireExactly(t, map[string]string{
			"temperature/" + first + "average_temperature":  "298.15",
			"voltage/" + first + "cell_voltage_spread":      "0.015",
			"current/" + first + "current":                  "-1",
			"count/" + first + "cycles":                     "42",
			"voltage/" + first + "output_port_voltage":      "53.1",
			"ratio/" + first + "soc":                        "0.75",
			"ratio/" + first + "soh":                        "0.98",
			"current/" + second + "current":                 "2.5",
			"temperature/" + second + "minimum_temperature": "293.15",
			"voltage/" + second + "pack_voltage":            "48",
			"ratio/" + second + "soc":                       "0.41",
			"ratio/" + second + "soh":                       "0.9",
		})
		requireExpiredValues(t, composed, want, traffic, time.Duration(fixture.primary.Options.CacheAge), served)
		requireWithdrawnPoints(t, composed, want, traffic, synctest.Wait, fixture.host, fixture.ref, fixture.peer)
	})
}

func nativeBatteryLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		want := nativeExpectation{protocol: nativePointLabel(nativePointContracts[2]), started: time.Now()}
		fixture := startBatteryLink(t, false, false)
		fixture.deliver(t, fixture.input, fixture.fixture.Initial)
		fixture.deliver(t, fixture.sibling, fixture.fixture.Sibling)
		synctest.Wait()
		primary, peer := string(fixture.primary.Instance), string(fixture.peer.Instance)
		want.instances = []string{primary, peer}
		traffic := fieldbusTraffic(fixture.sources)
		composed := composedNativeRoute(t)
		served := requireQuietScrape(t, composed, want, traffic, synctest.Wait)
		served.requireExactly(t, map[string]string{
			"count/battery_pack/" + primary + "/1/fine_cycles": "2.5",
			"count/battery_pack/" + peer + "/1/fine_cycles":    "2.8",
		})
		var options struct {
			Options struct {
				CacheAge time.Duration `json:"cache_age"`
			} `json:"options"`
		}
		linkDecode(t, fixture.fixture.Primary, &options)
		requireExpiredValues(t, composed, want, traffic, options.Options.CacheAge, served)
		requireWithdrawnPoints(t, composed, want, traffic, synctest.Wait, fixture.host, fixture.primary, fixture.peer)
	})
}

// TestComposedNativeMetricsFamilies scrapes the native point families of the
// composed metrics route after each family's own acquisition from its synthetic
// wire or record source.
func TestComposedNativeMetricsFamilies(t *testing.T) {
	for _, family := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"solar_inverter", nativeSolarInverter},
		{"plant_logger", nativePlantLogger},
		{"inverter_dongle", nativeInverterDongle},
		{"battery_serial", nativeBatterySerial},
		{"battery_modules", nativeBatteryModules},
		{"battery_conversion", nativePowerConversion},
		{"battery_link", nativeBatteryLink},
		{"rtu_inverter", nativeRTUInverter},
		{"gen3_charger", nativeGen3Charger},
		{"refrigerant_zones", nativeVariableRefrigerant},
		{"energy_manager", nativeEnergyManager},
		{"source_receive_detection", requireReceiveDetected},
	} {
		t.Run(family.name, family.run)
	}
}
