package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/releasecheck"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// retainedPointContract is the contract of the heating driver's retained points.
const retainedPointContract driver.SchemaRef = "ebusreg.retained_point"

type metricNamespaceCaptures struct {
	namespaceCuts
	count int
}

func (c *metricNamespaceCaptures) Capture(ctx context.Context, filter driver.Filter) (tree.CutView, error) {
	c.count++
	return c.namespaceCuts.Capture(ctx, filter)
}

func TestNativePointScrapeUsesOneTreeCapture(t *testing.T) {
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	captures := &metricNamespaceCaptures{namespaceCuts: namespaceCuts{catalog: catalog}}
	runtimeTree, err := tree.New(tree.Config{
		Registry:   tree.RegistryConfig{Installation: "installation.test", Bridge: "bridge.test", Incarnation: "incarnation.test", Lifecycle: namespaceLife{}},
		Cuts:       captures,
		Operations: namespaceOperations{},
	})
	if err != nil {
		t.Fatal(err)
	}
	const namespace, instance = "family.metrics", "inst.one"
	if err := runtimeTree.Registry.Reserve(driver.Namespace{Owner: "owner.metrics", Key: namespace}, []driver.InstanceKey{instance}); err != nil {
		t.Fatal(err)
	}
	registry, err := runtimeTree.Registry.Bind(namespace, instance, 1)
	if err != nil {
		t.Fatal(err)
	}
	node, err := registry.Node(driver.NodeSpec{Kind: "native.device.meter", Local: "point.one", Contract: "ebusreg.retained_point"})
	if err != nil {
		t.Fatal(err)
	}
	var retained string
	if err := registry.ObserveMember(node, driver.MemberSpec{Local: "power", Schema: "ebusreg.retained_point.number", Units: "unit.watt", Mode: "retained", Scope: "scope.test"}, func(context.Context) (driver.NativeObservation, error) {
		return driver.NativeObservation{Encoded: []byte(retained), Freshness: semreg.FreshnessFresh}, nil
	}); err != nil {
		t.Fatal(err)
	}

	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree = runtimeTree
	handler := newGatewayMetricsHandler(newSyntheticHostStore(ebusgateway.Config{}), metrics)
	for _, value := range []string{"23", "47"} {
		retained = value
		before := captures.count
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		// One read of the cut source is the semantic cut of the publications,
		// the other the one tree capture that all native points are read from.
		if got := captures.count - before; got != 2 {
			t.Fatalf("scrape read the cut source %d times, want 2", got)
		}
		series := `helianthus_native_power{device="meter",driver_instance="inst.one",point="power",protocol="` + fixtureNativeProtocol + `",unit="watts"} `
		body := res.Body.String()
		if res.Code != http.StatusOK || strings.Count(body, series) != 1 || !strings.Contains(body, series+value+"\n") {
			t.Fatalf("scrape status %d did not render one sample for retained value %s", res.Code, value)
		}
		if !strings.Contains(body, "helianthus_native_render_overflow 0\n") {
			t.Fatal("scrape rendered duplicate native series")
		}
	}
}

func TestNativePointScrapeKeepsFirstIdentity(t *testing.T) {
	for _, freshness := range []semreg.Freshness{semreg.FreshnessFresh, semreg.FreshnessStale} {
		t.Run(string(freshness), func(t *testing.T) {
			runtimeTree := namespaceFixture(t, nil)
			const namespace, instance = "family.metrics", "inst.one"
			if err := runtimeTree.Registry.Reserve(driver.Namespace{Owner: "owner.metrics", Key: namespace}, []driver.InstanceKey{instance}); err != nil {
				t.Fatal(err)
			}
			registry, err := runtimeTree.Registry.Bind(namespace, instance, 1)
			if err != nil {
				t.Fatal(err)
			}
			registerResource := func() driver.NodeRef {
				t.Helper()
				resource, err := registry.Node(driver.NodeSpec{Kind: "resource.inverter", Local: "resource.one", Contract: "contract.resource"})
				if err != nil {
					t.Fatal(err)
				}
				return resource
			}
			resource := registerResource()
			add := func(id driver.NodeID, point driver.MemberID, obs *driver.NativeObservation) {
				t.Helper()
				node, err := registry.Node(driver.NodeSpec{Parent: &resource, Kind: "native.device.controller", Local: id, Contract: "ebusreg.retained_point"})
				if err != nil {
					t.Fatal(err)
				}
				spec := driver.MemberSpec{Local: point, Schema: "ebusreg.retained_point.number", Units: "unit.watt", Mode: "retained", Scope: "scope.test"}
				if err := registry.ObserveMember(node, spec, func(context.Context) (driver.NativeObservation, error) {
					return *obs, nil
				}); err != nil {
					t.Fatal(err)
				}
			}

			ageA, ageB, ageSibling := semreg.Uint64("2000000000"), semreg.Uint64("7000000000"), semreg.Uint64("3000000000")
			first := driver.NativeObservation{Encoded: []byte("23"), Raw: []byte("opaque_first"), Freshness: freshness, Age: &ageA}
			second := driver.NativeObservation{Encoded: []byte("47"), Raw: []byte("opaque_second"), Freshness: semreg.FreshnessFresh, Age: &ageB}
			sibling := driver.NativeObservation{Encoded: []byte("11"), Freshness: semreg.FreshnessFresh, Age: &ageSibling}
			add("opaque.first", "power", &first)
			add("opaque.second", "power", &second)
			add("opaque.sibling", "other_power", &sibling)

			metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
			if err != nil {
				t.Fatal(err)
			}
			metrics.tree = runtimeTree
			store := newSyntheticHostStore(ebusgateway.DefaultConfig())
			target := newGatewayMetricsHandler(store, metrics)
			check := func(body, point, value, age string) {
				t.Helper()
				for family, want := range map[string]string{"power": value, "point_age": age} {
					unit := "watts"
					if family == "point_age" {
						unit = "seconds"
					}
					prefix := `helianthus_native_` + family + `{device="controller",driver_instance="inst.one",point="` + point + `",protocol="` + fixtureNativeProtocol + `",unit="` + unit + `"} `
					count := 0
					if want != "" {
						count = 1
					}
					if strings.Count(body, prefix) != count || (count == 1 && !strings.Contains(body, prefix+want+"\n")) {
						t.Errorf("want %d %q samples with value %q", count, prefix, want)
					}
				}
				for _, hidden := range []string{"opaque.", "opaque_", "resource.inverter", "family.metrics", "native.device.controller"} {
					if strings.Contains(body, hidden) {
						t.Errorf("scrape exposed %q", hidden)
					}
				}
			}
			value := "23"
			if freshness == semreg.FreshnessStale {
				value = ""
			}
			body := m38Scrape(t, target)
			check(body, "power", value, "2")
			check(body, "other_power", "11", "3")
			if !strings.Contains(body, "helianthus_native_render_overflow 1\n") {
				t.Fatal("expected one colliding value to be withheld")
			}

			// Evict the held observation while keeping its native registration,
			// as an owner does when a replacement has a different reference.
			first = driver.NativeObservation{Absent: true}
			var group sync.WaitGroup
			for range 8 {
				group.Add(1)
				go func() {
					defer group.Done()
					res := httptest.NewRecorder()
					target.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/metrics", nil))
					check(res.Body.String(), "power", "", "")
					check(res.Body.String(), "other_power", "11", "3")
				}()
			}
			group.Wait()
			// A replacement first registered after eviction also cannot take
			// ownership. A new scrape target admits that replacement.
			second = driver.NativeObservation{Absent: true}
			replacement := driver.NativeObservation{Encoded: []byte("59"), Freshness: semreg.FreshnessFresh, Age: &ageB}
			add("opaque.replacement", "power", &replacement)
			check(m38Scrape(t, target), "power", "", "")
			independentMetrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
			if err != nil {
				t.Fatal(err)
			}
			independentMetrics.tree = runtimeTree
			independent := newGatewayMetricsHandler(store, independentMetrics)
			check(m38Scrape(t, independent), "power", "59", "7")

			// Re-register the same scoped members in a new generation. The
			// original identity can publish when its sample returns.
			runtimeTree.Registry.Fence(tree.Fence{
				Instance: tree.InstanceRef{Driver: "owner.metrics", Instance: instance}, Generation: 1,
			})
			registry, err = runtimeTree.Registry.Bind(namespace, instance, 2)
			if err != nil {
				t.Fatal(err)
			}
			resource = registerResource()
			first = driver.NativeObservation{Encoded: []byte("31"), Freshness: semreg.FreshnessFresh, Age: &ageA}
			add("opaque.first", "power", &first)
			add("opaque.replacement", "power", &replacement)
			add("opaque.sibling", "other_power", &sibling)
			check(m38Scrape(t, target), "power", "31", "2")
			check(m38Scrape(t, independent), "power", "59", "7")
		})
	}
}

func TestNativePointScrapeRequiresDeclaredFreshQuantity(t *testing.T) {
	age := semreg.Uint64("2000000000")
	published := []namespacePublished{
		{point: "absolute", schema: "ebusreg.retained_point.temperature", unit: "unit.kelvin", encoded: "295", freshness: semreg.FreshnessFresh},
		{point: "interval", schema: "ebusreg.retained_point.temperature_difference", unit: "unit.kelvin", encoded: "5", freshness: semreg.FreshnessFresh},
		{point: "bare_kelvin", unit: "unit.kelvin", encoded: "5", freshness: semreg.FreshnessFresh},
		{point: "wrong_unit", schema: "ebusreg.retained_point.temperature_difference", unit: "unit.watt", encoded: "5", freshness: semreg.FreshnessFresh},
		{point: "unknown_schema", schema: "schema.number", unit: "unit.watt", encoded: "5", freshness: semreg.FreshnessFresh},
		{point: "unknown_contract", contract: "contract.undocumented", unit: "unit.watt", encoded: "5", freshness: semreg.FreshnessFresh},
		{point: "unknown_class", kind: "resource.inverter", unit: "unit.watt", encoded: "5", freshness: semreg.FreshnessFresh},
		{point: "ambiguous_index", unit: "unit.watt", channel: "01", encoded: "5", freshness: semreg.FreshnessFresh},
		{point: "unset_freshness", unit: "unit.watt", encoded: "5"},
		{point: "only_scalar", unit: "unit.watt", encoded: "5", scalarOnly: true},
	}
	for i := range published {
		published[i].namespace, published[i].instance = "family.metrics", "inst.one"
		if published[i].kind == "" {
			published[i].kind = "controller"
		}
		published[i].age = &age
	}

	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree = namespaceFixture(t, published)
	body := m38Scrape(t, newGatewayMetricsHandler(newSyntheticHostStore(ebusgateway.DefaultConfig()), metrics))
	for _, want := range []string{
		`helianthus_native_temperature{device="controller",driver_instance="inst.one",point="absolute",protocol="` + fixtureNativeProtocol + `",unit="kelvin"} 295`,
		`helianthus_native_temperature_difference{device="controller",driver_instance="inst.one",point="interval",protocol="` + fixtureNativeProtocol + `",unit="kelvin"} 5`,
		`helianthus_native_point_age{device="controller",driver_instance="inst.one",point="unset_freshness",protocol="` + fixtureNativeProtocol + `",unit="seconds"} 2`,
	} {
		if strings.Count(body, want+"\n") != 1 {
			t.Errorf("expected exactly one %q", want)
		}
	}
	for _, item := range published[2:] {
		if item.point == "unset_freshness" {
			continue
		}
		if strings.Contains(body, `point="`+item.point+`"`) {
			t.Errorf("unexpected publication of %q", item.point)
		}
	}
	if strings.Contains(body, "helianthus_native_power{") || strings.Count(body, "helianthus_native_point_age{") != 3 {
		t.Fatal("expected only the two fresh temperatures and three held ages")
	}
}

func TestNativePointScrapeManagedDriverClasses(t *testing.T) {
	// Only the controller-capable gateway publishes the window, so it runs first.
	var window time.Duration
	published := func(t *testing.T) time.Duration {
		t.Helper()
		if window == 0 {
			t.Run("published-window", func(t *testing.T) {
				ctx, client, _ := startManagedNativeGateway(t, true)
				window = publishedNativeWindow(t, ctx, client)
			})
		}
		if window == 0 {
			t.Fatal("no published freshness window")
		}
		return window
	}
	for _, scope := range []struct {
		name           string
		withController bool
	}{
		{"controller-capable", true},
		{"boiler-only", false},
	} {
		t.Run(scope.name, func(t *testing.T) {
			// A nested gateway has to stop before this case starts its own.
			if !scope.withController {
				published(t)
			}
			started := time.Now()
			ctx, client, wire := startManagedNativeGateway(t, scope.withController)
			var want []managedNativePoint
			add := func(device, index, point, family, value string) {
				want = append(want, newManagedNativePoint(device, index, point, family, value))
			}
			add("boiler", "", "flow_temperature", "temperature", "313.15")
			if scope.withController {
				add("controller", "", "flow_temperature", "temperature", "315.65")
				add("controller", "0", "zone_room_temperature", "temperature", "293.65")
				add("controller", "1", "zone_room_temperature", "temperature", "294.65")
				add("controller", "", "cylinder_loading_offset", "temperature_difference", "5")
				add("controller", "", "cylinder_loading_start_hysteresis", "", "")
			}
			// The producer is still admitted: one published cut has to hold every
			// receipt. Only then withdraw it, finish the held read and join it, so
			// the scrape runs while nothing else acquires.
			awaitManagedNativePublication(t, ctx, want)
			before, err := pf02WithdrawDuringSweep(ctx, wire)
			if err != nil {
				t.Fatal(err)
			}

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://pf02.invalid/metrics", nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			data, err := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusOK || err != nil {
				t.Fatalf("scrape status %d, body error %v", resp.StatusCode, err)
			}

			if err := wire.drainAfterScrape(ctx); err != nil {
				t.Fatalf("draining the bus after the scrape: %v", err)
			}
			if after := wire.sent(); after != before {
				t.Fatalf("scrape changed transport activity from %+v to %+v", before, after)
			}

			maxAge := time.Since(started)
			if scope.withController && window == 0 {
				window = publishedNativeWindow(t, ctx, client)
			}
			for _, problem := range checkManagedNativeSamples(string(data), want, published(t), maxAge) {
				t.Error(problem)
			}
			t.Log("managed scrape completed with zero additional arbitrations or symbols after the bus drained")
		})
	}
	t.Run("sweep-longer-than-window", func(t *testing.T) {
		testNativePointScrapeSweepLongerThanWindow(t, published(t))
	})
	t.Run("acquisition-expires-during-sweep", func(t *testing.T) {
		testNativePointScrapeAcquisitionExpiresDuringSweep(t, published(t))
	})
}

// The held sweep read can be ahead of the owner publishing what it read. Wait
// for one detached cut that holds every expected receipt, fresh or stale.
func awaitManagedNativePublication(t *testing.T, ctx context.Context, want []managedNativePoint) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, pf02PhaseTimeout)
	defer cancel()
	metrics := gatewaySemanticMetrics{tree: gatewayComposedTree()}
	var missing []string
	var captureErr error
	defer func() {
		if t.Failed() {
			t.Logf("last native cut: missing receipts for %v, capture error %v", missing, captureErr)
		}
	}()
	awaitConnectedCondition(t, ctx, "managed native publication", func() bool {
		points, err := metrics.namespaceObservations(ctx, time.Now())
		captureErr = err
		if err != nil {
			return false
		}
		held := make(map[string]bool, len(want))
		for _, point := range points {
			if point.AgeSeconds != nil && point.Protocol == fixtureNativeProtocol && point.DriverInstance == heatingInstanceKey {
				held[newManagedNativePoint(point.Device, point.Index, point.Point, "", "").ageSeries] = true
			}
		}
		missing = missing[:0]
		for _, point := range want {
			if !held[point.ageSeries] {
				missing = append(missing, point.ageSeries)
			}
		}
		return len(missing) == 0
	})
}

// startManagedNativeGateway runs the managed gateway until the fixture holds a
// sweep read that follows the retained points. The producer stays admitted and
// the held exchange keeps the sweep from going on; the caller withdraws it.
func startManagedNativeGateway(t *testing.T, withController bool) (context.Context, *http.Client, *pf02Wire) {
	t.Helper()
	wire := &pf02Wire{
		connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
		flight:               &pf02Flight{entered: make(chan struct{}), release: make(chan struct{}), drained: make(chan struct{})},
		identities: map[byte]controllerlessDevice{
			connectedSiteAddresses.heatSource: {
				deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler")),
			},
		},
	}
	targets := []byte{connectedSiteAddresses.heatSource}
	if withController {
		const cylinderLoadingOffset = 0x0029
		const cylinderLoadingStartHysteresis = 0x0027
		wire.site.local(0, 0, cylinderLoadingOffset, siteF32(5))
		wire.site.local(0, 0, cylinderLoadingStartHysteresis, siteF32(math.NaN()))
		// Slots after the two fixture circuits report that they are absent.
		for instance := byte(2); instance <= 0x0A; instance++ {
			wire.site.local(0x02, instance, 0x0002, siteU16(0))
		}
		targets = append(targets, connectedSiteAddresses.controller)
		wire.identities[connectedSiteAddresses.controller] = controllerlessDevice{
			deviceID: "CTLV2", serialRaw: controllerlessSerialRaw("0000000001"),
		}
	} else {
		clear(wire.site.b524)
	}

	listener := newM57Listener()
	listening := make(chan struct{})
	originalListen := listenHTTPControlPlane
	originalRelease := startGatewayReleaseChecker
	t.Cleanup(func() {
		listenHTTPControlPlane = originalListen
		startGatewayReleaseChecker = originalRelease
	})
	listenHTTPControlPlane = func(string, string) (net.Listener, error) {
		close(listening)
		return listener, nil
	}
	startGatewayReleaseChecker = func(*releasecheck.Checker, context.Context) {}

	runCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	wire.flight.ctx = runCtx
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = wire.listen(t)
	cfg.StartupProbeTargets = targets
	cfg.ScanOnStart = true
	cfg.ScanInterval = time.Hour
	// The wire answers or rejects every request at once, but a slow fixture can
	// lose the serial response to a short bound. That leaves an identity without
	// a serial, and the retained receipts are then dropped. The held read must
	// not time out before the producer is withdrawn either.
	cfg.ScanRequestTimeout = pf02PhaseTimeout
	cfg.SemanticRequestTimeout = pf02PhaseTimeout
	cfg.StartupSource.Source = &connectedSiteAddresses.initiator
	cfg.EnableStaticSeedTable = false
	cfg.BroadcastListen = false
	cfg.ObserveFirstEnabled = false
	cfg.HTTPAddr = ":0"
	cfg.MDNSAdvertise = false
	cfg.PortalPath = ""
	cfg.PortalConfigRoot = t.TempDir()
	cfg.SemanticCachePath = filepath.Join(cfg.PortalConfigRoot, "semantic.json")
	cfg.BackgroundScanInterval = 0
	cfg.ScanSource = connectedSiteAddresses.initiator
	cfg.SemanticStateInterval = time.Hour
	cfg.SemanticConfigInterval = time.Hour
	cfg.SemanticDiscoveryInterval = time.Hour
	cfg.SemanticEnergyInterval = time.Hour
	cfg.SemanticRegulatorRecheckInterval = time.Hour
	withRuntimeControlTestState(t, &cfg)

	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = run(runCtx, cfg)
	}()
	t.Cleanup(func() {
		stop()
		<-done
		if runErr != nil {
			t.Errorf("managed gateway: %v", runErr)
		}
	})
	// A hang guard over startup and the whole sweep, which alone can take most of
	// one phase under the race detector.
	held, cancel := context.WithTimeout(runCtx, 4*pf02PhaseTimeout)
	defer cancel()
	for _, step := range []struct {
		name  string
		ready <-chan struct{}
	}{{"its HTTP listener", listening}, {"the held sweep read", wire.flight.entered}} {
		select {
		case <-step.ready:
		case <-done:
			t.Fatalf("managed gateway exited before %s: %v", step.name, runErr)
		case <-held.Done():
			t.Fatalf("managed gateway did not reach %s: %v", step.name, held.Err())
		}
	}
	client := &http.Client{
		Transport: &http.Transport{DialContext: listener.dial, DisableKeepAlives: true},
		Timeout:   pf02PhaseTimeout,
	}
	return runCtx, client, wire
}

// The published values are what a sweep longer than the window leaves behind:
// the first point was read one window before the scrape, the second just inside it.
func testNativePointScrapeSweepLongerThanWindow(t *testing.T, window time.Duration) {
	aged := func(age time.Duration) *semreg.Uint64 {
		value := semreg.Uint64(strconv.FormatInt(int64(age), 10))
		return &value
	}
	runtimeTree := namespaceFixture(t, []namespacePublished{
		{namespace: "family.metrics", instance: "primary", kind: "boiler", point: "flow_temperature", schema: "ebusreg.retained_point.temperature", unit: "unit.kelvin", encoded: "313.15", freshness: semreg.FreshnessStale, age: aged(window)},
		{namespace: "family.metrics", instance: "primary", kind: "controller", point: "cylinder_loading_offset", schema: "ebusreg.retained_point.temperature_difference", unit: "unit.kelvin", encoded: "5", freshness: semreg.FreshnessFresh, age: aged(window - time.Nanosecond)},
	})
	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree = runtimeTree
	body := m38Scrape(t, newGatewayMetricsHandler(newSyntheticHostStore(ebusgateway.DefaultConfig()), metrics))
	want := []managedNativePoint{
		newManagedNativePoint("boiler", "", "flow_temperature", "temperature", "313.15"),
		newManagedNativePoint("controller", "", "cylinder_loading_offset", "temperature_difference", "5"),
	}
	for _, problem := range checkManagedNativeSamples(body, want, window, window) {
		t.Error(problem)
	}
}

func testNativePointScrapeAcquisitionExpiresDuringSweep(t *testing.T, window time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), pf02PhaseTimeout)
	t.Cleanup(cancel)
	wire := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()}}
	// This owner has only a boiler identity. Leave the controller silent so
	// root discovery can publish the serial-qualified boiler as the root.
	clear(wire.site.b524)
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = wire.listen(t)
	cfg.SemanticCachePath = ""
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false
	cfg.ObserveFirstEnabled = false
	cfg.ScanRequestTimeout = 100 * time.Millisecond
	cfg.SemanticRequestTimeout = 100 * time.Millisecond
	// Keep synthetic receipts at or before the host cut's wall clock.
	clock := &surfaceRetentionClock{start: time.Now().Add(-window)}
	host, refresh := startConnectedOwner(t, ctx, cfg, nil, clock.Now)
	devices, err := heatingFactory().Registry(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	devices.Register(controllerlessIdentity(controllerlessHeatSource, "BAI00", controllerlessCatalogPart(t, "Boiler")))
	if err := heatingFactory().Admit(heatingInstanceKey, controllerlessSource, 0); err != nil {
		t.Fatal(err)
	}
	step := func(name string) {
		t.Helper()
		if err := refresh.RunRefreshStep(ctx, name); err != nil {
			t.Fatalf("refresh step %s: %v", name, err)
		}
	}
	step("regulator_capability")
	step("discovery")
	step("boiler_fast")

	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree, metrics.now = host.site.Tree(), clock.Now
	handler := newGatewayMetricsHandler(newSyntheticHostStore(cfg), metrics)
	point := newManagedNativePoint("boiler", "", "flow_temperature", "temperature", "313.15")
	scrape := func(age time.Duration) string {
		t.Helper()
		before := wire.sent()
		body := m38Scrape(t, handler)
		if after := wire.sent(); after != before {
			t.Fatalf("scrape at %s changed bus activity from %+v to %+v", age, before, after)
		}
		ageSample := point.ageSeries + " " + strconv.FormatFloat(age.Seconds(), 'f', -1, 64) + "\n"
		if strings.Count(body, point.ageSeries+" ") != 1 || !strings.Contains(body, ageSample) {
			t.Errorf("expected one flow age sample %q", strings.TrimSpace(ageSample))
		}
		return body
	}
	inside := window - time.Nanosecond
	clock.advance.Store(int64(inside))
	body := scrape(inside)
	if strings.Count(body, point.valueSeries+" ") != 1 || !strings.Contains(body, point.valueSeries+" "+point.value+"\n") {
		t.Errorf("expected flow temperature %s at age %s", point.value, inside)
	}

	// Continue the sweep in a different group while the fast reading expires.
	clock.advance.Store(int64(window))
	before := wire.sent()
	step("boiler_medium")
	if wire.sent() == before {
		t.Fatal("boiler_medium sent no bus traffic")
	}
	if strings.Contains(scrape(window), point.valueSeries+" ") {
		t.Errorf("flow temperature still present at expiry (%s)", window)
	}
}

// managedNativePoint is one point the scrape must account for. An empty value
// means the point has no number to publish, so only its age may appear.
type managedNativePoint struct {
	ageSeries, valueSeries, value string
}

func newManagedNativePoint(device, index, point, family, value string) managedNativePoint {
	indexLabel := ""
	if index != "" {
		indexLabel = fmt.Sprintf(`index=%q,`, index)
	}
	labels := fmt.Sprintf(`{device=%q,driver_instance="primary",%spoint=%q,protocol=%q,unit=`, device, indexLabel, point, fixtureNativeProtocol)
	return managedNativePoint{
		ageSeries:   `helianthus_native_point_age` + labels + `"seconds"}`,
		valueSeries: "helianthus_native_" + family + labels + `"kelvin"}`,
		value:       value,
	}
}

// publishedNativeWindow reads the freshness window from the flow temperature
// facts the running gateway publishes. The retained points state none of their
// own; the points these tests expect are read in the same fast-changing class.
func publishedNativeWindow(t *testing.T, ctx context.Context, client *http.Client) time.Duration {
	t.Helper()
	var list struct {
		Members []struct {
			AssetID string `json:"asset_id"`
		} `json:"members"`
	}
	if err := pf02CallTool(ctx, client, "semantic_v1_resources_list", map[string]any{"page_size": 100}, &list); err != nil {
		t.Fatal(err)
	}
	windows := map[time.Duration]bool{}
	var collect func(any)
	collect = func(node any) {
		switch node := node.(type) {
		case []any:
			for _, child := range node {
				collect(child)
			}
		case map[string]any:
			policy, _ := node["freshness_policy"].(map[string]any)
			id, _ := policy["policy_id"].(string)
			if strings.HasPrefix(id, "ebusreg.freshness.") && strings.HasSuffix(id, ".flow_temperature") {
				text, _ := policy["fresh_for_ns"].(string)
				nanoseconds, err := strconv.ParseInt(text, 10, 64)
				if err != nil || nanoseconds <= 0 {
					t.Fatalf("policy %s has window %q", id, text)
				}
				windows[time.Duration(nanoseconds)] = true
			}
			for _, child := range node {
				collect(child)
			}
		}
	}
	for _, member := range list.Members {
		var snapshot any
		if err := pf02CallTool(ctx, client, "semantic_v1_snapshot_get", map[string]any{"asset_ids": []string{member.AssetID}}, &snapshot); err != nil {
			t.Fatal(err)
		}
		collect(snapshot)
	}
	if len(windows) != 1 {
		t.Fatalf("flow temperature freshness windows %v, want one", windows)
	}
	for window := range windows {
		return window
	}
	return 0
}

// checkManagedNativeSamples reads the age of each point first. A point younger
// than the window must have its exact value; an older one must have none.
func checkManagedNativeSamples(body string, want []managedNativePoint, window, maxAge time.Duration) []string {
	var problems []string
	samples := map[string]string{}
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "helianthus_native_") {
			continue
		}
		isManagedPoint := strings.Contains(line, `point="flow_temperature"`) ||
			strings.Contains(line, `point="zone_room_temperature"`) ||
			strings.Contains(line, `point="cylinder_loading_offset"`) ||
			strings.Contains(line, `point="cylinder_loading_start_hysteresis"`) ||
			strings.Contains(line, `point="flame_sensing_asic_output"`)
		if !isManagedPoint {
			continue
		}
		series, sample, _ := strings.Cut(line, " ")
		if _, duplicate := samples[series]; duplicate {
			problems = append(problems, fmt.Sprintf("duplicate native sample %q", line))
		}
		samples[series] = sample
	}
	for _, point := range want {
		sample, ok := samples[point.ageSeries]
		delete(samples, point.ageSeries)
		if !ok {
			problems = append(problems, fmt.Sprintf("missing native sample %q", point.ageSeries))
			continue
		}
		age, err := strconv.ParseFloat(sample, 64)
		if err != nil || math.IsNaN(age) || age < 0 || age > maxAge.Seconds() {
			problems = append(problems, fmt.Sprintf("invalid held age %q of %q", sample, point.ageSeries))
			continue
		}
		if point.value == "" || age >= window.Seconds() {
			// A value sample left here is reported as unexpected below.
			continue
		}
		got, ok := samples[point.valueSeries]
		delete(samples, point.valueSeries)
		if !ok {
			problems = append(problems, fmt.Sprintf("missing native sample %q at age %gs", point.valueSeries, age))
		} else if got != point.value {
			problems = append(problems, fmt.Sprintf("sample %q = %q, want %q", point.valueSeries, got, point.value))
		}
	}
	for series, sample := range samples {
		problems = append(problems, fmt.Sprintf("unexpected native sample %q with value %q", series, sample))
	}
	return problems
}

// nativePointContracts are the retained point contracts the driver
// repositories declare. The protocol label of each is the text before the
// shared suffix.
var nativePointContracts = []driver.SchemaRef{"ebusreg.retained_point", "modbusreg.retained_point", "canreg.retained_point"}

func nativePointLabel(contract driver.SchemaRef) string {
	return strings.TrimSuffix(string(contract), retainedPointSuffix)
}

// nativeHostPoint is one retained point a test driver declares. An empty schema
// is the number schema of the driver's contract, and another contract can be
// named for the member alone.
type nativeHostPoint struct {
	class, name, channel, schema, unit, encoded string
	memberContract                              driver.SchemaRef
	// stale and never state what the driver holds: an old value, or none.
	stale, never bool
}

// nativeHostFactory is a test driver of the host. Its instance declares the
// retained points under its contract and one method whose call causes a request,
// the only way a SemReg driver starts one: a member reader returns a held value.
type nativeHostFactory struct {
	gatewayHostTestFactory
	contract driver.SchemaRef
	points   []nativeHostPoint

	requests   atomic.Int64
	registered chan error
}

func newNativeHostFactory(kind string, contract driver.SchemaRef, points ...nativeHostPoint) *nativeHostFactory {
	return &nativeHostFactory{
		gatewayHostTestFactory: gatewayHostTestFactory{kind: driver.DriverKind(kind)},
		contract:               contract, points: points, registered: make(chan error, 1),
	}
}

func (f *nativeHostFactory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return nativeHostInstance{factory: f}, nil
}

type nativeHostInstance struct {
	gatewayHostTestInstance
	factory *nativeHostFactory
}

func (i nativeHostInstance) Start(_ context.Context, session driver.Session) error {
	err := i.factory.register(session)
	i.factory.registered <- err
	return err
}

func (f *nativeHostFactory) register(session driver.Session) error {
	native, ok := session.Native().(driver.ObservedNativeRegistry)
	if !ok {
		return errors.New("native registry has no retained observation port")
	}
	age := semreg.Uint64("2000000000")
	for number, point := range f.points {
		root := native.Root()
		node, err := native.Node(driver.NodeSpec{
			Parent: &root, Kind: semreg.DefinitionID("native.device." + point.class),
			Local: driver.NodeID(fmt.Sprintf("point.%d", number)), Contract: f.contract,
		})
		if err != nil {
			return err
		}
		memberContract := point.memberContract
		if memberContract == "" {
			memberContract = f.contract
		}
		schema := point.schema
		if schema == "" {
			schema = "number"
		}
		spec := driver.MemberSpec{
			Local: driver.MemberID(point.name), Schema: memberContract + driver.SchemaRef("."+schema),
			Units: semreg.DefinitionID(point.unit), Mode: "retained", Channel: point.channel, Scope: "scope.test",
		}
		if err := native.ObserveMember(node, spec, func(context.Context) (driver.NativeObservation, error) {
			switch {
			case point.never:
				return driver.NativeObservation{Absent: true}, nil
			case point.stale:
				return driver.NativeObservation{Encoded: []byte(point.encoded), Freshness: semreg.FreshnessStale, Age: &age}, nil
			}
			return driver.NativeObservation{Encoded: []byte(point.encoded), Freshness: semreg.FreshnessFresh, Age: &age}, nil
		}); err != nil {
			return err
		}
	}
	root := native.Root()
	device, err := native.Node(driver.NodeSpec{Parent: &root, Kind: "native.device.meter", Local: "request.one", Contract: f.contract})
	if err != nil {
		return err
	}
	return native.Method(device, hookMethodSpec("refresh"), func(context.Context, []byte) ([]byte, error) {
		f.requests.Add(1)
		return nil, nil
	})
}

// scrapeNativeHost starts one host with the test drivers, each with the
// instance key primary, and scrapes its tree once.
func scrapeNativeHost(t *testing.T, factories ...*nativeHostFactory) string {
	t.Helper()
	ctx := context.Background()
	var instances []gatewayHostInstance
	var linked []driver.Factory
	for _, factory := range factories {
		instances = append(instances, gatewayHostInstance{Kind: string(factory.kind), Instance: "primary", Enabled: true})
		linked = append(linked, factory)
	}
	opened, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime_state.json"), instances, linked...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := opened.Close(context.Background()); err != nil {
			t.Errorf("close host: %v", err)
		}
	})
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for _, factory := range factories {
		select {
		case err := <-factory.registered:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(8 * time.Second):
			t.Fatalf("driver %s did not register", factory.kind)
		}
	}
	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree = opened.site.Tree()
	return m38Scrape(t, newGatewayMetricsHandler(newSyntheticHostStore(ebusgateway.DefaultConfig()), metrics))
}

// nativeSamples is the native sample lines of a scrape in bytewise order.
func nativeSamples(body string) []string {
	var samples []string
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "helianthus_native_") {
			samples = append(samples, line)
		}
	}
	slices.Sort(samples)
	return samples
}

func TestNativePointScrapeServesEveryDriverOfTheHost(t *testing.T) {
	factories := []*nativeHostFactory{
		newNativeHostFactory("family.alpha", nativePointContracts[0],
			nativeHostPoint{class: "boiler", name: "flow_temperature", schema: "temperature", unit: "unit.kelvin", encoded: "313.15"}),
		newNativeHostFactory("family.beta", nativePointContracts[1],
			nativeHostPoint{class: "inverter", name: "m103.W", unit: "unit.watt", encoded: "1200"},
			nativeHostPoint{class: "battery", name: "cell_voltage", channel: "3", unit: "unit.volt", encoded: "3.3"},
			nativeHostPoint{class: "meter", name: "energy_total", unit: "unit.kilowatt_hour", encoded: "2"},
			nativeHostPoint{class: "meter", name: "old_power", unit: "unit.watt", encoded: "40", stale: true},
			nativeHostPoint{class: "meter", name: "unread_power", unit: "unit.watt", never: true}),
		newNativeHostFactory("family.gamma", nativePointContracts[2],
			nativeHostPoint{class: "battery_pack", name: "temperature", channel: "1", schema: "temperature", unit: "unit.kelvin", encoded: "295.15"},
			nativeHostPoint{class: "battery_pack", name: "soc", unit: "unit.ratio", encoded: "0.75"}),
	}
	body := scrapeNativeHost(t, factories...)

	first, second, third := nativePointLabel(nativePointContracts[0]), nativePointLabel(nativePointContracts[1]), nativePointLabel(nativePointContracts[2])
	if first == second || second == third || first == third {
		t.Fatalf("protocol labels %q, %q and %q are not three", first, second, third)
	}
	sample := func(family, device, index, point, protocol, unit, value string) string {
		if index != "" {
			index = `index="` + index + `",`
		}
		return `helianthus_native_` + family + `{device="` + device + `",driver_instance="primary",` + index +
			`point="` + point + `",protocol="` + protocol + `",unit="` + unit + `"} ` + value
	}
	want := []string{"helianthus_native_render_overflow 0"}
	point := func(family, device, index, name, protocol, unit, value string) {
		want = append(want, sample(family, device, index, name, protocol, unit, value),
			sample("point_age", device, index, name, protocol, "seconds", "2"))
	}
	point("temperature", "boiler", "", "flow_temperature", first, "kelvin", "313.15")
	point("power", "inverter", "", "m103.W", second, "watts", "1200")
	point("voltage", "battery", "3", "cell_voltage", second, "volts", "3.3")
	point("energy", "meter", "", "energy_total", second, "joules", "7200000")
	// The old value keeps its age alone, and neither it nor the point never read
	// is fetched.
	want = append(want, sample("point_age", "meter", "", "old_power", second, "seconds", "2"))
	point("temperature", "battery_pack", "1", "temperature", third, "kelvin", "295.15")
	point("ratio", "battery_pack", "", "soc", third, "ratio", "0.75")
	slices.Sort(want)
	if got := nativeSamples(body); !slices.Equal(got, want) {
		t.Fatalf("native samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	for _, factory := range factories {
		if requests := factory.requests.Load(); requests != 0 {
			t.Errorf("driver %s counted %d reads that cause a request", factory.kind, requests)
		}
	}
}

// Every contract outside the domain publishes a fresh point beside a driver of
// the domain, under the same class, unit and instance.
func TestNativePointScrapeWithholdsContractsOutsideTheLabelDomain(t *testing.T) {
	valid := newNativeHostFactory("family.alpha", nativePointContracts[1],
		nativeHostPoint{class: "meter", name: "valid_power", unit: "unit.watt", encoded: "7"},
		// The member schema has to be below the contract of its own node.
		nativeHostPoint{class: "meter", name: "crossed_number", unit: "unit.watt", encoded: "5", memberContract: nativePointContracts[2]},
		nativeHostPoint{class: "meter", name: "crossed_temperature", schema: "temperature", unit: "unit.kelvin", encoded: "5", memberContract: nativePointContracts[0]},
	)
	factories := []*nativeHostFactory{valid}
	for number, contract := range []driver.SchemaRef{
		"otherreg.retained_point",
		"canbusreg.retained_point",
		"reg.retained_point",
		driver.SchemaRef(nativePointLabel(nativePointContracts[0]) + ".retained_point"),
		"ebusreg.retained_point.number",
		"ebusreg.other_point",
		"prefix.ebusreg.retained_point",
		"ebusreg,canreg.retained_point",
	} {
		factories = append(factories, newNativeHostFactory(fmt.Sprintf("family.outside%d", number), contract,
			nativeHostPoint{class: "meter", name: "withheld_power", unit: "unit.watt", encoded: "5"}))
	}
	body := scrapeNativeHost(t, factories...)

	labels := `{device="meter",driver_instance="primary",point="valid_power",protocol="` + nativePointLabel(nativePointContracts[1]) + `",unit=`
	want := []string{
		"helianthus_native_point_age" + labels + `"seconds"} 2`,
		"helianthus_native_power" + labels + `"watts"} 7`,
		"helianthus_native_render_overflow 0",
	}
	if got := nativeSamples(body); !slices.Equal(got, want) {
		t.Fatalf("native samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// The coverage page states the domain that the embedded list holds.
func TestNativePointLabelDomainMatchesCoveragePage(t *testing.T) {
	page, err := os.ReadFile(filepath.Join("..", "..", "docs", "observability", "semantic-prometheus-coverage.md"))
	if err != nil {
		t.Fatal(err)
	}
	var documented []string
	for _, line := range strings.Split(string(page), "\n") {
		row, ok := strings.CutPrefix(line, "| `protocol` | ")
		if !ok {
			continue
		}
		cell, _, _ := strings.Cut(row, " |")
		for _, label := range strings.Split(cell, ", ") {
			documented = append(documented, strings.Trim(label, "`"))
		}
	}
	held := strings.Fields(nativeLabelDomain)
	if !slices.Equal(held, documented) {
		t.Fatalf("label domain %q, coverage page states %q", held, documented)
	}
	for _, contract := range nativePointContracts {
		if !slices.Contains(held, nativePointLabel(contract)) {
			t.Errorf("contract %s is outside the label domain", contract)
		}
	}
}

// Three drivers hold more than 1024 points together: every one is exported.
// Points that differ only in the protocol keep their own series, and one
// overflow sample counts the withheld value series of all drivers.
func TestNativePointScrapeCountsSeriesOfAllDriversTogether(t *testing.T) {
	const perDriver = 400
	var published []namespacePublished
	for _, contract := range nativePointContracts {
		namespace := "family." + nativePointLabel(contract)
		add := func(point, kind string) {
			published = append(published, namespacePublished{
				namespace: namespace, instance: "primary", kind: kind, point: point, unit: "unit.watt", encoded: "5",
				contract: string(contract), schema: string(contract) + ".number", freshness: semreg.FreshnessFresh,
			})
		}
		for number := range perDriver {
			add(fmt.Sprintf("bulk_%d", number), "meter")
		}
		add("shared_power", "meter")
		// A second node of the same class and name takes the same label set.
		namespaceTwin := published[len(published)-1]
		namespaceTwin.namespace = namespace + ".twin"
		published = append(published, namespaceTwin)
	}
	metrics, err := newGatewaySemanticMetrics(nil, gatewaySemanticMetricRegistry())
	if err != nil {
		t.Fatal(err)
	}
	metrics.tree = namespaceFixture(t, published)
	body := m38Scrape(t, newGatewayMetricsHandler(newSyntheticHostStore(ebusgateway.DefaultConfig()), metrics))

	if got, want := strings.Count(body, "\nhelianthus_native_power{"), len(nativePointContracts)*(perDriver+1); got != want {
		t.Fatalf("value series = %d, want %d", got, want)
	}
	for _, contract := range nativePointContracts {
		series := `helianthus_native_power{device="meter",driver_instance="primary",point="shared_power",protocol="` + nativePointLabel(contract) + `",unit="watts"} 5`
		if strings.Count(body, series+"\n") != 1 {
			t.Errorf("expected one %q", series)
		}
	}
	if want := fmt.Sprintf("helianthus_native_render_overflow %d\n", len(nativePointContracts)); strings.Count(body, want) != 1 {
		t.Fatalf("expected %q", strings.TrimSpace(want))
	}
}
