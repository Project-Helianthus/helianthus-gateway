package main

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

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
	handler := newGatewayMetricsHandler(ebusgateway.NewBusObservabilityStore(ebusgateway.Config{}), metrics)
	for _, value := range []string{"23", "47"} {
		retained = value
		before := captures.count
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if got := captures.count - before; got != 1 {
			t.Fatalf("scrape took %d tree captures, want 1", got)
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
			store := ebusgateway.NewBusObservabilityStore(ebusgateway.DefaultConfig())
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
	body := m38Scrape(t, newGatewayMetricsHandler(ebusgateway.NewBusObservabilityStore(ebusgateway.DefaultConfig()), metrics))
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
	for _, scope := range []struct {
		name           string
		withController bool
	}{
		{"boiler-only", false},
		{"controller-capable", true},
	} {
		t.Run(scope.name, func(t *testing.T) {
			wire := &pf02Wire{
				connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
				flight:               &pf02Flight{entered: make(chan struct{}), release: make(chan struct{})},
			}
			if scope.withController {
				const cylinderLoadingOffset = 0x0029
				const cylinderLoadingStartHysteresis = 0x0027
				wire.site.local(localRegulator.group, regulatorInstance, cylinderLoadingOffset, vpF32(5))
				wire.site.local(localRegulator.group, regulatorInstance, cylinderLoadingStartHysteresis, vpF32(math.NaN()))
			} else {
				clear(wire.site.b524)
			}

			started := time.Now()
			ctx, client, gateway := pf02StartGateway(t, wire, scope.withController)
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://pf02.invalid/metrics", nil)
			if err != nil {
				t.Fatal(err)
			}
			// Pause acquisition after the selected reads so the scrape sees
			// retained data on an otherwise idle bus.
			before := pf02WithdrawDuringSweep(t, ctx, wire, gateway)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			data, err := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusOK || err != nil {
				t.Fatalf("scrape status %d, body error %v", resp.StatusCode, err)
			}
			// Raw operations can overtake requests from the fixture's source.
			// Give queued requests enough turns to reach starvation promotion.
			const queuePromotionTurns = 8
			for range queuePromotionTurns {
				if err := pf02JoinTransaction(ctx, gateway.Bus.RawTransportOp); err != nil {
					t.Fatalf("draining the bus after the scrape: %v", err)
				}
			}
			if after := wire.sent(); after != before {
				t.Fatalf("scrape changed transport activity from %+v to %+v", before, after)
			}

			want := map[string]string{}
			add := func(device, index, point, family, value string) {
				labels := fmt.Sprintf(`{device=%q,driver_instance="primary",%spoint=%q,protocol=%q,unit=`, device, index, point, fixtureNativeProtocol)
				want[`helianthus_native_point_age`+labels+`"seconds"}`] = ""
				if value != "" {
					want["helianthus_native_"+family+labels+`"kelvin"}`] = value
				}
			}
			add("boiler", "", "flow_temperature", "temperature", "313.15")
			if scope.withController {
				add("controller", "", "flow_temperature", "temperature", "315.65")
				add("controller", `index="0",`, "zone_room_temperature", "temperature", "293.65")
				add("controller", `index="1",`, "zone_room_temperature", "temperature", "294.65")
				add("controller", "", "cylinder_loading_offset", "temperature_difference", "5")
				add("controller", "", "cylinder_loading_start_hysteresis", "", "")
			}
			checkManagedNativeSamples(t, string(data), want, time.Since(started))
			t.Log("managed scrape completed with zero additional arbitrations or symbols after the bus drained")
		})
	}
}

func checkManagedNativeSamples(t *testing.T, body string, want map[string]string, maxAge time.Duration) {
	t.Helper()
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
		value, ok := want[series]
		if !ok {
			t.Errorf("unexpected or duplicate native sample %q", line)
			continue
		}
		delete(want, series)
		if value == "" {
			age, err := strconv.ParseFloat(sample, 64)
			if err != nil || math.IsNaN(age) || age < 0 || age > maxAge.Seconds() {
				t.Errorf("invalid held age %q", line)
			}
		} else if sample != value {
			t.Errorf("sample %q = %q, want %q", series, sample, value)
		}
	}
	for series := range want {
		t.Errorf("missing native sample %q", series)
	}
}
