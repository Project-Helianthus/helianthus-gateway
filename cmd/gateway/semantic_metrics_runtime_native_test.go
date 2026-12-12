package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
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
	wire := &pf02Wire{
		connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
		flight:               &pf02Flight{entered: make(chan struct{}), release: make(chan struct{})},
	}
	ctx, client, gateway := pf02StartGateway(t, wire, true)
	boiler := `{device="boiler",driver_instance="primary",point="flow_temperature",protocol="` + fixtureNativeProtocol
	controller := `{device="controller",driver_instance="primary",index="0",point="zone_room_temperature",protocol="` + fixtureNativeProtocol
	want := []struct{ prefix, value string }{
		{`helianthus_native_temperature` + boiler + `",unit="kelvin"} `, "313.15"},
		{`helianthus_native_temperature` + controller + `",unit="kelvin"} `, "293.65"},
		{`helianthus_native_point_age` + boiler + `",unit="seconds"} `, ""},
		{`helianthus_native_point_age` + controller + `",unit="seconds"} `, ""},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://pf02.invalid/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	// Scrape immediately after the sweep is suspended and drained. The MCP
	// inventory walk belongs to the receipt test and ages the held samples.
	before := pf02WithdrawDuringSweep(t, ctx, wire, gateway)
	scrapeStarted := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || err != nil {
		t.Fatalf("scrape status %d, body error %v", resp.StatusCode, err)
	}
	t.Logf("managed scrape took %s", time.Since(scrapeStarted))
	body := string(data)
	for _, series := range want {
		if got := strings.Count(body, series.prefix); got != 1 {
			t.Errorf("scrape has %d samples matching %q, want 1", got, series.prefix)
		}
		if series.value != "" && !strings.Contains(body, series.prefix+series.value+"\n") {
			t.Errorf("scrape did not render %q", series.prefix+series.value)
		}
	}
	if t.Failed() {
		for _, line := range strings.Split(body, "\n") {
			if strings.Contains(line, `point="flow_temperature"`) || strings.Contains(line, `point="zone_room_temperature"`) {
				t.Log(line)
			}
		}
	}
	if strings.Contains(body, `point="flame_sensing_asic_output"`) {
		t.Fatal("opaque boiler point was exported")
	}
	if after := wire.sent(); after != before {
		t.Fatalf("scrape changed transport activity from %+v to %+v", before, after)
	}
}
