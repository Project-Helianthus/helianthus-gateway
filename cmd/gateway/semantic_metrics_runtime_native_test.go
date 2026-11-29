package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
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
	node, err := registry.Node(hookNodeSpec("transport.one", nil))
	if err != nil {
		t.Fatal(err)
	}
	var retained string
	if err := registry.ReadMember(node, hookMemberSpec("power", "unit.watt"), func(context.Context) ([]byte, error) {
		return []byte(retained), nil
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
		const series = `helianthus_native_power{device="node.test",driver_instance="inst.one",point="power",protocol="family.metrics",unit="watts"} `
		body := res.Body.String()
		if res.Code != http.StatusOK || strings.Count(body, series) != 1 || !strings.Contains(body, series+value+"\n") {
			t.Fatalf("scrape status %d did not render one sample for retained value %s", res.Code, value)
		}
		if !strings.Contains(body, "helianthus_native_render_overflow 0\n") {
			t.Fatal("scrape rendered duplicate native series")
		}
	}
}
