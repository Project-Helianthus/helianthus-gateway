package main

import (
	"flag"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func TestBindFlagsPrometheusEVSEIsExplicitAndDisabledByDefault(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	if cfg.PrometheusEVSEEnabled {
		t.Fatal("EVSE Prometheus binding enabled by default")
	}
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-semantic-prometheus-evse-enabled"}); err != nil || !cfg.PrometheusEVSEEnabled {
		t.Fatalf("explicit EVSE metrics configuration failed: enabled=%t err=%v", cfg.PrometheusEVSEEnabled, err)
	}
}
