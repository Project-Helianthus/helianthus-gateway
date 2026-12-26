package main

import (
	"flag"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func TestStorageProjectionPrefersTheSeparateBattery(t *testing.T) {
	inverter := hostSemanticCurrent{Snapshot: decodeRecordedCurrent(t, recordedFile(t, "m2m/pv.json")).Snapshot}
	battery := hostSemanticCurrent{Snapshot: decodeRecordedCurrent(t, recordedFile(t, "consumers/mcp_storage.json")).Snapshot}
	if got := hostStorageProjectionIndex([]hostSemanticCurrent{inverter, battery}); got != 1 {
		t.Errorf("projection asset index = %d, want the separate battery at index 1", got)
	}
	if got := hostStorageProjectionIndex([]hostSemanticCurrent{battery, inverter}); got != 0 {
		t.Errorf("projection asset index = %d, want the separate battery at index 0", got)
	}
	if got := hostStorageProjectionIndex([]hostSemanticCurrent{inverter}); got != 0 {
		t.Errorf("projection asset index = %d, want the only asset at index 0", got)
	}
}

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
