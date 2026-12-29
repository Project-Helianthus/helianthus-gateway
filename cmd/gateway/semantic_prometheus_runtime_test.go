package main

import (
	"flag"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

func TestStorageProjectionPrefersTheSeparateBattery(t *testing.T) {
	inverter := metricPublication{snapshot: decodeRecordedCurrent(t, recordedFile(t, "m2m/pv.json")).Snapshot}
	battery := metricPublication{snapshot: decodeRecordedCurrent(t, recordedFile(t, "consumers/mcp_storage.json")).Snapshot}
	for _, tc := range []struct {
		published []metricPublication
		want      semreg.SnapshotID
	}{
		{[]metricPublication{inverter, battery}, battery.snapshot.SnapshotID},
		{[]metricPublication{battery, inverter}, battery.snapshot.SnapshotID},
		{[]metricPublication{inverter}, inverter.snapshot.SnapshotID},
	} {
		var got []semreg.SnapshotID
		for _, domain := range hostSemanticDomains(gatewayHostCut{published: tc.published}) {
			if domain.Name == "storage" && domain.Projection.SnapshotID != "" {
				got = append(got, domain.Projection.SnapshotID)
			}
		}
		if len(got) != 1 || got[0] != tc.want {
			t.Errorf("storage projection assets = %v, want [%s]", got, tc.want)
		}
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
