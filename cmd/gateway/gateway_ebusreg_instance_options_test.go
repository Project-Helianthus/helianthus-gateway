package main

import (
	"encoding/json"
	"flag"
	"reflect"
	"strings"
	"testing"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestHeatingInstanceDocumentsPreserveFlagValues(t *testing.T) {
	cfg := gatewaycore.DefaultConfig()
	flags := flag.NewFlagSet("fixture", flag.ContinueOnError)
	bindFlags(flags, &cfg)
	args := []string{
		"-transport=enh", "-network=tcp", "-address=fixture.invalid:101",
		"-read-timeout=101ms", "-write-timeout=102ms", "-dial-timeout=103ms",
		fixtureSourceFlag, "auto", "-startup-source-override=0x31", "-startup-source-override-validate=true",
		"-startup-probe-targets=0x08,0x15", "-scan=false", "-scan-timeout=104ms",
		"-scan-request-timeout=105ms", "-scan-interval=106ms", "-queue-capacity=204",
		"-diagnostic-full-range-retry=true", "-enable-static-seed-table=true",
		"-proxy-listen=:101", "-phantom-initiator-reject-bytes=0x51",
		"-semantic-cache-path=fixture.json", "-semantic-interval=107ms", "-semantic-config-interval=108ms",
		"-semantic-discovery-interval=109ms", "-semantic-energy-interval=110ms",
		"-semantic-request-timeout=111ms", "-semantic-dhw-stale-ttl=112ms",
		"-semantic-regulator-recheck-interval=113ms", "-semantic-regulator-absence-grace=114ms",
		"-semantic-read-breaker-open-cooldown=115ms", "-semantic-read-breaker-failure-budget=0",
		"-semantic-read-breaker-half-open-probe-limit=17", "-semantic-zone-presence-miss-threshold=18",
		"-semantic-zone-presence-hit-threshold=19", "-observe-first-enabled=true",
		"-passive-state-direct-apply=true", "-passive-config-direct-apply=true", "-broadcast=false",
		"-external-write-policy=record_only",
	}
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	cfg.StartupCompanionTarget = 0x36
	instance := heatingHostInstance(cfg, true)
	if !instance.Enabled || instance.Kind != heatingKind || instance.Instance != heatingInstanceKey || instance.statusID != heatingStatusID {
		t.Fatalf("instance identity or enablement changed: %+v", instance)
	}
	assertDocument(t, instance.Transport, `{
	  "protocol":"enh","network":"tcp","address":"fixture.invalid:101",
	  "read_timeout":"101ms","write_timeout":"102ms","dial_timeout":"103ms",
	  "scan_source":0,"scan_source_auto":true,"companion_target":54
	}`)
	assertDocument(t, instance.Options, `{
	  "scan":false,"scan_timeout":"104ms","scan_request_timeout":"105ms","scan_interval":"106ms",
	  "startup_source_override":49,"startup_source_override_validate":true,"startup_probe_targets":[8,21],
	  "diagnostic_full_range_retry":true,"enable_static_seed_table":true,"queue_capacity":204,
	  "proxy_listen":":101","phantom_initiator_reject_bytes":"0x51","semantic_cache_path":"fixture.json",
	  "state_interval":"107ms","config_interval":"108ms","discovery_interval":"109ms","energy_interval":"110ms",
	  "request_timeout":"111ms","dhw_stale_ttl":"112ms","regulator_recheck_interval":"113ms",
	  "regulator_absence_grace":"114ms","read_breaker_open_cooldown":"115ms","read_breaker_failure_budget":0,
	  "read_breaker_half_open_probe_limit":17,"zone_presence_miss_threshold":18,"zone_presence_hit_threshold":19,
	  "observe_first":true,"passive_state_direct_apply":true,"passive_config_direct_apply":true,
	  "external_write_policy":"record_only","broadcast_listen":false
	}`)
	if _, err := newOwningHeatingFactory().Plan(driver.Config{Instance: instance.Instance, Enabled: instance.Enabled, Transport: instance.Transport, Options: instance.Options}); err != nil {
		t.Fatal(err)
	}
}

func assertDocument(t *testing.T, data json.RawMessage, expected string) {
	t.Helper()
	var got, want map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(expected), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("document = %s; want %s", data, expected)
	}
}

func TestHeatingInstancePreservesOwnedMuxTimingFlags(t *testing.T) {
	for _, test := range []struct{ name, transport, address string }{
		{"direct", "adapter-direct", "fixture.invalid:101"},
		{"direct ENS", "adapter-direct-ens", "fixture.invalid:101"},
		{"direct URI override", "enh", "adapter-direct-ens://fixture.invalid:101"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := parseHeatingMuxFlags(t, "-transport="+test.transport,
				"-address="+test.address, "-network=tcp", "-read-timeout=101ms",
				"-adapter-mux-idle-release-grace=80ms", "-adapter-mux-max-ownership-duration=3s",
				"-adapter-mux-read-timeout=70ms")
			instance := heatingHostInstance(cfg, true)
			requireHeatingTiming(t, instance.Options, map[string]string{
				"adapter_mux_idle_release_grace":     "80ms",
				"adapter_mux_max_ownership_duration": "3s",
				"adapter_mux_read_timeout":           "70ms",
			})
			requireHeatingTiming(t, instance.Transport, map[string]string{"read_timeout": "101ms"})
			if _, err := planOwnedHeatingTiming(instance); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHeatingInstanceKeepsOwnedMuxDefaultsAndRejectsInvalidFlags(t *testing.T) {
	for _, flagName := range []string{
		"adapter-mux-idle-release-grace",
		"adapter-mux-max-ownership-duration",
		"adapter-mux-read-timeout",
	} {
		for _, bad := range []string{"0s", "-1ms"} {
			t.Run(flagName+"/"+bad, func(t *testing.T) {
				cfg := parseHeatingMuxFlags(t, "-transport=adapter-direct", "-network=tcp",
					"-address=fixture.invalid:101", "-"+flagName+"="+bad)
				instance := heatingHostInstance(cfg, true)
				if _, err := planOwnedHeatingTiming(instance); err == nil ||
					!strings.Contains(err.Error(), "adapter mux timing durations must be positive") {
					t.Fatalf("Plan with explicit invalid %s: %v", flagName, err)
				}
			})
		}
	}

	cfg := parseHeatingMuxFlags(t, "-transport=adapter-direct", "-network=tcp", "-address=fixture.invalid:101")
	instance := heatingHostInstance(cfg, true)
	requireHeatingTiming(t, instance.Options, map[string]string{
		"adapter_mux_idle_release_grace":     "200ms",
		"adapter_mux_max_ownership_duration": "10s",
		"adapter_mux_read_timeout":           "50ms",
	})
	if _, err := planOwnedHeatingTiming(instance); err != nil {
		t.Fatal(err)
	}
}

func TestHeatingInstanceZeroConfigOmitsMuxTiming(t *testing.T) {
	instance := heatingHostInstance(gatewaycore.Config{}, true)
	var options map[string]json.RawMessage
	if err := json.Unmarshal(instance.Options, &options); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		"adapter_mux_idle_release_grace",
		"adapter_mux_max_ownership_duration",
		"adapter_mux_read_timeout",
	} {
		if _, ok := options[key]; ok {
			t.Errorf("zero-value Config unexpectedly emitted %s", key)
		}
	}
}

// Use the same flag registration as the command line and restore its timing
// source after each subtest.
func parseHeatingMuxFlags(t *testing.T, args ...string) gatewaycore.Config {
	t.Helper()
	flags := flag.NewFlagSet("fixture", flag.ContinueOnError)
	cfg := gatewaycore.DefaultConfig()
	bindFlags(flags, &cfg)
	previous := adapterMuxOptions
	adapterMuxOptions = registerAdapterMuxFlags(flags)
	t.Cleanup(func() { adapterMuxOptions = previous })
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func requireHeatingTiming(t *testing.T, data json.RawMessage, expected map[string]string) {
	t.Helper()
	var got map[string]json.RawMessage
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	for name, want := range expected {
		var value string
		if err := json.Unmarshal(got[name], &value); err != nil || value != want {
			t.Errorf("%s = %s (%v); want %q", name, got[name], err, want)
		}
	}
}

func planOwnedHeatingTiming(instance gatewayHostInstance) ([]driver.InstancePlan, error) {
	return newOwningHeatingFactory().Plan(driver.Config{
		Instance: instance.Instance, Enabled: instance.Enabled, Transport: instance.Transport, Options: instance.Options,
	})
}
