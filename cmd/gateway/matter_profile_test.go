package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func TestMatterProfileFlagAndLifecycle(t *testing.T) {
	const storeFlag = "matter-endpoint-store"
	store := filepath.Join(t.TempDir(), "endpoint-store")
	for _, tc := range []struct {
		name            string
		enable, planned bool
		args            []string
	}{
		{name: "disabled"},
		{name: "enabled without a store", enable: true},
		{name: "enabled with a store", enable: true, planned: true, args: []string{"-" + storeFlag, store}},
	} {
		if tc.enable && !matterProfileEnabled {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			cfg := ebusgateway.DefaultConfig()
			fs := flag.NewFlagSet("profile", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			bindFlags(fs, &cfg)
			wrap := bindMatterProfile(fs)
			if got := fs.Lookup("matter-library-enabled") != nil; got != matterProfileEnabled {
				t.Fatalf("enable flag present = %v", got)
			}
			if got := fs.Lookup(storeFlag) != nil; got != matterProfileEnabled {
				t.Fatalf("store flag present = %v", got)
			}
			args := tc.args
			if tc.enable {
				args = append(args, "-matter-library-enabled")
			}
			if err := fs.Parse(args); err != nil {
				t.Fatal(err)
			}
			previous := flag.CommandLine
			flag.CommandLine = fs
			defer func() { flag.CommandLine = previous }()
			ctx := t.Context()
			sentinel := errors.New("lifecycle result")
			calls := 0
			err := wrap(func(got context.Context, config ebusgateway.Config) error {
				calls++
				if got != ctx || config.M2MGraphQL.Disabled() != cfg.M2MGraphQL.Disabled() {
					t.Fatal("ordinary lifecycle inputs changed")
				}
				assertProfilePlan(t, config, tc.enable, tc.planned, store)
				return sentinel
			})(ctx, cfg)
			if calls != 1 || !errors.Is(err, sentinel) {
				t.Fatalf("calls=%d error=%v", calls, err)
			}
			if !matterProfileEnabled {
				if err := fs.Parse([]string{"-matter-library-enabled"}); err == nil {
					t.Fatal("excluded flag accepted")
				}
				if err := fs.Parse([]string{"-" + storeFlag, store}); err == nil {
					t.Fatal("excluded store flag accepted")
				}
			}
		})
	}
}

// assertProfilePlan opens the gateway host, without starting it, on what the
// profile registered. It creates no node, endpoint or store.
func assertProfilePlan(t *testing.T, cfg ebusgateway.Config, registered, planned bool, store string) {
	t.Helper()
	sidecars := prepareManagedSidecars(t.Context(), cfg, newTestSemanticHub(t), "", nil, nil)
	profile := activeProfileDriver
	if (profile != nil) != registered {
		t.Fatalf("profile driver registered = %v, want %v", profile != nil, registered)
	}
	host := openPlannedHostForTest(t, sidecars.hostInstances, gatewayDriverFactories()...)
	var claims []string
	for _, entry := range host.site.Runtime().Plan().Instances {
		if entry.Enabled {
			for _, claim := range entry.Plan.Transports {
				claims = append(claims, claim.ConfigKey)
			}
		}
	}
	if planned {
		if len(claims) != 1 || claims[0] != store || len(host.Unmatched()) != 0 {
			t.Fatalf("planned stores = %v, unmatched = %v, want %s", claims, host.Unmatched(), store)
		}
	} else if len(claims) != 0 {
		t.Fatalf("planned stores = %v, want none", claims)
	}
	if registered && !planned {
		assertHostConfigurationRefusal(t, sidecars, profile.instance.Kind, profile.instance.Instance)
	}
	if _, err := os.Stat(store); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("planning touched the store directory: %v", err)
	}
}

func TestMatterProfilePortalAvailability(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	if got := portalConfigConstraints(cfg, nil).Matter; got {
		t.Fatal("disabled M2M advertises Matter")
	}
	// A synthetic listener setting is sufficient to enable the configuration;
	// this test opens no listener and loads no TLS material.
	cfg.M2MGraphQL.ListenAddr = "synthetic"
	if cfg.M2MGraphQL.Disabled() {
		t.Fatal("M2M fixture remained disabled")
	}
	if got := portalConfigConstraints(cfg, nil).Matter; got != matterProfileEnabled {
		t.Fatalf("Matter=%v want %v", got, matterProfileEnabled)
	}
	if cfg.M2MGraphQL.Disabled() {
		t.Fatal("profile changed ordinary M2M availability")
	}
}
