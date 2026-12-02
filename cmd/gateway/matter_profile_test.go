package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"path/filepath"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func TestMatterProfileFlagAndLifecycle(t *testing.T) {
	enableFlag := "matter-library-enabled"
	storeFlag := "matter-endpoint-store"
	included := matterProfileEnabled
	store := filepath.Join(t.TempDir(), "endpoint-store")
	type flagCase struct {
		name     string
		args     []string
		admitted bool
	}
	cases := []flagCase{{name: "disabled"}}
	if included {
		cases = append(cases,
			flagCase{name: "enabled without store", args: []string{"-" + enableFlag}},
			flagCase{name: "development opt-in", args: []string{"-" + enableFlag, "-" + storeFlag, store}, admitted: true},
		)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet("profile", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			wrap := bindMatterProfile(fs)
			for _, name := range []string{enableFlag, storeFlag} {
				if got := fs.Lookup(name) != nil; got != included {
					t.Fatalf("flag %s present = %v, want %v", name, got, included)
				}
			}
			if err := fs.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			cfg := ebusgateway.DefaultConfig()
			sentinel := errors.New("lifecycle result")
			calls := 0
			err := wrap(func(got context.Context, config ebusgateway.Config) error {
				calls++
				if got.Done() != ctx.Done() || config.M2MGraphQL.Disabled() != cfg.M2MGraphQL.Disabled() {
					t.Fatal("ordinary lifecycle inputs changed")
				}
				if tc.admitted {
					assertSelectedProfilePlan(t, got, store)
				} else if got != ctx {
					t.Fatal("inactive profile changed ordinary context")
				}
				return sentinel
			})(ctx, cfg)
			if calls != 1 || !errors.Is(err, sentinel) {
				t.Fatalf("calls=%d error=%v", calls, err)
			}
			if !included {
				for _, args := range [][]string{{"-" + enableFlag}, {"-" + storeFlag, store}} {
					if err := fs.Parse(args); err == nil {
						t.Fatalf("excluded flag accepted: %s", args[0])
					}
				}
			}
		})
	}
}

func assertSelectedProfilePlan(t *testing.T, ctx context.Context, store string) {
	t.Helper()
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime_state.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := host.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	plans := host.site.Runtime().Plan().Instances
	kind := "matter"
	if len(plans) != 1 || plans[0].Ref.String() != kind+"/"+kind {
		t.Fatalf("managed host plan = %v", host.planned())
	}
	plan := plans[0].Plan
	if len(plan.Transports) != 1 || plan.Transports[0].ConfigKey != store {
		t.Fatalf("endpoint store not forwarded in %v", plan.Transports)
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
