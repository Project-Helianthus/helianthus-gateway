package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

func TestDriversConnectedNewAndExistingHostStores(t *testing.T) {
	for _, existing := range []bool{false, true} {
		name := "new"
		if existing {
			name = "existing"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			endpoint := newScriptedEndpoint(t, false)
			cfg := rccOwnedConfig()
			cfg.TransportConfig.Address = endpoint.bound()
			cfg.ScanOnStart = false
			cfg.BroadcastListen = false
			cfg.SemanticCachePath = ""
			factory := newOwningHeatingFactory()
			state := filepath.Join(t.TempDir(), "runtime.json")
			if existing {
				seed, err := openGatewayHost(ctx, state, nil)
				if err != nil {
					t.Fatal(err)
				}
				if err := seed.Start(ctx); err != nil {
					t.Fatal(err)
				}
				if err := seed.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			host, err := openGatewayHost(ctx, state, []gatewayHostInstance{heatingHostInstance(cfg, true)}, factory)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = host.Close(context.Background()) })
			if err := host.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if existing {
				status := waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedStopped)
				if _, err := host.site.SetDesired(ctx, heatingRef, life.MethodStart, status.DesiredRevision); err != nil {
					t.Fatal(err)
				}
			}
			waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
			if _, err := factory.BusSnapshot(heatingInstanceKey); err != nil {
				t.Fatalf("running instance has no engine snapshot: %v", err)
			}
		})
	}
}
