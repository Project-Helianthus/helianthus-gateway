package main

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestDriversConnectedProgramDocuments(t *testing.T) {
	ctx := context.Background()
	temperature := 19.5
	slot := heatingProgramSlot{StartHour: 6, StartMinute: 15, EndHour: 20, EndMinute: 45, TemperatureC: &temperature}
	wantSlot := mcp.TimeProgramSlot(slot)
	operationErr := errors.New("synthetic readback error")
	wireResult := &mcp.TimeProgramWriteResult{
		Success: true, Error: "synthetic partial result",
		SlotResults: []mcp.TimeProgramSlotResult{{SlotIndex: 2, Accepted: true, ErrorCode: 4, ErrorDesc: "synthetic status"}},
	}
	want := &heatingProgramResult{
		Success: true, Error: wireResult.Error,
		SlotResults: []heatingProgramSlotResult{heatingProgramSlotResult(wireResult.SlotResults[0])},
	}
	check := func(key driver.InstanceKey, gotCtx context.Context, day int, slots []mcp.TimeProgramSlot) (*mcp.TimeProgramWriteResult, error) {
		t.Helper()
		if key != heatingInstanceKey || gotCtx != ctx || day != 5 || !reflect.DeepEqual(slots, []mcp.TimeProgramSlot{wantSlot}) {
			t.Fatalf("unexpected call %s, day %d, slots %+v", key, day, slots)
		}
		return wireResult, operationErr
	}
	zone := bindHeatingZone(func(key driver.InstanceKey, gotCtx context.Context, zone, day int, slots []mcp.TimeProgramSlot) (*mcp.TimeProgramWriteResult, error) {
		if zone != 3 {
			t.Fatalf("zone = %d, want 3", zone)
		}
		return check(key, gotCtx, day, slots)
	})
	dhw := bindHeatingDay(check)
	for _, call := range []func() (*heatingProgramResult, error){
		func() (*heatingProgramResult, error) { return zone(ctx, 3, 5, []heatingProgramSlot{slot}) },
		func() (*heatingProgramResult, error) { return dhw(ctx, 5, []heatingProgramSlot{slot}) },
	} {
		got, err := call()
		if !reflect.DeepEqual(got, want) || !errors.Is(err, operationErr) {
			t.Fatalf("result = %+v, %v; want %+v, %v", got, err, want, operationErr)
		}
	}
}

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
			if lent, err := factory.Lent(heatingInstanceKey); err != nil || lent {
				t.Fatalf("factory ownership: lent=%t error=%v", lent, err)
			}
			if _, err := factory.BusSnapshot(heatingInstanceKey); err != nil {
				t.Fatalf("running instance has no engine snapshot: %v", err)
			}
		})
	}
}
