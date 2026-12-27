//go:build monitor_session_fixture && !release

package main

import (
	"context"
	"slices"
	"testing"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// The registered factory serves the monitor methods of its instance from these
// calls. A settled instance admits one owner, named by its issuer token.
func TestB503RegisteredFactorySettledMonitor(t *testing.T) {
	const target = 21
	const probeFrame = "10>15 b503:0001"
	const monitorFrame = "10>15 b503:0003"
	factory, frames := newOwningHeatingFactory().NewB503SyntheticFixture(t, heatingInstanceKey)
	key := string(driver.InstanceKey(heatingInstanceKey))
	ctx := context.Background()

	assertSession := func(state string, owned bool) {
		t.Helper()
		data, err := factory.LiveMonitorSession(key, target)
		if err != nil || data.State != state || data.Owned != owned {
			t.Fatalf("session = %+v (%v), want %s owned=%t", data, err, state, owned)
		}
	}
	assertFrames := func(want ...string) {
		t.Helper()
		if got := frames(); !slices.Equal(got, want) {
			t.Fatalf("driver frames = %v, want %v", got, want)
		}
	}
	assertError := func(action, token string, address byte, code string) {
		t.Helper()
		data, err := factory.LiveMonitor(key, ctx, action, token, address)
		if err == nil || err.Code != code && (err.Code != "" || code != "UNKNOWN") || data.IssuerToken != "" || data.RawHex != "" || data.Disabled {
			t.Fatalf("%s at %d = %+v, %+v; want %s", action, address, data, err, code)
		}
	}

	assertSession("Idle", false)
	if _, err := factory.AvailabilityAt(key, ctx, target); err != nil {
		t.Fatal(err)
	}
	assertFrames(probeFrame)
	enabled, err := factory.LiveMonitor(key, ctx, "enable", "", target)
	if err != nil || enabled.IssuerToken == "" {
		t.Fatalf("enable = %+v, %v; want an ownership token", enabled, err)
	}
	token := enabled.IssuerToken
	assertSession("Active", true)
	assertFrames(monitorFrame)
	assertError("enable", "", target, "UNKNOWN")
	assertError("disable", token+"-other", target, "SESSION_BUSY")
	assertError("disable", token, 8, "SESSION_BUSY")
	assertSession("Active", true)
	assertFrames()
	if read, err := factory.LiveMonitor(key, ctx, "read", token, target); err != nil || read.RawHex != "ab01" {
		t.Fatalf("monitor data = %+v, %v; want ab01", read, err)
	}
	assertFrames(monitorFrame)
	if disabled, err := factory.LiveMonitor(key, ctx, "disable", token, target); err != nil || !disabled.Disabled {
		t.Fatalf("disable = %+v, %v; want true", disabled, err)
	}
	assertSession("Idle", false)
	assertError("read", token, target, "SESSION_BUSY")
	assertFrames(monitorFrame)
	assertError("enable", "", target, "UNKNOWN")
	assertFrames()
}
