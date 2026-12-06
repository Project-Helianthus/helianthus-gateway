package main

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestDeclaredInstanceWithoutWindowIsRefused(t *testing.T) {
	var declarations []struct {
		Interface string                     `json:"interface"`
		Options   map[string]json.RawMessage `json:"options"`
	}
	if err := json.Unmarshal([]byte(documentedFieldbusDeclaration(t)), &declarations); err != nil || len(declarations) != 1 {
		t.Fatalf("expected one documented declaration, got %v, %v", declarations, err)
	}
	options := declarations[0].Options
	var profile string
	if err := json.Unmarshal(options["profile"], &profile); err != nil || profile == "" || options["cache_age"] == nil {
		t.Fatalf("expected a named profile with a window, got %v, %v", options, err)
	}
	delete(options, "cache_age")
	input, err := json.Marshal(declarations)
	if err != nil {
		t.Fatal(err)
	}
	call, host := serveDeclaredInstanceTest(t, nil, "-fieldbus-instances="+string(input))
	if got := plannedFieldbusInstances(host, referenceFieldbusInstance(t).Kind); len(got) != 0 {
		t.Fatalf("declaration without a window reached the host: %v", got)
	}
	list := listDeclaredInstanceTest(t, call)
	id := "fieldbus.profile." + profile
	i := slices.IndexFunc(list.Drivers, func(entry rctlWireDriver) bool { return entry.DriverID == id })
	if i == -1 {
		t.Fatalf("runtime list is missing refusal %s", id)
	}
	if got := list.Drivers[i]; got.ObservedState != "FAILED" || got.Reason != "CONFIG_INVALID" {
		t.Fatalf("runtime list %s = %s / %s, want FAILED / CONFIG_INVALID", id, got.ObservedState, got.Reason)
	}
	t.Logf("runtime list %s = FAILED / CONFIG_INVALID, with no host plan", id)
}
