package main

import (
	"errors"
	"testing"
)

func TestOwnedAdapterDiagnosticsLookupFollowsKeyAndReplacement(t *testing.T) {
	const key, other = "primary", "other"
	totals := map[string][2]uint64{key: {7, 3}, other: {17, 13}}
	lent := map[string]bool{key: false, other: true}
	readLent := func(key string) (bool, error) {
		return lent[key], nil
	}
	readTotals := func(key string) ([2]uint64, error) {
		return totals[key], nil
	}
	read := currentOwnedAdapterView(key, readLent, readTotals)
	readOther := currentOwnedAdapterView(other, readLent, readTotals)
	if _, ok := readOther(); ok {
		t.Fatal("other key was usable while lent")
	}
	lent[other] = false
	if got, ok := readOther(); got != totals[other] || !ok {
		t.Fatalf("other key diagnostics = %v, %t, want %v", got, ok, totals[other])
	}
	for _, step := range []struct {
		name   string
		totals [2]uint64
		lent   bool
	}{
		{"first generation", [2]uint64{7, 3}, false},
		{"no instance", [2]uint64{7, 3}, false},
		{"replacement", [2]uint64{9, 8}, false},
		{"lent", [2]uint64{}, true},
		{"owned again", [2]uint64{9, 8}, false},
	} {
		t.Run(step.name, func(t *testing.T) {
			if !step.lent {
				totals[key] = step.totals
			}
			lent[key] = step.lent
			if got, ok := read(); got != step.totals || ok == step.lent {
				t.Fatalf("diagnostics = %v, %t, want %v, %t", got, ok, step.totals, !step.lent)
			}
		})
	}

	unavailable := errors.New("unavailable")
	read = currentOwnedAdapterView(other, func(string) (bool, error) {
		return false, nil
	}, func(string) ([2]uint64, error) {
		return [2]uint64{}, unavailable
	})
	if _, ok := read(); ok {
		t.Fatal("lookup error returned a usable view")
	}
	read = currentOwnedAdapterView(other, func(string) (bool, error) {
		return false, unavailable
	}, func(string) ([2]uint64, error) {
		t.Fatal("view looked up after a lending error")
		return [2]uint64{}, nil
	})
	if _, ok := read(); ok {
		t.Fatal("lending error returned a usable view")
	}
}
