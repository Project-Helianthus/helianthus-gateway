package main

import (
	"testing"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// TestThermalSIConversions pins the exact source-boundary conversions:
// degree Celsius + 273.15 to kelvin, and percent / 100.
func TestThermalSIConversions(t *testing.T) {
	d := func(coefficient string, exponent int32) semreg.Decimal {
		return semreg.Decimal{Coefficient: coefficient, Exponent10: exponent}
	}
	for _, tc := range []struct {
		name            string
		celsius, kelvin semreg.Decimal
	}{
		{"zero", d("0", 0), d("27315", -2)}, {"fifty", d("5", 1), d("32315", -2)},
		{"fraction", d("625", -4), d("2732125", -4)}, {"negative", d("-1", 2), d("17315", -2)},
		{"absolute_zero", d("-27315", -2), d("0", 0)}, {"upper", d("2", 2), d("47315", -2)},
		{"tenth", d("215", -1), d("29465", -2)}, {"hundreds", d("1", 3), d("127315", -2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kelvin, ok := thermalKelvinFromCelsius(tc.celsius)
			if !ok || kelvin != tc.kelvin || kelvin.Validate() != nil {
				t.Fatalf("kelvin = %+v %v; want %+v", kelvin, ok, tc.kelvin)
			}
		})
	}
	for _, tc := range []struct{ percent, ratio semreg.Decimal }{
		{d("0", 0), d("0", 0)}, {d("1", 2), d("1", 0)}, {d("5", 1), d("5", -1)}, {d("125", -1), d("125", -3)}, {d("5", -1), d("5", -3)},
	} {
		if ratio, ok := thermalRatioFromPercent(tc.percent); !ok || ratio != tc.ratio {
			t.Fatalf("ratio of %+v = %+v %v; want %+v", tc.percent, ratio, ok, tc.ratio)
		}
	}
	for _, invalid := range []semreg.Decimal{d("10", 0), d("x", 0), d("0", 1), d("1", -19)} {
		if _, ok := thermalKelvinFromCelsius(invalid); ok {
			t.Fatalf("invalid decimal %+v converted", invalid)
		}
	}
	if _, ok := thermalRatioFromPercent(d("1", -17)); ok {
		t.Fatal("ratio below the decimal range accepted")
	}
}

// TestThermalSIConversions pins the exact source-boundary conversions:
// degree Celsius + 273.15 to kelvin, and percent / 100.
func TestThermalSIConversions(t *testing.T) {
	d := func(coefficient string, exponent int32) semreg.Decimal {
		return semreg.Decimal{Coefficient: coefficient, Exponent10: exponent}
	}
	for _, tc := range []struct {
		name            string
		celsius, kelvin semreg.Decimal
	}{
		{"zero", d("0", 0), d("27315", -2)}, {"fifty", d("5", 1), d("32315", -2)},
		{"fraction", d("625", -4), d("2732125", -4)}, {"negative", d("-1", 2), d("17315", -2)},
		{"absolute_zero", d("-27315", -2), d("0", 0)}, {"upper", d("2", 2), d("47315", -2)},
		{"tenth", d("215", -1), d("29465", -2)}, {"hundreds", d("1", 3), d("127315", -2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kelvin, ok := thermalKelvinFromCelsius(tc.celsius)
			if !ok || kelvin != tc.kelvin || kelvin.Validate() != nil {
				t.Fatalf("kelvin = %+v %v; want %+v", kelvin, ok, tc.kelvin)
			}
		})
	}
	for _, tc := range []struct{ percent, ratio semreg.Decimal }{
		{d("0", 0), d("0", 0)}, {d("1", 2), d("1", 0)}, {d("5", 1), d("5", -1)}, {d("125", -1), d("125", -3)}, {d("5", -1), d("5", -3)},
	} {
		if ratio, ok := thermalRatioFromPercent(tc.percent); !ok || ratio != tc.ratio {
			t.Fatalf("ratio of %+v = %+v %v; want %+v", tc.percent, ratio, ok, tc.ratio)
		}
	}
	for _, invalid := range []semreg.Decimal{d("10", 0), d("x", 0), d("0", 1), d("1", -19)} {
		if _, ok := thermalKelvinFromCelsius(invalid); ok {
			t.Fatalf("invalid decimal %+v converted", invalid)
		}
	}
	if _, ok := thermalRatioFromPercent(d("1", -17)); ok {
		t.Fatal("ratio below the decimal range accepted")
	}
}
