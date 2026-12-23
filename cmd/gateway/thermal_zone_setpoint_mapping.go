package main

import (
	"math/big"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
)

// The registry's thermal units are SI. A mapper converts a native quantity
// once, at its source boundary; the native value and its unit stay in the
// native evidence. Native units carry the native prefix: they are evidence
// vocabulary, never registry units.
const (
	thermalKelvin semreg.DefinitionID = "unit.kelvin"
)

// thermalPlacement returns the pinned thermal pack's metadata of a field: its
// definition, its one resource dimension and its canonical unit.
func thermalPlacement(field semreg.DefinitionID) (semreg.FieldMetadata, bool) {
	for _, metadata := range thermal.Metadata().Fields {
		if metadata.Ref.ID == field {
			return metadata, true
		}
	}
	return semreg.FieldMetadata{}, false
}

// thermalDecimal normalizes coefficient*10^exponent to the registry's
// canonical decimal; the caller validates the exponent range.
func thermalDecimal(coefficient *big.Int, exponent int32) semreg.Decimal {
	c := new(big.Int).Set(coefficient)
	if c.Sign() == 0 {
		return semreg.Decimal{Coefficient: "0"}
	}
	ten, remainder := big.NewInt(10), new(big.Int)
	for {
		quotient, mod := new(big.Int).QuoRem(c, ten, remainder)
		if mod.Sign() != 0 {
			break
		}
		c, exponent = quotient, exponent+1
	}
	return semreg.Decimal{Coefficient: c.String(), Exponent10: exponent}
}

// thermalShift returns d + offset*10^offsetExponent, exactly.
func thermalShift(d semreg.Decimal, offset int64, offsetExponent int32) (semreg.Decimal, bool) {
	coefficient, ok := new(big.Int).SetString(d.Coefficient, 10)
	if !ok || d.Validate() != nil {
		return semreg.Decimal{}, false
	}
	exponent := d.Exponent10
	if offsetExponent < exponent {
		exponent = offsetExponent
	}
	scale := func(value *big.Int, from int32) *big.Int {
		return new(big.Int).Mul(value, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(from-exponent)), nil))
	}
	result := thermalDecimal(new(big.Int).Add(scale(coefficient, d.Exponent10), scale(big.NewInt(offset), offsetExponent)), exponent)
	return result, result.Validate() == nil
}

// thermalKelvinFromCelsius converts degree Celsius + 273.15, exactly.
func thermalKelvinFromCelsius(celsius semreg.Decimal) (semreg.Decimal, bool) {
	return thermalShift(celsius, 27315, -2)
}

// thermalRatioFromPercent converts percent / 100 to a 0 to 1 ratio, exactly.
func thermalRatioFromPercent(percent semreg.Decimal) (semreg.Decimal, bool) {
	if percent.Validate() != nil {
		return semreg.Decimal{}, false
	}
	if percent.Coefficient == "0" {
		return percent, true
	}
	ratio := semreg.Decimal{Coefficient: percent.Coefficient, Exponent10: percent.Exponent10 - 2}
	return ratio, ratio.Validate() == nil
}

// The registry's thermal units are SI. A mapper converts a native quantity
// once, at its source boundary; the native value and its unit stay in the
// native evidence. Native units carry the native prefix: they are evidence
// vocabulary, never registry units.
const (
	thermalKelvin        semreg.DefinitionID = "unit.kelvin"
	thermalRatio         semreg.DefinitionID = "unit.ratio"
	thermalNativeCelsius semreg.DefinitionID = "native.celsius"
)

// thermalPlacement returns the pinned thermal pack's metadata of a field: its
// definition, its one resource dimension and its canonical unit.
func thermalPlacement(field semreg.DefinitionID) (semreg.FieldMetadata, bool) {
	for _, metadata := range thermal.Metadata().Fields {
		if metadata.Ref.ID == field {
			return metadata, true
		}
	}
	return semreg.FieldMetadata{}, false
}

// thermalDecimal normalizes coefficient*10^exponent to the registry's
// canonical decimal; the caller validates the exponent range.
func thermalDecimal(coefficient *big.Int, exponent int32) semreg.Decimal {
	c := new(big.Int).Set(coefficient)
	if c.Sign() == 0 {
		return semreg.Decimal{Coefficient: "0"}
	}
	ten, remainder := big.NewInt(10), new(big.Int)
	for {
		quotient, mod := new(big.Int).QuoRem(c, ten, remainder)
		if mod.Sign() != 0 {
			break
		}
		c, exponent = quotient, exponent+1
	}
	return semreg.Decimal{Coefficient: c.String(), Exponent10: exponent}
}

// thermalShift returns d + offset*10^offsetExponent, exactly.
func thermalShift(d semreg.Decimal, offset int64, offsetExponent int32) (semreg.Decimal, bool) {
	coefficient, ok := new(big.Int).SetString(d.Coefficient, 10)
	if !ok || d.Validate() != nil {
		return semreg.Decimal{}, false
	}
	exponent := d.Exponent10
	if offsetExponent < exponent {
		exponent = offsetExponent
	}
	scale := func(value *big.Int, from int32) *big.Int {
		return new(big.Int).Mul(value, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(from-exponent)), nil))
	}
	result := thermalDecimal(new(big.Int).Add(scale(coefficient, d.Exponent10), scale(big.NewInt(offset), offsetExponent)), exponent)
	return result, result.Validate() == nil
}

// thermalKelvinFromCelsius converts degree Celsius + 273.15, exactly.
func thermalKelvinFromCelsius(celsius semreg.Decimal) (semreg.Decimal, bool) {
	return thermalShift(celsius, 27315, -2)
}

// thermalRatioFromPercent converts percent / 100 to a 0 to 1 ratio, exactly.
func thermalRatioFromPercent(percent semreg.Decimal) (semreg.Decimal, bool) {
	if percent.Validate() != nil {
		return semreg.Decimal{}, false
	}
	if percent.Coefficient == "0" {
		return percent, true
	}
	ratio := semreg.Decimal{Coefficient: percent.Coefficient, Exponent10: percent.Exponent10 - 2}
	return ratio, ratio.Validate() == nil
}
