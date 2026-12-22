package main

import (
	"encoding/json"
	"testing"

	"github.com/Project-Helianthus/helianthus-eebusreg/eebusraw"
	"github.com/Project-Helianthus/helianthus-gateway/internal/promotioncapture"
)

func TestIssue784LiveNumericDecodersPreserveProtocolGranularity(t *testing.T) {
	registry, err := promotioncapture.DefaultRegistry()
	if err != nil {
		t.Fatalf("DefaultRegistry: %v", err)
	}
	candidate, ok := registry.Candidate("m7-" + "candidate-0005")
	if !ok {
		t.Fatal("numeric candidate missing")
	}

	spine := map[string]any{
		"measurementData": []any{map[string]any{
			"measurementId": int64(0),
			"value":         map[string]any{"number": int64(39), "scale": int64(0)},
		}},
	}
	_, eebusValue, eebusUnit, err := leafPromotionDecodeEEBus(candidate, spine)
	if err != nil {
		t.Fatalf("leafPromotionDecodeEEBus: %v", err)
	}
	if eebusValue.Decimal == nil || *eebusValue.Decimal != (promotioncapture.Decimal{Number: 39, Scale: 0}) ||
		eebusUnit == nil || *eebusUnit != "degC" {
		t.Fatalf("eeBUS decoded value/unit = %+v/%v", eebusValue, eebusUnit)
	}
}

func TestIssue784LiveLocatorComparisonIncludesEntityPath(t *testing.T) {
	base := eebusraw.FeatureLocatorV1{
		RemoteSKI: "remote", SHIPID: "ship", DeviceAddress: "device",
		EntityAddress: []uint64{4, 1, 1}, FeatureAddress: 11,
		FeatureType: "Measurement", FeatureRole: eebusraw.FeatureRoleV1Server,
	}
	clone := base.Clone()
	if !leafPromotionLocatorEqual(base, clone) {
		t.Fatal("equal locators rejected")
	}
	clone.EntityAddress[2] = 2
	if leafPromotionLocatorEqual(base, clone) {
		t.Fatal("different entity path accepted")
	}
}

func TestIssue784ScaledIntegerRejectsFractionalJSONNumber(t *testing.T) {
	if _, ok := leafPromotionSignedInteger(json.Number("1.5")); ok {
		t.Fatal("fractional SPINE integer accepted")
	}
}
