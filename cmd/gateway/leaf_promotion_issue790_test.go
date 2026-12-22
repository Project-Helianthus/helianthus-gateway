package main

import (
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/promotioncapture"
)

func TestIssue790SelectDirectMetadataFields(t *testing.T) {
	for field, want := range map[string]string{
		"brandName":  "Vaillant",
		"vendorName": "Vaillant Group",
		"userLabel":  "Living Room",
	} {
		got, err := leafPromotionSelectField(map[string]any{field: want}, field)
		if err != nil {
			t.Fatalf("leafPromotionSelectField(%s): %v", field, err)
		}
		if got != want {
			t.Fatalf("leafPromotionSelectField(%s) = %#v, want %q", field, got, want)
		}
	}
}

func TestIssue790DecodeNativeMetadataAsString(t *testing.T) {
	registry, err := promotioncapture.DefaultRegistry()
	if err != nil {
		t.Fatalf("DefaultRegistry: %v", err)
	}
	candidate, ok := registry.Candidate("m7-" + "candidate-0019")
	if !ok {
		t.Fatal("metadata candidate missing")
	}
	raw, value, unit, err := leafPromotionDecodeEEBus(candidate, map[string]any{"brandName": "Vaillant"})
	if err != nil {
		t.Fatalf("leafPromotionDecodeEEBus: %v", err)
	}
	if raw.Kind != promotioncapture.ValueString || raw.String == nil || *raw.String != "Vaillant" ||
		value.String == nil || *value.String != "Vaillant" || unit != nil {
		t.Fatalf("decoded metadata = raw %#v value %#v unit %#v", raw, value, unit)
	}
}
