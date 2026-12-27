package main

import (
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

func TestIssue946VaillantRegulatorCapabilityInvalidProviderValueFailsClosed(t *testing.T) {
	provider := graphql.NewLiveSemanticProvider()
	provider.SetVaillantRegulatorCapability(graphql.VaillantRegulatorCapability("invalid"))
	if got := provider.VaillantRegulatorCapability(); got != graphql.VaillantRegulatorCapabilityUnknown {
		t.Fatalf("invalid provider capability = %q; want UNKNOWN", got)
	}
}
