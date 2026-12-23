package main

import (
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

func TestIssue946VaillantRegulatorCapabilityMCPSnapshot(t *testing.T) {
	provider := graphql.NewLiveSemanticProvider()
	provider.SetVaillantRegulatorCapability(graphql.VaillantRegulatorCapabilityPresent)

	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error: %v", err)
	}
	server.SetStatusProvider(newMCPRuntimeStatusProvider(provider, nil))
	live := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_runtime_status_get", `{}`)
	liveData := live["data"].(map[string]any)
	if got := liveData["vaillant_regulator_capability"]; got != "PRESENT" {
		t.Fatalf("MCP capability = %#v; want PRESENT", got)
	}

	captured := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_snapshot_capture", `{}`)
	snapshotID := captured["data"].(map[string]any)["snapshot_id"].(string)
	provider.SetVaillantRegulatorCapability(graphql.VaillantRegulatorCapabilityNone)
	snapshot := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_runtime_status_get", `{"consistency":{"mode":"SNAPSHOT","snapshot_id":"`+snapshotID+`"}}`)
	if got := snapshot["data"].(map[string]any)["vaillant_regulator_capability"]; got != "PRESENT" {
		t.Fatalf("snapshot regulator capability = %#v; want PRESENT", got)
	}
	semanticSnapshot := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_semantic_snapshot_get", `{"planes":["runtime_status"],"consistency":{"mode":"SNAPSHOT","snapshot_id":"`+snapshotID+`"}}`)
	semanticRuntime := semanticSnapshot["data"].(map[string]any)["planes"].(map[string]any)["runtime_status"].(map[string]any)
	if got := semanticRuntime["vaillant_regulator_capability"]; got != "PRESENT" {
		t.Fatalf("semantic snapshot regulator capability = %#v; want PRESENT", got)
	}
	if got := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_runtime_status_get", `{}`)["data"].(map[string]any)["vaillant_regulator_capability"]; got != "NONE" {
		t.Fatalf("live regulator capability after update = %#v; want NONE", got)
	}
}

func TestIssue946VaillantRegulatorCapabilityInvalidProviderValueFailsClosed(t *testing.T) {
	provider := graphql.NewLiveSemanticProvider()
	provider.SetVaillantRegulatorCapability(graphql.VaillantRegulatorCapability("invalid"))
	if got := provider.VaillantRegulatorCapability(); got != graphql.VaillantRegulatorCapabilityUnknown {
		t.Fatalf("invalid provider capability = %q; want UNKNOWN", got)
	}
}

// issue946ExternalCapabilityProvider simulates an additive provider owned by a
// consumer outside the live semantic publisher. Its value is deliberately not
// pre-normalized, so the public MCP boundary must preserve its documented
// fail-closed contract.
type issue946ExternalCapabilityProvider struct {
	graphql.SemanticProvider
	capability graphql.VaillantRegulatorCapability
}

func (provider issue946ExternalCapabilityProvider) VaillantRegulatorCapability() graphql.VaillantRegulatorCapability {
	return provider.capability
}

func TestIssue946VaillantRegulatorCapabilityMCPForExternalProviderValues(t *testing.T) {
	for _, tc := range []struct {
		name       string
		capability graphql.VaillantRegulatorCapability
		want       string
	}{
		{name: "unknown", capability: graphql.VaillantRegulatorCapabilityUnknown, want: "UNKNOWN"},
		{name: "none", capability: graphql.VaillantRegulatorCapabilityNone, want: "NONE"},
		{name: "present", capability: graphql.VaillantRegulatorCapabilityPresent, want: "PRESENT"},
		{name: "zero value", capability: "", want: "UNKNOWN"},
		{name: "unsupported", capability: "OTHER", want: "UNKNOWN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := issue946ExternalCapabilityProvider{
				SemanticProvider: graphql.NewLiveSemanticProvider(),
				capability:       tc.capability,
			}
			server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
			if err != nil {
				t.Fatalf("mcp.NewServer() error: %v", err)
			}
			server.SetStatusProvider(newMCPRuntimeStatusProvider(provider, nil))
			mcpCapability := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_runtime_status_get", `{}`)["data"].(map[string]any)["vaillant_regulator_capability"]
			if mcpCapability != tc.want {
				t.Fatalf("MCP capability = %#v; want %q", mcpCapability, tc.want)
			}
		})
	}
}

type issue946LegacySemanticProvider struct {
	graphql.SemanticProvider
}

func TestIssue946VaillantRegulatorCapabilityOptionalProviderFailsClosed(t *testing.T) {
	legacy := issue946LegacySemanticProvider{SemanticProvider: graphql.NewLiveSemanticProvider()}
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error: %v", err)
	}
	server.SetStatusProvider(newMCPRuntimeStatusProvider(legacy, nil))
	if got := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_runtime_status_get", `{}`)["data"].(map[string]any)["vaillant_regulator_capability"]; got != "UNKNOWN" {
		t.Fatalf("legacy MCP capability = %#v; want UNKNOWN", got)
	}
}
