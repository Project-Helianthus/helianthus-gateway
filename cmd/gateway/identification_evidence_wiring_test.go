package main

import (
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

func TestBusObservabilityAdaptersExposeIdentificationEvidence(t *testing.T) {
	store, bus := newSyntheticBusStore(ebusgateway.DefaultConfig())
	bus.identify(time.Unix(100, 0).UTC(), 0x71, 0x15, 0xB5)
	mcpEvidence, ok := newMCPBusObservabilityProvider(store).(mcp.IdentificationEvidenceProvider)
	if !ok {
		t.Fatalf("mcp bus observability adapter does not expose identification evidence")
	}
	gqlEvidence, ok := newGraphQLBusObservabilityProvider(store).(graphql.IdentificationEvidenceProvider)
	if !ok {
		t.Fatalf("graphql bus observability adapter does not expose identification evidence")
	}
	m, g := mcpEvidence.IdentificationEvidence(), gqlEvidence.IdentificationEvidence()
	if len(m.Exchanges) != 1 || len(g.Exchanges) != 1 || m.SessionID == "" || m.SessionID != g.SessionID {
		t.Fatalf("mcp=%+v graphql=%+v", m, g)
	}
	if string(m.Exchanges[0].Request) != string([]byte{0x71, 0x15, 0x07, 0x04, 0x00}) || string(g.Exchanges[0].Response) != string([]byte{0x01, 0xB5}) {
		t.Fatalf("bytes mismatch mcp=%+v graphql=%+v", m, g)
	}
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
	}
	server.SetBusObservabilityProvider(newMCPBusObservabilityProvider(store))
	handler := server.Handler()
	if !mcpToolsContain(mcpToolsList(t, handler), "ebus_v1_bus_identification_evidence_list") {
		t.Fatalf("identification evidence tool not registered through bus observability provider")
	}
	envelope := mcpCallToolEnvelope(t, handler, "ebus_v1_bus_identification_evidence_list", `{}`)
	data, _ := envelope["data"].(map[string]any)
	if data["evidence_class"] != "raw" || data["count"] != float64(1) {
		t.Fatalf("envelope data = %v", data)
	}
}

func TestIdentificationEvidenceWithoutBusStoreDoesNotReadAnotherHost(t *testing.T) {
	separate, bus := newSyntheticBusStore(ebusgateway.DefaultConfig())
	bus.setIdentification(identificationEvidenceFixture(t))
	if len(separate.IdentificationEvidence().Exchanges) != 4 {
		t.Fatal("the separate host did not serve the fixture exchanges")
	}
	mcpProvider := newMCPBusObservabilityProvider(nil).(mcp.IdentificationEvidenceProvider)
	graphProvider := newGraphQLBusObservabilityProvider(nil).(graphql.IdentificationEvidenceProvider)
	m, g := mcpProvider.IdentificationEvidence(), graphProvider.IdentificationEvidence()
	if m.SessionID != "" || g.SessionID != "" || len(m.Exchanges) != 0 || len(g.Exchanges) != 0 {
		t.Fatal("an adapter with no bus store read evidence from another route")
	}
}
