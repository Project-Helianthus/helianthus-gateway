package main

import (
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

func TestWireObserveFirstObserversChainsIdentificationEvidence(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportEbusdTCP
	store, _, err := wireObserveFirstObservers(&cfg)
	if err != nil {
		t.Fatalf("wireObserveFirstObservers error = %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if snapshot := store.IdentificationEvidence(); snapshot.SessionID != "" || len(snapshot.Exchanges) != 0 {
		t.Fatal("a newly wired observer already has session identity or exchanges")
	}
	err = cfg.BusConfig.Observer.OnBusEvent(protocol.BusEvent{
		Kind: protocol.BusEventAttemptComplete, Outcome: protocol.BusOutcomeSuccess, HasRequest: true, HasResponse: true,
		Request:  protocol.Frame{Source: 0x71, Target: 0x08, Primary: 0x07, Secondary: 0x04},
		Response: protocol.Frame{Data: []byte{0xB5, 'B', 'A', 'I', '0', '0', 1, 2, 3, 4}},
	})
	if err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}
	snapshot := store.IdentificationEvidence()
	if len(snapshot.Exchanges) != 1 || snapshot.SessionID == "" || snapshot.Exchanges[0].SessionID != snapshot.SessionID {
		t.Fatalf("evidence via chained observer = %+v, want one exchange with its session identity", snapshot)
	}
}

func TestBusObservabilityAdaptersExposeIdentificationEvidence(t *testing.T) {
	store := ebusgateway.NewBusObservabilityStore(ebusgateway.DefaultConfig())
	t.Cleanup(func() { _ = store.Close() })
	evidence := ebusgateway.NewIdentificationEvidenceStore(nil)
	store.SetLentIdentificationEvidence(evidence)
	_ = evidence.OnBusEvent(protocol.BusEvent{
		Kind: protocol.BusEventAttemptComplete, Outcome: protocol.BusOutcomeSuccess, HasRequest: true, HasResponse: true,
		Request:  protocol.Frame{Source: 0x71, Target: 0x15, Primary: 0x07, Secondary: 0x04},
		Response: protocol.Frame{Data: []byte{0xB5}},
	})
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
	lentStore := ebusgateway.NewBusObservabilityStore(ebusgateway.DefaultConfig())
	t.Cleanup(func() { _ = lentStore.Close() })
	lentStore.SetLentIdentificationEvidence(identificationEvidenceFixture(t))
	if len(lentStore.IdentificationEvidence().Exchanges) != 4 {
		t.Fatal("the separate lending host did not retain the fixture exchanges")
	}
	mcpProvider := newMCPBusObservabilityProvider(nil).(mcp.IdentificationEvidenceProvider)
	graphProvider := newGraphQLBusObservabilityProvider(nil).(graphql.IdentificationEvidenceProvider)
	m, g := mcpProvider.IdentificationEvidence(), graphProvider.IdentificationEvidence()
	if m.SessionID != "" || g.SessionID != "" || len(m.Exchanges) != 0 || len(g.Exchanges) != 0 {
		t.Fatal("an adapter with no bus store read evidence from another route")
	}
}
