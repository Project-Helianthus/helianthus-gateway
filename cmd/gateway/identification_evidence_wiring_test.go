package main

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

func TestREADMEUnknownDeviceReport(t *testing.T) {
	readme, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(readme), "### Unknown-device reports\n")
	if !ok {
		t.Fatal("README lacks an unknown-device reporting procedure")
	}
	section, _, _ = strings.Cut(section, "\n## ")
	if !strings.Contains(section, "driver_member_get") || !strings.Contains(section, "query.bus_identification_evidence") {
		t.Fatal("README must document identification evidence through the hosted driver member")
	}
}

func TestBusObservabilityAdaptersExposeIdentificationEvidence(t *testing.T) {
	store, bus := newSyntheticBusStore(ebusgateway.DefaultConfig())
	bus.identify(time.Unix(100, 0).UTC(), 0x71, 0x15, 0xB5)
	gqlEvidence, ok := newGraphQLBusObservabilityProvider(store).(graphql.IdentificationEvidenceProvider)
	if !ok {
		t.Fatalf("graphql bus observability adapter does not expose identification evidence")
	}
	g := gqlEvidence.IdentificationEvidence()
	if len(g.Exchanges) != 1 || g.SessionID == "" || g.SessionID != store.IdentificationEvidence().SessionID {
		t.Fatalf("graphql=%+v", g)
	}
	if string(g.Exchanges[0].Request) != string([]byte{0x71, 0x15, 0x07, 0x04, 0x00}) || string(g.Exchanges[0].Response) != string([]byte{0x01, 0xB5}) {
		t.Fatalf("bytes mismatch graphql=%+v", g)
	}
}

func TestIdentificationEvidenceWithoutBusStoreDoesNotReadAnotherHost(t *testing.T) {
	separate, bus := newSyntheticBusStore(ebusgateway.DefaultConfig())
	bus.setIdentification(identificationEvidenceFixture(t))
	if len(separate.IdentificationEvidence().Exchanges) != 4 {
		t.Fatal("the separate host did not serve the fixture exchanges")
	}
	graphProvider := newGraphQLBusObservabilityProvider(nil).(graphql.IdentificationEvidenceProvider)
	if g := graphProvider.IdentificationEvidence(); g.SessionID != "" || len(g.Exchanges) != 0 {
		t.Fatal("an adapter with no bus store read evidence from another route")
	}
}
