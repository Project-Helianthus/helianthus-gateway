package main

import (
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

// The bus-observability adapters expose identification evidence through the
// optional provider interfaces used by both public read surfaces.

func (adapter graphqlBusObservabilityProviderAdapter) IdentificationEvidence() graphql.IdentificationEvidenceSnapshot {
	snapshot := adapter.store.IdentificationEvidence()
	out := graphql.IdentificationEvidenceSnapshot{SessionID: snapshot.SessionID}
	for _, ex := range snapshot.Exchanges {
		out.Exchanges = append(out.Exchanges, graphql.IdentificationEvidenceExchange{
			Address: ex.Address, Sequence: ex.Sequence, SessionID: ex.SessionID, CapturedAt: ex.CapturedAt,
			Request: ex.Request, Response: ex.Response,
		})
	}
	return out
}
