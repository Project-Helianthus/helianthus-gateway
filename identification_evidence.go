package ebusgateway

import "time"

// IdentificationExchange is a raw, undecoded directed identification exchange.
type IdentificationExchange struct {
	Address    byte
	Sequence   uint64
	SessionID  string
	CapturedAt time.Time
	Request    []byte
	Response   []byte
}

// IdentificationEvidenceSnapshot is ordered by address, then capture sequence.
type IdentificationEvidenceSnapshot struct {
	SessionID string
	Exchanges []IdentificationExchange
}

// IdentificationEvidence reads the driver's identification store independently
// of the bus snapshot.
func (store *BusObservabilityStore) IdentificationEvidence() IdentificationEvidenceSnapshot {
	if store == nil {
		return IdentificationEvidenceSnapshot{}
	}
	return readBusDocument[IdentificationEvidenceSnapshot](store.owned.source.BusIdentificationEvidence(store.owned.key))
}
