package ebusgateway

import "encoding/json"

// OwnedBusReadSource is the running driver's read-only observability surface.
type OwnedBusReadSource interface {
	BusSnapshot(string) ([]byte, error)
	BusSummary(string) ([]byte, error)
	BusMessages(string) ([]byte, error)
	BusPeriodicity(string) ([]byte, error)
	BusProtocolSpecimens(string, string) ([]byte, error)
	BusIdentificationEvidence(string) ([]byte, error)
	BusMetrics(string) (string, error)
}

type ownedBusObservability struct {
	source OwnedBusReadSource
	key    string
}

// NewOwnedBusObservabilityStore allocates only gateway-owned state for a
// driver-owned bus. The driver supplies the retained observations on read.
func NewOwnedBusObservabilityStore(cfg Config, source OwnedBusReadSource, key string) *BusObservabilityStore {
	store := newBusObservabilityHost(cfg)
	store.owned = &ownedBusObservability{source: source, key: key}
	return store
}

// HasOwnedBusSource reports which observation source was selected at composition.
func (store *BusObservabilityStore) HasOwnedBusSource() bool {
	return store != nil && store.owned != nil
}

func readBusDocument[T any](document []byte, err error) T {
	var value T
	if err != nil || json.Unmarshal(document, &value) != nil {
		var zero T
		return zero
	}
	return value
}

func (owned *ownedBusObservability) messages() []BusMessageRecord {
	return readBusDocument[[]BusMessageRecord](owned.source.BusMessages(owned.key))
}

func (owned *ownedBusObservability) periodicity() []BusPeriodicityEntry {
	return readBusDocument[[]BusPeriodicityEntry](owned.source.BusPeriodicity(owned.key))
}

func (owned *ownedBusObservability) summary() *BusObservabilitySummary {
	return readBusDocument[*BusObservabilitySummary](owned.source.BusSummary(owned.key))
}

func (store *BusObservabilityStore) ownedSnapshot() (BusObservabilitySnapshot, bool) {
	var document struct {
		Summary     *BusObservabilitySummary `json:"summary"`
		Messages    json.RawMessage          `json:"messages"`
		Periodicity json.RawMessage          `json:"periodicity"`
	}
	data, err := store.owned.source.BusSnapshot(store.owned.key)
	if err != nil || json.Unmarshal(data, &document) != nil {
		return BusObservabilitySnapshot{}, false
	}
	summary := document.Summary
	if summary == nil {
		return BusObservabilitySnapshot{}, false
	}

	startup := store.startupSurface()
	store.mu.RLock()
	summary.Status.BusAdmission = cloneBusAdmission(store.busAdmission)
	store.mu.RUnlock()
	summary.Status.Startup = cloneBusObservabilityStartup(startup)
	if reason := store.activeArbitrationHoldReason(); reason != "" {
		summary.Status.Degraded.Active = true
		summary.Status.Degraded.Reasons = append(summary.Status.Degraded.Reasons, reason)
	}
	summary.Status.PublisherCadenceSec = store.cfg.SemanticStateInterval.Seconds()
	summary.Status.PublisherCadenceSource = busObservabilityPublisherCadenceSource

	periodicity := readBusDocument[[]BusPeriodicityEntry](document.Periodicity, nil)
	if len(document.Periodicity) == 0 {
		// The combined document omits empty lists. The standalone
		// periodicity read represents an empty list as an array.
		periodicity = []BusPeriodicityEntry{}
	}
	return BusObservabilitySnapshot{
		Summary:     *summary,
		Messages:    readBusDocument[[]BusMessageRecord](document.Messages, nil),
		Periodicity: periodicity,
	}, true
}

// OwnedIdentificationEvidence reads the identification store independently of
// the bus snapshot. The boolean identifies the route even when data is absent.
func (store *BusObservabilityStore) OwnedIdentificationEvidence() (IdentificationEvidenceSnapshot, bool) {
	if !store.HasOwnedBusSource() {
		return IdentificationEvidenceSnapshot{}, false
	}
	return readBusDocument[IdentificationEvidenceSnapshot](store.owned.source.BusIdentificationEvidence(store.owned.key)), true
}
