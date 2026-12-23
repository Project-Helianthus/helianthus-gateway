package ebusgateway

import "time"

type BusObservabilityCapability struct {
	ActiveSupported    bool   `json:"active_supported"`
	PassiveSupported   bool   `json:"passive_supported"`
	BroadcastSupported bool   `json:"broadcast_supported"`
	PassiveAvailable   bool   `json:"passive_available"`
	PassiveState       string `json:"passive_state"`
	PassiveReason      string `json:"passive_reason,omitempty"`
	EndpointState      string `json:"endpoint_state"`
	TapConnected       bool   `json:"tap_connected"`
}

type BusObservabilityWarmup struct {
	State                 string  `json:"state"`
	Blocker               string  `json:"blocker,omitempty"`
	ElapsedSeconds        float64 `json:"elapsed_seconds,omitempty"`
	CompletedTransactions int     `json:"completed_transactions"`
	RequiredTransactions  int     `json:"required_transactions"`
	CompletionMode        string  `json:"completion_mode,omitempty"`
}

type BusObservabilityTimingQuality struct {
	Active      string `json:"active"`
	Passive     string `json:"passive"`
	Busy        string `json:"busy"`
	Periodicity string `json:"periodicity"`
}

type BusObservabilityDegraded struct {
	Active  bool     `json:"active"`
	Reasons []string `json:"reasons,omitempty"`
}

type BusObservabilityStartup struct {
	LastUpdatedAt *time.Time `json:"last_updated_at,omitempty"`
	Phase         string     `json:"phase"`
	CacheEpoch    uint64     `json:"cache_epoch"`
	LiveEpoch     uint64     `json:"live_epoch"`
	// Reason explains the phase when a startup reason applies, for example
	// no_supported_heat_source_path; omitted otherwise.
	Reason string `json:"reason,omitempty"`
}

// BusAdmission is the additive data-body field surfaced in the
// ebus.v1.bus_observability envelope per AD08. It reflects the current
// admission state and associated metadata. State transitions are gated
// by the state-stability window (30s default); transient flaps do NOT
// flip this field nor the envelope's data_hash.
type BusAdmission struct {
	State           string                       `json:"state"`
	Source          uint8                        `json:"source"`
	CompanionTarget uint8                        `json:"companion_target"`
	Reason          string                       `json:"reason,omitempty"`
	SourceSelection *BusAdmissionSourceSelection `json:"source_selection,omitempty"`
}

type BusAdmissionSourceSelection struct {
	State                   string                          `json:"state"`
	Mode                    string                          `json:"mode,omitempty"`
	Outcome                 string                          `json:"outcome,omitempty"`
	Reason                  string                          `json:"reason,omitempty"`
	SelectedSource          *uint8                          `json:"selected_source,omitempty"`
	FailedSource            *uint8                          `json:"failed_source,omitempty"`
	CompanionTarget         *uint8                          `json:"companion_target,omitempty"`
	ActiveProbe             *BusAdmissionActiveProbe        `json:"active_probe,omitempty"`
	Retryable               bool                            `json:"retryable"`
	NextAction              string                          `json:"next_action,omitempty"`
	LastSuccessfulSource    *uint8                          `json:"last_successful_source,omitempty"`
	AutomaticRetryScheduled bool                            `json:"automatic_retry_scheduled"`
	RejectedCandidates      []BusAdmissionRejectedCandidate `json:"rejected_candidates,omitempty"`
}

type BusAdmissionActiveProbe struct {
	Target *uint8 `json:"target,omitempty"`
	Opcode string `json:"opcode,omitempty"`
	Status string `json:"status,omitempty"`
}

type BusAdmissionRejectedCandidate struct {
	Source             uint8  `json:"source"`
	Reason             string `json:"reason,omitempty"`
	OccupancyState     string `json:"occupancy_state,omitempty"`
	EvidenceProvenance string `json:"evidence_provenance,omitempty"`
}

const busObservabilityPublisherCadenceSource = "config.semantic_state_interval"

type BusObservabilityStatus struct {
	LastUpdatedAt          *time.Time                    `json:"last_updated_at,omitempty"`
	TransportClass         string                        `json:"transport_class"`
	PublisherCadenceSec    float64                       `json:"publisher_cadence_sec"`
	PublisherCadenceSource string                        `json:"publisher_cadence_source"`
	Capability             BusObservabilityCapability    `json:"capability"`
	Warmup                 BusObservabilityWarmup        `json:"warmup"`
	TimingQuality          BusObservabilityTimingQuality `json:"timing_quality"`
	Degraded               BusObservabilityDegraded      `json:"degraded"`
	BusAdmission           *BusAdmission                 `json:"bus_admission,omitempty"`
	Startup                *BusObservabilityStartup      `json:"startup,omitempty"`
	FeatureFlags           ObserveFirstFeatureFlagState  `json:"feature_flags"`
}

type BusObservabilityBoundedList struct {
	Count    int `json:"count"`
	Capacity int `json:"capacity"`
}

type BusObservabilityCounters struct {
	SeriesBudgetOverflowTotal      uint64 `json:"series_budget_overflow_total"`
	PeriodicityBudgetOverflowTotal uint64 `json:"periodicity_budget_overflow_total"`
}

type BusErrorAggregate struct {
	Scope string `json:"scope"`
	Class string `json:"class"`
	Phase string `json:"phase"`
	Count uint64 `json:"count"`
}

type BusFrameAggregate struct {
	Scope     string `json:"scope"`
	Source    string `json:"source"`
	Target    string `json:"target"`
	Family    string `json:"family"`
	FrameType string `json:"frame_type"`
	Count     uint64 `json:"count"`
}

type BusBusyWindow struct {
	Window string  `json:"window"`
	Ratio  float64 `json:"ratio"`
}

type BusBusyAggregate struct {
	TotalSeconds float64         `json:"total_seconds"`
	Windows      []BusBusyWindow `json:"windows"`
}

type BusReconstructorRecovery struct {
	Reason string `json:"reason"`
	Count  uint64 `json:"count"`
}

type BusReconstructorAggregate struct {
	Recoveries []BusReconstructorRecovery `json:"recoveries"`
	// PrefixResyncSkippedTotal — bytes dropped because the parser had
	// not observed a SymbolSyn since the previous frame boundary
	// (P6 Layer 1 inter-frame SYN gate). Operator canary for
	// continuation-byte injection / startup resync.
	PrefixResyncSkippedTotal uint64 `json:"prefix_resync_skipped_total"`
	// InvalidSrcClassSkippedTotal — bytes rejected because the byte in
	// source position was not initiator-class (P6 Layer 2 SRC
	// AddressClass validation). Direct measure of operator-confirmed
	// Mode B (upstream SRC byte loss in ENH StreamEventStarted
	// handling / proxy STARTED-drop). Sustained non-zero rate after
	// deploy is the signal to revisit P6.1 / P6.2 follow-ups.
	InvalidSrcClassSkippedTotal uint64 `json:"invalid_src_class_skipped_total"`
}

type BusObservabilitySummary struct {
	LastUpdatedAt    *time.Time                  `json:"last_updated_at,omitempty"`
	Status           BusObservabilityStatus      `json:"status"`
	Messages         BusObservabilityBoundedList `json:"messages"`
	Periodicity      BusObservabilityBoundedList `json:"periodicity"`
	Counters         BusObservabilityCounters    `json:"counters"`
	Errors           []BusErrorAggregate         `json:"errors,omitempty"`
	Frames           []BusFrameAggregate         `json:"frames,omitempty"`
	Busy             *BusBusyAggregate           `json:"busy,omitempty"`
	Reconstructor    *BusReconstructorAggregate  `json:"reconstructor,omitempty"`
	SpecimenFamilies int                         `json:"specimen_families"`
	SpecimenCount    int                         `json:"specimen_count"`
}

type ProtocolSpecimenExport struct {
	Family      string    `json:"family"`
	Source      byte      `json:"source"`
	Target      byte      `json:"target"`
	FrameType   string    `json:"frame_type"`
	RequestHex  string    `json:"request_hex"`
	ResponseHex string    `json:"response_hex,omitempty"`
	RequestLen  int       `json:"request_len"`
	ResponseLen int       `json:"response_len"`
	Outcome     string    `json:"outcome"`
	FirstSeenAt time.Time `json:"first_seen_at"`
	LastSeenAt  time.Time `json:"last_seen_at"`
	Count       uint64    `json:"count"`
}

type BusObservabilitySnapshot struct {
	Summary     BusObservabilitySummary `json:"summary"`
	Messages    []BusMessageRecord      `json:"messages,omitempty"`
	Periodicity []BusPeriodicityEntry   `json:"periodicity,omitempty"`
}

func (store *BusObservabilityStore) Snapshot() BusObservabilitySnapshot {
	snapshot, available := store.ReadSnapshot()
	if !available && store != nil {
		snapshot.Summary.Status.Capability.PassiveState = "unavailable"
	}
	return snapshot
}

// ReadSnapshot reports whether the bus source supplied a summary.
func (store *BusObservabilityStore) ReadSnapshot() (BusObservabilitySnapshot, bool) {
	if store == nil {
		return BusObservabilitySnapshot{}, false
	}

	return store.ownedSnapshot()
}

func cloneBusObservabilityStartup(source *BusObservabilityStartup) *BusObservabilityStartup {
	if source == nil {
		return nil
	}
	out := *source
	out.LastUpdatedAt = cloneTimePtr(source.LastUpdatedAt)
	return &out
}

func cloneBusAdmission(source *BusAdmission) *BusAdmission {
	if source == nil {
		return nil
	}
	out := *source
	out.SourceSelection = cloneBusAdmissionSourceSelection(source.SourceSelection)
	return &out
}

func cloneBusAdmissionSourceSelection(source *BusAdmissionSourceSelection) *BusAdmissionSourceSelection {
	if source == nil {
		return nil
	}
	out := *source
	out.SelectedSource = cloneUint8Ptr(source.SelectedSource)
	out.FailedSource = cloneUint8Ptr(source.FailedSource)
	out.CompanionTarget = cloneUint8Ptr(source.CompanionTarget)
	out.LastSuccessfulSource = cloneUint8Ptr(source.LastSuccessfulSource)
	if source.ActiveProbe != nil {
		activeProbe := *source.ActiveProbe
		activeProbe.Target = cloneUint8Ptr(source.ActiveProbe.Target)
		out.ActiveProbe = &activeProbe
	}
	if len(source.RejectedCandidates) > 0 {
		out.RejectedCandidates = append([]BusAdmissionRejectedCandidate(nil), source.RejectedCandidates...)
	}
	return &out
}

func cloneUint8Ptr(source *uint8) *uint8 {
	if source == nil {
		return nil
	}
	value := *source
	return &value
}

func (store *BusObservabilityStore) ProtocolSpecimens(family string) []ProtocolSpecimenExport {
	if store == nil {
		return nil
	}

	return readBusDocument[[]ProtocolSpecimenExport](store.owned.source.BusProtocolSpecimens(store.owned.key, family))
}

func cloneTimePtr(source *time.Time) *time.Time {
	if source == nil {
		return nil
	}
	updatedAt := source.UTC()
	return &updatedAt
}
