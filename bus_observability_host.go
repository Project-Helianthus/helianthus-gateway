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

// SetAdmissionStabilityWindow installs the AD08 / AD22 flap-mitigation
// window on the store. When set, RecordBusAdmissionTransition will only
// flip the envelope's bus_admission field after the new state has been
// stable for state_min_stability_s. Caller (cmd/gateway/main.go) constructs
// the window from cfg.StateMinStabilitySeconds and passes it once at
// startup. If unset, RecordBusAdmissionTransition writes through
// immediately (legacy behavior; tests may use this mode).
func (store *BusObservabilityStore) SetAdmissionStabilityWindow(window *AdmissionStabilityWindow) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.admissionStabilityWindow = window
}

// RecordBusAdmissionTransition is the production-side setter for the
// additive bus_admission field per AD08. The state argument MUST be one
// of {"pending", "active", "degraded"}; source/companionTarget are byte
// values from source-address selection or override; reason is non-empty only when
// state="degraded".
//
// When an AdmissionStabilityWindow is installed (production path), the
// state observation is gated through it; transient flaps within the
// window do NOT flip the envelope nor data_hash. When no window is
// installed, the transition is applied immediately (test path).
//
// Returns true if the envelope's bus_admission field actually changed
// as a result of this call (including stability-window-mediated flips).
func (store *BusObservabilityStore) RecordBusAdmissionTransition(state string, source, companionTarget byte, reason string) bool {
	store.mu.Lock()
	defer store.mu.Unlock()
	emittedState := state
	if store.admissionStabilityWindow != nil {
		var flipped bool
		emittedState, flipped = store.admissionStabilityWindow.Observe(state)
		if !flipped && (emittedState == "" || emittedState != state) {
			return false
		}
	}
	store.busAdmission = &BusAdmission{
		State:           emittedState,
		Source:          source,
		CompanionTarget: companionTarget,
		Reason:          reason,
		SourceSelection: busAdmissionSourceSelectionFromTransition(emittedState, source, companionTarget, reason),
	}
	return true
}

func busAdmissionSourceSelectionFromTransition(state string, source, companionTarget uint8, reason string) *BusAdmissionSourceSelection {
	selection := &BusAdmissionSourceSelection{
		State:   state,
		Outcome: busAdmissionSourceSelectionOutcome(state, reason),
		Reason:  reason,
	}
	if source != 0 {
		if state == "degraded" {
			selection.FailedSource = uint8Ptr(source)
		} else {
			selection.SelectedSource = uint8Ptr(source)
		}
		if state == "active" {
			selection.LastSuccessfulSource = uint8Ptr(source)
		}
	}
	if companionTarget != 0 {
		selection.CompanionTarget = uint8Ptr(companionTarget)
	}
	if status := busAdmissionActiveProbeStatus(state, reason); status != "" {
		selection.ActiveProbe = &BusAdmissionActiveProbe{
			Target: selection.CompanionTarget,
			Status: status,
		}
	}
	return selection
}

func busAdmissionSourceSelectionOutcome(state, reason string) string {
	switch reason {
	case "active_probe_pending":
		return "not_started"
	case "active_probe_passed":
		return "active_probe_passed"
	case "source_selection_warmup_in_progress":
		return "not_started"
	}
	if state == "active" {
		return "active_probe_passed"
	}
	if state == "degraded" {
		return "operator_action_required"
	}
	return "not_started"
}

func busAdmissionActiveProbeStatus(state, reason string) string {
	switch reason {
	case "active_probe_pending", "active_probe_passed", "active_probe_failed":
		return reason
	}
	if state == "active" {
		return "active_probe_passed"
	}
	return ""
}

func uint8Ptr(value uint8) *uint8 {
	return &value
}

func (store *BusObservabilityStore) SetStartupSurfaceProvider(provider func() *BusObservabilityStartup) {
	if store == nil {
		return
	}
	store.mu.Lock()
	store.startupSurfaceProvider = provider
	store.mu.Unlock()
}

func (store *BusObservabilityStore) startupSurface() *BusObservabilityStartup {
	if store == nil {
		return nil
	}
	store.mu.RLock()
	provider := store.startupSurfaceProvider
	store.mu.RUnlock()
	if provider == nil {
		return nil
	}
	return cloneBusObservabilityStartup(provider())
}

// SetActiveArbitrationHoldProvider registers the source of the active
// arbitration hold reason ("" when not held). A non-empty reason is listed in
// the bus summary's degraded reasons. nil-store and nil-provider are no-ops for
// the summary.
func (store *BusObservabilityStore) SetActiveArbitrationHoldProvider(provider func() string) {
	if store == nil {
		return
	}
	store.mu.Lock()
	store.activeArbitrationHoldProvider = provider
	store.mu.Unlock()
}

// activeArbitrationHoldReason reads the hold provider outside store.mu, like
// startupSurface: the provider reads adapter multiplexer state.
func (store *BusObservabilityStore) activeArbitrationHoldReason() string {
	if store == nil {
		return ""
	}
	store.mu.RLock()
	provider := store.activeArbitrationHoldProvider
	store.mu.RUnlock()
	if provider == nil {
		return ""
	}
	return provider()
}
