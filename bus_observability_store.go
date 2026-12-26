package ebusgateway

import (
	"sync"
	"time"
)

type BusObservabilityStore struct {
	cfg   Config
	owned *ownedBusObservability

	// Captured before defaults; independent of readiness and transport counters.
	busConfigured bool

	now func() time.Time

	mu sync.RWMutex

	startupSurfaceProvider func() *BusObservabilityStartup

	// activeArbitrationHoldProvider returns the adapter multiplexer's
	// active arbitration hold reason, "" when not held. Set via
	// SetActiveArbitrationHoldProvider; nil when no adaptermux is wired.
	activeArbitrationHoldProvider func() string
	// v8RolloutProvider returns the latest snapshot of the v8 frame-
	// atomic-visibility rollout counters: round-9 legacy-fallback
	// entries plus the three payload_aa_* counters from
	// helianthus-ebusgo's protocol.Bus, AND the v8 classifier shadow-
	// mode would-have-dropped counter from the driver's classifier.
	//
	// Set via SetV8RolloutProvider; nil ONLY in tests that construct
	// the store directly without going through cmd/gateway/main.go.
	// In production, gateway.Bus exists on every transport (ebusd-tcp
	// and adapter-direct both build a protocol.Bus), so the provider
	// is registered unconditionally — meaning the four
	// helianthus_round9_* / helianthus_payload_aa_* counters fire on
	// every transport. The fifth counter
	// (helianthus_v8_shadow_would_have_dropped_total) reports 0
	// when the classifier is nil (non-adapter-direct) by the
	// v8classifier.Classifier nil-receiver contract.
	//
	// When this provider is nil, RenderPrometheus omits the entire
	// counter family — the test-only degradation contract. See
	// deployment/prometheus-alerts.md for the
	// HelianthusRound9FiredUnderProxy and
	// HelianthusV8ShadowWouldHaveDroppedGrowing alert wiring.
	v8RolloutProvider func() V8RolloutSnapshot

	// semanticMetricsProvider returns detached, already-evaluated SemReg views.
	// It is invoked after the store snapshot is released: a /metrics request must
	// never take the store lock across a driver or publication lock.
	semanticMetricsProvider func(time.Time) []SemanticMetricsDomain

	// transportRuntimeStatus is a Gateway-owned lifecycle snapshot with one entry
	// for Modbus TCP and one per declared protocol. It is updated by
	// composition/lifecycle transitions and is deliberately rendered without
	// calling into a native runtime API.
	transportRuntimeStatus map[TransportRuntimeProtocol]TransportRuntimeStatus

	energyFreshnessMetricsRefresher func(now time.Time, passiveState string)
	busAdmission                    *BusAdmission
	admissionStabilityWindow        *AdmissionStabilityWindow
}

type BusMessageRecord struct {
	Scope       string
	Family      string
	FrameType   string
	Outcome     string
	ObservedAt  time.Time
	Source      byte
	Target      byte
	RequestLen  int
	ResponseLen int
}

type BusPeriodicityEntry struct {
	SourceBucket string
	TargetBucket string
	Primary      byte
	Secondary    byte
	Family       string
	State        string
	LastSeen     time.Time
	SampleCount  int
	LastInterval time.Duration
	MeanInterval time.Duration
	MinInterval  time.Duration
	MaxInterval  time.Duration
}

// PreserveEBusConfigurationPresence captures operator configuration before runtime
// wrappers or defaults are injected. Repeated calls retain the original fact.
func (cfg *Config) PreserveEBusConfigurationPresence() {
	if cfg.ebusConfigurationPresence == nil {
		present := cfg.ebusConfigured()
		cfg.ebusConfigurationPresence = &present
	}
}

func (cfg Config) ebusConfigured() bool {
	if cfg.ebusConfigurationPresence != nil {
		return *cfg.ebusConfigurationPresence
	}
	return cfg.Transport != nil || cfg.PassiveTransport != nil ||
		cfg.TransportConfig.Protocol != "" || cfg.TransportConfig.Address != ""
}

func newBusObservabilityHost(cfg Config) *BusObservabilityStore {
	return &BusObservabilityStore{
		cfg:           applyDefaults(cfg),
		now:           time.Now,
		busConfigured: cfg.ebusConfigured(),
		transportRuntimeStatus: map[TransportRuntimeProtocol]TransportRuntimeStatus{
			TransportRuntimeProtocolModbusTCP: defaultTransportRuntimeStatus(TransportRuntimeProtocolModbusTCP),
		},
	}
}

func (store *BusObservabilityStore) RecentMessages(limit int) []BusMessageRecord {
	if store == nil {
		return nil
	}

	items := store.owned.messages()
	if limit > 0 && limit < len(items) {
		return items[len(items)-limit:]
	}
	return items
}

func (store *BusObservabilityStore) PeriodicitySnapshot() []BusPeriodicityEntry {
	if store == nil {
		return nil
	}

	return store.owned.periodicity()
}

// V8RolloutSnapshot is the per-scrape view of the frame-atomic-visibility
// v8 rollout counters. Three of the four payload_aa_* counters live on
// helianthus-ebusgo's *protocol.Bus (entered/recovered/exhausted), the
// Round9AbsorbEntered counter also lives there, and the shadow-mode
// would-have-dropped counter lives on the gateway's instance-local
// *v8classifier.Classifier. Snapshotting them into a single struct
// keeps bus_observability_store decoupled from both packages.
//
// Field naming matches the Prometheus surface 1:1 (snake-case lowering
// of the Go field name with a leading "helianthus_" prefix) — see
// helianthus-docs-ebus/deployment/prometheus-alerts.md for the
// operator alerts that consume these counters.
type V8RolloutSnapshot struct {
	// Round9AbsorbEntered counts transactions that entered the
	// legacy pre-v8 round-9 absorb path in protocol.Bus.
	// Published as helianthus_round9_absorb_entered_total.
	//
	// HelianthusRound9FiredUnderProxy alert fires on any growth:
	// once the v8 frame-atomic-visibility path is fully deployed
	// the round-9 fallback should never trigger. Growth indicates
	// either an upstream regression or a corner case the v8 path
	// does not yet cover.
	Round9AbsorbEntered uint64

	// PayloadAaAutoSynAbsorbed counts wire SYN bytes the round-9
	// absorb path consumed during payload-0xAA writes.
	// Published as helianthus_payload_aa_auto_syn_absorbed_total.
	// Forensic — paired with Round9AbsorbEntered for severity
	// dashboards (per-byte cost of legacy-fallback firings).
	PayloadAaAutoSynAbsorbed uint64

	// PayloadAaAutoSynRecovered counts transactions where the
	// absorb path's drain successfully recovered to a clean
	// terminator after consuming wire SYNs.
	// Published as helianthus_payload_aa_auto_syn_recovered_total.
	// Forensic — ratio recovered/entered shows how often the
	// fallback actually rescued the transaction vs hit drain
	// exhaustion.
	PayloadAaAutoSynRecovered uint64

	// PayloadAaAutoSynDrainExhausted counts transactions where the
	// absorb path exhausted its drain budget without recovering.
	// Published as helianthus_payload_aa_auto_syn_drain_exhausted_total.
	// Forensic — non-zero indicates the round-9 fallback is
	// running but failing to rescue; the transaction will surface
	// as a bus error.
	PayloadAaAutoSynDrainExhausted uint64

	// V8ShadowWouldHaveDroppedTotal mirrors
	// v8classifier.Classifier.ShadowWouldHaveDroppedTotal — bytes
	// the v8 classifier WOULD have dropped under ModeEnforce but
	// did NOT drop in ModeShadow. Published as
	// helianthus_v8_shadow_would_have_dropped_total.
	//
	// HelianthusV8ShadowWouldHaveDroppedGrowing alert fires on
	// rate > 0 in shadow mode — operators must assess enforce-
	// mode safety before rolling out. ModeOff and ModeEnforce
	// both report 0 here by design (see v8classifier.go:805).
	V8ShadowWouldHaveDroppedTotal uint64
}

// DeclareTransportRuntime adds a protocol to the runtime transport metric. Its
// status is the disabled one until SetTransportRuntimeStatus records another.
func (store *BusObservabilityStore) DeclareTransportRuntime(protocol TransportRuntimeProtocol) {
	if store == nil || protocol == "" {
		return
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if _, ok := store.transportRuntimeStatus[protocol]; !ok {
		store.transportRuntimeStatus[protocol] = defaultTransportRuntimeStatus(protocol)
	}
}

// SetTransportRuntimeStatus records one finite lifecycle result for Modbus TCP
// or a declared protocol; any other protocol is ignored. Callers invoke this at
// lifecycle transitions; RenderPrometheus only copies the stored value and
// never reaches a runtime.
func (store *BusObservabilityStore) SetTransportRuntimeStatus(status TransportRuntimeStatus) {
	if store == nil {
		return
	}
	status = normalizeTransportRuntimeStatus(status)
	store.mu.Lock()
	defer store.mu.Unlock()
	current, ok := store.transportRuntimeStatus[status.Protocol]
	if !ok || status.Revision < current.Revision {
		return
	}
	store.transportRuntimeStatus[status.Protocol] = status
}
