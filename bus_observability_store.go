package ebusgateway

import (
	"sort"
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

	// adaptermuxDiagProvider returns the latest adaptermux diagnostic
	// snapshot. Set via SetAdaptermuxDiagProvider; nil when no
	// adaptermux is wired (e.g. in tests). When non-nil, RenderPrometheus
	// emits the batch-21 forensic counters
	// (ebus_adaptermux_syn_seen_*) alongside the rest of the surface.
	adaptermuxDiagProvider func() AdaptermuxDiagSnapshot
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

// AdaptermuxDiagSnapshot is the subset of adaptermux's
// activeTxnDiag snapshot exposed via the Prometheus surface for
// batch-21 forensic instrumentation. Field semantics match the
// originating counters of the driver's adapter multiplexer. Plumbing
// through this small struct (rather than importing the full
// ActiveTxnSnapshot) keeps `bus_observability_store` decoupled from
// the adaptermux package.
type AdaptermuxDiagSnapshot struct {
	// SynSuppressedPreEcho mirrors activeTxnDiag.synSuppressedPreEcho
	// — total SYNs the existing P10.2 / pre-first-echo gate has
	// suppressed. Provided for context alongside the new batch-21
	// counters so an operator reading /metrics can compare the
	// suppressed population to the gap populations below.
	SynSuppressedPreEcho uint64
	// SynSeenDuringGrantWindow counts SYNs observed during gateway
	// ownership where gatewayTxnActive=false (Attack 1 — grant→first-
	// write window).
	SynSeenDuringGrantWindow uint64
	// SynSeenWhileInterWriteEmpty counts SYNs observed during a
	// gateway-owned active txn where the echo queue is empty AND at
	// least one byte has been delivered to active (Attack 3 — inter-
	// write queue-empty window).
	SynSeenWhileInterWriteEmpty uint64
	// SynSeenAfterTransportWindowExpired counts SYNs observed during
	// gateway ownership where the upstream ENH transport's
	// postGrantPreEcho window has closed via deadline-expiry in the
	// current transaction (Attack 2 — batch-22 round-3). Forensic
	// only; correlates with the residual pre_echo_syn rate
	// unexplained by Attack 1 + Attack 3 instrumentation.
	SynSeenAfterTransportWindowExpired uint64
	// SynSuppressedBetweenWrites counts SYNs the betweenWritesSyn
	// (queueJustDrained) gate suppressed — the Attack 3 (inter-write
	// empty-queue) closure introduced in batch-26 round-7. Subset of
	// SynSuppressedPreEcho. Operator dashboards: rate(SynSuppressedBetweenWrites)
	// should rise after round-7 deploy while
	// ebus_active_echo_mismatch_subclass_total{subclass="pre_echo_syn_raw"}
	// drops.
	SynSuppressedBetweenWrites uint64
	// InactiveReasonCounts is the lifetime number of gateway
	// transactions per ending reason (bounded reason set, zero
	// included). Published as
	// ebus_adaptermux_transaction_endings_total{reason}.
	InactiveReasonCounts map[string]uint64
	// StaleActiveBytesDiscarded counts bytes a finished or failed
	// gateway transaction left behind that were discarded instead of
	// carried into the next grant.
	StaleActiveBytesDiscarded uint64
	// InterWriteDrainTotal counts stale bytes drained between two
	// writes of one gateway transaction.
	InterWriteDrainTotal uint64
	// ForeignInitiatorReleases counts gateway ownerships released
	// because a foreign initiator byte was observed.
	ForeignInitiatorReleases uint64
	// EscapePairLeadFailures and EscapePairSuffixFailures count failed
	// echo verifications of a gateway escape pair, by the symbol of the
	// pair the verification failed on.
	EscapePairLeadFailures   uint64
	EscapePairSuffixFailures uint64
	// ActiveArbitrationHeld reports whether the adapter multiplexer holds
	// active arbitration (no START request is sent). Published as the
	// gauge ebus_adaptermux_active_arbitration_held.
	ActiveArbitrationHeld bool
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

func writeAdapterDiagnostics(writer *prometheusWriter, adaptermuxDiag AdaptermuxDiagSnapshot) {
	writer.writeHelp("ebus_adaptermux_syn_suppressed_pre_echo_total",
		"Total SYNs the adaptermux P10.2 + pre-first-echo gate has suppressed during gateway-owned active txns. Provided alongside the batch-21 syn_seen_* counters so the operator can compare suppressed vs leaked populations on a single scrape.")
	writer.writeType("ebus_adaptermux_syn_suppressed_pre_echo_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_syn_suppressed_pre_echo_total",
		float64(adaptermuxDiag.SynSuppressedPreEcho), nil)

	writer.writeHelp("ebus_adaptermux_syn_seen_during_grant_window_total",
		"Diagnostic (batch-21): SYNs observed while gateway owned bus but gatewayTxnActive=false (the brief window between completeArbitrationGrant and the first activeTransport.Write recordSent). preEchoMidFrameSuppress requires gatewayTxnActive=true so any SYN here bypasses the gate. Forensic only — no behavior change. Operator measures rate vs ebus_active_echo_mismatch_subclass_total{subclass=\"pre_echo_syn_raw\"} to confirm Attack 1 (grant-lifecycle) dominance. NOTE (batch-23 round-5, 2026-05-17): the prior `pre_echo_syn` label was retired and split into `pre_echo_syn_raw` (real wire SYN intrusion — the class this counter correlates with) and `pre_echo_syn_escaped_data` (escape-decoded payload 0xAA from a third-party frame); Attack 1 is a raw-wire-SYN-leak hypothesis and does not implicate the escape-decoded subclass.")
	writer.writeType("ebus_adaptermux_syn_seen_during_grant_window_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_syn_seen_during_grant_window_total",
		float64(adaptermuxDiag.SynSeenDuringGrantWindow), nil)

	writer.writeHelp("ebus_adaptermux_syn_seen_while_inter_write_empty_total",
		"Diagnostic (batch-21): SYNs observed during a gateway-owned active txn where the echo queue is empty AND at least one byte has been delivered to active. The peek-based P10.2 gate cannot suppress because there is no expected head to compare against. Forensic only — no behavior change. CAVEAT: this counter cannot be cleanly separated at SYN observation time from a legitimate end-of-transaction terminator SYN — both match the same state. Operator analysis: leak_rate ≈ counter − grantsTotal_in_window (each successful transaction has one legitimate terminator SYN; subtract that baseline to estimate the inter-write leak rate). Compare the residual to ebus_active_echo_mismatch_subclass_total{subclass=\"pre_echo_syn_raw\"} rate to confirm Attack 3 (queue-empty inter-write) dominance. NOTE (batch-23 round-5, 2026-05-17): the prior `pre_echo_syn` label was retired and split into `pre_echo_syn_raw` (real wire SYN intrusion — the class this counter correlates with) and `pre_echo_syn_escaped_data` (escape-decoded payload 0xAA from a third-party frame); Attack 3 is a raw-wire-SYN-leak hypothesis and does not implicate the escape-decoded subclass.")
	writer.writeType("ebus_adaptermux_syn_seen_while_inter_write_empty_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_syn_seen_while_inter_write_empty_total",
		float64(adaptermuxDiag.SynSeenWhileInterWriteEmpty), nil)

	writer.writeHelp("ebus_adaptermux_syn_suppressed_between_writes_total",
		"batch-26 round-7 — Attack 3 closure. Counts wire SYNs the betweenWritesSyn (queueJustDrained) gate suppressed: arrivals during the brief window between matchEcho consuming a non-SYN body-byte echo and the next recordSent arming the queue. Subset of ebus_adaptermux_syn_suppressed_pre_echo_total. Operator analysis: rate should rise after round-7 deploy while ebus_active_echo_mismatch_subclass_total{subclass=\"pre_echo_syn_raw\"} drops; the closure is bounded by recordSent/markRequestStart/flushOnSYN so cross-txn carry-over (the round-6 failure mode) cannot occur.")
	writer.writeType("ebus_adaptermux_syn_suppressed_between_writes_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_syn_suppressed_between_writes_total",
		float64(adaptermuxDiag.SynSuppressedBetweenWrites), nil)

	writer.writeHelp("ebus_adaptermux_syn_seen_after_transport_window_expired_total",
		"Diagnostic (batch-22 round-3): SYNs observed while gateway owned the bus AND the upstream ENH transport's postGrantPreEcho window had already closed via deadline-expiry in the current gateway transaction. The transport's 50ms window normally closes on the first non-SYN echo; closure-by-expiry indicates the gateway has not yet seen a real echo and the transport-layer SYN suppression is no longer active for this txn — any subsequent idle 0xAA on the wire reaches the gateway unsuppressed at the transport layer. Forensic only — no behavior change. Per Attack 2 (batch-22): events here are leak candidates beyond what Attack 1 + Attack 3 instrumentation covers (~54% pre_echo_syn residual unaccounted-for after round-2). Operator analysis: compare rate to ebus_active_echo_mismatch_subclass_total{subclass=\"pre_echo_syn_raw\"} to confirm Attack 2 dominance. NOTE (batch-23 round-5, 2026-05-17): the prior `pre_echo_syn` label was retired and split into `pre_echo_syn_raw` (real wire SYN intrusion — the class this counter correlates with) and `pre_echo_syn_escaped_data` (escape-decoded payload 0xAA from a third-party frame); Attack 2 is a raw-wire-SYN-leak hypothesis and does not implicate the escape-decoded subclass.")
	writer.writeType("ebus_adaptermux_syn_seen_after_transport_window_expired_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_syn_seen_after_transport_window_expired_total",
		float64(adaptermuxDiag.SynSeenAfterTransportWindowExpired), nil)

	writer.writeHelp("ebus_adaptermux_escape_pair_verify_failures_total",
		"Failed echo verifications of a gateway escape pair (logical 0xA9 or 0xAA written as two wire symbols), by the symbol of the pair that failed: lead or suffix. A failure that ends with a wrong echoed symbol is also counted once in ebus_errors_total{class=\"echo_mismatch\"} with subclass escape_pair_verify; a failure that ends with no echo at all arrives as a timeout and is counted only here, not in the echo_mismatch class.")
	writer.writeType("ebus_adaptermux_escape_pair_verify_failures_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_escape_pair_verify_failures_total",
		float64(adaptermuxDiag.EscapePairLeadFailures), labelMap("step", "lead"))
	writer.writeCounterSample("ebus_adaptermux_escape_pair_verify_failures_total",
		float64(adaptermuxDiag.EscapePairSuffixFailures), labelMap("step", "suffix"))

	writer.writeHelp("ebus_adaptermux_transaction_endings_total",
		"Gateway-owned adapter transactions by ending reason (bounded reason set). A rising max_ownership, syn_idle, arbitration_collision, abandoned_on_rebid or active_read_timeout count signals abnormal gateway ownerships.")
	writer.writeType("ebus_adaptermux_transaction_endings_total", "counter")
	endingReasons := make([]string, 0, len(adaptermuxDiag.InactiveReasonCounts))
	for reason := range adaptermuxDiag.InactiveReasonCounts {
		endingReasons = append(endingReasons, reason)
	}
	sort.Strings(endingReasons)
	for _, reason := range endingReasons {
		writer.writeCounterSample("ebus_adaptermux_transaction_endings_total",
			float64(adaptermuxDiag.InactiveReasonCounts[reason]), labelMap("reason", reason))
	}

	writer.writeHelp("ebus_adaptermux_stale_active_bytes_discarded_total",
		"Bytes a finished or failed gateway transaction left behind that were discarded instead of being carried into the next grant.")
	writer.writeType("ebus_adaptermux_stale_active_bytes_discarded_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_stale_active_bytes_discarded_total",
		float64(adaptermuxDiag.StaleActiveBytesDiscarded), nil)

	writer.writeHelp("ebus_adaptermux_inter_write_drained_bytes_total",
		"Stale bytes drained between two writes of one gateway transaction.")
	writer.writeType("ebus_adaptermux_inter_write_drained_bytes_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_inter_write_drained_bytes_total",
		float64(adaptermuxDiag.InterWriteDrainTotal), nil)

	writer.writeHelp("ebus_adaptermux_foreign_initiator_releases_total",
		"Gateway ownerships released because a foreign initiator byte was observed while the gateway held the bus.")
	writer.writeType("ebus_adaptermux_foreign_initiator_releases_total", "counter")
	writer.writeCounterSample("ebus_adaptermux_foreign_initiator_releases_total",
		float64(adaptermuxDiag.ForeignInitiatorReleases), nil)

	activeArbitrationHeld := 0.0
	if adaptermuxDiag.ActiveArbitrationHeld {
		activeArbitrationHeld = 1
	}
	writer.writeHelp("ebus_adaptermux_active_arbitration_held",
		"1 while the adapter multiplexer holds active arbitration because the adapter answers out of step (no START request is sent; passive reception continues), else 0.")
	writer.writeType("ebus_adaptermux_active_arbitration_held", "gauge")
	writer.writeGaugeSample("ebus_adaptermux_active_arbitration_held", activeArbitrationHeld, nil)
}
