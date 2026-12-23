package graphql

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	graphqlgo "github.com/graphql-go/graphql"
)

type BusObservabilityCapability struct {
	ActiveSupported    bool
	PassiveSupported   bool
	BroadcastSupported bool
	PassiveAvailable   bool
	PassiveState       string
	PassiveReason      string
	EndpointState      string
	TapConnected       bool
}

type BusObservabilityWarmup struct {
	State                 string
	Blocker               string
	ElapsedSeconds        float64
	CompletedTransactions int
	RequiredTransactions  int
	CompletionMode        string
}

type BusObservabilityTimingQuality struct {
	Active      string
	Passive     string
	Busy        string
	Periodicity string
}

type BusObservabilityDegraded struct {
	Active  bool
	Reasons []string
}

type BusObservabilityStartup struct {
	LastUpdatedAt *time.Time
	Phase         string
	CacheEpoch    uint64
	LiveEpoch     uint64
	Reason        string
}

type BusAdmission struct {
	State           string
	Source          uint8
	CompanionTarget uint8
	Reason          string
	SourceSelection *BusAdmissionSourceSelection
}

type BusAdmissionSourceSelection struct {
	State                   string
	Mode                    string
	Outcome                 string
	Reason                  string
	SelectedSource          *uint8
	FailedSource            *uint8
	CompanionTarget         *uint8
	ActiveProbe             *BusAdmissionActiveProbe
	Retryable               bool
	NextAction              string
	LastSuccessfulSource    *uint8
	AutomaticRetryScheduled bool
	RejectedCandidates      []BusAdmissionRejectedCandidate
}

type BusAdmissionActiveProbe struct {
	Target *uint8
	Opcode string
	Status string
}

type BusAdmissionRejectedCandidate struct {
	Source             uint8
	Reason             string
	OccupancyState     string
	EvidenceProvenance string
}

type BusObservabilityStatus struct {
	LastUpdatedAt          *time.Time
	TransportClass         string
	PublisherCadenceSec    float64
	PublisherCadenceSource string
	Capability             BusObservabilityCapability
	Warmup                 BusObservabilityWarmup
	TimingQuality          BusObservabilityTimingQuality
	Degraded               BusObservabilityDegraded
	BusAdmission           *BusAdmission
	Startup                *BusObservabilityStartup
	FeatureFlags           ObserveFirstFeatureFlagState
}

type ObserveFirstFeatureFlagState struct {
	ObserveFirstEnabled      bool
	PassiveStateDirectApply  bool
	PassiveConfigDirectApply bool
	ExternalWritePolicy      string
	LastUpdatedAt            *time.Time
	Normalizations           []string
}

type BusBoundedListSummary struct {
	Count    int
	Capacity int
}

type BusObservabilityCounters struct {
	SeriesBudgetOverflowTotal      uint64
	PeriodicityBudgetOverflowTotal uint64
}

type BusErrorAggregate struct {
	Scope string
	Class string
	Phase string
	Count uint64
}

type BusFrameAggregate struct {
	Scope     string
	Source    string
	Target    string
	Family    string
	FrameType string
	Count     uint64
}

type BusBusyWindow struct {
	Window string
	Ratio  float64
}

type BusBusyAggregate struct {
	TotalSeconds float64
	Windows      []BusBusyWindow
}

type BusReconstructorRecovery struct {
	Reason string
	Count  uint64
}

type BusReconstructorAggregate struct {
	Recoveries []BusReconstructorRecovery
	// PrefixResyncSkippedTotal — see ebusgateway.BusReconstructorAggregate
	// (P6 Layer 1 inter-frame SYN gate canary).
	PrefixResyncSkippedTotal uint64
	// InvalidSrcClassSkippedTotal — see ebusgateway.BusReconstructorAggregate
	// (P6 Layer 2 SRC AddressClass validation canary; direct measure
	// of upstream byte loss).
	InvalidSrcClassSkippedTotal uint64
}

type BusSummary struct {
	LastUpdatedAt    *time.Time
	Status           *BusObservabilityStatus
	Messages         BusBoundedListSummary
	Periodicity      BusBoundedListSummary
	Counters         BusObservabilityCounters
	Errors           []BusErrorAggregate
	Frames           []BusFrameAggregate
	Busy             *BusBusyAggregate
	Reconstructor    *BusReconstructorAggregate
	SpecimenFamilies int
	SpecimenCount    int
}

type BusMessage struct {
	Scope         string
	Family        string
	FrameType     string
	Outcome       string
	ObservedAt    string
	SourceAddress int
	TargetAddress int
	RequestLen    int
	ResponseLen   int
}

type BusPeriodicityEntry struct {
	SourceBucket string
	TargetBucket string
	Primary      int
	Secondary    int
	Family       string
	State        string
	LastSeen     string
	SampleCount  int
	LastInterval string
	MeanInterval string
	MinInterval  string
	MaxInterval  string
}

type BusObservabilitySnapshot struct {
	Summary     *BusSummary
	Messages    []BusMessage
	Periodicity []BusPeriodicityEntry
}

type BusMessagesList struct {
	Status   *BusObservabilityStatus
	Count    int
	Capacity int
	Items    []BusMessage
}

type BusPeriodicityList struct {
	Status   *BusObservabilityStatus
	Count    int
	Capacity int
	Items    []BusPeriodicityEntry
}

type BusObservabilityProvider interface {
	Snapshot() BusObservabilitySnapshot
}

type staticBusObservabilityProvider struct{}

func (staticBusObservabilityProvider) Snapshot() BusObservabilitySnapshot {
	return BusObservabilitySnapshot{}
}

const busObservabilitySnapshotCacheRootKey = "_busObservabilitySnapshotCache"

type busObservabilitySnapshotCache struct {
	builder *Builder

	once sync.Once
	busObservation
}

// busObservation is one read of the bus and identification providers.
type busObservation struct {
	snapshot *BusObservabilitySnapshot
	evidence *Builder
}

func newGraphQLRootObject(builder *Builder) map[string]any {
	return map[string]any{
		semanticSnapshotRootKey:              &semanticSnapshotCache{provider: builder.semanticSnapshotProvider()},
		busObservabilitySnapshotCacheRootKey: newBusObservabilitySnapshotCache(builder),
		watchSummarySnapshotCacheRootKey:     newWatchSummarySnapshotCache(builder),
	}
}

func newBusObservabilitySnapshotCache(builder *Builder) *busObservabilitySnapshotCache {
	return &busObservabilitySnapshotCache{builder: builder}
}

func busObservabilitySnapshotCacheFromRoot(rootValue any) *busObservabilitySnapshotCache {
	root, ok := rootValue.(map[string]any)
	if !ok {
		return nil
	}
	cache, ok := root[busObservabilitySnapshotCacheRootKey].(*busObservabilitySnapshotCache)
	if !ok {
		return nil
	}
	return cache
}

func (cache *busObservabilitySnapshotCache) Snapshot() *BusObservabilitySnapshot {
	if cache == nil {
		return nil
	}

	cache.once.Do(func() { cache.busObservation = observeBus(cache.builder) })

	return cache.snapshot
}

// captureWith retains the typed observation of the request together with the
// values that read takes from another view of the same source. An observation
// that arrives between the two provider reads would split them, so read then
// runs once more beside the newer one. It reports whether two provider reads
// agreed around the last read. If not, the source changes faster than it can
// be read and only the typed observation is of one moment.
func (cache *busObservabilitySnapshotCache) captureWith(read func()) (agreed bool) {
	cache.once.Do(func() {
		cache.busObservation = observeBus(cache.builder)
		for range 2 {
			read()
			next := observeBus(cache.builder)
			if agreed = cache.sameObservation(next); agreed {
				return
			}
			cache.busObservation = next
		}
	})
	return agreed
}

// sameObservation ignores the two values that advance with the clock alone:
// the elapsed warmup time and the busy windows.
func (observed busObservation) sameObservation(next busObservation) bool {
	steady := func(snapshot *BusObservabilitySnapshot) BusObservabilitySnapshot {
		out := *snapshot
		if out.Summary == nil {
			return out
		}
		summary := *out.Summary
		summary.Busy = nil
		if summary.Status != nil {
			status := *summary.Status
			status.Warmup.ElapsedSeconds = 0
			summary.Status = &status
		}
		out.Summary = &summary
		return out
	}
	return reflect.DeepEqual(steady(observed.snapshot), steady(next.snapshot)) &&
		reflect.DeepEqual(resolveIdentificationEvidence(observed.evidence, 0), resolveIdentificationEvidence(next.evidence, 0))
}

func observeBus(builder *Builder) busObservation {
	var bus BusObservabilityProvider
	var identification IdentificationEvidenceProvider
	if builder != nil {
		builder.mu.RLock()
		bus, identification = builder.bus, builder.identificationEvidence
		builder.mu.RUnlock()
	}
	var snapshot BusObservabilitySnapshot
	if bus != nil {
		snapshot = cloneBusObservabilitySnapshot(bus.Snapshot())
	}
	observed := busObservation{snapshot: &snapshot}
	if identification != nil {
		evidence := identification.IdentificationEvidence()
		evidence.Exchanges = slices.Clone(evidence.Exchanges)
		for i := range evidence.Exchanges {
			exchange := &evidence.Exchanges[i]
			exchange.Request = bytes.Clone(exchange.Request)
			exchange.Response = bytes.Clone(exchange.Response)
		}
		// Reuse the legacy evidence projection, including its limit ordering.
		observed.evidence = &Builder{identificationEvidence: retainedIdentificationEvidence{evidence}}
	}
	return observed
}

type retainedIdentificationEvidence struct {
	snapshot IdentificationEvidenceSnapshot
}

func (evidence retainedIdentificationEvidence) IdentificationEvidence() IdentificationEvidenceSnapshot {
	return evidence.snapshot
}

func resolveBusIdentification(builder *Builder, rootValue any, limit int) *identificationEvidenceList {
	if cache := busObservabilitySnapshotCacheFromRoot(rootValue); cache != nil {
		cache.Snapshot()
		return resolveIdentificationEvidence(cache.evidence, limit)
	}
	return resolveIdentificationEvidence(builder, limit)
}

func cloneBusObservabilitySnapshot(source BusObservabilitySnapshot) BusObservabilitySnapshot {
	return BusObservabilitySnapshot{
		Summary:     cloneBusSummary(source.Summary),
		Messages:    cloneBusMessages(source.Messages),
		Periodicity: cloneBusPeriodicity(source.Periodicity),
	}
}

func cloneBusSummary(source *BusSummary) *BusSummary {
	if source == nil {
		return nil
	}
	out := *source
	out.LastUpdatedAt = cloneTimePtr(source.LastUpdatedAt)
	out.Status = cloneBusObservabilityStatus(source.Status)
	if source.Reconstructor != nil {
		reconstructor := *source.Reconstructor
		reconstructor.Recoveries = slices.Clone(reconstructor.Recoveries)
		out.Reconstructor = &reconstructor
	}
	return &out
}

func cloneBusObservabilityStatus(source *BusObservabilityStatus) *BusObservabilityStatus {
	if source == nil {
		return nil
	}
	out := *source
	out.LastUpdatedAt = cloneTimePtr(source.LastUpdatedAt)
	out.BusAdmission = cloneBusAdmission(source.BusAdmission)
	out.Startup = cloneBusObservabilityStartup(source.Startup)
	if len(source.Degraded.Reasons) > 0 {
		out.Degraded.Reasons = append([]string(nil), source.Degraded.Reasons...)
	}
	out.FeatureFlags = cloneObserveFirstFeatureFlagState(source.FeatureFlags)
	return &out
}

func cloneBusObservabilityStartup(source *BusObservabilityStartup) *BusObservabilityStartup {
	if source == nil {
		return nil
	}
	out := *source
	out.LastUpdatedAt = cloneTimePtr(source.LastUpdatedAt)
	return &out
}

func cloneObserveFirstFeatureFlagState(source ObserveFirstFeatureFlagState) ObserveFirstFeatureFlagState {
	out := source
	out.LastUpdatedAt = cloneTimePtr(source.LastUpdatedAt)
	if len(source.Normalizations) > 0 {
		out.Normalizations = append([]string(nil), source.Normalizations...)
	}
	return out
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

func cloneTimePtr(source *time.Time) *time.Time {
	if source == nil {
		return nil
	}
	updatedAt := source.UTC()
	return &updatedAt
}

func cloneUint8Ptr(source *uint8) *uint8 {
	if source == nil {
		return nil
	}
	value := *source
	return &value
}

func graphqlTimeString(source *time.Time) any {
	if source == nil || source.IsZero() {
		return nil
	}
	return source.UTC().Format(time.RFC3339Nano)
}

func cloneBusMessages(source []BusMessage) []BusMessage {
	if len(source) == 0 {
		return nil
	}
	out := make([]BusMessage, len(source))
	copy(out, source)
	return out
}

func cloneBusPeriodicity(source []BusPeriodicityEntry) []BusPeriodicityEntry {
	if len(source) == 0 {
		return nil
	}
	out := make([]BusPeriodicityEntry, len(source))
	copy(out, source)
	return out
}

func trimBusMessages(items []BusMessage, limit int) []BusMessage {
	if len(items) == 0 {
		return nil
	}
	if limit <= 0 || limit >= len(items) {
		return cloneBusMessages(items)
	}
	start := len(items) - limit
	out := make([]BusMessage, limit)
	copy(out, items[start:])
	return out
}

func trimBusPeriodicity(items []BusPeriodicityEntry, limit int) []BusPeriodicityEntry {
	if len(items) == 0 {
		return nil
	}
	if limit <= 0 || limit >= len(items) {
		return cloneBusPeriodicity(items)
	}
	start := len(items) - limit
	out := make([]BusPeriodicityEntry, limit)
	copy(out, items[start:])
	return out
}

func buildBusObservabilityTypes() (*graphqlgo.Object, *graphqlgo.Object, *graphqlgo.Object) {
	capabilityType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_observability_capability",
		Fields: graphqlgo.Fields{
			"active_supported": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					capability, ok := params.Source.(BusObservabilityCapability)
					if !ok {
						return false, nil
					}
					return capability.ActiveSupported, nil
				},
			},
			"passive_supported": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					capability, ok := params.Source.(BusObservabilityCapability)
					if !ok {
						return false, nil
					}
					return capability.PassiveSupported, nil
				},
			},
			"broadcast_supported": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					capability, ok := params.Source.(BusObservabilityCapability)
					if !ok {
						return false, nil
					}
					return capability.BroadcastSupported, nil
				},
			},
			"passive_available": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					capability, ok := params.Source.(BusObservabilityCapability)
					if !ok {
						return false, nil
					}
					return capability.PassiveAvailable, nil
				},
			},
			"passive_state": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					capability, ok := params.Source.(BusObservabilityCapability)
					if !ok {
						return "", nil
					}
					return capability.PassiveState, nil
				},
			},
			"passive_reason": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					capability, ok := params.Source.(BusObservabilityCapability)
					if !ok || capability.PassiveReason == "" {
						return nil, nil
					}
					return capability.PassiveReason, nil
				},
			},
			"endpoint_state": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					capability, ok := params.Source.(BusObservabilityCapability)
					if !ok {
						return "", nil
					}
					return capability.EndpointState, nil
				},
			},
			"tap_connected": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					capability, ok := params.Source.(BusObservabilityCapability)
					if !ok {
						return false, nil
					}
					return capability.TapConnected, nil
				},
			},
		},
	})

	warmupType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_observability_warmup",
		Fields: graphqlgo.Fields{
			"state": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					warmup, ok := params.Source.(BusObservabilityWarmup)
					if !ok {
						return "", nil
					}
					return warmup.State, nil
				},
			},
			"blocker": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					warmup, ok := params.Source.(BusObservabilityWarmup)
					if !ok || warmup.Blocker == "" {
						return nil, nil
					}
					return warmup.Blocker, nil
				},
			},
			"elapsed_seconds": &graphqlgo.Field{
				Type: graphqlgo.Float,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					warmup, ok := params.Source.(BusObservabilityWarmup)
					if !ok || warmup.ElapsedSeconds <= 0 {
						return nil, nil
					}
					return warmup.ElapsedSeconds, nil
				},
			},
			"completed_transactions": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					warmup, ok := params.Source.(BusObservabilityWarmup)
					if !ok {
						return 0, nil
					}
					return warmup.CompletedTransactions, nil
				},
			},
			"required_transactions": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					warmup, ok := params.Source.(BusObservabilityWarmup)
					if !ok {
						return 0, nil
					}
					return warmup.RequiredTransactions, nil
				},
			},
			"completion_mode": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					warmup, ok := params.Source.(BusObservabilityWarmup)
					if !ok || warmup.CompletionMode == "" {
						return nil, nil
					}
					return warmup.CompletionMode, nil
				},
			},
		},
	})

	timingQualityType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_observability_timing_quality",
		Fields: graphqlgo.Fields{
			"active": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					timing, ok := params.Source.(BusObservabilityTimingQuality)
					if !ok {
						return "", nil
					}
					return timing.Active, nil
				},
			},
			"passive": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					timing, ok := params.Source.(BusObservabilityTimingQuality)
					if !ok {
						return "", nil
					}
					return timing.Passive, nil
				},
			},
			"busy": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					timing, ok := params.Source.(BusObservabilityTimingQuality)
					if !ok {
						return "", nil
					}
					return timing.Busy, nil
				},
			},
			"periodicity": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					timing, ok := params.Source.(BusObservabilityTimingQuality)
					if !ok {
						return "", nil
					}
					return timing.Periodicity, nil
				},
			},
		},
	})

	degradedType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_observability_degraded",
		Fields: graphqlgo.Fields{
			"active": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					degraded, ok := params.Source.(BusObservabilityDegraded)
					if !ok {
						return false, nil
					}
					return degraded.Active, nil
				},
			},
			"reasons": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.NewList(graphqlgo.NewNonNull(graphqlgo.String))),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					degraded, ok := params.Source.(BusObservabilityDegraded)
					if !ok || len(degraded.Reasons) == 0 {
						return []string{}, nil
					}
					return append([]string(nil), degraded.Reasons...), nil
				},
			},
		},
	})

	startupType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_observability_startup",
		Fields: graphqlgo.Fields{
			"phase": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					startup, ok := params.Source.(*BusObservabilityStartup)
					if ok && startup != nil {
						return startup.Phase, nil
					}
					value, ok := params.Source.(BusObservabilityStartup)
					if !ok {
						return "", nil
					}
					return value.Phase, nil
				},
			},
			"last_updated_at": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					startup, ok := params.Source.(*BusObservabilityStartup)
					if ok && startup != nil {
						return graphqlTimeString(startup.LastUpdatedAt), nil
					}
					value, ok := params.Source.(BusObservabilityStartup)
					if !ok {
						return nil, nil
					}
					return graphqlTimeString(value.LastUpdatedAt), nil
				},
			},
			"cache_epoch": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					startup, ok := params.Source.(*BusObservabilityStartup)
					if ok && startup != nil {
						return strconv.FormatUint(startup.CacheEpoch, 10), nil
					}
					value, ok := params.Source.(BusObservabilityStartup)
					if !ok {
						return "0", nil
					}
					return strconv.FormatUint(value.CacheEpoch, 10), nil
				},
			},
			"live_epoch": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					startup, ok := params.Source.(*BusObservabilityStartup)
					if ok && startup != nil {
						return strconv.FormatUint(startup.LiveEpoch, 10), nil
					}
					value, ok := params.Source.(BusObservabilityStartup)
					if !ok {
						return "0", nil
					}
					return strconv.FormatUint(value.LiveEpoch, 10), nil
				},
			},
			"reason": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					reason := ""
					if startup, ok := params.Source.(*BusObservabilityStartup); ok && startup != nil {
						reason = startup.Reason
					} else if value, ok := params.Source.(BusObservabilityStartup); ok {
						reason = value.Reason
					}
					if reason == "" {
						return nil, nil
					}
					return reason, nil
				},
			},
		},
	})

	featureFlagStateType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "observe_first_feature_flag_state",
		Fields: graphqlgo.Fields{
			"observe_first_enabled": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					state, ok := params.Source.(ObserveFirstFeatureFlagState)
					if !ok {
						return false, nil
					}
					return state.ObserveFirstEnabled, nil
				},
			},
			"passive_state_direct_apply": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					state, ok := params.Source.(ObserveFirstFeatureFlagState)
					if !ok {
						return false, nil
					}
					return state.PassiveStateDirectApply, nil
				},
			},
			"passive_config_direct_apply": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					state, ok := params.Source.(ObserveFirstFeatureFlagState)
					if !ok {
						return false, nil
					}
					return state.PassiveConfigDirectApply, nil
				},
			},
			"external_write_policy": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					state, ok := params.Source.(ObserveFirstFeatureFlagState)
					if !ok {
						return "", nil
					}
					return state.ExternalWritePolicy, nil
				},
			},
			"normalizations": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.NewList(graphqlgo.NewNonNull(graphqlgo.String))),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					state, ok := params.Source.(ObserveFirstFeatureFlagState)
					if !ok || len(state.Normalizations) == 0 {
						return []string{}, nil
					}
					return append([]string(nil), state.Normalizations...), nil
				},
			},
			"last_updated_at": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					state, ok := params.Source.(ObserveFirstFeatureFlagState)
					if !ok {
						return nil, nil
					}
					return graphqlTimeString(state.LastUpdatedAt), nil
				},
			},
		},
	})

	busAdmissionActiveProbeType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_admission_active_probe",
		Fields: graphqlgo.Fields{
			"target": &graphqlgo.Field{
				Type: graphqlgo.Int,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					probe, ok := busAdmissionActiveProbeFromSource(params.Source)
					if !ok || probe.Target == nil {
						return nil, nil
					}
					return int(*probe.Target), nil
				},
			},
			"opcode": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					probe, ok := busAdmissionActiveProbeFromSource(params.Source)
					if !ok || probe.Opcode == "" {
						return nil, nil
					}
					return probe.Opcode, nil
				},
			},
			"status": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					probe, ok := busAdmissionActiveProbeFromSource(params.Source)
					if !ok || probe.Status == "" {
						return nil, nil
					}
					return probe.Status, nil
				},
			},
		},
	})

	busAdmissionRejectedCandidateType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_admission_rejected_candidate",
		Fields: graphqlgo.Fields{
			"source": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					candidate, ok := busAdmissionRejectedCandidateFromSource(params.Source)
					if !ok {
						return 0, nil
					}
					return int(candidate.Source), nil
				},
			},
			"reason": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					candidate, ok := busAdmissionRejectedCandidateFromSource(params.Source)
					if !ok || candidate.Reason == "" {
						return nil, nil
					}
					return candidate.Reason, nil
				},
			},
			"occupancy_state": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					candidate, ok := busAdmissionRejectedCandidateFromSource(params.Source)
					if !ok || candidate.OccupancyState == "" {
						return nil, nil
					}
					return candidate.OccupancyState, nil
				},
			},
			"evidence_provenance": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					candidate, ok := busAdmissionRejectedCandidateFromSource(params.Source)
					if !ok || candidate.EvidenceProvenance == "" {
						return nil, nil
					}
					return candidate.EvidenceProvenance, nil
				},
			},
		},
	})

	busAdmissionSourceSelectionType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_admission_source_selection",
		Fields: graphqlgo.Fields{
			"state": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok {
						return "", nil
					}
					return selection.State, nil
				},
			},
			"mode": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok || selection.Mode == "" {
						return nil, nil
					}
					return selection.Mode, nil
				},
			},
			"outcome": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok || selection.Outcome == "" {
						return nil, nil
					}
					return selection.Outcome, nil
				},
			},
			"reason": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok || selection.Reason == "" {
						return nil, nil
					}
					return selection.Reason, nil
				},
			},
			"selected_source": &graphqlgo.Field{
				Type: graphqlgo.Int,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok || selection.SelectedSource == nil {
						return nil, nil
					}
					return int(*selection.SelectedSource), nil
				},
			},
			"failed_source": &graphqlgo.Field{
				Type: graphqlgo.Int,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok || selection.FailedSource == nil {
						return nil, nil
					}
					return int(*selection.FailedSource), nil
				},
			},
			"companion_target": &graphqlgo.Field{
				Type: graphqlgo.Int,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok || selection.CompanionTarget == nil {
						return nil, nil
					}
					return int(*selection.CompanionTarget), nil
				},
			},
			"active_probe": &graphqlgo.Field{
				Type: busAdmissionActiveProbeType,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok {
						return nil, nil
					}
					return selection.ActiveProbe, nil
				},
			},
			"retryable": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok {
						return false, nil
					}
					return selection.Retryable, nil
				},
			},
			"next_action": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok || selection.NextAction == "" {
						return nil, nil
					}
					return selection.NextAction, nil
				},
			},
			"last_successful_source": &graphqlgo.Field{
				Type: graphqlgo.Int,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok || selection.LastSuccessfulSource == nil {
						return nil, nil
					}
					return int(*selection.LastSuccessfulSource), nil
				},
			},
			"automatic_retry_scheduled": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok {
						return false, nil
					}
					return selection.AutomaticRetryScheduled, nil
				},
			},
			"rejected_candidates": &graphqlgo.Field{
				Type: graphqlgo.NewList(graphqlgo.NewNonNull(busAdmissionRejectedCandidateType)),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					selection, ok := busAdmissionSourceSelectionFromSource(params.Source)
					if !ok {
						return nil, nil
					}
					return selection.RejectedCandidates, nil
				},
			},
		},
	})

	busAdmissionType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_admission",
		Fields: graphqlgo.Fields{
			"source_selection": &graphqlgo.Field{
				Type: busAdmissionSourceSelectionType,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					admission, ok := busAdmissionFromSource(params.Source)
					if !ok {
						return nil, nil
					}
					return admission.SourceSelection, nil
				},
			},
		},
	})

	statusType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_observability_status",
		Fields: graphqlgo.Fields{
			"transport_class": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.TransportClass, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return "", nil
					}
					return value.TransportClass, nil
				},
			},
			"publisher_cadence_sec": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Float),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.PublisherCadenceSec, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return 0.0, nil
					}
					return value.PublisherCadenceSec, nil
				},
			},
			"publisher_cadence_source": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.PublisherCadenceSource, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return "", nil
					}
					return value.PublisherCadenceSource, nil
				},
			},
			"capability": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(capabilityType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.Capability, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return BusObservabilityCapability{}, nil
					}
					return value.Capability, nil
				},
			},
			"warmup": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(warmupType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.Warmup, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return BusObservabilityWarmup{}, nil
					}
					return value.Warmup, nil
				},
			},
			"timing_quality": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(timingQualityType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.TimingQuality, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return BusObservabilityTimingQuality{}, nil
					}
					return value.TimingQuality, nil
				},
			},
			"degraded": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(degradedType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.Degraded, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return BusObservabilityDegraded{}, nil
					}
					return value.Degraded, nil
				},
			},
			"bus_admission": &graphqlgo.Field{
				Type: busAdmissionType,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.BusAdmission, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return nil, nil
					}
					return value.BusAdmission, nil
				},
			},
			"startup": &graphqlgo.Field{
				Type: startupType,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.Startup, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return nil, nil
					}
					return value.Startup, nil
				},
			},
			"feature_flags": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(featureFlagStateType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return status.FeatureFlags, nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return ObserveFirstFeatureFlagState{}, nil
					}
					return value.FeatureFlags, nil
				},
			},
			"last_updated_at": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(*BusObservabilityStatus)
					if ok && status != nil {
						return graphqlTimeString(status.LastUpdatedAt), nil
					}
					value, ok := params.Source.(BusObservabilityStatus)
					if !ok {
						return nil, nil
					}
					return graphqlTimeString(value.LastUpdatedAt), nil
				},
			},
		},
	})

	boundedListSummaryType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_bounded_list_summary",
		Fields: graphqlgo.Fields{
			"count": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					summary, ok := params.Source.(BusBoundedListSummary)
					if !ok {
						return 0, nil
					}
					return summary.Count, nil
				},
			},
			"capacity": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					summary, ok := params.Source.(BusBoundedListSummary)
					if !ok {
						return 0, nil
					}
					return summary.Capacity, nil
				},
			},
		},
	})

	countersType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_observability_counters",
		Fields: graphqlgo.Fields{
			"series_budget_overflow_total": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					counters, ok := params.Source.(BusObservabilityCounters)
					if !ok {
						return "0", nil
					}
					return strconv.FormatUint(counters.SeriesBudgetOverflowTotal, 10), nil
				},
			},
			"periodicity_budget_overflow_total": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					counters, ok := params.Source.(BusObservabilityCounters)
					if !ok {
						return "0", nil
					}
					return strconv.FormatUint(counters.PeriodicityBudgetOverflowTotal, 10), nil
				},
			},
		},
	})

	busSummaryType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_summary",
		Fields: graphqlgo.Fields{
			"last_updated_at": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					summary, ok := params.Source.(*BusSummary)
					if ok && summary != nil {
						return graphqlTimeString(summary.LastUpdatedAt), nil
					}
					value, ok := params.Source.(BusSummary)
					if !ok {
						return nil, nil
					}
					return graphqlTimeString(value.LastUpdatedAt), nil
				},
			},
			"status": &graphqlgo.Field{
				Type: statusType,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					summary, ok := params.Source.(*BusSummary)
					if ok && summary != nil {
						return summary.Status, nil
					}
					value, ok := params.Source.(BusSummary)
					if !ok {
						return nil, nil
					}
					return value.Status, nil
				},
			},
			"messages": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(boundedListSummaryType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					summary, ok := params.Source.(*BusSummary)
					if ok && summary != nil {
						return summary.Messages, nil
					}
					value, ok := params.Source.(BusSummary)
					if !ok {
						return BusBoundedListSummary{}, nil
					}
					return value.Messages, nil
				},
			},
			"periodicity": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(boundedListSummaryType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					summary, ok := params.Source.(*BusSummary)
					if ok && summary != nil {
						return summary.Periodicity, nil
					}
					value, ok := params.Source.(BusSummary)
					if !ok {
						return BusBoundedListSummary{}, nil
					}
					return value.Periodicity, nil
				},
			},
			"counters": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(countersType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					summary, ok := params.Source.(*BusSummary)
					if ok && summary != nil {
						return summary.Counters, nil
					}
					value, ok := params.Source.(BusSummary)
					if !ok {
						return BusObservabilityCounters{}, nil
					}
					return value.Counters, nil
				},
			},
			// P6 — passive reconstructor frame-start invariant canaries.
			// The full BusReconstructorAggregate (including the
			// per-reason recoveries array) is surfaced via MCP/JSON
			// only; here we expose just the two scalar counters so
			// dashboard queries can pull them from GraphQL without
			// designing a nested type. Exposed as String! per the
			// existing BusObservabilityCounters convention (graphql-go
			// Int is 32-bit; uint64 totals overflow it for sustained
			// high-rate counters).
			"reconstructor_prefix_resync_skipped_total": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					if summary, ok := params.Source.(*BusSummary); ok && summary != nil {
						if summary.Reconstructor != nil {
							return strconv.FormatUint(summary.Reconstructor.PrefixResyncSkippedTotal, 10), nil
						}
						return "0", nil
					}
					if value, ok := params.Source.(BusSummary); ok {
						if value.Reconstructor != nil {
							return strconv.FormatUint(value.Reconstructor.PrefixResyncSkippedTotal, 10), nil
						}
					}
					return "0", nil
				},
			},
			"reconstructor_invalid_src_class_skipped_total": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					if summary, ok := params.Source.(*BusSummary); ok && summary != nil {
						if summary.Reconstructor != nil {
							return strconv.FormatUint(summary.Reconstructor.InvalidSrcClassSkippedTotal, 10), nil
						}
						return "0", nil
					}
					if value, ok := params.Source.(BusSummary); ok {
						if value.Reconstructor != nil {
							return strconv.FormatUint(value.Reconstructor.InvalidSrcClassSkippedTotal, 10), nil
						}
					}
					return "0", nil
				},
			},
		},
	})

	messageType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_message",
		Fields: graphqlgo.Fields{
			"scope": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok {
						return "", nil
					}
					return message.Scope, nil
				},
			},
			"family": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok {
						return "", nil
					}
					return message.Family, nil
				},
			},
			"frame_type": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok {
						return "", nil
					}
					return message.FrameType, nil
				},
			},
			"outcome": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok {
						return "", nil
					}
					return message.Outcome, nil
				},
			},
			"observed_at": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok || message.ObservedAt == "" {
						return nil, nil
					}
					return message.ObservedAt, nil
				},
			},
			"source_address": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok {
						return 0, nil
					}
					return message.SourceAddress, nil
				},
			},
			"target_address": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok {
						return 0, nil
					}
					return message.TargetAddress, nil
				},
			},
			"request_len": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok {
						return 0, nil
					}
					return message.RequestLen, nil
				},
			},
			"response_len": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					message, ok := params.Source.(BusMessage)
					if !ok {
						return 0, nil
					}
					return message.ResponseLen, nil
				},
			},
		},
	})

	busMessagesListType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_messages_list",
		Fields: graphqlgo.Fields{
			"status": &graphqlgo.Field{
				Type: statusType,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					list, ok := params.Source.(*BusMessagesList)
					if ok && list != nil {
						return list.Status, nil
					}
					value, ok := params.Source.(BusMessagesList)
					if !ok {
						return nil, nil
					}
					return value.Status, nil
				},
			},
			"count": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					list, ok := params.Source.(*BusMessagesList)
					if ok && list != nil {
						return list.Count, nil
					}
					value, ok := params.Source.(BusMessagesList)
					if !ok {
						return 0, nil
					}
					return value.Count, nil
				},
			},
			"capacity": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					list, ok := params.Source.(*BusMessagesList)
					if ok && list != nil {
						return list.Capacity, nil
					}
					value, ok := params.Source.(BusMessagesList)
					if !ok {
						return 0, nil
					}
					return value.Capacity, nil
				},
			},
			"items": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.NewList(graphqlgo.NewNonNull(messageType))),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					list, ok := params.Source.(*BusMessagesList)
					if ok && list != nil {
						if len(list.Items) == 0 {
							return []BusMessage{}, nil
						}
						return list.Items, nil
					}
					value, ok := params.Source.(BusMessagesList)
					if !ok || len(value.Items) == 0 {
						return []BusMessage{}, nil
					}
					return value.Items, nil
				},
			},
		},
	})

	periodicityEntryType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_periodicity_entry",
		Fields: graphqlgo.Fields{
			"source_bucket": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok {
						return "", nil
					}
					return entry.SourceBucket, nil
				},
			},
			"target_bucket": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok {
						return "", nil
					}
					return entry.TargetBucket, nil
				},
			},
			"primary": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok {
						return 0, nil
					}
					return entry.Primary, nil
				},
			},
			"secondary": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok {
						return 0, nil
					}
					return entry.Secondary, nil
				},
			},
			"family": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok {
						return "", nil
					}
					return entry.Family, nil
				},
			},
			"state": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok {
						return "", nil
					}
					return entry.State, nil
				},
			},
			"last_seen": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok || entry.LastSeen == "" {
						return nil, nil
					}
					return entry.LastSeen, nil
				},
			},
			"sample_count": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok {
						return 0, nil
					}
					return entry.SampleCount, nil
				},
			},
			"last_interval": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok || entry.LastInterval == "" {
						return nil, nil
					}
					return entry.LastInterval, nil
				},
			},
			"mean_interval": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok || entry.MeanInterval == "" {
						return nil, nil
					}
					return entry.MeanInterval, nil
				},
			},
			"min_interval": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok || entry.MinInterval == "" {
						return nil, nil
					}
					return entry.MinInterval, nil
				},
			},
			"max_interval": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					entry, ok := params.Source.(BusPeriodicityEntry)
					if !ok || entry.MaxInterval == "" {
						return nil, nil
					}
					return entry.MaxInterval, nil
				},
			},
		},
	})

	busPeriodicityListType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "bus_periodicity_list",
		Fields: graphqlgo.Fields{
			"status": &graphqlgo.Field{
				Type: statusType,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					list, ok := params.Source.(*BusPeriodicityList)
					if ok && list != nil {
						return list.Status, nil
					}
					value, ok := params.Source.(BusPeriodicityList)
					if !ok {
						return nil, nil
					}
					return value.Status, nil
				},
			},
			"count": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					list, ok := params.Source.(*BusPeriodicityList)
					if ok && list != nil {
						return list.Count, nil
					}
					value, ok := params.Source.(BusPeriodicityList)
					if !ok {
						return 0, nil
					}
					return value.Count, nil
				},
			},
			"capacity": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Int),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					list, ok := params.Source.(*BusPeriodicityList)
					if ok && list != nil {
						return list.Capacity, nil
					}
					value, ok := params.Source.(BusPeriodicityList)
					if !ok {
						return 0, nil
					}
					return value.Capacity, nil
				},
			},
			"items": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.NewList(graphqlgo.NewNonNull(periodicityEntryType))),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					list, ok := params.Source.(*BusPeriodicityList)
					if ok && list != nil {
						if len(list.Items) == 0 {
							return []BusPeriodicityEntry{}, nil
						}
						return list.Items, nil
					}
					value, ok := params.Source.(BusPeriodicityList)
					if !ok || len(value.Items) == 0 {
						return []BusPeriodicityEntry{}, nil
					}
					return value.Items, nil
				},
			},
		},
	})

	return busSummaryType, busMessagesListType, busPeriodicityListType
}

// busViewFields returns the bus fields from which captureBusViewRequest answers
// the members of the instance view that the host completes. No root of the
// schema serves them.
func busViewFields(builder *Builder) graphqlgo.Fields {
	summary, messages, periodicity := buildBusObservabilityTypes()
	return graphqlgo.Fields{
		"bus_summary": &graphqlgo.Field{
			Type: summary,
			Resolve: func(params graphqlgo.ResolveParams) (any, error) {
				return resolveBusSummary(builder, params.Info.RootValue), nil
			},
		},
		"bus_messages": &graphqlgo.Field{
			Type: messages,
			Args: graphqlgo.FieldConfigArgument{
				"limit": &graphqlgo.ArgumentConfig{Type: graphqlgo.Int},
			},
			Resolve: func(params graphqlgo.ResolveParams) (any, error) {
				limit, err := parseBusObservabilityLimit(params.Args)
				if err != nil {
					return nil, err
				}
				return resolveBusMessages(builder, params.Info.RootValue, limit), nil
			},
		},
		"bus_periodicity": &graphqlgo.Field{
			Type: periodicity,
			Args: graphqlgo.FieldConfigArgument{
				"limit": &graphqlgo.ArgumentConfig{Type: graphqlgo.Int},
			},
			Resolve: func(params graphqlgo.ResolveParams) (any, error) {
				limit, err := parseBusObservabilityLimit(params.Args)
				if err != nil {
					return nil, err
				}
				return resolveBusPeriodicity(builder, params.Info.RootValue, limit), nil
			},
		},
		"bus_identification_evidence": &graphqlgo.Field{
			Type: graphqlgo.NewNonNull(buildIdentificationEvidenceType()),
			Args: graphqlgo.FieldConfigArgument{
				"limit": &graphqlgo.ArgumentConfig{Type: graphqlgo.Int},
			},
			Resolve: func(params graphqlgo.ResolveParams) (any, error) {
				limit, err := parseBusObservabilityLimit(params.Args)
				if err != nil {
					return nil, err
				}
				return resolveBusIdentification(builder, params.Info.RootValue, limit), nil
			},
		},
	}
}

func parseBusObservabilityLimit(args map[string]any) (int, error) {
	if args == nil {
		return 0, nil
	}
	raw, ok := args["limit"]
	if !ok || raw == nil {
		return 0, nil
	}
	switch value := raw.(type) {
	case int:
		if value <= 0 {
			return 0, fmt.Errorf("graphql query invalid limit: %w", ebuserrors.ErrInvalidPayload)
		}
		return value, nil
	case int64:
		if value <= 0 {
			return 0, fmt.Errorf("graphql query invalid limit: %w", ebuserrors.ErrInvalidPayload)
		}
		return int(value), nil
	case float64:
		limit := int(value)
		if value != float64(limit) || limit <= 0 {
			return 0, fmt.Errorf("graphql query invalid limit: %w", ebuserrors.ErrInvalidPayload)
		}
		return limit, nil
	default:
		return 0, fmt.Errorf("graphql query invalid limit: %w", ebuserrors.ErrInvalidPayload)
	}
}

func snapshotBusObservability(builder *Builder, rootValue any) *BusObservabilitySnapshot {
	if cache := busObservabilitySnapshotCacheFromRoot(rootValue); cache != nil {
		return cache.Snapshot()
	}
	if builder == nil {
		return nil
	}
	snapshot := cloneBusObservabilitySnapshot(builder.busObservabilityProvider().Snapshot())
	return &snapshot
}

func resolveBusSummary(builder *Builder, rootValue any) *BusSummary {
	snapshot := snapshotBusObservability(builder, rootValue)
	if snapshot == nil {
		return nil
	}
	return busSummaryForSnapshot(snapshot)
}

func busSummaryForSnapshot(snapshot *BusObservabilitySnapshot) *BusSummary {
	if snapshot.Summary == nil {
		if len(snapshot.Messages) == 0 && len(snapshot.Periodicity) == 0 {
			return &BusSummary{}
		}
		return nil
	}
	return cloneBusSummary(snapshot.Summary)
}

func resolveBusMessages(builder *Builder, rootValue any, limit int) *BusMessagesList {
	snapshot := snapshotBusObservability(builder, rootValue)
	if snapshot == nil {
		return nil
	}
	return busMessagesForSnapshot(snapshot, limit)
}

func busMessagesForSnapshot(snapshot *BusObservabilitySnapshot, limit int) *BusMessagesList {
	result := &BusMessagesList{
		Items: trimBusMessages(snapshot.Messages, limit),
	}
	if snapshot.Summary != nil {
		result.Status = cloneBusObservabilityStatus(snapshot.Summary.Status)
		result.Count = snapshot.Summary.Messages.Count
		result.Capacity = snapshot.Summary.Messages.Capacity
		return result
	}
	result.Count = len(snapshot.Messages)
	result.Capacity = len(snapshot.Messages)
	return result
}

func resolveBusPeriodicity(builder *Builder, rootValue any, limit int) *BusPeriodicityList {
	snapshot := snapshotBusObservability(builder, rootValue)
	if snapshot == nil {
		return nil
	}
	return busPeriodicityForSnapshot(snapshot, limit)
}

func busPeriodicityForSnapshot(snapshot *BusObservabilitySnapshot, limit int) *BusPeriodicityList {
	result := &BusPeriodicityList{
		Items: trimBusPeriodicity(snapshot.Periodicity, limit),
	}
	if snapshot.Summary != nil {
		result.Status = cloneBusObservabilityStatus(snapshot.Summary.Status)
		result.Count = snapshot.Summary.Periodicity.Count
		result.Capacity = snapshot.Summary.Periodicity.Capacity
		return result
	}
	result.Count = len(snapshot.Periodicity)
	result.Capacity = len(snapshot.Periodicity)
	return result
}

func busAdmissionFromSource(source any) (BusAdmission, bool) {
	switch admission := source.(type) {
	case BusAdmission:
		return admission, true
	case *BusAdmission:
		if admission == nil {
			return BusAdmission{}, false
		}
		return *admission, true
	default:
		return BusAdmission{}, false
	}
}

func busAdmissionSourceSelectionFromSource(source any) (BusAdmissionSourceSelection, bool) {
	switch selection := source.(type) {
	case BusAdmissionSourceSelection:
		return selection, true
	case *BusAdmissionSourceSelection:
		if selection == nil {
			return BusAdmissionSourceSelection{}, false
		}
		return *selection, true
	default:
		return BusAdmissionSourceSelection{}, false
	}
}

func busAdmissionActiveProbeFromSource(source any) (BusAdmissionActiveProbe, bool) {
	switch probe := source.(type) {
	case BusAdmissionActiveProbe:
		return probe, true
	case *BusAdmissionActiveProbe:
		if probe == nil {
			return BusAdmissionActiveProbe{}, false
		}
		return *probe, true
	default:
		return BusAdmissionActiveProbe{}, false
	}
}

func busAdmissionRejectedCandidateFromSource(source any) (BusAdmissionRejectedCandidate, bool) {
	switch candidate := source.(type) {
	case BusAdmissionRejectedCandidate:
		return candidate, true
	case *BusAdmissionRejectedCandidate:
		if candidate == nil {
			return BusAdmissionRejectedCandidate{}, false
		}
		return *candidate, true
	default:
		return BusAdmissionRejectedCandidate{}, false
	}
}
