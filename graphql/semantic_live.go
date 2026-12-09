package graphql

import (
	"context"
	"expvar"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/types"
	"github.com/Project-Helianthus/helianthus-ebusreg/router"
	"github.com/Project-Helianthus/helianthus-gateway/internal/processmetrics"
)

type SemanticStartupPhase string

const (
	SemanticStartupPhaseBootInit         SemanticStartupPhase = "BOOT_INIT"
	SemanticStartupPhaseCacheLoadedStale SemanticStartupPhase = "CACHE_LOADED_STALE"
	SemanticStartupPhaseLiveWarmup       SemanticStartupPhase = "LIVE_WARMUP"
	SemanticStartupPhaseLiveReady        SemanticStartupPhase = "LIVE_READY"
	SemanticStartupPhaseDegraded         SemanticStartupPhase = "DEGRADED"
)

// SemanticStartupReasonNoSupportedHeatSourcePath is the startup reason set
// while the bus offers no data path the semantic poller supports: no B524 root
// and no boiler-class heat source, while the inventory holds a heat-pump-class
// heat-source identity. It explains a warm-up that publishes nothing; it is
// not a phase and does not change the readiness predicate.
const SemanticStartupReasonNoSupportedHeatSourcePath = "no_supported_heat_source_path"

type semanticDataSource uint8

const (
	semanticDataSourceCache semanticDataSource = iota
	semanticDataSourceLive
)

type semanticStreamKind uint8

const (
	semanticStreamZones semanticStreamKind = iota
	semanticStreamDHW
	semanticStreamBoiler
	semanticStreamCircuits
	semanticStreamRadioDevices
)

type phaseTransitionLog struct {
	previous   SemanticStartupPhase
	next       SemanticStartupPhase
	reason     string
	cacheEpoch uint64
	liveEpoch  uint64
}

var (
	semanticStartupPhaseTransitionsTotal = processmetrics.Registered("semantic_startup_phase_transitions_total", expvar.NewMap)
	semanticStartupCurrentPhase          = processmetrics.Registered("semantic_startup_current_phase", expvar.NewString)
	semanticCacheEpoch                   = processmetrics.Registered("semantic_cache_epoch", expvar.NewInt)
	semanticLiveEpoch                    = processmetrics.Registered("semantic_live_epoch", expvar.NewInt)
)

// LiveSemanticProvider maintains semantic snapshots derived from bus data.
type LiveSemanticProvider struct {
	mu                          sync.RWMutex
	zones                       []Zone
	dhw                         *DhwStatus
	circuits                    []CircuitStatus
	radio                       []RadioDevice
	fm5Mode                     Fm5SemanticMode
	fm5Verdict                  Fm5Interpretation
	solar                       *SolarStatus
	cylinders                   []CylinderStatus
	energy                      *EnergyTotals
	boiler                      *BoilerStatus
	vaillantRegulatorCapability VaillantRegulatorCapability

	energyMerge                *energyMergeStore
	energyRevision             uint64
	energyClock                func() time.Time
	energyPassiveState         string
	energyPassiveStateProvider func() string

	phase              SemanticStartupPhase
	startupReason      string
	startupUpdatedAt   time.Time
	cacheEpoch         uint64
	liveEpoch          uint64
	zonePublished      bool
	dhwPublished       bool
	boilerPublished    bool
	circuitPublished   bool
	radioPublished     bool
	zoneLiveSeen       bool
	dhwLiveSeen        bool
	boilerLiveSeen     bool
	circuitLiveSeen    bool
	radioLiveSeen      bool
	bootMonitorStarted bool
	phaseLogger        func(string, ...any)
}

func NewLiveSemanticProvider() *LiveSemanticProvider {
	semanticStartupCurrentPhase.Set(string(SemanticStartupPhaseBootInit))
	semanticCacheEpoch.Set(0)
	semanticLiveEpoch.Set(0)

	return &LiveSemanticProvider{
		phase:                       SemanticStartupPhaseBootInit,
		startupUpdatedAt:            time.Now().UTC(),
		fm5Mode:                     Fm5SemanticModeAbsent,
		vaillantRegulatorCapability: VaillantRegulatorCapabilityUnknown,
		energyMerge:                 newEnergyMergeStore(),
	}
}

func (provider *LiveSemanticProvider) StartBootFSM(ctx context.Context, bootLiveTimeout time.Duration, logf func(string, ...any)) {
	if provider == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	provider.mu.Lock()
	if logf == nil {
		logf = log.Printf
	}
	if provider.phaseLogger == nil {
		provider.phaseLogger = logf
	}
	if provider.bootMonitorStarted {
		provider.mu.Unlock()
		return
	}
	provider.bootMonitorStarted = true
	provider.mu.Unlock()

	if bootLiveTimeout <= 0 {
		return
	}

	go func() {
		timer := time.NewTimer(bootLiveTimeout)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			var transition *phaseTransitionLog
			provider.mu.Lock()
			if provider.phase != SemanticStartupPhaseLiveReady {
				reason := fmt.Sprintf("boot_live_timeout elapsed=%s", bootLiveTimeout)
				if provider.startupReason != "" {
					reason += " startup_reason=" + provider.startupReason
				}
				transition = provider.transitionPhaseLocked(SemanticStartupPhaseDegraded, reason)
			}
			provider.mu.Unlock()
			provider.logPhaseTransition(transition)
		}
	}()
}

func (provider *LiveSemanticProvider) StartupPhase() SemanticStartupPhase {
	if provider == nil {
		return SemanticStartupPhaseBootInit
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	return provider.phase
}

// StartupReason returns the reason shown next to the startup phase, or "" when
// none applies.
func (provider *LiveSemanticProvider) StartupReason() string {
	if provider == nil {
		return ""
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	return provider.startupReason
}

// SetNoSupportedHeatSourcePath sets or clears the startup reason
// SemanticStartupReasonNoSupportedHeatSourcePath and reports whether it
// changed. It changes neither the phase nor the epochs.
func (provider *LiveSemanticProvider) SetNoSupportedHeatSourcePath(active bool) bool {
	if provider == nil {
		return false
	}
	next := ""
	if active {
		next = SemanticStartupReasonNoSupportedHeatSourcePath
	}
	provider.mu.Lock()
	defer provider.mu.Unlock()
	if provider.startupReason == next {
		return false
	}
	provider.startupReason = next
	provider.touchStartupUpdatedAtLocked()
	return true
}

func (provider *LiveSemanticProvider) StartupEpochs() (cacheEpoch uint64, liveEpoch uint64) {
	if provider == nil {
		return 0, 0
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	return provider.cacheEpoch, provider.liveEpoch
}

func (provider *LiveSemanticProvider) StartupUpdatedAt() time.Time {
	if provider == nil {
		return time.Time{}
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	return provider.startupUpdatedAt
}

func (provider *LiveSemanticProvider) Zones() []Zone {
	if provider == nil {
		return nil
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	if len(provider.zones) == 0 {
		if provider.zonePublished {
			return []Zone{}
		}
		return nil
	}
	zones := make([]Zone, len(provider.zones))
	for i, z := range provider.zones {
		zones[i] = cloneZone(z)
	}
	return zones
}

func (provider *LiveSemanticProvider) DHW() *DhwStatus {
	if provider == nil {
		return nil
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	if provider.dhw == nil {
		return nil
	}
	cp := cloneDhwStatus(provider.dhw)
	return cp
}

func (provider *LiveSemanticProvider) Circuits() []CircuitStatus {
	if provider == nil {
		return nil
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	if len(provider.circuits) == 0 {
		if provider.circuitPublished {
			return []CircuitStatus{}
		}
		return nil
	}
	out := make([]CircuitStatus, len(provider.circuits))
	for i, status := range provider.circuits {
		out[i] = cloneCircuitStatus(status)
	}
	return out
}

func (provider *LiveSemanticProvider) RadioDevices() []RadioDevice {
	if provider == nil {
		return nil
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	if provider.radio == nil {
		return nil
	}
	out := make([]RadioDevice, len(provider.radio))
	for i, device := range provider.radio {
		out[i] = cloneRadioDevice(device)
	}
	return out
}

func (provider *LiveSemanticProvider) FM5SemanticMode() Fm5SemanticMode {
	if provider == nil {
		return Fm5SemanticModeAbsent
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	if provider.fm5Mode == "" {
		return Fm5SemanticModeAbsent
	}
	return provider.fm5Mode
}

func (provider *LiveSemanticProvider) FM5Interpretation() Fm5Interpretation {
	if provider == nil {
		return Fm5Interpretation{}
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	return provider.fm5Verdict
}

func (provider *LiveSemanticProvider) VaillantRegulatorCapability() VaillantRegulatorCapability {
	if provider == nil {
		return VaillantRegulatorCapabilityUnknown
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	return NormalizeVaillantRegulatorCapability(provider.vaillantRegulatorCapability)
}

func (provider *LiveSemanticProvider) SetVaillantRegulatorCapability(capability VaillantRegulatorCapability) {
	provider.setRegulatorCapability(string(capability))
}

func (provider *LiveSemanticProvider) setRegulatorCapability(capability string) {
	if provider == nil {
		return
	}
	provider.mu.Lock()
	provider.vaillantRegulatorCapability = VaillantRegulatorCapability(capability)
	provider.mu.Unlock()
}

func (provider *LiveSemanticProvider) Solar() *SolarStatus {
	if provider == nil {
		return nil
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	return cloneSolarStatus(provider.solar)
}

func (provider *LiveSemanticProvider) Cylinders() []CylinderStatus {
	if provider == nil {
		return nil
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	if provider.cylinders == nil {
		return nil
	}
	return cloneCylinderStatuses(provider.cylinders)
}

func (provider *LiveSemanticProvider) SetFM5SemanticMode(mode Fm5SemanticMode) {
	if provider == nil {
		return
	}
	provider.mu.Lock()
	defer provider.mu.Unlock()
	if strings.TrimSpace(string(mode)) == "" {
		mode = Fm5SemanticModeAbsent
	}
	provider.fm5Mode = mode
	provider.fm5Verdict = legacyFM5Interpretation(mode)
}

func (provider *LiveSemanticProvider) SetFM5SemanticModeFromCache(mode Fm5SemanticMode) {
	provider.SetFM5SemanticMode(mode)
}

func (provider *LiveSemanticProvider) SetFM5Interpretation(verdict Fm5Interpretation) {
	if provider == nil {
		return
	}
	if err := verdict.Validate(); err != nil {
		return
	}
	provider.mu.Lock()
	defer provider.mu.Unlock()
	provider.fm5Mode = verdict.Mode
	provider.fm5Verdict = verdict
}

func (provider *LiveSemanticProvider) SetFM5InterpretationFromCache(verdict Fm5Interpretation) {
	provider.SetFM5Interpretation(verdict)
}

func (provider *LiveSemanticProvider) SetSolar(status *SolarStatus) {
	if provider == nil {
		return
	}
	provider.mu.Lock()
	defer provider.mu.Unlock()
	provider.solar = cloneSolarStatus(status)
}

func (provider *LiveSemanticProvider) SetSolarFromCache(status *SolarStatus) {
	provider.SetSolar(status)
}

func (provider *LiveSemanticProvider) SetCylinders(cylinders []CylinderStatus) {
	if provider == nil {
		return
	}
	provider.mu.Lock()
	defer provider.mu.Unlock()
	if cylinders == nil {
		provider.cylinders = nil
		return
	}
	provider.cylinders = cloneCylinderStatuses(cylinders)
}

func (provider *LiveSemanticProvider) SetCylindersFromCache(cylinders []CylinderStatus) {
	provider.SetCylinders(cylinders)
}

// SetEnergyClock injects the reference clock used to ingest broadcasts and to
// project the public previous/current energy slots. Nil restores time.Now.
func (provider *LiveSemanticProvider) SetEnergyClock(clock func() time.Time) {
	if provider == nil {
		return
	}
	provider.mu.Lock()
	provider.energyClock = clock
	provider.mu.Unlock()
}

func (provider *LiveSemanticProvider) energyNow() time.Time {
	provider.mu.RLock()
	clock := provider.energyClock
	provider.mu.RUnlock()
	if clock == nil {
		return time.Now()
	}
	return clock()
}

// EnergyWindowKey resolves a relative register window ("current"/"previous"
// for year and month periods; the reference day for "day") to the dated merge
// key against the provider's reference clock.
func (provider *LiveSemanticProvider) EnergyWindowKey(channel, usage, period, label string) EnergyMergeKey {
	return energyWindowKey(channel, usage, period, label, provider.energyNow())
}

// EnergyReferenceTime returns the provider's current reference instant. A
// register acquisition captures it once and derives every key from it.
func (provider *LiveSemanticProvider) EnergyReferenceTime() time.Time {
	return provider.energyNow()
}

// EnergyWindowKeyAt is EnergyWindowKey against an explicit reference instant.
func (provider *LiveSemanticProvider) EnergyWindowKeyAt(channel, usage, period, label string, ref time.Time) EnergyMergeKey {
	return energyWindowKey(channel, usage, period, label, ref)
}

// EnergyLifetimeKey is the undated key of a lifetime (all-time) total. It is
// never keyed by a reference year; the public series maps it to the current
// yearly slot with the previous slot and today held at zero.
func (provider *LiveSemanticProvider) EnergyLifetimeKey(channel, usage string) EnergyMergeKey {
	return energyLifetimeKey(channel, usage)
}

func (provider *LiveSemanticProvider) EnergyTotals() *EnergyTotals {
	if provider == nil || provider.energyMerge == nil {
		return nil
	}
	return provider.energyTotalsAt(provider.energyNow())
}

func (provider *LiveSemanticProvider) energyTotalsAt(reference time.Time) *EnergyTotals {
	if provider == nil || provider.energyMerge == nil {
		return nil
	}
	snapshot := provider.energyMerge.SnapshotWithContext(reference, provider.currentEnergyPassiveState())
	if snapshot == nil {
		return nil
	}
	copy := *snapshot
	copy.Gas = cloneEnergyChannel(copy.Gas)
	copy.Electric = cloneEnergyChannel(copy.Electric)
	copy.Solar = cloneEnergyChannel(copy.Solar)
	return &copy
}

func (provider *LiveSemanticProvider) SetEnergyPassiveState(state string) {
	if provider == nil {
		return
	}
	provider.mu.Lock()
	provider.energyPassiveState = strings.TrimSpace(state)
	provider.mu.Unlock()
}

func (provider *LiveSemanticProvider) SetEnergyPassiveStateProvider(providerFn func() string) {
	if provider == nil {
		return
	}
	provider.mu.Lock()
	provider.energyPassiveStateProvider = providerFn
	provider.mu.Unlock()
}

func (provider *LiveSemanticProvider) RefreshEnergyFreshnessMetrics(now time.Time, passiveState string) {
	if provider == nil || provider.energyMerge == nil {
		return
	}
	state := strings.TrimSpace(passiveState)
	if state == "" {
		state = provider.currentEnergyPassiveState()
	}
	provider.energyMerge.RefreshFreshnessMetricsWithContext(now, state)
}

func (provider *LiveSemanticProvider) currentEnergyPassiveState() string {
	if provider == nil {
		return ""
	}
	provider.mu.RLock()
	providerFn := provider.energyPassiveStateProvider
	fallback := provider.energyPassiveState
	provider.mu.RUnlock()
	if providerFn == nil {
		return fallback
	}
	if value := strings.TrimSpace(providerFn()); value != "" {
		return value
	}
	return fallback
}

func (provider *LiveSemanticProvider) SetZones(zones []Zone) {
	provider.setZonesWithSource(zones, semanticDataSourceLive, "zones_live_update")
}

func (provider *LiveSemanticProvider) SetZonesFromCache(zones []Zone) {
	provider.setZonesWithSource(zones, semanticDataSourceCache, "zones_cache_update")
}

func (provider *LiveSemanticProvider) setZonesWithSource(zones []Zone, source semanticDataSource, reason string) {
	if provider == nil {
		return
	}
	receivedZones := zones != nil
	zonesCopy := make([]Zone, len(zones))
	for i, z := range zones {
		zonesCopy[i] = cloneZone(z)
	}
	published := receivedZones && (source == semanticDataSourceLive || len(zonesCopy) > 0)
	var transition *phaseTransitionLog
	provider.mu.Lock()
	provider.zones = zonesCopy
	if published {
		provider.zonePublished = true
	}
	if published {
		if source == semanticDataSourceLive {
			provider.zoneLiveSeen = true
		}
		transition = provider.recordEpochUpdateLocked(source, semanticStreamZones, reason)
	}
	provider.mu.Unlock()
	provider.logPhaseTransition(transition)
}

func (provider *LiveSemanticProvider) SetDHW(status *DhwStatus) {
	provider.setDHWWithSource(status, semanticDataSourceLive, "dhw_live_update")
}

func (provider *LiveSemanticProvider) SetDHWFromCache(status *DhwStatus) {
	provider.setDHWWithSource(status, semanticDataSourceCache, "dhw_cache_update")
}

func (provider *LiveSemanticProvider) setDHWWithSource(status *DhwStatus, source semanticDataSource, reason string) {
	if provider == nil {
		return
	}
	var transition *phaseTransitionLog
	provider.mu.Lock()
	if status == nil {
		provider.dhw = nil
		provider.mu.Unlock()
		return
	}
	cp := cloneDhwStatus(status)
	provider.dhw = cp
	provider.dhwPublished = true
	if source == semanticDataSourceLive {
		provider.dhwLiveSeen = true
	}
	transition = provider.recordEpochUpdateLocked(source, semanticStreamDHW, reason)
	provider.mu.Unlock()
	provider.logPhaseTransition(transition)
}

func (provider *LiveSemanticProvider) SetCircuits(circuits []CircuitStatus) {
	provider.setCircuitsWithSource(circuits, semanticDataSourceLive, "circuits_live_update")
}

func (provider *LiveSemanticProvider) SetCircuitsFromCache(circuits []CircuitStatus) {
	provider.setCircuitsWithSource(circuits, semanticDataSourceCache, "circuits_cache_update")
}

func (provider *LiveSemanticProvider) setCircuitsWithSource(circuits []CircuitStatus, source semanticDataSource, reason string) {
	if provider == nil {
		return
	}

	receivedCircuits := circuits != nil
	circuitsCopy := make([]CircuitStatus, len(circuits))
	for i, status := range circuits {
		circuitsCopy[i] = cloneCircuitStatus(status)
	}
	published := receivedCircuits && (source == semanticDataSourceLive || len(circuitsCopy) > 0)

	var transition *phaseTransitionLog
	provider.mu.Lock()
	if equalCircuitStatuses(provider.circuits, circuitsCopy) && (!published || provider.circuitPublished) {
		if source == semanticDataSourceLive && published {
			provider.circuitLiveSeen = true
		}
		provider.mu.Unlock()
		return
	}
	provider.circuits = circuitsCopy
	if published {
		provider.circuitPublished = true
		if source == semanticDataSourceLive {
			provider.circuitLiveSeen = true
		}
		transition = provider.recordEpochUpdateLocked(source, semanticStreamCircuits, reason)
	}
	provider.mu.Unlock()
	provider.logPhaseTransition(transition)
}

func (provider *LiveSemanticProvider) SetRadioDevices(devices []RadioDevice) {
	provider.setRadioDevicesWithSource(devices, semanticDataSourceLive, "radio_devices_live_update")
}

func (provider *LiveSemanticProvider) SetRadioDevicesFromCache(devices []RadioDevice) {
	provider.setRadioDevicesWithSource(devices, semanticDataSourceCache, "radio_devices_cache_update")
}

func (provider *LiveSemanticProvider) setRadioDevicesWithSource(devices []RadioDevice, source semanticDataSource, reason string) {
	if provider == nil {
		return
	}

	var devicesCopy []RadioDevice
	if devices != nil {
		devicesCopy = make([]RadioDevice, len(devices))
		for i, device := range devices {
			devicesCopy[i] = cloneRadioDevice(device)
		}
	}

	var transition *phaseTransitionLog
	provider.mu.Lock()
	samePublishedShape := (provider.radio == nil) == (devicesCopy == nil)
	if samePublishedShape && equalRadioDevices(provider.radio, devicesCopy) {
		if source == semanticDataSourceLive && len(devicesCopy) > 0 {
			provider.radioLiveSeen = true
		}
		provider.mu.Unlock()
		return
	}
	provider.radio = devicesCopy
	if len(devicesCopy) > 0 {
		provider.radioPublished = true
		if source == semanticDataSourceLive {
			provider.radioLiveSeen = true
		}
		transition = provider.recordEpochUpdateLocked(source, semanticStreamRadioDevices, reason)
	} else if source == semanticDataSourceLive {
		provider.radioLiveSeen = true
	}
	provider.mu.Unlock()
	provider.logPhaseTransition(transition)
}

func (provider *LiveSemanticProvider) BoilerStatus() *BoilerStatus {
	if provider == nil {
		return nil
	}
	provider.mu.RLock()
	defer provider.mu.RUnlock()
	if provider.boiler == nil {
		return nil
	}
	cp := *provider.boiler
	cp.State = cloneBoilerState(cp.State)
	cp.Config = cloneBoilerConfig(cp.Config)
	cp.Diagnostics = cloneBoilerDiagnostics(cp.Diagnostics)
	return &cp
}

func (provider *LiveSemanticProvider) SetBoilerStatus(status *BoilerStatus) {
	provider.setBoilerStatusWithSource(status, semanticDataSourceLive, "boiler_live_update")
}

func (provider *LiveSemanticProvider) SetBoilerStatusFromCache(status *BoilerStatus) {
	provider.setBoilerStatusWithSource(status, semanticDataSourceCache, "boiler_cache_update")
}

func (provider *LiveSemanticProvider) setBoilerStatusWithSource(status *BoilerStatus, source semanticDataSource, reason string) {
	if provider == nil {
		return
	}
	var transition *phaseTransitionLog
	provider.mu.Lock()
	if status == nil {
		provider.boiler = nil
		provider.mu.Unlock()
		return
	}
	cp := *status
	cp.State = cloneBoilerState(cp.State)
	cp.Config = cloneBoilerConfig(cp.Config)
	cp.Diagnostics = cloneBoilerDiagnostics(cp.Diagnostics)
	provider.boiler = &cp
	provider.boilerPublished = true
	if source == semanticDataSourceLive {
		provider.boilerLiveSeen = true
	}
	transition = provider.recordEpochUpdateLocked(source, semanticStreamBoiler, reason)
	provider.mu.Unlock()
	provider.logPhaseTransition(transition)
}

func cloneBoilerState(state BoilerState) BoilerState {
	if state.FlowTemperatureC != nil {
		v := *state.FlowTemperatureC
		state.FlowTemperatureC = &v
	}
	if state.ReturnTemperatureC != nil {
		v := *state.ReturnTemperatureC
		state.ReturnTemperatureC = &v
	}
	if state.CentralHeatingPumpActive != nil {
		v := *state.CentralHeatingPumpActive
		state.CentralHeatingPumpActive = &v
	}
	if state.WaterPressureBar != nil {
		v := *state.WaterPressureBar
		state.WaterPressureBar = &v
	}
	if state.ExternalPumpActive != nil {
		v := *state.ExternalPumpActive
		state.ExternalPumpActive = &v
	}
	if state.CirculationPumpActive != nil {
		v := *state.CirculationPumpActive
		state.CirculationPumpActive = &v
	}
	if state.GasValveActive != nil {
		v := *state.GasValveActive
		state.GasValveActive = &v
	}
	if state.FlameActive != nil {
		v := *state.FlameActive
		state.FlameActive = &v
	}
	if state.DiverterValvePositionPct != nil {
		v := *state.DiverterValvePositionPct
		state.DiverterValvePositionPct = &v
	}
	if state.FanSpeedRpm != nil {
		v := *state.FanSpeedRpm
		state.FanSpeedRpm = &v
	}
	if state.TargetFanSpeedRpm != nil {
		v := *state.TargetFanSpeedRpm
		state.TargetFanSpeedRpm = &v
	}
	if state.IonisationVoltageUa != nil {
		v := *state.IonisationVoltageUa
		state.IonisationVoltageUa = &v
	}
	if state.DhwWaterFlowLpm != nil {
		v := *state.DhwWaterFlowLpm
		state.DhwWaterFlowLpm = &v
	}
	if state.DhwDemandActive != nil {
		v := *state.DhwDemandActive
		state.DhwDemandActive = &v
	}
	if state.HeatingSwitchActive != nil {
		v := *state.HeatingSwitchActive
		state.HeatingSwitchActive = &v
	}
	if state.StorageLoadPumpPct != nil {
		v := *state.StorageLoadPumpPct
		state.StorageLoadPumpPct = &v
	}
	if state.ModulationPct != nil {
		v := *state.ModulationPct
		state.ModulationPct = &v
	}
	if state.PrimaryCircuitFlowLpm != nil {
		v := *state.PrimaryCircuitFlowLpm
		state.PrimaryCircuitFlowLpm = &v
	}
	if state.FlowTempDesiredC != nil {
		v := *state.FlowTempDesiredC
		state.FlowTempDesiredC = &v
	}
	if state.DhwTempDesiredC != nil {
		v := *state.DhwTempDesiredC
		state.DhwTempDesiredC = &v
	}
	if state.StateNumber != nil {
		v := *state.StateNumber
		state.StateNumber = &v
	}
	if state.DhwTemperatureC != nil {
		v := *state.DhwTemperatureC
		state.DhwTemperatureC = &v
	}
	if state.DhwTargetTemperatureC != nil {
		v := *state.DhwTargetTemperatureC
		state.DhwTargetTemperatureC = &v
	}
	return state
}

func cloneBoilerConfig(config BoilerConfig) BoilerConfig {
	if config.DhwOperatingMode != nil {
		v := *config.DhwOperatingMode
		config.DhwOperatingMode = &v
	}
	if config.FlowsetHcMaxC != nil {
		v := *config.FlowsetHcMaxC
		config.FlowsetHcMaxC = &v
	}
	if config.FlowsetHwcMaxC != nil {
		v := *config.FlowsetHwcMaxC
		config.FlowsetHwcMaxC = &v
	}
	if config.PartloadHcKW != nil {
		v := *config.PartloadHcKW
		config.PartloadHcKW = &v
	}
	if config.PartloadHwcKW != nil {
		v := *config.PartloadHwcKW
		config.PartloadHwcKW = &v
	}
	if config.InstallerMenuCode != nil {
		v := *config.InstallerMenuCode
		config.InstallerMenuCode = &v
	}
	if config.PhoneNumber != nil {
		v := *config.PhoneNumber
		config.PhoneNumber = &v
	}
	if config.HoursTillService != nil {
		v := *config.HoursTillService
		config.HoursTillService = &v
	}
	return config
}

func cloneBoilerDiagnostics(diag BoilerDiagnostics) BoilerDiagnostics {
	if diag.HeatingStatusRaw != nil {
		v := *diag.HeatingStatusRaw
		diag.HeatingStatusRaw = &v
	}
	if diag.DhwStatusRaw != nil {
		v := *diag.DhwStatusRaw
		diag.DhwStatusRaw = &v
	}
	if diag.CentralHeatingHours != nil {
		v := *diag.CentralHeatingHours
		diag.CentralHeatingHours = &v
	}
	if diag.DhwHours != nil {
		v := *diag.DhwHours
		diag.DhwHours = &v
	}
	if diag.CentralHeatingStarts != nil {
		v := *diag.CentralHeatingStarts
		diag.CentralHeatingStarts = &v
	}
	if diag.DhwStarts != nil {
		v := *diag.DhwStarts
		diag.DhwStarts = &v
	}
	if diag.PumpHours != nil {
		v := *diag.PumpHours
		diag.PumpHours = &v
	}
	if diag.FanHours != nil {
		v := *diag.FanHours
		diag.FanHours = &v
	}
	if diag.DeactivationsIFC != nil {
		v := *diag.DeactivationsIFC
		diag.DeactivationsIFC = &v
	}
	if diag.DeactivationsTemplimiter != nil {
		v := *diag.DeactivationsTemplimiter
		diag.DeactivationsTemplimiter = &v
	}
	return diag
}

func (provider *LiveSemanticProvider) recordEpochUpdateLocked(source semanticDataSource, stream semanticStreamKind, reason string) *phaseTransitionLog {
	switch source {
	case semanticDataSourceCache:
		provider.cacheEpoch++
		semanticCacheEpoch.Set(int64(provider.cacheEpoch))
		provider.touchStartupUpdatedAtLocked()
		if provider.liveEpoch == 0 && provider.phase != SemanticStartupPhaseDegraded {
			return provider.transitionPhaseLocked(SemanticStartupPhaseCacheLoadedStale, reason)
		}
	case semanticDataSourceLive:
		switch stream {
		case semanticStreamZones:
			provider.zoneLiveSeen = true
		case semanticStreamDHW:
			provider.dhwLiveSeen = true
		case semanticStreamBoiler:
			provider.boilerLiveSeen = true
		case semanticStreamCircuits:
			provider.circuitLiveSeen = true
		case semanticStreamRadioDevices:
			provider.radioLiveSeen = true
		}
		provider.liveEpoch++
		semanticLiveEpoch.Set(int64(provider.liveEpoch))
		provider.touchStartupUpdatedAtLocked()
		if provider.liveEpoch == 1 {
			return provider.transitionPhaseLocked(SemanticStartupPhaseLiveWarmup, reason)
		}
		if provider.liveReadyCriteriaLocked() {
			return provider.transitionPhaseLocked(SemanticStartupPhaseLiveReady, reason)
		}
	}
	return nil
}

func (provider *LiveSemanticProvider) liveReadyCriteriaLocked() bool {
	if provider.zonePublished && !provider.zoneLiveSeen {
		return false
	}
	if provider.dhwPublished && !provider.dhwLiveSeen {
		return false
	}
	if provider.boilerPublished && !provider.boilerLiveSeen {
		return false
	}
	if provider.circuitPublished && !provider.circuitLiveSeen {
		return false
	}
	if provider.radioPublished && !provider.radioLiveSeen {
		return false
	}
	return provider.zoneLiveSeen || provider.dhwLiveSeen || provider.boilerLiveSeen || provider.circuitLiveSeen || provider.radioLiveSeen
}

func (provider *LiveSemanticProvider) transitionPhaseLocked(next SemanticStartupPhase, reason string) *phaseTransitionLog {
	if next == "" || provider.phase == next {
		return nil
	}
	previous := provider.phase
	provider.phase = next
	provider.touchStartupUpdatedAtLocked()
	semanticStartupPhaseTransitionsTotal.Add(fmt.Sprintf("%s->%s", previous, next), 1)
	semanticStartupCurrentPhase.Set(string(next))
	return &phaseTransitionLog{
		previous:   previous,
		next:       next,
		reason:     reason,
		cacheEpoch: provider.cacheEpoch,
		liveEpoch:  provider.liveEpoch,
	}
}

func (provider *LiveSemanticProvider) touchStartupUpdatedAtLocked() {
	if provider == nil {
		return
	}
	now := time.Now().UTC()
	if provider.startupUpdatedAt.IsZero() || now.After(provider.startupUpdatedAt) {
		provider.startupUpdatedAt = now
	}
}

func (provider *LiveSemanticProvider) logPhaseTransition(transition *phaseTransitionLog) {
	if provider == nil || transition == nil {
		return
	}
	logger := provider.phaseLogger
	if logger == nil {
		logger = log.Printf
	}
	logger(
		"semantic_startup_phase_transition from=%s to=%s reason=%q cache_epoch=%d live_epoch=%d",
		transition.previous,
		transition.next,
		transition.reason,
		transition.cacheEpoch,
		transition.liveEpoch,
	)
}

// ApplyBroadcast updates semantic snapshots based on router broadcasts.
// Returns the updated totals if energy data changed.
func (provider *LiveSemanticProvider) ApplyBroadcast(event router.BroadcastEvent) (*EnergyTotals, bool) {
	if provider == nil || len(event.Values) == 0 {
		return nil, false
	}
	if !provider.applyEnergy(event.Values, provider.energyNow()) {
		return nil, false
	}
	return provider.EnergyTotals(), true
}

// ApplyBroadcastDocument ingests the values of a broadcast at its observation instant.
func (provider *LiveSemanticProvider) ApplyBroadcastDocument(_ string, values map[string]any, observedAt time.Time) {
	if provider == nil || len(values) == 0 {
		return
	}
	decoded := make(map[string]types.Value, len(values))
	for key, value := range values {
		decoded[key] = types.Value{Value: value, Valid: true}
	}
	if observedAt.IsZero() {
		observedAt = provider.energyNow()
	}
	provider.applyEnergy(decoded, observedAt)
}

// ApplyEnergyFromRegister updates semantic energy snapshots from register reads.
// Returns true when the merge store accepted the value.
func (provider *LiveSemanticProvider) ApplyEnergyFromRegister(key EnergyMergeKey, kwh float64) bool {
	return provider.ApplyEnergyFromRegisterAt(key, kwh, time.Time{})
}

// ApplyEnergyFromRegisterAt ingests a register value at its observation instant.
func (provider *LiveSemanticProvider) ApplyEnergyFromRegisterAt(key EnergyMergeKey, kwh float64, observedAt time.Time) bool {
	if provider == nil || provider.energyMerge == nil {
		return false
	}
	if observedAt.IsZero() {
		observedAt = provider.energyNow()
	}
	return provider.applyEnergyPoint(key, kwh, EnergySourceRegister, observedAt)
}

func (provider *LiveSemanticProvider) applyEnergy(values map[string]types.Value, now time.Time) bool {
	wh, ok := floatValue(values, "wh")
	if !ok {
		return false
	}
	source, ok := stringValue(values, "source")
	if !ok {
		return false
	}
	usage, ok := stringValue(values, "usage")
	if !ok {
		return false
	}
	period, ok := stringValue(values, "period")
	if !ok {
		return false
	}

	// Validate channel name.
	switch source {
	case "gas", "electricity", "solar":
	default:
		return false
	}

	// Validate usage name.
	switch usage {
	case "hot_water", "heating", "cooling":
	default:
		return false
	}

	kwh := wh / 1000.0

	// Build merge key and apply through the merge store.
	// The merge store has its own mutex; do NOT hold provider.mu here.
	var key energyMergeKey
	switch period {
	case "day":
		if !matchesToday(values, now) {
			return false
		}
		key = energyWindowKey(source, usage, "day", "", now)
	case "year":
		// ebusreg publishes the absolute `year`; it is stored as the window
		// identity. Only the current and previous year are accepted; the
		// public previous/current slot is projected at snapshot time.
		year, ok := uintValue(values, "year")
		if !ok || (int(year) != now.Year() && int(year) != now.Year()-1) {
			return false
		}
		key = energyMergeKey{Channel: source, Usage: usage, Period: "year", Year: int(year)}
	default:
		return false
	}

	return provider.applyEnergyPoint(key, kwh, EnergySourceBroadcast, now)
}

func (provider *LiveSemanticProvider) applyEnergyPoint(key energyMergeKey, kwh float64, source EnergyDataSource, now time.Time) bool {
	if provider == nil || provider.energyMerge == nil {
		return false
	}
	if !provider.energyMerge.Apply(key, kwh, source, now) {
		return false
	}

	// Rebuild the snapshot from the merge store and publish atomically.
	// Only publish if our revision is still the latest (prevents stale overwrites
	// from concurrent callers).
	rev := provider.energyMerge.Revision()
	snapshot := provider.energyMerge.SnapshotWithContext(now, provider.currentEnergyPassiveState())
	provider.mu.Lock()
	if rev >= provider.energyRevision {
		provider.energy = snapshot
		provider.energyRevision = rev
	}
	provider.mu.Unlock()
	return true
}

// matchesToday requires a valid absolute year, month and day equal to the
// reference date.
func matchesToday(values map[string]types.Value, now time.Time) bool {
	year, okYear := uintValue(values, "year")
	month, okMonth := uintValue(values, "month")
	day, okDay := uintValue(values, "day")
	if !okYear || !okMonth || !okDay {
		return false
	}
	return int(year) == now.Year() && int(month) == int(now.Month()) && int(day) == now.Day()
}

func stringValue(values map[string]types.Value, key string) (string, bool) {
	value, ok := values[key]
	if !ok || !value.Valid {
		return "", false
	}
	stringValue, ok := value.Value.(string)
	if !ok {
		return "", false
	}
	return stringValue, true
}

func floatValue(values map[string]types.Value, key string) (float64, bool) {
	value, ok := values[key]
	if !ok || !value.Valid {
		return 0, false
	}
	switch typed := value.Value.(type) {
	case float32:
		return float64(typed), true
	case float64:
		return typed, true
	case int:
		return float64(typed), true
	case int32:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case uint:
		return float64(typed), true
	case uint32:
		return float64(typed), true
	case uint64:
		return float64(typed), true
	default:
		return 0, false
	}
}

func uintValue(values map[string]types.Value, key string) (uint, bool) {
	value, ok := values[key]
	if !ok || !value.Valid {
		return 0, false
	}
	switch typed := value.Value.(type) {
	case uint8:
		return uint(typed), true
	case uint16:
		return uint(typed), true
	case uint32:
		return uint(typed), true
	case uint64:
		return uint(typed), true
	case uint:
		return typed, true
	case int:
		if typed < 0 {
			return 0, false
		}
		return uint(typed), true
	case int32:
		if typed < 0 {
			return 0, false
		}
		return uint(typed), true
	case int64:
		if typed < 0 {
			return 0, false
		}
		return uint(typed), true
	default:
		return 0, false
	}
}

func cloneEnergyChannel(channel EnergyChannel) EnergyChannel {
	channel.DHW = cloneEnergySeries(channel.DHW)
	channel.Climate = cloneEnergySeries(channel.Climate)
	return channel
}

func cloneEnergySeries(series EnergySeries) EnergySeries {
	if len(series.Yearly) > 0 {
		copySlice := make([]float64, len(series.Yearly))
		copy(copySlice, series.Yearly)
		series.Yearly = copySlice
	}
	if len(series.Monthly) > 0 {
		copySlice := make([]float64, len(series.Monthly))
		copy(copySlice, series.Monthly)
		series.Monthly = copySlice
	}
	if len(series.YearlyMeta) > 0 {
		copySlice := make([]EnergyPointMeta, len(series.YearlyMeta))
		copy(copySlice, series.YearlyMeta)
		series.YearlyMeta = copySlice
	}
	if len(series.MonthlyMeta) > 0 {
		copySlice := make([]EnergyPointMeta, len(series.MonthlyMeta))
		copy(copySlice, series.MonthlyMeta)
		series.MonthlyMeta = copySlice
	}
	return series
}

func cloneZone(z Zone) Zone {
	out := z
	out.State = cloneZoneState(z.State)
	out.Config = cloneZoneConfig(z.Config)
	return out
}

func cloneZoneState(s ZoneState) ZoneState {
	out := s
	if s.CurrentTempC != nil {
		v := *s.CurrentTempC
		out.CurrentTempC = &v
	}
	if s.CurrentHumidityPct != nil {
		v := *s.CurrentHumidityPct
		out.CurrentHumidityPct = &v
	}
	if s.HeatingDemandPct != nil {
		v := *s.HeatingDemandPct
		out.HeatingDemandPct = &v
	}
	if s.ValvePositionPct != nil {
		v := *s.ValvePositionPct
		out.ValvePositionPct = &v
	}
	return out
}

func cloneZoneConfig(c ZoneConfig) ZoneConfig {
	out := c
	if c.TargetTempC != nil {
		v := *c.TargetTempC
		out.TargetTempC = &v
	}
	if c.OperationModeChangeable != nil {
		v := *c.OperationModeChangeable
		out.OperationModeChangeable = &v
	}
	if c.SourceLabel != nil {
		v := *c.SourceLabel
		out.SourceLabel = &v
	}
	if len(c.AllowedModes) > 0 {
		out.AllowedModes = make([]string, len(c.AllowedModes))
		copy(out.AllowedModes, c.AllowedModes)
	}
	if c.AssociatedCircuit != nil {
		v := *c.AssociatedCircuit
		out.AssociatedCircuit = &v
	}
	if c.RoomTemperatureZoneMapping != nil {
		v := *c.RoomTemperatureZoneMapping
		out.RoomTemperatureZoneMapping = &v
	}
	return out
}

func cloneDhwStatus(s *DhwStatus) *DhwStatus {
	if s == nil {
		return nil
	}
	out := *s
	out.State = cloneDhwState(s.State)
	out.Config = cloneDhwConfig(s.Config)
	return &out
}

func cloneDhwState(s DhwState) DhwState {
	out := s
	if s.CurrentTempC != nil {
		v := *s.CurrentTempC
		out.CurrentTempC = &v
	}
	if s.OverrunActive != nil {
		v := *s.OverrunActive
		out.OverrunActive = &v
	}
	if s.HeatingDemandPct != nil {
		v := *s.HeatingDemandPct
		out.HeatingDemandPct = &v
	}
	return out
}

func cloneDhwConfig(c DhwConfig) DhwConfig {
	out := c
	if c.TargetTempC != nil {
		v := *c.TargetTempC
		out.TargetTempC = &v
	}
	if c.OperationModeChangeable != nil {
		v := *c.OperationModeChangeable
		out.OperationModeChangeable = &v
	}
	return out
}

func cloneCircuitStatus(status CircuitStatus) CircuitStatus {
	out := status
	out.State = cloneCircuitState(status.State)
	out.Config = cloneCircuitConfig(status.Config)
	out.ManagingDevice = cloneManagingDevice(status.ManagingDevice)
	return out
}

func cloneManagingDevice(device ManagingDevice) ManagingDevice {
	out := device
	if device.Role == "" {
		out.Role = ManagingDeviceRoleUnknown
	}
	if device.DeviceID != nil {
		v := *device.DeviceID
		out.DeviceID = &v
	}
	if device.Address != nil {
		v := *device.Address
		out.Address = &v
	}
	return out
}

func cloneCircuitState(state CircuitState) CircuitState {
	out := state
	if state.PumpActive != nil {
		v := *state.PumpActive
		out.PumpActive = &v
	}
	if state.MixerPositionPct != nil {
		v := *state.MixerPositionPct
		out.MixerPositionPct = &v
	}
	if state.FlowTemperatureC != nil {
		v := *state.FlowTemperatureC
		out.FlowTemperatureC = &v
	}
	if state.FlowSetpointC != nil {
		v := *state.FlowSetpointC
		out.FlowSetpointC = &v
	}
	if state.CalcFlowTempC != nil {
		v := *state.CalcFlowTempC
		out.CalcFlowTempC = &v
	}
	if state.Humidity != nil {
		v := *state.Humidity
		out.Humidity = &v
	}
	if state.DewPoint != nil {
		v := *state.DewPoint
		out.DewPoint = &v
	}
	if state.PumpHours != nil {
		v := *state.PumpHours
		out.PumpHours = &v
	}
	if state.PumpStarts != nil {
		v := *state.PumpStarts
		out.PumpStarts = &v
	}
	return out
}

func cloneCircuitConfig(config CircuitConfig) CircuitConfig {
	out := config
	if config.HeatingCurve != nil {
		v := *config.HeatingCurve
		out.HeatingCurve = &v
	}
	if config.FlowTempMaxC != nil {
		v := *config.FlowTempMaxC
		out.FlowTempMaxC = &v
	}
	if config.FlowTempMinC != nil {
		v := *config.FlowTempMinC
		out.FlowTempMinC = &v
	}
	if config.SummerLimitC != nil {
		v := *config.SummerLimitC
		out.SummerLimitC = &v
	}
	if config.SpecialFunctionMode != nil {
		v := *config.SpecialFunctionMode
		out.SpecialFunctionMode = &v
	}
	if config.CoolingEnabled != nil {
		v := *config.CoolingEnabled
		out.CoolingEnabled = &v
	}
	return out
}

func cloneRadioDevice(device RadioDevice) RadioDevice {
	out := device
	if device.DeviceConnected != nil {
		v := *device.DeviceConnected
		out.DeviceConnected = &v
	}
	if device.DeviceClassAddress != nil {
		v := *device.DeviceClassAddress
		out.DeviceClassAddress = &v
	}
	if device.FirmwareVersion != nil {
		v := *device.FirmwareVersion
		out.FirmwareVersion = &v
	}
	if device.HardwareIdentifier != nil {
		v := *device.HardwareIdentifier
		out.HardwareIdentifier = &v
	}
	if device.RemoteControlAddress != nil {
		v := *device.RemoteControlAddress
		out.RemoteControlAddress = &v
	}
	if device.DevicePaired != nil {
		v := *device.DevicePaired
		out.DevicePaired = &v
	}
	if device.ReceptionStrength != nil {
		v := *device.ReceptionStrength
		out.ReceptionStrength = &v
	}
	if device.ZoneAssignment != nil {
		v := *device.ZoneAssignment
		out.ZoneAssignment = &v
	}
	if device.RoomTemperatureC != nil {
		v := *device.RoomTemperatureC
		out.RoomTemperatureC = &v
	}
	if device.RoomHumidityPct != nil {
		v := *device.RoomHumidityPct
		out.RoomHumidityPct = &v
	}
	return out
}

func cloneSolarStatus(status *SolarStatus) *SolarStatus {
	if status == nil {
		return nil
	}
	out := *status
	if status.CollectorTemperatureC != nil {
		v := *status.CollectorTemperatureC
		out.CollectorTemperatureC = &v
	}
	if status.ReturnTemperatureC != nil {
		v := *status.ReturnTemperatureC
		out.ReturnTemperatureC = &v
	}
	if status.PumpActive != nil {
		v := *status.PumpActive
		out.PumpActive = &v
	}
	if status.CurrentYield != nil {
		v := *status.CurrentYield
		out.CurrentYield = &v
	}
	if status.PumpHours != nil {
		v := *status.PumpHours
		out.PumpHours = &v
	}
	if status.SolarEnabled != nil {
		v := *status.SolarEnabled
		out.SolarEnabled = &v
	}
	if status.FunctionMode != nil {
		v := *status.FunctionMode
		out.FunctionMode = &v
	}
	return &out
}

func cloneCylinderStatus(status CylinderStatus) CylinderStatus {
	out := status
	if status.TemperatureC != nil {
		v := *status.TemperatureC
		out.TemperatureC = &v
	}
	if status.MaxSetpointC != nil {
		v := *status.MaxSetpointC
		out.MaxSetpointC = &v
	}
	if status.ChargeHysteresisC != nil {
		v := *status.ChargeHysteresisC
		out.ChargeHysteresisC = &v
	}
	if status.ChargeOffsetC != nil {
		v := *status.ChargeOffsetC
		out.ChargeOffsetC = &v
	}
	return out
}

func cloneCylinderStatuses(cylinders []CylinderStatus) []CylinderStatus {
	if cylinders == nil {
		return nil
	}
	out := make([]CylinderStatus, len(cylinders))
	for i := range cylinders {
		out[i] = cloneCylinderStatus(cylinders[i])
	}
	return out
}

func equalRadioDevices(left []RadioDevice, right []RadioDevice) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !equalRadioDevice(left[i], right[i]) {
			return false
		}
	}
	return true
}

func equalRadioDevice(left RadioDevice, right RadioDevice) bool {
	return left.Group == right.Group &&
		left.Instance == right.Instance &&
		left.SlotMode == right.SlotMode &&
		equalBoolPointer(left.DeviceConnected, right.DeviceConnected) &&
		equalIntPointer(left.DeviceClassAddress, right.DeviceClassAddress) &&
		left.DeviceModel == right.DeviceModel &&
		equalStringPointer(left.FirmwareVersion, right.FirmwareVersion) &&
		equalIntPointer(left.HardwareIdentifier, right.HardwareIdentifier) &&
		equalIntPointer(left.RemoteControlAddress, right.RemoteControlAddress) &&
		equalBoolPointer(left.DevicePaired, right.DevicePaired) &&
		equalIntPointer(left.ReceptionStrength, right.ReceptionStrength) &&
		equalIntPointer(left.ZoneAssignment, right.ZoneAssignment) &&
		equalFloat64Pointer(left.RoomTemperatureC, right.RoomTemperatureC) &&
		equalFloat64Pointer(left.RoomHumidityPct, right.RoomHumidityPct)
}

func equalCircuitStatuses(left []CircuitStatus, right []CircuitStatus) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !equalCircuitStatus(left[i], right[i]) {
			return false
		}
	}
	return true
}

func equalCircuitStatus(left CircuitStatus, right CircuitStatus) bool {
	if left.Index != right.Index ||
		left.CircuitType != right.CircuitType ||
		left.HasMixer != right.HasMixer {
		return false
	}
	if !equalCircuitState(left.State, right.State) {
		return false
	}
	if !equalCircuitConfig(left.Config, right.Config) {
		return false
	}
	return equalManagingDevice(left.ManagingDevice, right.ManagingDevice)
}

func equalManagingDevice(left ManagingDevice, right ManagingDevice) bool {
	return left.Role == right.Role &&
		equalStringPointer(left.DeviceID, right.DeviceID) &&
		equalIntPointer(left.Address, right.Address)
}

func equalCircuitState(left CircuitState, right CircuitState) bool {
	if !equalBoolPointer(left.PumpActive, right.PumpActive) ||
		!equalFloat64Pointer(left.MixerPositionPct, right.MixerPositionPct) ||
		!equalFloat64Pointer(left.FlowTemperatureC, right.FlowTemperatureC) ||
		!equalFloat64Pointer(left.FlowSetpointC, right.FlowSetpointC) ||
		!equalFloat64Pointer(left.CalcFlowTempC, right.CalcFlowTempC) ||
		left.CircuitState != right.CircuitState ||
		!equalFloat64Pointer(left.Humidity, right.Humidity) ||
		!equalFloat64Pointer(left.DewPoint, right.DewPoint) ||
		!equalFloat64Pointer(left.PumpHours, right.PumpHours) ||
		!equalIntPointer(left.PumpStarts, right.PumpStarts) {
		return false
	}
	return true
}

func equalCircuitConfig(left CircuitConfig, right CircuitConfig) bool {
	if !equalFloat64Pointer(left.HeatingCurve, right.HeatingCurve) ||
		!equalFloat64Pointer(left.FlowTempMaxC, right.FlowTempMaxC) ||
		!equalFloat64Pointer(left.FlowTempMinC, right.FlowTempMinC) ||
		!equalFloat64Pointer(left.SummerLimitC, right.SummerLimitC) ||
		!equalIntPointer(left.SpecialFunctionMode, right.SpecialFunctionMode) ||
		left.RoomTempControl != right.RoomTempControl ||
		!equalBoolPointer(left.CoolingEnabled, right.CoolingEnabled) {
		return false
	}
	return true
}

func equalFloat64Pointer(left *float64, right *float64) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func equalBoolPointer(left *bool, right *bool) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func equalIntPointer(left *int, right *int) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func equalStringPointer(left *string, right *string) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

var _ SemanticProvider = (*LiveSemanticProvider)(nil)
