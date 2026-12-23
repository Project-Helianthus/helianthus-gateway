package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/eebusadmin"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	primaryHeatingDriverID                         = "ebus.primary"
	managedGrowattCANID    runtimecontrol.DriverID = "growatt.bms.can"
	managedGrowattPCSID    runtimecontrol.DriverID = "growatt.bms.pcs.can"
	managedGrowattLINKID   runtimecontrol.DriverID = "growatt.bms.link.can"
	managedSunSpecID       runtimecontrol.DriverID = "modbus.sunspec"
	managedGrowattID       runtimecontrol.DriverID = "growatt.bms.rs485"
	managedEEBusID         runtimecontrol.DriverID = "eebus.primary"
)

type managedSidecars struct {
	registry      *runtimecontrol.Registry
	entries       []*managedSidecar
	primary       *ebusDriverRuntime
	hostInstances []gatewayHostInstance
	// endpoints names the configured TCP records of the host.
	endpoints []runtimecontrol.DriverID
	// late names the host records whose failed start is retried.
	late []runtimecontrol.DriverID
}

type managedSidecar struct {
	descriptor runtimecontrol.Descriptor
	runtime    *managedSidecarRuntime
	manager    *drivermanager.Manager
	withheld   error
	// retry is the service retry policy of this sidecar's START. The manager
	// retry budget stays zero, so the service is its only retry owner.
	retry    runtimecontrol.RetryPolicy
	mu       sync.Mutex
	key      runtimecontrol.LifecycleCorrelation
	retired  map[runtimecontrol.LifecycleCorrelation]bool
	started  chan struct{}
	startErr error
}

// eebusManagedStartRetry restores the startup window of the earlier eeBUS
// lifecycle for eebus.primary: three start attempts, five seconds apart. The
// other sidecars keep the service policy and non-retryable start errors.
var eebusManagedStartRetry = runtimecontrol.RetryPolicy{MaxAttempts: eebusStartupMaxAttempts, Delay: eebusStartupBackoff}

// This seam replaces only inert adapters, before any descriptor is registered.
var gatewayManagedSidecarDescriptorsFor = func(d []runtimecontrol.Descriptor) []runtimecontrol.Descriptor { return d }

func sidecarNativeContract(owner, contract string) runtimecontrol.NativeContractRef {
	ref := runtimecontrol.NativeContractRef{Owner: owner, Contract: contract, Version: "devel"}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == owner && dep.Replace == nil && exactModuleVersion(dep.Version) {
				ref.Version = dep.Version
				break
			}
		}
	}
	return ref
}

// profileDriver is a driver that the build profile adds to the host, with the
// instance its options describe.
type profileDriver struct {
	factory  driver.Factory
	instance gatewayHostInstance
}

func prepareManagedSidecars(ctx context.Context, cfg ebusgateway.Config, hub *semhub.Hub, guid string, contributions *gatewayPortalCatalogContributions, portalConfig *gatewayPortalConfigRuntime) *managedSidecars {
	descriptor := func(id runtimecontrol.DriverID, enabled bool, source runtimecontrol.SourceID, native runtimecontrol.NativeContractRef, adapter runtimecontrol.LifecycleAdapter) runtimecontrol.Descriptor {
		disposition := runtimecontrol.DispositionDisabled
		if enabled {
			disposition = runtimecontrol.DispositionEnabled
		}
		return runtimecontrol.Descriptor{Format: runtimecontrol.DescriptorFormatV1, DriverID: id, Direction: runtimecontrol.DirectionSouthbound, Disposition: disposition, NativeContract: native, Sources: []runtimecontrol.SourceID{source}, Adapter: adapter}
	}
	source := func(id runtimecontrol.DriverID) runtimecontrol.SourceID {
		if guid == "" {
			return runtimecontrol.SourceID(id)
		}
		return runtimecontrol.SourceID(string(id) + ":" + guid)
	}
	composed := composeModbusHost(cfg.ModbusTCPConfig, declaredHostInstances(flag.CommandLine), portalConfig.configure)
	native := sidecarNativeContract("github.com/Project-Helianthus/helianthus-modbusreg", "HostInstances")
	unavailable := runtimecontrol.NewAdapter(func(context.Context, runtimecontrol.Construction) (drivermanager.Runtime, error) {
		return nil, drivermanager.ErrUnavailable
	})
	// A driver that is not enabled stays listed as disabled.
	listed := make([]runtimecontrol.Descriptor, 0, len(composed.disabled)+1)
	for _, id := range composed.disabled {
		listed = append(listed, descriptor(id, false, source(id), native, unavailable))
	}
	composed.disabled = nil
	descriptors := gatewayManagedSidecarDescriptorsFor(append(listed, managedEEBusDescriptor(cfg, source(managedEEBusID))))
	// Snapshot host enablement before the portal record narrows eligibility.
	hostInstances := hostInstancesFromDescriptors(descriptors)
	primaryApplication := portalConfig.application(primaryHeatingDriverID, true)
	if heatingFactory() != nil && activeHeatingConnection == nil {
		_, _ = portalConfig.configure(primaryHeatingDriverID, true)
	}
	if heatingFactory() != nil && (!primaryApplication.withheld || activeHeatingConnection == nil) {
		instance := heatingHostInstance(cfg, primaryApplication.enabled && !primaryApplication.withheld)
		instance.withheld = primaryApplication.withheld
		hostInstances = append(hostInstances, instance)
	}
	instancesForHost, refused := configuredFieldbusInstances(fieldbusConfigFrom(cfg), declaredFieldbusInstances(flag.CommandLine)...)
	hostInstances = append(hostInstances, instancesForHost...)
	declarations := slices.Concat(composed.instances, composed.declared)
	if profile := activeProfileDriver; profile != nil {
		declarations = append(declarations, profile.instance)
	}
	planned, hostRefused := configuredHostInstances(declarations, hostInstances)
	hostInstances = append(hostInstances, planned...)
	hostRefused = append(composed.refused, composed.narrowed(hostRefused)...)
	fieldbusRefusals := len(refused)
	refusalReasons := make(map[runtimecontrol.DriverID]string, len(hostRefused))
	for _, refusal := range hostRefused {
		refused = append(refused, refusal.id)
		refusalReasons[refusal.id] = refusal.reason
	}
	// An accepted Portal selection narrows configured eligibility before any
	// registration or construction. A driver withheld by a record that did not
	// load stays registered with a failing executor and is never constructed.
	portalWithheld := make(map[runtimecontrol.DriverID]error, len(descriptors))
	for i := range descriptors {
		enabled, withheld := portalConfig.configure(descriptors[i].DriverID, descriptors[i].Disposition == runtimecontrol.DispositionEnabled)
		if !enabled && descriptors[i].Disposition == runtimecontrol.DispositionEnabled {
			descriptors[i].Disposition = runtimecontrol.DispositionDisabled
		}
		portalWithheld[descriptors[i].DriverID] = withheld
	}
	refusals := make(map[runtimecontrol.DriverID]error, len(refused))
	for i, id := range refused {
		if _, exists := refusals[id]; exists {
			continue
		}
		failure := &managedSidecarStartError{reason: drivermanager.ReasonConfigInvalid, cause: refusalReasons[id]}
		refusals[id] = failure
		if failure.cause == "" {
			log.Printf("driver configuration refused driver=%s reason=%s", id, failure.reason)
		} else {
			log.Printf("driver configuration refused driver=%s reason=%s cause=%q", id, failure.reason, failure.cause)
		}
		adapter := runtimecontrol.NewAdapter(func(context.Context, runtimecontrol.Construction) (drivermanager.Runtime, error) {
			return nil, failure
		})
		contract := "FieldbusConfig"
		if i >= fieldbusRefusals {
			contract = "HostInstances"
		}
		native := sidecarNativeContract("github.com/Project-Helianthus/helianthus-gateway", contract)
		descriptors = append(descriptors, descriptor(id, true, source(id), native, adapter))
	}
	// So does a record the Portal selection turned off before the host got it.
	for _, id := range composed.disabled {
		descriptors = append(descriptors, descriptor(id, false, source(id), native, unavailable))
	}
	publishHostPortalDescriptors(contributions, composed)
	registry := runtimecontrol.NewRegistry(controlHubOwnership{hub: hub})
	result := &managedSidecars{registry: registry, hostInstances: hostInstances}
	for _, instance := range hostInstances {
		if !instance.Enabled || !slices.ContainsFunc(composed.instances, func(record gatewayHostInstance) bool { return record.statusID == instance.statusID }) {
			continue
		}
		if slices.Contains(composed.endpoints, instance.statusID) {
			result.endpoints = append(result.endpoints, instance.statusID)
		}
		if instance.statusID != managedChargerID {
			result.late = append(result.late, instance.statusID)
		}
	}
	// Register fixed identities before the refused ones. A refusal withholds
	// only its driver; no factory runs during registration.
	if primarySource, err := ebusPrimarySourceID(guid); err == nil {
		if native, err := readEBusPrimaryNativeContract(); err == nil {
			if primary, err := newEBusPrimaryDescriptor(native, primarySource, runtimecontrol.NewAdapter(func(context.Context, runtimecontrol.Construction) (*ebusDriverRuntime, error) {
				if result.primary == nil {
					return nil, drivermanager.ErrUnavailable
				}
				return result.primary, nil
			})); err == nil {
				if heatingFactory() == nil || activeHeatingConnection != nil {
					result.hostInstances = append(result.hostInstances, hostInstancesFromDescriptors([]runtimecontrol.Descriptor{primary})...)
				}
				// The accepted selection is part of the frozen registration.
				if !primaryApplication.enabled {
					primary.Disposition = runtimecontrol.DispositionDisabled
				}
				_ = registry.Register(primary)
			}
		}
	}
	registrationErrors := make(map[runtimecontrol.DriverID]error)
	for _, id := range []runtimecontrol.DriverID{managedEEBusID, managedGrowattCANID, managedGrowattPCSID, managedGrowattLINKID, managedGrowattID, managedSunSpecID} {
		for _, d := range descriptors {
			if d.DriverID == id {
				registrationErrors[id] = registry.Register(d)
			}
		}
	}
	for _, d := range descriptors {
		if _, registered := registrationErrors[d.DriverID]; !registered && refusals[d.DriverID] != nil {
			registrationErrors[d.DriverID] = registry.Register(d)
		}
		withheld := registrationErrors[d.DriverID]
		if refusal := refusals[d.DriverID]; refusal != nil {
			withheld = refusal
		}
		if portal := portalWithheld[d.DriverID]; portal != nil {
			withheld = errors.Join(withheld, portal)
		}
		sidecar := &managedSidecar{descriptor: d, withheld: withheld}
		if d.DriverID == managedEEBusID {
			sidecar.retry = eebusManagedStartRetry
		}
		result.entries = append(result.entries, sidecar)
		if sidecar.withheld != nil || d.Disposition != runtimecontrol.DispositionEnabled {
			continue
		}
		binding, err := registry.Binding(d.DriverID)
		if err != nil {
			sidecar.withheld = err
			continue
		}
		native, err := binding.Adapter.Construct(ctx, binding.Construction)
		if err != nil {
			sidecar.withheld = err
			continue
		}
		sidecar.runtime = &managedSidecarRuntime{Runtime: native}
	}
	return result
}

// publishHostPortalDescriptors admits the Portal descriptor of each configured
// record. The rows themselves come from the host cut. The photovoltaic panel
// belongs to the single-endpoint slot; a Huawei instance contributes its own
// diagnostics.
func publishHostPortalDescriptors(contributions *gatewayPortalCatalogContributions, composed modbusHostComposition) {
	if contributions == nil {
		return
	}
	for _, record := range composed.instances {
		if !record.Enabled || record.withheld {
			continue
		}
		var manifest contributionv1.Manifest
		switch {
		case record.statusID == managedSunSpecID:
			manifest = gatewayPortalPVDescriptor()
		case record.statusID == managedGrowattID:
			manifest = gatewayPortalStorageDescriptor()
		case record.statusID == managedChargerID:
			manifest = gatewayPortalEVSEDescriptor()
		case slices.Contains(composed.huawei, record.statusID):
			manifest = gatewayPortalHuaweiDescriptor(string(record.statusID))
		default:
			continue
		}
		id := manifest.Contributor.DriverID
		if _, err := startGatewayPortalContributionLifecycle(contributions, contributionv1.DriverGeneration{DriverID: id, Generation: 1}, []contributionv1.Manifest{manifest}); err != nil {
			log.Printf("portal descriptor not admitted driver=%s: %v", id, err)
		}
	}
}

// portalWithheld names the sidecars withheld because the Portal record did
// not load.
func (sidecars *managedSidecars) portalWithheld() map[runtimecontrol.DriverID]error {
	if sidecars == nil {
		return nil
	}
	withheld := make(map[runtimecontrol.DriverID]error)
	for _, s := range sidecars.entries {
		if errors.Is(s.withheld, errPortalConfigWithheld) {
			withheld[s.descriptor.DriverID] = s.withheld
		}
	}
	return withheld
}

// lateStarts names the host records whose failed start is retried: an endpoint
// that comes up after the gateway is still reached.
func (sidecars *managedSidecars) lateStarts() []runtimecontrol.DriverID {
	if sidecars == nil {
		return nil
	}
	return sidecars.late
}

func (sidecars *managedSidecars) driverConfigs() []drivermanager.DriverConfig {
	var configs []drivermanager.DriverConfig
	for _, s := range sidecars.entries {
		if s.runtime == nil {
			continue
		}
		capabilities := []drivermanager.Capability{drivermanager.CapabilityRead, drivermanager.CapabilityRawEvidence, drivermanager.CapabilitySemanticProjection}
		configs = append(configs, drivermanager.DriverConfig{ID: string(s.descriptor.DriverID), Enabled: true, Runtime: s.runtime,
			Capabilities:  capabilities,
			ClassifyError: s.classifyStartFailure,
			Retry:         drivermanager.RetryPolicy{Budget: 0},
		})
	}
	return configs
}

// classifyStartFailure is the manager classifier of one failed sidecar
// attempt. It runs once per failed attempt that is still current, so it owns
// the single operator log line of that failure.
func (s *managedSidecar) classifyStartFailure(err error) drivermanager.Failure {
	if s.descriptor.DriverID == managedEEBusID {
		return classifyManagedEEBusStartFailure(err)
	}
	return drivermanager.Failure{Reason: drivermanager.Reason{Code: drivermanager.ReasonProviderUnavailable}}
}

// classifyManagedEEBusStartFailure logs one sanitized line for a failed
// eeBUS start: the stage and the closed categories only, never native error
// text, identities, addresses or paths. A configuration category is
// reported to the lifecycle as CONFIG_INVALID, every other category as
// PROVIDER_UNAVAILABLE.
func classifyManagedEEBusStartFailure(err error) drivermanager.Failure {
	stage, reason, operatorReason := "lifecycle", eebusadmin.EEBusDegradedReasonUnknownStartupFailure, eebusadmin.EEBusDegradedReason("")
	var failure *eebusManagedStartError
	if errors.As(err, &failure) {
		stage, reason, operatorReason = string(failure.stage), failure.reason, failure.operatorReason
	}
	line := "eeBUS runtime unavailable; continuing without eeBUS stage=" + stage + " reason=" + string(reason)
	if operatorReason != "" {
		line += " operator_reason=" + string(operatorReason)
	}
	log.Print(line)
	if reason == eebusadmin.EEBusDegradedReasonConfigurationInvalid {
		return drivermanager.Failure{Reason: drivermanager.Reason{Code: drivermanager.ReasonConfigInvalid}}
	}
	return drivermanager.Failure{Reason: drivermanager.Reason{Code: drivermanager.ReasonProviderUnavailable}}
}

// managedSidecarStartError is the closed executor failure of a sidecar START
// whose manager attempt did not reach RUNNING. It carries the manager's
// categorical reason, never native error text, so the control service
// reports that reason rather than INTERNAL_ERROR. cause is the reason a driver
// gave when it refused the configuration. It is retryable only for a
// sidecar with a service retry policy and a failed, unquarantined attempt;
// the service decides how many attempts remain.
type managedSidecarStartError struct {
	reason    drivermanager.ReasonCode
	cause     string
	retryable bool
}

func (e *managedSidecarStartError) Error() string {
	if e.cause != "" {
		return drivermanager.ErrUnavailable.Error() + " (" + string(e.reason) + "): " + e.cause
	}
	return drivermanager.ErrUnavailable.Error() + " (" + string(e.reason) + ")"
}
func (e *managedSidecarStartError) Unwrap() error                        { return drivermanager.ErrUnavailable }
func (e *managedSidecarStartError) ReasonCode() drivermanager.ReasonCode { return e.reason }
func (e *managedSidecarStartError) Retryable() bool                      { return e.retryable }

func (sidecars *managedSidecars) bind(manager *drivermanager.Manager, primary *ebusDriverRuntime) {
	if sidecars == nil {
		return
	}
	sidecars.primary = primary
	for _, s := range sidecars.entries {
		s.manager = manager
	}
}

func (sidecars *managedSidecars) serviceConfigs() ([]runtimestate.ControlDriverConfig, []runtimecontrol.DriverConfig) {
	var store []runtimestate.ControlDriverConfig
	var service []runtimecontrol.DriverConfig
	if sidecars != nil {
		for _, s := range sidecars.entries {
			store = append(store, runtimestate.ControlDriverConfig{DriverID: string(s.descriptor.DriverID), Enabled: s.descriptor.Disposition == runtimecontrol.DispositionEnabled})
			service = append(service, runtimecontrol.DriverConfig{DriverID: s.descriptor.DriverID, Executor: s, Retry: s.retry})
		}
	}
	return store, service
}

func (s *managedSidecar) normalize(c runtimecontrol.LifecycleCorrelation) (runtimecontrol.LifecycleCorrelation, error) {
	if len(s.descriptor.Sources) != 1 {
		return c, errEBusControlForeign
	}
	if c.SourceID == "" {
		c.SourceID = s.descriptor.Sources[0]
	}
	if c.DriverID != s.descriptor.DriverID || c.SourceID != s.descriptor.Sources[0] || semhub.ValidateOpaque(string(c.Epoch)) != nil || c.Generation == 0 {
		return c, errEBusControlForeign
	}
	return c, nil
}

// sidecarGenerationKey excludes the decision slot sequence: STOP and RESTART
// withdraw the admitted generation using their own transition sequence.
func sidecarGenerationKey(c runtimecontrol.LifecycleCorrelation) runtimecontrol.LifecycleCorrelation {
	c.Sequence = 0
	return c
}

// supersedesFailedLocked reports whether c succeeds a START that completed
// with a failure: a later generation of its epoch, or the epoch of a later
// lifecycle decision (a RESTART).
// The failed native attempt must be retired before binding the successor.
// Callers hold s.mu.
func (s *managedSidecar) supersedesFailedLocked(c runtimecontrol.LifecycleCorrelation) bool {
	if s.started == nil || s.startErr == nil {
		return false
	}
	select {
	case <-s.started:
	default:
		return false
	}
	if c.DriverID != s.key.DriverID || c.SourceID != s.key.SourceID {
		return false
	}
	if c.Epoch == s.key.Epoch {
		return c.Generation > s.key.Generation
	}
	return c.Sequence > s.key.Sequence
}

func (s *managedSidecar) Start(ctx context.Context, correlation runtimecontrol.LifecycleCorrelation) error {
	if s.withheld != nil {
		return s.withheld
	}
	if s.runtime == nil || s.manager == nil {
		return drivermanager.ErrUnavailable
	}
	c, err := s.normalize(correlation)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.retired[sidecarGenerationKey(c)] {
		s.mu.Unlock()
		return errEBusControlStale
	}
	if s.started != nil && s.key != c {
		// A retry within the failed epoch keeps its decision's sequence.
		if (c.Epoch == s.key.Epoch && c.Sequence != s.key.Sequence) || !s.supersedesFailedLocked(c) {
			s.mu.Unlock()
			return errEBusControlStale
		}
		// Failed startup can retain a native attempt even when no endpoint
		// opened. Join its retirement before BindLifecycle changes identity;
		// keep the predecessor recorded if cleanup cannot be proven.
		if err := s.runtime.Stop(ctx); err != nil || s.runtime.SafetyQuarantined() {
			s.mu.Unlock()
			return &managedSidecarStartError{reason: drivermanager.ReasonCloseUnconfirmed}
		}
		if s.retired == nil {
			s.retired = make(map[runtimecontrol.LifecycleCorrelation]bool)
		}
		s.retired[sidecarGenerationKey(s.key)] = true
		s.started = nil
	}
	if s.started != nil {
		done := s.started
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
		s.mu.Lock()
		err := s.startErr
		s.mu.Unlock()
		return err
	}
	s.key = c
	s.started = make(chan struct{})
	done := s.started
	s.mu.Unlock()
	if binder, ok := s.runtime.Runtime.(interface {
		BindLifecycle(runtimecontrol.LifecycleCorrelation) error
	}); ok {
		err = binder.BindLifecycle(c)
	}
	if err == nil {
		err = s.manager.Start(ctx, string(s.descriptor.DriverID))
	}
	if err == nil {
		snapshot, _ := s.manager.Snapshot(string(s.descriptor.DriverID))
		if snapshot.ObservedState != drivermanager.ObservedRunning {
			err = &managedSidecarStartError{reason: snapshot.Reason.Code,
				retryable: s.retry.MaxAttempts > 1 && snapshot.ObservedState == drivermanager.ObservedFailed && !snapshot.SafetyQuarantined}
		}
	}
	s.mu.Lock()
	s.startErr = err
	close(done)
	s.mu.Unlock()
	return err
}

func (s *managedSidecar) Stop(ctx context.Context, correlation runtimecontrol.LifecycleCorrelation) runtimecontrol.StopOutcome {
	c, err := s.normalize(correlation)
	if err != nil {
		return runtimecontrol.StopOutcome{}
	}
	s.mu.Lock()
	if s.retired[sidecarGenerationKey(c)] {
		s.mu.Unlock()
		return runtimecontrol.StopOutcome{NativeClosed: true, SemanticCleaned: true}
	}
	successor := false
	if s.started != nil && sidecarGenerationKey(s.key) != sidecarGenerationKey(c) {
		if !s.supersedesFailedLocked(c) {
			s.mu.Unlock()
			return runtimecontrol.StopOutcome{}
		}
		successor = true
	}
	failedKey := s.key
	done := s.started
	s.mu.Unlock()
	if s.runtime == nil {
		return runtimecontrol.StopOutcome{NativeClosed: true, SemanticCleaned: true}
	}
	report, err := s.manager.StopWithReport(ctx, string(s.descriptor.DriverID))
	closed := err == nil && report.Class.Proven()
	if closed {
		if done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return runtimecontrol.StopOutcome{}
			}
		}
		s.mu.Lock()
		if sidecarGenerationKey(s.key) == sidecarGenerationKey(c) || s.started == nil || (successor && s.key == failedKey) {
			if s.retired == nil {
				s.retired = make(map[runtimecontrol.LifecycleCorrelation]bool)
			}
			s.retired[sidecarGenerationKey(c)] = true
			if successor {
				s.retired[sidecarGenerationKey(failedKey)] = true
			}
			s.started = nil
		}
		s.mu.Unlock()
	}
	return runtimecontrol.StopOutcome{NativeClosed: closed, SemanticCleaned: closed}
}

// Leases cover the entire shell call. Withdrawal prevents new leases without
// waiting; Stop joins admitted calls before allowing the native owner to close.
type managedSidecarRuntime struct {
	stopErr error // protected by mu; preserves the latest native close cause for process shutdown
	drivermanager.Runtime
	mu      sync.Mutex
	current *managedSidecarLease
	active  atomic.Pointer[managedSidecarLease]
}

type managedSidecarLease struct {
	fenced         atomic.Bool
	mu             sync.Mutex
	readers        int
	drained        chan struct{}
	cancel         context.CancelFunc
	worker         *eebusPromotedSemanticProvider
	adminHandler   http.Handler
	adminAvailable bool
}

func (runtime *managedSidecarRuntime) BindCorrelation(c drivermanager.Correlation) {
	if binder, ok := runtime.Runtime.(interface {
		BindCorrelation(drivermanager.Correlation)
	}); ok {
		binder.BindCorrelation(c)
	}
}

func (lease *managedSidecarLease) fence() {
	lease.fenced.Store(true)
	lease.cancel()
}

func (runtime *managedSidecarRuntime) Start(ctx context.Context) (uint64, error) {
	runtime.mu.Lock()
	previous := runtime.current
	runtime.mu.Unlock()
	if previous != nil {
		return 0, drivermanager.ErrUnavailable
	}
	generation, err := runtime.Runtime.Start(ctx)
	if err != nil {
		return 0, err
	}
	workCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	lease := &managedSidecarLease{cancel: cancel}
	if setup, ok := runtime.Runtime.(interface {
		prepareManagedLease(context.Context, uint64, *managedSidecarLease) error
	}); ok {
		if err := setup.prepareManagedLease(workCtx, generation, lease); err != nil {
			cancel()
			return 0, errors.Join(err, runtime.Runtime.Stop(ctx))
		}
	}
	runtime.mu.Lock()
	runtime.current = lease
	runtime.active.Store(lease)
	runtime.mu.Unlock()
	return generation, nil
}

func (runtime *managedSidecarRuntime) FenceWithdrawal() {
	if lease := runtime.active.Load(); lease != nil {
		lease.fence()
	}
	if fencer, ok := runtime.Runtime.(interface{ FenceWithdrawal() }); ok {
		fencer.FenceWithdrawal()
	}
}

func (runtime *managedSidecarRuntime) Stop(ctx context.Context) (result error) {
	defer func() {
		runtime.mu.Lock()
		runtime.stopErr = result
		runtime.mu.Unlock()
	}()
	runtime.FenceWithdrawal()
	runtime.mu.Lock()
	lease := runtime.current
	runtime.mu.Unlock()
	if lease != nil {
		lease.mu.Lock()
		if lease.drained == nil {
			lease.drained = make(chan struct{})
			if lease.readers == 0 {
				close(lease.drained)
			}
		}
		drained := lease.drained
		lease.mu.Unlock()
		select {
		case <-drained:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := lease.worker.Close(ctx); err != nil {
			return err
		}
	}
	if err := runtime.Runtime.Stop(ctx); err != nil {
		return err
	}
	runtime.mu.Lock()
	if runtime.current == lease {
		runtime.current = nil
		runtime.active.Store(nil)
	}
	runtime.mu.Unlock()
	return nil
}
func (runtime *managedSidecarRuntime) Replace(ctx context.Context) (uint64, error) {
	if err := runtime.Stop(ctx); err != nil {
		return 0, err
	}
	return runtime.Start(ctx)
}

func (s *managedSidecar) with(ctx context.Context, callback func(drivermanager.Runtime) error) error {
	if s == nil || s.runtime == nil || s.manager == nil {
		return drivermanager.ErrUnavailable
	}
	lease := s.runtime.active.Load()
	if lease == nil {
		return drivermanager.ErrUnavailable
	}
	lease.mu.Lock()
	if lease.fenced.Load() || ctx.Err() != nil {
		lease.mu.Unlock()
		return drivermanager.ErrUnavailable
	}
	lease.readers++
	lease.mu.Unlock()
	defer func() {
		lease.mu.Lock()
		lease.readers--
		if lease.readers == 0 && lease.drained != nil {
			close(lease.drained)
		}
		lease.mu.Unlock()
	}()
	snapshot, ok := s.manager.Snapshot(string(s.descriptor.DriverID))
	if !ok || snapshot.ObservedState != drivermanager.ObservedRunning || snapshot.Generation != s.runtime.Generation() || lease.fenced.Load() {
		return drivermanager.ErrUnavailable
	}
	return callback(s.runtime.Runtime)
}

type managedSidecarBindings struct {
	sidecars *managedSidecars
	// host serves the instances formed from the host records.
	host *gatewayHost
}

func (b *managedSidecarBindings) hostTree() *tree.Tree {
	if b == nil || b.host == nil || b.host.site == nil {
		return nil
	}
	return b.host.site.Tree()
}

func (b *managedSidecarBindings) entry(id runtimecontrol.DriverID) *managedSidecar {
	if b != nil && b.sidecars != nil {
		for _, s := range b.sidecars.entries {
			if s.descriptor.DriverID == id {
				return s
			}
		}
	}
	return nil
}

// managedInstanceAsset is the asset the host stamps on a Modbus instance.
func managedInstanceAsset(id runtimecontrol.DriverID) semreg.AssetID {
	return gatewayInstanceAsset(driver.DriverKind(managedHostKind()), driver.InstanceKey(id))
}

// nativeRead calls one native read of a Modbus instance and decodes its
// answer. A read that ran and failed returns the driver's own text.
func (b *managedSidecarBindings) nativeRead(ctx context.Context, id runtimecontrol.DriverID, method string, input, out any) error {
	arg, err := json.Marshal(input)
	if err != nil {
		return err
	}
	graph := b.hostTree()
	cut, err := captureHookTree(ctx, graph)
	if err != nil {
		return errors.Join(errModbusHostReadUnavailable, err)
	}
	node, err := tree.ParseNodePath("/" + string(cut.InstallationRoot().ID))
	_ = cut.Close()
	if err != nil {
		return err
	}
	kind := managedHostKind()
	node.Driver, node.Instance = driver.DriverKind(kind), driver.InstanceKey(id)
	outcome, err := gatewaySetupSurface{tree: graph}.Dispatch(ctx, driver.MemberKey{
		Namespace: driver.NamespaceID(kind), Instance: node.Instance, Node: driver.NodeID(node.NodeID()), Local: driver.MemberID(method),
	}, arg)
	if err != nil {
		return errors.Join(errModbusHostReadUnavailable, err)
	}
	if outcome.Error != "" {
		return errors.New(outcome.Error)
	}
	return json.Unmarshal(outcome.Native, out)
}

// hostModbusMCPProvider backs the Modbus tools of the MCP server with the host.
// The semantic reads return the host publication; every other read calls the
// native method of the instance that owns the connection.
type hostModbusMCPProvider struct {
	chargerLimitReads
	bindings *managedSidecarBindings
	cfg      ebusgateway.ModbusTCPConfig
}

// hostModbusTCPMCPProvider adds the retained profile tool, which is listed only
// beside the single-endpoint tools.
type hostModbusTCPMCPProvider struct {
	hostModbusMCPProvider
	chargerProfileReads
}

func newHostModbusMCPProvider(bindings *managedSidecarBindings, cfg ebusgateway.ModbusTCPConfig) mcp.ModbusV1Provider {
	provider := hostModbusMCPProvider{chargerLimitReads: chargerLimitReads{bindings}, bindings: bindings, cfg: cfg}
	if provider.ModbusV1CoreAvailable() {
		return hostModbusTCPMCPProvider{provider, chargerProfileReads{bindings: bindings, configured: cfg.TeslaGen3HSC.Enabled}}
	}
	return provider
}

var (
	errModbusHostReadUnavailable = errors.New("the Modbus host instance does not serve this read now")
	errModbusObservationUnknown  = errors.New("profile observation not found")
)

// modbusReadQuotaText is the driver's refusal of a register read beyond its
// quota.
const modbusReadQuotaText = "the register read quota is exhausted"

func (p hostModbusMCPProvider) RawRead(ctx context.Context, request mcp.ModbusRawReadRequest) (mcp.ModbusRawReadResult, error) {
	input := struct {
		UnitID   byte   `json:"unit_id"`
		Function byte   `json:"function"`
		Offset   uint16 `json:"offset"`
		Quantity uint16 `json:"quantity"`
	}(request)
	var result mcp.ModbusRawReadResult
	err := p.bindings.nativeRead(ctx, managedSunSpecID, "read-registers", input, &result)
	if err != nil {
		if err.Error() == modbusReadQuotaText {
			err = mcp.ErrModbusV1ResourceExhausted
		}
		return mcp.ModbusRawReadResult{}, err
	}
	return result, nil
}

func (p hostModbusMCPProvider) ProfileObservation(ctx context.Context, profileID, sampleID string) (mcp.ModbusProfileObservationResult, error) {
	input := struct {
		SampleID string `json:"sample_id"`
	}{sampleID}
	var result mcp.ModbusProfileObservationResult
	if err := p.bindings.nativeRead(ctx, managedSunSpecID, "read-profile-observation", input, &result); err != nil {
		return mcp.ModbusProfileObservationResult{}, err
	}
	if result.ProfileID != profileID || result.SampleID != sampleID {
		return mcp.ModbusProfileObservationResult{}, errModbusObservationUnknown
	}
	return result, nil
}

// SemanticPVCurrent returns the current publication of the instance that holds
// the named observation.
func (p hostModbusMCPProvider) SemanticPVCurrent(ctx context.Context, profileID, sampleID string) (mcp.SemanticPVCurrentResult, error) {
	if _, err := p.ProfileObservation(ctx, profileID, sampleID); err != nil {
		return mcp.SemanticPVCurrentResult{}, err
	}
	at := time.Now()
	current, err := p.current(ctx, hostPVPack, managedSunSpecID, at)
	if err != nil {
		return mcp.SemanticPVCurrentResult{}, err
	}
	return mcp.SemanticPVCurrentResult{Data: current, Evaluated: at.UTC().Format(time.RFC3339Nano)}, nil
}

func (p hostModbusMCPProvider) TeslaGen3EVSESemanticCurrent(ctx context.Context) (any, error) {
	return p.current(ctx, hostEVSEPack, managedChargerID, time.Now())
}

// current is the publication of one instance.
func (p hostModbusMCPProvider) current(ctx context.Context, pack contributionv1.PackRef, id runtimecontrol.DriverID, at time.Time) (hostSemanticCurrent, error) {
	currents, err := hostSemanticCurrents(ctx, p.bindings.hostTree(), pack, at, managedInstanceAsset(id))
	if err != nil {
		return hostSemanticCurrent{}, err
	}
	if len(currents) != 1 {
		return hostSemanticCurrent{}, errHostSemanticUnavailable
	}
	return currents[0], nil
}

// ModbusV1CoreAvailable reports the v1 slot: the single-endpoint tools address
// only that instance.
func (p hostModbusMCPProvider) ModbusV1CoreAvailable() bool {
	return modbusTCPV1SlotConfigured(p.cfg)
}

func (p hostModbusMCPProvider) GrowattStoragePortalAvailable() bool {
	return p.cfg.GrowattBMSRS485.Enabled
}

func (p hostModbusMCPProvider) ModbusV1OptionalToolAvailable(tool string) bool {
	if p.huaweiStatusTool(tool) {
		return true
	}
	switch tool {
	case mcp.GrowattBMSRS485V202StatusGetTool, mcp.SemanticV1GrowattStorageCurrentGetTool:
		return p.cfg.GrowattBMSRS485.Enabled
	case mcp.TeslaGen3EVSECurrentLimitV1GetTool, mcp.SemanticV1EVSECurrentGetTool:
		return p.cfg.TeslaGen3HSC.Enabled
	}
	return false
}

func (b *managedSidecarBindings) observeTransports(ctx context.Context, cfg ebusgateway.Config, store *ebusgateway.BusObservabilityStore) func() {
	watchCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			var changed <-chan struct{}
			if declarations := b.declarations(); declarations != nil {
				_, changed = declarations.watch()
			}
			store.SetTransportRuntimeStatus(modbusRuntimeTransportStatus(cfg.ModbusTCPConfig, b.modbusTCPStarted()))
			select {
			case <-watchCtx.Done():
				return
			case <-changed:
			}
		}
	}()
	for _, s := range b.sidecars.entries {
		if s.descriptor.DriverID != managedEEBusID {
			continue
		}
		wg.Add(1)
		go func(s *managedSidecar) {
			defer wg.Done()
			for {
				_, changed, ok := s.manager.Watch(string(s.descriptor.DriverID))
				store.SetTransportRuntimeStatus(eebusRuntimeTransportStatus(b.eebusLifecycleSnapshot()))
				if !ok {
					return
				}
				select {
				case <-watchCtx.Done():
					return
				case <-changed:
				}
			}
		}(s)
	}
	return func() { cancel(); wg.Wait() }
}

func (b *managedSidecarBindings) declarations() *declaredInstanceSnapshots {
	if b == nil || b.host == nil {
		return nil
	}
	return b.host.declarations
}

// modbusTCPStarted reports whether every configured Modbus TCP record that the
// host received is RUNNING. A refused or disabled record never makes the
// aggregate ready on its own. Status reads perform no endpoint I/O.
func (b *managedSidecarBindings) modbusTCPStarted() bool {
	declarations := b.declarations()
	if declarations == nil || len(b.sidecars.endpoints) == 0 {
		return false
	}
	for _, id := range b.sidecars.endpoints {
		if declarations.status(id, declarations.refs[id], 0).ObservedState != drivermanager.ObservedRunning {
			return false
		}
	}
	return true
}

// semanticMetrics reads only the published host cut; it starts no native work.
func (b *managedSidecarBindings) semanticMetrics(cfg ebusgateway.Config, at time.Time) []ebusgateway.SemanticMetricsDomain {
	var packs []contributionv1.PackRef
	if cfg.ModbusTCPConfig.Enabled {
		packs = append(packs, hostPVPack)
	}
	if cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled {
		packs = append(packs, hostStoragePack)
	}
	if cfg.PrometheusEVSEEnabled {
		packs = append(packs, hostEVSEPack)
	}
	return hostSemanticDomains(context.Background(), b.hostTree(), packs, at)
}

// shutdownError is read after the shared manager has joined its stop calls.
// DriverManager classifies close reports; the shell also retains their causes.
func (sidecars *managedSidecars) shutdownError() error {
	var result error
	for _, s := range sidecars.entries {
		if s.runtime == nil {
			continue
		}
		s.runtime.mu.Lock()
		err := s.runtime.stopErr
		s.runtime.mu.Unlock()
		if err != nil {
			result = errors.Join(result, fmt.Errorf("shutdown %s sidecar: %w", s.descriptor.DriverID, err))
		}
	}
	return result
}

var fieldbusStatusIDs = [...]runtimecontrol.DriverID{
	fieldbusV104: managedGrowattCANID,
	fieldbusPCS:  managedGrowattPCSID,
	fieldbusLINK: managedGrowattLINKID,
}

// managedChargerID names the instance of the charger block.
const managedChargerID runtimecontrol.DriverID = "tesla.gen3.hsc"

var errChargerDisabledWithFields = errors.New("the disabled charger block contains active fields")

type batteryTransportOperand struct {
	SerialPath       string        `json:"serial_path"`
	Baud             uint32        `json:"baud"`
	Parity           string        `json:"parity"`
	StopBits         uint8         `json:"stop_bits"`
	ResponseTimeout  time.Duration `json:"response_timeout"`
	MaxResponseDelay time.Duration `json:"max_response_delay"`
	MaxQuiescence    time.Duration `json:"max_quiescence"`
}

type batteryOptionOperand struct {
	Battery struct {
		UnitID byte `json:"unit_id"`
	} `json:"growatt_bms_rs485"`
}

func batteryHostInstance(cfg ebusgateway.GrowattBMSRS485Config) (gatewayHostInstance, error) {
	var options batteryOptionOperand
	options.Battery.UnitID = cfg.UnitID
	return modbusHostRecord(managedGrowattID, batteryTransportOperand{
		SerialPath: cfg.SerialPath, Baud: cfg.Baud, Parity: cfg.Parity, StopBits: cfg.StopBits,
		ResponseTimeout: cfg.ResponseTimeout, MaxResponseDelay: cfg.MaxResponseDelay, MaxQuiescence: cfg.MaxQuiescence,
	}, options)
}

// chargerHostInstance forms the charger record. The block names the endpoint,
// the node, the build and the two semantic identities. The connection operands
// (serial path, timeouts, polling and operations) come from the declared host
// instance with the same kind and the key tesla.gen3.hsc. A value neither
// place holds stays absent, so the driver names it when it refuses the record.
func chargerHostInstance(cfg ebusgateway.TeslaGen3HSCRetainedConfig, declared *gatewayHostInstance) (gatewayHostInstance, error) {
	transport, options := json.RawMessage(`{}`), json.RawMessage(`{}`)
	if declared != nil {
		transport, options = declared.Transport, declared.Options
	}
	record, err := chargerMembers(options)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	block, err := chargerMembers(record["tesla_gen3_hsc"])
	if err != nil {
		return gatewayHostInstance{}, err
	}
	connection, err := chargerMembers(block["charger"])
	if err != nil {
		return gatewayHostInstance{}, err
	}
	for name, value := range map[string]any{"Endpoint": cfg.EndpointID, "Node": cfg.Node, "Version": cfg.Profile} {
		if connection[name], err = json.Marshal(value); err != nil {
			return gatewayHostInstance{}, err
		}
	}
	if block["charger"], err = json.Marshal(connection); err != nil {
		return gatewayHostInstance{}, err
	}
	for name, value := range map[string]string{"evse": cfg.EVSEID, "connector": cfg.ConnectorID} {
		if block[name], err = json.Marshal(value); err != nil {
			return gatewayHostInstance{}, err
		}
	}
	if record["tesla_gen3_hsc"], err = json.Marshal(block); err != nil {
		return gatewayHostInstance{}, err
	}
	return modbusHostRecord(managedChargerID, json.RawMessage(bytes.Clone(transport)), record)
}

// narrowed drops the refusals of records that the Portal record deselected:
// those drivers are listed as disabled, not as failed.
func (c *modbusHostComposition) narrowed(refused []refusedHostInstance) []refusedHostInstance {
	kept := refused[:0]
	for _, refusal := range refused {
		if slices.ContainsFunc(c.instances, func(record gatewayHostInstance) bool {
			return record.statusID == refusal.id && !record.Enabled && !record.withheld
		}) {
			c.disabled = append(c.disabled, refusal.id)
			continue
		}
		kept = append(kept, refusal)
	}
	return kept
}

func chargerMembers(raw json.RawMessage) (map[string]json.RawMessage, error) {
	members := map[string]json.RawMessage{}
	if len(raw) == 0 {
		return members, nil
	}
	if err := json.Unmarshal(raw, &members); err != nil || members == nil {
		return nil, errors.New("the declared charger options are not an object")
	}
	return members, nil
}

// modbusHostComposition is the part of the host configuration that the Modbus
// options form.
type modbusHostComposition struct {
	instances []gatewayHostInstance
	refused   []refusedHostInstance
	// declared is the -host-instances list without the charger declaration
	// that the charger block consumed.
	declared []gatewayHostInstance
	// disabled names the drivers that stay listed while they are not enabled.
	disabled []runtimecontrol.DriverID
	// endpoints names the TCP records in configuration order.
	endpoints []runtimecontrol.DriverID
	// huawei names the TCP records of the Huawei families.
	huawei []runtimecontrol.DriverID
}

// composeModbusHost forms one record per configured endpoint. A refused TCP
// set withholds only the TCP records; the battery and the charger do not
// depend on it. select applies the Portal record to one driver.
func composeModbusHost(cfg ebusgateway.ModbusTCPConfig, declared []gatewayHostInstance, selected func(runtimecontrol.DriverID, bool) (bool, error)) modbusHostComposition {
	var out modbusHostComposition
	add := func(record gatewayHostInstance, err error, id runtimecontrol.DriverID) {
		if err != nil {
			out.refused = append(out.refused, refusedHostInstance{id: id, reason: err.Error()})
			return
		}
		out.instances = append(out.instances, record)
	}
	endpoints, err := modbusTCPHostInstances(cfg)
	if err != nil {
		log.Printf("Modbus TCP instance set refused; continuing without Modbus TCP")
		endpoints = nil
	}
	for _, record := range endpoints {
		out.endpoints = append(out.endpoints, record.statusID)
		add(record, nil, record.statusID)
	}
	if len(endpoints) != 0 {
		for _, entry := range cfg.Endpoints {
			if family := modbusTCPFamily(entry.Family); family != modbusTCPFamilySunSpec {
				if id, ok := modbusTCPDriverID(family, entry.Label); ok {
					out.huawei = append(out.huawei, id)
				}
			}
		}
	}
	if !modbusTCPConfigurationV2(cfg) && !cfg.Enabled {
		out.disabled = append(out.disabled, managedSunSpecID)
	}
	if cfg.GrowattBMSRS485.Enabled {
		record, err := batteryHostInstance(cfg.GrowattBMSRS485)
		add(record, err, managedGrowattID)
	} else {
		out.disabled = append(out.disabled, managedGrowattID)
	}
	out.declared = declared
	if cfg.TeslaGen3HSC.Enabled {
		var connection *gatewayHostInstance
		out.declared = nil
		for _, instance := range declared {
			if instance.Kind == managedHostKind() && instance.Instance == string(managedChargerID) {
				entry := instance
				connection = &entry
				continue
			}
			out.declared = append(out.declared, instance)
		}
		record, err := chargerHostInstance(cfg.TeslaGen3HSC, connection)
		add(record, err, managedChargerID)
	} else if cfg.TeslaGen3HSC != (ebusgateway.TeslaGen3HSCRetainedConfig{}) {
		out.refused = append(out.refused, refusedHostInstance{id: managedChargerID, reason: errChargerDisabledWithFields.Error()})
	}
	for i := range out.instances {
		record := &out.instances[i]
		if record.statusID != managedSunSpecID && record.statusID != managedGrowattID {
			continue
		}
		enabled, withheld := selected(record.statusID, true)
		record.Enabled, record.withheld = enabled && withheld == nil, withheld != nil
	}
	return out
}
