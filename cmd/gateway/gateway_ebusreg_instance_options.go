package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

// The driver list and the Portal configuration rows report these for the
// heating instance without an adapter address.
const reasonAddressNotSet drivermanager.ReasonCode = "ADDRESS_NOT_SET"

const portalReasonAddressNotSet = "address_not_set"

// applyAdapterAddressPresence tells an -address flag that was given empty from
// one that was not given. Only the first means that no adapter is set.
func applyAdapterAddressPresence(flags *flag.FlagSet, cfg *gatewaycore.Config) {
	flags.Visit(func(given *flag.Flag) {
		if given.Name == "address" && given.Value.String() == "" {
			cfg.HeatingAdapterUnset = true
		}
	})
}

// neverStartedNote, in the runtime-state directory, notes that the host wrote
// its first lifecycle records while no adapter address was set. The record of
// the heating instance then says STOPPED although nobody stopped it.
const neverStartedNote = "heating-never-started"

func neverStartedNoteDirs(stateDir string) [2]string {
	return [2]string{stateDir, filepath.Join(stateDir, "lifecycle")}
}

// noteNeverStartedHeating records the reason for the disabled instance before
// the host can create its first lifecycle records. If the usual note cannot be
// written, the lifecycle directory can carry it alongside those records.
func noteNeverStartedHeating(stateDir string) error {
	dirs := neverStartedNoteDirs(stateDir)
	if err := os.MkdirAll(dirs[1], 0o700); err != nil {
		return err
	}
	store, err := life.OpenFileStore(dirs[1])
	if err != nil {
		return err
	}
	defer store.Release()
	defer store.Close()
	load, _ := store.ControlLoad()
	if load != life.ControlLoadMissing {
		return nil
	}
	// Reuse a note from a boot interrupted before the first records. Creating
	// a second pending note would allow another START after the first one.
	for _, dir := range dirs {
		if info, err := os.Lstat(filepath.Join(dir, neverStartedNote)); err == nil && info.Mode().IsRegular() {
			return syncHeatingNoteDir(dir)
		}
	}
	var writeErr error
	for _, dir := range dirs {
		note, err := os.OpenFile(filepath.Join(dir, neverStartedNote), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			writeErr = errors.Join(writeErr, err)
			continue
		}
		return errors.Join(note.Close(), syncHeatingNoteDir(dir))
	}
	return writeErr
}

func syncHeatingNoteDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}

// bindNeverStartedNote associates the note with the desired revision before
// issuing START. A retry can use it at the same revision after interruption.
func bindNeverStartedNote(dir string, revision life.DesiredRevision) (string, error) {
	note := filepath.Join(dir, neverStartedNote)
	bound := fmt.Sprintf("%s.%d", note, revision)
	info, err := os.Lstat(note)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if err == nil && info.Mode().IsRegular() {
		if err := os.Rename(note, bound); err != nil {
			return "", err
		}
	}
	info, err = os.Lstat(bound)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", nil
	}
	return bound, syncHeatingNoteDir(dir)
}

// startNeverStartedHeating only acts on a note for the initial desired
// revision. An accepted lifecycle decision advances that revision, even if
// the corresponding note survives cleanup.
func startNeverStartedHeating(ctx context.Context, opened *gatewayHost) error {
	status, err := opened.site.Snapshot(heatingRef)
	if err != nil || !status.Enabled {
		return nil // The note stays until a start that runs the instance.
	}
	for _, dir := range neverStartedNoteDirs(opened.stateDir) {
		note, err := bindNeverStartedNote(dir, status.DesiredRevision)
		if err != nil {
			// Until the note is bound, a later boot could mistake an
			// operator's STOP for the original disabled state.
			return fmt.Errorf("heating instance: could not bind unstarted note: %w", err)
		}
		if note == "" {
			continue
		}
		startHeatingFromNote(ctx, opened, status, note)
		return nil
	}
	return nil
}

func startHeatingFromNote(ctx context.Context, opened *gatewayHost, status life.Status, note string) {
	if status.DesiredState == life.DesiredStopped {
		if _, err := opened.site.SetDesired(ctx, heatingRef, life.MethodStart, status.DesiredRevision); err != nil {
			log.Printf("heating instance: START after an address was set: %v", err)
			return
		}
	}
	if err := os.Remove(note); err != nil {
		log.Printf("heating instance: unstarted note not removed: %v", err)
	}
}

// unopenedHeatingHost stands for the host that did not open while no address is
// set: the runtime driver list still reports the configured instance, as not
// started, and no lifecycle decision is accepted.
func unopenedHeatingHost(instances []gatewayHostInstance) *gatewayHost {
	for _, instance := range instances {
		if !instance.addressUnset {
			continue
		}
		ref := hostInstanceRef(instance)
		status := life.Status{InstanceID: ref.ID(), DesiredState: life.DesiredStopped, ObservedState: life.ObservedDisabled}
		return &gatewayHost{declarations: &declaredInstanceSnapshots{
			refs:         map[runtimecontrol.DriverID]life.Ref{instance.statusID: ref},
			addressUnset: map[life.Ref]bool{ref: true},
			snapshot:     func(life.Ref) (life.Status, error) { return status, nil },
			watch: func() (life.Catalog, <-chan struct{}) {
				return life.Catalog{Drivers: []life.Status{status}}, nil
			},
			setDesired: func(context.Context, life.Ref, life.Method, life.DesiredRevision) (life.DesiredView, error) {
				return life.DesiredView{}, &life.Refusal{Code: life.RefusalUnavailable, Row: 3, Reason: "the driver host is not open"}
			},
		}}
	}
	return nil
}

type heatingTransportOptions struct {
	Protocol        string `json:"protocol"`
	Network         string `json:"network"`
	Address         string `json:"address"`
	ReadTimeout     string `json:"read_timeout"`
	WriteTimeout    string `json:"write_timeout"`
	DialTimeout     string `json:"dial_timeout"`
	ScanSource      byte   `json:"scan_source"`
	ScanSourceAuto  bool   `json:"scan_source_auto"`
	CompanionTarget byte   `json:"companion_target"`
}

type heatingInstanceOptions struct {
	Scan                          bool   `json:"scan"`
	ScanTimeout                   string `json:"scan_timeout"`
	ScanRequestTimeout            string `json:"scan_request_timeout"`
	ScanInterval                  string `json:"scan_interval"`
	StartupSourceOverride         *byte  `json:"startup_source_override"`
	StartupSourceOverrideValidate bool   `json:"startup_source_override_validate"`
	StartupProbeTargets           []int  `json:"startup_probe_targets"`
	DiagnosticFullRangeRetry      bool   `json:"diagnostic_full_range_retry"`
	EnableStaticSeedTable         bool   `json:"enable_static_seed_table"`
	QueueCapacity                 int    `json:"queue_capacity"`
	ProxyListen                   string `json:"proxy_listen"`
	AdapterMuxIdleReleaseGrace    string `json:"adapter_mux_idle_release_grace,omitempty"`
	AdapterMuxMaxOwnership        string `json:"adapter_mux_max_ownership_duration,omitempty"`
	AdapterMuxReadTimeout         string `json:"adapter_mux_read_timeout,omitempty"`
	PhantomInitiatorRejectBytes   string `json:"phantom_initiator_reject_bytes"`
	SemanticCachePath             string `json:"semantic_cache_path"`
	StateInterval                 string `json:"state_interval"`
	ConfigInterval                string `json:"config_interval"`
	DiscoveryInterval             string `json:"discovery_interval"`
	EnergyInterval                string `json:"energy_interval"`
	RequestTimeout                string `json:"request_timeout"`
	DHWStaleTTL                   string `json:"dhw_stale_ttl"`
	RegulatorRecheck              string `json:"regulator_recheck_interval"`
	RegulatorAbsence              string `json:"regulator_absence_grace"`
	BreakerCooldown               string `json:"read_breaker_open_cooldown"`
	BreakerBudget                 int    `json:"read_breaker_failure_budget"`
	BreakerProbes                 int    `json:"read_breaker_half_open_probe_limit"`
	ZoneMissThreshold             int    `json:"zone_presence_miss_threshold"`
	ZoneHitThreshold              int    `json:"zone_presence_hit_threshold"`
	ObserveFirst                  bool   `json:"observe_first"`
	PassiveState                  bool   `json:"passive_state_direct_apply"`
	PassiveConfig                 bool   `json:"passive_config_direct_apply"`
	ExternalWrite                 string `json:"external_write_policy"`
	Broadcast                     bool   `json:"broadcast_listen"`
}

func heatingHostInstance(cfg gatewaycore.Config, enabled bool) gatewayHostInstance {
	transportConfig := cfg.TransportConfig
	transport, err := json.Marshal(heatingTransportOptions{
		Protocol: string(transportConfig.Protocol), Network: transportConfig.Network, Address: transportConfig.Address,
		ReadTimeout: transportConfig.ReadTimeout.String(), WriteTimeout: transportConfig.WriteTimeout.String(),
		DialTimeout: transportConfig.DialTimeout.String(), ScanSource: cfg.ScanSource,
		ScanSourceAuto: cfg.ScanSourceAuto, CompanionTarget: cfg.StartupCompanionTarget,
	})
	if err != nil {
		panic(err)
	}
	targets := make([]int, len(cfg.StartupProbeTargets))
	for i, target := range cfg.StartupProbeTargets {
		targets[i] = int(target)
	}
	breakerBudget := cfg.SemanticReadBreakerFailureBudget
	if breakerBudget == 0 && !cfg.SemanticReadBreakerFailureBudgetSet {
		breakerBudget = gatewaycore.DefaultSemanticReadFailureBudget
	}
	optionsDoc := heatingInstanceOptions{
		Scan: cfg.ScanOnStart, ScanTimeout: cfg.ScanTimeout.String(),
		ScanRequestTimeout: cfg.ScanRequestTimeout.String(), ScanInterval: cfg.ScanInterval.String(),
		StartupSourceOverride: cfg.StartupSource.Source, StartupSourceOverrideValidate: cfg.StartupSource.Validate,
		StartupProbeTargets: targets, DiagnosticFullRangeRetry: cfg.DiagnosticFullRangeRetry,
		EnableStaticSeedTable: cfg.EnableStaticSeedTable, QueueCapacity: cfg.QueueCapacity,
		ProxyListen: cfg.ProxyListenAddr, PhantomInitiatorRejectBytes: cfg.PhantomInitiatorRejectBytes,
		SemanticCachePath: cfg.SemanticCachePath, StateInterval: cfg.SemanticStateInterval.String(),
		ConfigInterval: cfg.SemanticConfigInterval.String(), DiscoveryInterval: cfg.SemanticDiscoveryInterval.String(),
		EnergyInterval: cfg.SemanticEnergyInterval.String(), RequestTimeout: cfg.SemanticRequestTimeout.String(),
		DHWStaleTTL: cfg.SemanticDHWStaleTTL.String(), RegulatorRecheck: cfg.SemanticRegulatorRecheckInterval.String(),
		RegulatorAbsence: cfg.SemanticRegulatorAbsenceGrace.String(), BreakerCooldown: cfg.SemanticReadBreakerOpenCooldown.String(),
		BreakerBudget: breakerBudget, BreakerProbes: cfg.SemanticReadBreakerHalfOpenProbeLimit,
		ZoneMissThreshold: cfg.SemanticZonePresenceMissThreshold, ZoneHitThreshold: cfg.SemanticZonePresenceHitThreshold,
		ObserveFirst: cfg.ObserveFirstEnabled, PassiveState: cfg.PassiveStateDirectApply, PassiveConfig: cfg.PassiveConfigDirectApply,
		ExternalWrite: string(cfg.ExternalWritePolicy), Broadcast: cfg.BroadcastListen,
	}
	if adapterDirectProxyEnabled(transportConfig) {
		optionsDoc.AdapterMuxIdleReleaseGrace = adapterMuxOptions.IdleReleaseGrace.String()
		optionsDoc.AdapterMuxMaxOwnership = adapterMuxOptions.MaxOwnershipDuration.String()
		optionsDoc.AdapterMuxReadTimeout = adapterMuxOptions.ReadTimeout.String()
	}
	options, err := json.Marshal(optionsDoc)
	if err != nil {
		panic(err)
	}
	return gatewayHostInstance{
		Kind: heatingKind, Instance: heatingInstanceKey, Enabled: enabled, Options: options,
		Transport: transport, statusID: heatingStatusID, addressUnset: cfg.HeatingAdapterUnset,
	}
}
