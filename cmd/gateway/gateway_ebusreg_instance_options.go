package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io/fs"
	"log"
	"os"
	"path/filepath"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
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

// lifecycleRecordsMissing reports that the host has no lifecycle records yet.
// The host keeps them in the "lifecycle" directory below its state directory.
func lifecycleRecordsMissing(stateDir string) bool {
	store, err := life.OpenFileStore(filepath.Join(stateDir, "lifecycle"))
	if err != nil {
		return errors.Is(err, fs.ErrNotExist)
	}
	defer store.Release()
	defer store.Close()
	load, _ := store.ControlLoad()
	return load == life.ControlLoadMissing
}

// startNeverStartedHeating runs after the host has started. While no address is
// set it writes the note. The first start that runs the instance removes the
// note and sends one START, so a later STOP of an operator stays.
func startNeverStartedHeating(ctx context.Context, opened *gatewayHost, addressUnset, firstRecords bool) {
	note := filepath.Join(opened.stateDir, neverStartedNote)
	if addressUnset {
		if firstRecords {
			if err := os.WriteFile(note, nil, 0o600); err != nil {
				log.Printf("heating instance: unstarted state not noted: %v", err)
			}
		}
		return
	}
	status, err := opened.site.Snapshot(heatingRef)
	if err != nil || !status.Enabled {
		return // The note stays until a start that runs the instance.
	}
	if err := os.Remove(note); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			log.Printf("heating instance: not started: %v", err)
		}
		return
	}
	if _, err := opened.site.SetDesired(ctx, heatingRef, life.MethodStart, status.DesiredRevision); err != nil {
		log.Printf("heating instance: START after an address was set: %v", err)
	}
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
