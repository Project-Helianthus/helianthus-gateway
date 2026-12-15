package main

import (
	"encoding/json"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
)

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
	if activeHeatingConnection == nil && adapterDirectProxyEnabled(transportConfig) {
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
		Transport: transport, statusID: heatingStatusID,
	}
}
