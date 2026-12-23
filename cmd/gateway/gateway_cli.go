package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func normalizeInstanceGUID(value string) (string, error) {
	normalized := strings.TrimSpace(strings.ToLower(value))
	if normalized == "" {
		return "", nil
	}
	if !instanceGUIDPattern.MatchString(normalized) {
		return "", fmt.Errorf("invalid instance-guid %q", value)
	}
	return normalized, nil
}

type hostInstancesFlagValue struct {
	text      string
	instances []gatewayHostInstance
}

func (value *hostInstancesFlagValue) String() string { return value.text }

func (value *hostInstancesFlagValue) Set(input string) error {
	instances, err := parseHostInstances(input)
	if err != nil {
		return err
	}
	*value = hostInstancesFlagValue{text: input, instances: instances}
	return nil
}

func declaredHostInstances(fs *flag.FlagSet) []gatewayHostInstance {
	if input := fs.Lookup("host-instances"); input != nil {
		if value, ok := input.Value.(*hostInstancesFlagValue); ok {
			return value.instances
		}
	}
	return nil
}

func parseHostInstances(input string) ([]gatewayHostInstance, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return nil, nil
	}
	var entries []json.RawMessage
	if input[0] != '[' || !utf8.ValidString(input) || json.Unmarshal([]byte(input), &entries) != nil {
		return nil, errors.New("host instances require a JSON array")
	}
	instances := make([]gatewayHostInstance, 0, len(entries))
	seen := make(map[life.Ref]bool, len(entries))
	for i, entry := range entries {
		instance, err := parseHostInstance(entry)
		if err != nil {
			return nil, fmt.Errorf("host instance %d: %w", i+1, err)
		}
		ref := hostInstanceRef(instance)
		if seen[ref] {
			return nil, fmt.Errorf("host instance %d: duplicate kind and instance pair", i+1)
		}
		seen[ref] = true
		instances = append(instances, instance)
	}
	return instances, nil
}

func parseHostInstance(entry json.RawMessage) (gatewayHostInstance, error) {
	decoder := json.NewDecoder(bytes.NewReader(entry))
	if first, err := decoder.Token(); err != nil || first != json.Delim('{') {
		return gatewayHostInstance{}, errors.New("entry must be an object")
	}
	members := make(map[string]json.RawMessage, 4)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return gatewayHostInstance{}, err
		}
		key, _ := token.(string)
		switch key {
		case "kind", "instance", "transport", "options":
		default:
			return gatewayHostInstance{}, errors.New("entry contains an unknown member")
		}
		if _, exists := members[key]; exists {
			return gatewayHostInstance{}, fmt.Errorf("duplicate %q member", key)
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return gatewayHostInstance{}, err
		}
		members[key] = raw
	}
	var kind, instance string
	if err := json.Unmarshal(members["kind"], &kind); err != nil || driver.DriverKind(kind).Validate() != nil {
		return gatewayHostInstance{}, errors.New("kind must be a non-empty string")
	}
	if err := json.Unmarshal(members["instance"], &instance); err != nil || driver.InstanceKey(instance).Validate() != nil {
		return gatewayHostInstance{}, errors.New("instance must be a non-empty string")
	}
	transport, options := members["transport"], members["options"]
	if len(transport) == 0 || transport[0] != '{' {
		return gatewayHostInstance{}, errors.New("transport must be an object")
	}
	if len(options) == 0 || options[0] != '{' {
		return gatewayHostInstance{}, errors.New("options must be an object")
	}
	return gatewayHostInstance{Kind: kind, Instance: instance, Enabled: true, Transport: transport, Options: options}, nil
}

func gatewayMDNSText(cfg ebusgateway.Config) []string {
	text := []string{
		"path=" + cfg.GraphQLPath,
		"transport=http",
		"version=1",
	}
	if cfg.InstanceGUID != "" {
		text = append(text, "instance_guid="+cfg.InstanceGUID)
	}
	return text
}

func bindFlags(fs *flag.FlagSet, cfg *ebusgateway.Config) *gatewayFlagInputs {
	inputs := &gatewayFlagInputs{flags: fs}
	if fs == nil || cfg == nil {
		return inputs
	}
	bindModbusTCPFlagInputs(&cfg.ModbusTCPConfig, inputs)
	bindGrowattProjectFlags(fs, cfg)
	fs.Var(new(hostInstancesFlagValue), "host-instances", "JSON array of host instances with kind, instance, transport and options")

	fs.StringVar((*string)(&cfg.TransportConfig.Protocol), "transport", string(cfg.TransportConfig.Protocol), "transport protocol: enh, ens, udp-plain, tcp-plain, or ebusd-tcp")
	fs.StringVar(&cfg.TransportConfig.Network, "network", cfg.TransportConfig.Network, "transport network: unix, tcp, or udp")
	fs.StringVar(&cfg.TransportConfig.Address, "address", cfg.TransportConfig.Address, "transport address (unix socket path or host:port)")
	fs.DurationVar(&cfg.TransportConfig.ReadTimeout, "read-timeout", cfg.TransportConfig.ReadTimeout, "transport read timeout")
	fs.DurationVar(&cfg.TransportConfig.WriteTimeout, "write-timeout", cfg.TransportConfig.WriteTimeout, "transport write timeout")
	fs.DurationVar(&cfg.TransportConfig.DialTimeout, "dial-timeout", cfg.TransportConfig.DialTimeout, "transport dial timeout")
	fs.BoolVar(&cfg.ModbusTCPConfig.Enabled, "modbus-tcp-enabled", cfg.ModbusTCPConfig.Enabled, "enable the read-only Modbus TCP sidecar")
	fs.StringVar(&cfg.ModbusTCPConfig.Endpoint, "modbus-tcp-endpoint", cfg.ModbusTCPConfig.Endpoint, "Modbus TCP endpoint URI (tcp://host:port)")
	fs.StringVar(&inputs.modbusEndpointFile, "modbus-tcp-endpoint-file", "", "path to an owner-only file containing the Modbus TCP endpoint URI")
	fs.StringVar(&inputs.modbusEndpointsFile, modbusEndpointsFlag, "", "path to the owner-only Modbus TCP endpoints document (configuration v2; excludes every other modbus-tcp flag)")
	fs.DurationVar(&cfg.ModbusTCPConfig.DialTimeout, "modbus-tcp-dial-timeout", cfg.ModbusTCPConfig.DialTimeout, "Modbus TCP dial timeout")
	fs.BoolVar(&cfg.GrowattBMSCANConfig.Enabled, "growatt-bms-can-enabled", cfg.GrowattBMSCANConfig.Enabled, "enable the receive-only Growatt BMS CAN observer")
	fs.StringVar(&cfg.GrowattBMSCANConfig.Interface, "growatt-bms-can-interface", cfg.GrowattBMSCANConfig.Interface, "Growatt BMS SocketCAN interface name")
	fs.DurationVar(&cfg.GrowattBMSCANConfig.StaleAfter, "growatt-bms-can-stale-after", cfg.GrowattBMSCANConfig.StaleAfter, "maximum Growatt BMS CAN source-frame age (positive duration required when enabled)")
	fs.BoolVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled, "growatt-bms-rs485-enabled", cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled, "enable the exact read-only Growatt BMS RS-485 V2.02 observer")
	fs.StringVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.AssetID, "growatt-bms-rs485-asset-id", cfg.ModbusTCPConfig.GrowattBMSRS485.AssetID, "explicit non-secret stable Growatt BMS semantic asset identity")
	fs.StringVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.SourceID, "growatt-bms-rs485-source-id", cfg.ModbusTCPConfig.GrowattBMSRS485.SourceID, "explicit non-secret Growatt BMS source identity")
	fs.StringVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.SourceEpoch, "growatt-bms-rs485-source-epoch", cfg.ModbusTCPConfig.GrowattBMSRS485.SourceEpoch, "explicit Growatt BMS source epoch")
	fs.Uint64Var(&cfg.ModbusTCPConfig.GrowattBMSRS485.DriverGeneration, "growatt-bms-rs485-driver-generation", cfg.ModbusTCPConfig.GrowattBMSRS485.DriverGeneration, "explicit Growatt BMS driver generation")
	fs.Func("growatt-bms-rs485-unit-id", "Growatt BMS unicast Modbus unit ID", func(value string) error {
		parsed, err := strconv.ParseUint(value, 10, 8)
		if err != nil {
			return fmt.Errorf("invalid Growatt BMS RS-485 unit ID %q", value)
		}
		cfg.ModbusTCPConfig.GrowattBMSRS485.UnitID = byte(parsed)
		return nil
	})
	fs.StringVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.SerialPath, "growatt-bms-rs485-serial-path", cfg.ModbusTCPConfig.GrowattBMSRS485.SerialPath, "configured Growatt BMS RS-485 serial path")
	fs.Func("growatt-bms-rs485-baud", "Growatt BMS RS-485 baud", func(value string) error {
		parsed, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid Growatt BMS RS-485 baud %q", value)
		}
		cfg.ModbusTCPConfig.GrowattBMSRS485.Baud = uint32(parsed)
		return nil
	})
	fs.StringVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.Parity, "growatt-bms-rs485-parity", cfg.ModbusTCPConfig.GrowattBMSRS485.Parity, "Growatt BMS RS-485 parity: none, even, or odd")
	fs.Func("growatt-bms-rs485-stop-bits", "Growatt BMS RS-485 stop bits", func(value string) error {
		parsed, err := strconv.ParseUint(value, 10, 8)
		if err != nil {
			return fmt.Errorf("invalid Growatt BMS RS-485 stop bits %q", value)
		}
		cfg.ModbusTCPConfig.GrowattBMSRS485.StopBits = uint8(parsed)
		return nil
	})
	fs.DurationVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.ResponseTimeout, "growatt-bms-rs485-response-timeout", cfg.ModbusTCPConfig.GrowattBMSRS485.ResponseTimeout, "Growatt BMS RTU response timeout")
	fs.DurationVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.MaxResponseDelay, "growatt-bms-rs485-max-response-delay", cfg.ModbusTCPConfig.GrowattBMSRS485.MaxResponseDelay, "Growatt BMS maximum RTU response delay")
	fs.DurationVar(&cfg.ModbusTCPConfig.GrowattBMSRS485.MaxQuiescence, "growatt-bms-rs485-max-quiescence", cfg.ModbusTCPConfig.GrowattBMSRS485.MaxQuiescence, "Growatt BMS RTU recovery quiescence bound")
	fs.BoolVar(&cfg.PrometheusEVSEEnabled, "semantic-prometheus-evse-enabled", cfg.PrometheusEVSEEnabled, "append detached EVSE SemReg metrics when an EVSE semantic runtime is configured")
	fs.BoolVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.Enabled, "tesla-gen3-hsc-retained-enabled", cfg.ModbusTCPConfig.TeslaGen3HSC.Enabled, "enable the non-send Tesla Gen3 HSC completed-outcome owner")
	fs.StringVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.EndpointID, "tesla-gen3-hsc-endpoint-id", cfg.ModbusTCPConfig.TeslaGen3HSC.EndpointID, "public Tesla HSC endpoint identity")
	fs.StringVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.AssetID, "tesla-gen3-hsc-asset-id", cfg.ModbusTCPConfig.TeslaGen3HSC.AssetID, "stable Tesla WC3 semantic asset identity")
	fs.StringVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.SourceID, "tesla-gen3-hsc-source-id", cfg.ModbusTCPConfig.TeslaGen3HSC.SourceID, "stable Tesla WC3 native source identity")
	fs.StringVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.SourceEpoch, "tesla-gen3-hsc-source-epoch", cfg.ModbusTCPConfig.TeslaGen3HSC.SourceEpoch, "Tesla WC3 retained source epoch")
	fs.StringVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.ClockEpoch, "tesla-gen3-hsc-clock-epoch", cfg.ModbusTCPConfig.TeslaGen3HSC.ClockEpoch, "Tesla WC3 retained monotonic clock epoch")
	fs.StringVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.EVSEID, "tesla-gen3-hsc-evse-id", cfg.ModbusTCPConfig.TeslaGen3HSC.EVSEID, "Tesla WC3 EVSE semantic dimension identity")
	fs.StringVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.ConnectorID, "tesla-gen3-hsc-connector-id", cfg.ModbusTCPConfig.TeslaGen3HSC.ConnectorID, "Tesla WC3 connector semantic dimension identity")
	fs.StringVar(&cfg.ModbusTCPConfig.TeslaGen3HSC.Profile, "tesla-gen3-hsc-profile", cfg.ModbusTCPConfig.TeslaGen3HSC.Profile, "exact Tesla WC3 retained operation profile")
	fs.Uint64Var(&cfg.ModbusTCPConfig.TeslaGen3HSC.DriverGeneration, "tesla-gen3-hsc-driver-generation", cfg.ModbusTCPConfig.TeslaGen3HSC.DriverGeneration, "Tesla WC3 retained driver generation")
	fs.Func("tesla-gen3-hsc-node", "Tesla WC3 unicast Modbus node", func(value string) error {
		parsed, err := strconv.ParseUint(value, 0, 8)
		if err != nil {
			return fmt.Errorf("invalid Tesla Gen3 HSC node %q", value)
		}
		cfg.ModbusTCPConfig.TeslaGen3HSC.Node = byte(parsed)
		return nil
	})
	bindM2MGraphQLFlags(fs, cfg)
	fs.IntVar(&cfg.QueueCapacity, "queue-capacity", cfg.QueueCapacity, "bus queue capacity (0 uses protocol default)")
	fs.BoolVar(&cfg.ScanOnStart, "scan", cfg.ScanOnStart, "scan bus on startup")
	fs.DurationVar(&cfg.ScanTimeout, "scan-timeout", cfg.ScanTimeout, "startup scan timeout")
	fs.DurationVar(&cfg.ScanRequestTimeout, "scan-request-timeout", cfg.ScanRequestTimeout, "startup scan per-request timeout")
	fs.DurationVar(&cfg.ScanInterval, "scan-interval", cfg.ScanInterval, "startup scan retry interval (when scan finds 0 devices)")
	fs.BoolVar(&cfg.DiagnosticFullRangeRetry, "diagnostic-full-range-retry", cfg.DiagnosticFullRangeRetry, "allow full-range retry on non-ebusd-tcp transports after a Vaillant root candidate is observed")
	fs.DurationVar(&cfg.BootLiveTimeout, "boot-live-timeout", cfg.BootLiveTimeout, "semantic startup timeout before entering degraded mode")
	fs.DurationVar(&cfg.SemanticDiscoveryInterval, "semantic-discovery-interval", cfg.SemanticDiscoveryInterval, "semantic discovery polling interval")
	fs.DurationVar(&cfg.SemanticConfigInterval, "semantic-config-interval", cfg.SemanticConfigInterval, "semantic config polling interval")
	fs.DurationVar(&cfg.SemanticStateInterval, "semantic-state-interval", cfg.SemanticStateInterval, "semantic state polling interval")
	fs.DurationVar(&cfg.SemanticEnergyInterval, "semantic-energy-interval", cfg.SemanticEnergyInterval, "semantic energy polling interval")
	fs.DurationVar(&cfg.SemanticRequestTimeout, "semantic-request-timeout", cfg.SemanticRequestTimeout, "semantic per-request timeout")
	fs.Func("semantic-read-breaker-failure-budget", "semantic read breaker consecutive failure budget (<=0 disables)", func(value string) error {
		parsed, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return fmt.Errorf("invalid semantic-read-breaker-failure-budget %q", value)
		}
		cfg.SemanticReadBreakerFailureBudget = parsed
		cfg.SemanticReadBreakerFailureBudgetSet = true
		return nil
	})
	fs.DurationVar(&cfg.SemanticReadBreakerOpenCooldown, "semantic-read-breaker-open-cooldown", cfg.SemanticReadBreakerOpenCooldown, "semantic read breaker open-state cooldown before probe")
	fs.IntVar(&cfg.SemanticReadBreakerHalfOpenProbeLimit, "semantic-read-breaker-half-open-probe-limit", cfg.SemanticReadBreakerHalfOpenProbeLimit, "semantic read breaker half-open probes per cooldown window")
	fs.IntVar(&cfg.SemanticZonePresenceMissThreshold, "semantic-zone-presence-miss-threshold", cfg.SemanticZonePresenceMissThreshold, "consecutive discovery misses required before a zone is marked absent")
	fs.IntVar(&cfg.SemanticZonePresenceHitThreshold, "semantic-zone-presence-hit-threshold", cfg.SemanticZonePresenceHitThreshold, "consecutive discovery hits required before an absent zone is marked present")
	fs.DurationVar(&cfg.SemanticDHWStaleTTL, "semantic-dhw-stale-ttl", cfg.SemanticDHWStaleTTL, "maximum age to keep DHW last-known state during cache-sourced/transient failures")
	fs.DurationVar(&cfg.SemanticRegulatorRecheckInterval, "semantic-regulator-recheck-interval", cfg.SemanticRegulatorRecheckInterval, "regulator capability re-evaluation interval")
	fs.DurationVar(&cfg.SemanticRegulatorAbsenceGrace, "semantic-regulator-absence-grace", cfg.SemanticRegulatorAbsenceGrace, "grace window before WARN_NO_REGULATOR after regulator disappears")
	fs.StringVar(&cfg.SemanticCachePath, "semantic-cache-path", cfg.SemanticCachePath, "semantic cache file path for startup preload and live persistence")
	fs.Func("semantic-interval", "DEPRECATED: semantic state polling interval", func(value string) error {
		duration, err := time.ParseDuration(value)
		if err != nil {
			return fmt.Errorf("invalid semantic-interval %q", value)
		}
		cfg.SemanticInterval = duration
		cfg.SemanticStateInterval = duration
		return nil
	})
	fs.BoolVar(&cfg.BroadcastListen, "broadcast", cfg.BroadcastListen, "enable broadcast listener (separate connection)")
	fs.StringVar(&cfg.HTTPAddr, "http-addr", cfg.HTTPAddr, "http listen address (empty disables)")
	fs.StringVar(&cfg.GraphQLPath, "graphql-path", cfg.GraphQLPath, "graphql endpoint path")
	fs.StringVar(&cfg.SnapshotPath, "snapshot-path", cfg.SnapshotPath, "projection snapshot endpoint path")
	fs.StringVar(&cfg.SubscriptionPath, "subscription-path", cfg.SubscriptionPath, "graphql subscriptions path")
	fs.StringVar(&cfg.MCPPath, "mcp-path", cfg.MCPPath, "mcp endpoint path")
	fs.StringVar(&cfg.UIPath, "ui-path", cfg.UIPath, "portal ui path")
	fs.StringVar(&cfg.PortalPath, "portal-path", cfg.PortalPath, "dynamic portal path")
	fs.StringVar(&cfg.DumpUploadPath, "dump-upload-path", cfg.DumpUploadPath, "register dump upload endpoint path")
	fs.BoolVar(&cfg.MDNSAdvertise, "mdns", cfg.MDNSAdvertise, "advertise graphql endpoint via mdns")
	fs.StringVar(&cfg.MDNSInstance, "mdns-instance", cfg.MDNSInstance, "mdns instance name")
	fs.Func("instance-guid", "stable gateway instance UUIDv4 (lowercase)", func(value string) error {
		normalized, err := normalizeInstanceGUID(value)
		if err != nil {
			return err
		}
		cfg.InstanceGUID = normalized
		return nil
	})
	fs.StringVar(&cfg.InstanceGUIDSource, "instance-guid-source",
		cfg.InstanceGUIDSource,
		"AD27 provenance tag for -instance-guid (runtime_state | legacy_migrated | generated | cli-override); "+
			"empty defaults to cli-override with a deprecation log when -instance-guid is provided")
	fs.StringVar(&cfg.RuntimeStatePath, "runtime-state-path",
		cfg.RuntimeStatePath,
		"override /data/runtime_state.json path (empty uses runtimestate package default)")
	fs.StringVar(&cfg.PortalConfigRoot, "portal-config-root", cfg.PortalConfigRoot, "existing host-owned directory for Portal desired configuration (no runtime application)")
	fs.StringVar(&cfg.DumpOutputDir, "dump-output-dir", cfg.DumpOutputDir, "unknown device dump output dir")
	fs.StringVar(&cfg.DumpUploadURL, "dump-upload-url", cfg.DumpUploadURL, "unknown device dump upload url (internal)")
	fs.BoolVar(&cfg.DumpIncludePII, "dump-include-pii", cfg.DumpIncludePII, "include identifiers in unknown device dumps")
	fs.BoolVar(&cfg.EnableStaticSeedTable, "enable-static-seed-table", cfg.EnableStaticSeedTable, "plant productids static seed entries (NETX3 0xF1 / 0xF6 / 0x04 / 0xFF, BASV2 0x15 / 0xEC) into registry at startup; default false")
	fs.BoolVar(&cfg.ObserveFirstEnabled, "observe-first-enabled", cfg.ObserveFirstEnabled, "enable observe-first runtime behavior gates")
	fs.BoolVar(&cfg.PassiveStateDirectApply, "passive-state-direct-apply", cfg.PassiveStateDirectApply, "allow passive state direct-apply when observe-first is enabled")
	fs.BoolVar(&cfg.PassiveConfigDirectApply, "passive-config-direct-apply", cfg.PassiveConfigDirectApply, "allow passive config direct-apply when state direct-apply is enabled")
	fs.Func("external-write-policy", "externally observed write policy: invalidate_only, record_only, or record_and_invalidate", func(value string) error {
		policy, err := ebusgateway.ParseObserveFirstExternalWritePolicy(value)
		if err != nil {
			return err
		}
		cfg.ExternalWritePolicy = policy
		return nil
	})

	fs.StringVar(&cfg.ProxyListenAddr, "proxy-listen", cfg.ProxyListenAddr, "TCP listen address for ENH proxy clients (e.g. :19001, empty disables)")

	fs.StringVar(&cfg.PhantomInitiatorRejectBytes, "phantom-initiator-reject-bytes",
		cfg.PhantomInitiatorRejectBytes,
		"comma-separated hex bytes treated as phantom AND-collision artifacts (e.g. 0x71,0xFD); empty disables filtering. Default 0x71 covers the gateway=0x7F & initiator=0xF1 collision case observed on the live HA bus. Operators on different buses should set this explicitly.")

	fs.Func("source-addr", "source address for scans/semantic reads (e.g. 0xf0, 0x00, or auto)", func(value string) error {
		value = strings.TrimSpace(strings.ToLower(value))
		if value == "" {
			return nil
		}
		if value == "auto" {
			cfg.ScanSource = 0x00
			cfg.ScanSourceAuto = true
			return nil
		}
		parsed, err := strconv.ParseUint(value, 0, 8)
		if err != nil {
			return fmt.Errorf("invalid source-addr %q", value)
		}
		cfg.ScanSource = byte(parsed)
		cfg.ScanSourceAuto = cfg.ScanSource == 0x00
		return nil
	})
	fs.Func("startup-probe-targets", "comma-separated explicit startup directed-probe targets (e.g. 0x08,0x15)", func(value string) error {
		targets, err := parseStartupProbeTargets(value)
		if err != nil {
			return err
		}
		cfg.StartupProbeTargets = targets
		return nil
	})
	fs.Func("startup-source-override", "override source address for source-selection-capable direct transports (e.g. 0xf0)", func(value string) error {
		value = strings.TrimSpace(strings.ToLower(value))
		if value == "" {
			cfg.StartupSource.Source = nil
			return nil
		}
		parsed, err := strconv.ParseUint(value, 0, 8)
		if err != nil {
			return fmt.Errorf("invalid startup-source-override %q", value)
		}
		source := uint8(parsed)
		if source == 0x00 {
			return fmt.Errorf("invalid startup-source-override %q: source 0x00 is not a valid active initiator", value)
		}
		cfg.StartupSource.Source = &source
		return nil
	})
	fs.BoolVar(&cfg.StartupSource.Validate, "startup-source-override-validate", cfg.StartupSource.Validate, "run source-address selector in advisory-only mode alongside startup-source-override")
	return inputs
}

// parseHexByteList parses a comma-separated list of hex byte literals
// (e.g. "0x71, 0xFD" or "71,FD") into []byte. Empty input returns a nil
// slice with no error. Whitespace around items is trimmed. Per-byte
// parsing accepts the standard Go base prefix (0x / 0X / no-prefix-hex),
// so "0x71", "0X71", and "71" all parse to 0x71. Invalid items return an
// error naming the offending substring.
//
// Used to materialize the --phantom-initiator-reject-bytes CLI flag into
// the IsKnownInitiatorByte predicate plumbed into adaptermux (Codex P2
// thread on PR #634, batch-24).
func parseHexByteList(value string) ([]byte, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	parts := strings.Split(value, ",")
	out := make([]byte, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		// strconv.ParseUint with base 0 accepts "0x71", "0X71", "71"
		// (treated as decimal!) — to keep "71" parsing as hex we
		// fall back to base 16 when no 0x prefix is present.
		var (
			parsed uint64
			err    error
		)
		lower := strings.ToLower(part)
		if strings.HasPrefix(lower, "0x") {
			parsed, err = strconv.ParseUint(part[2:], 16, 8)
		} else {
			parsed, err = strconv.ParseUint(part, 16, 8)
		}
		if err != nil {
			return nil, fmt.Errorf("invalid hex byte %q: %w", part, err)
		}
		out = append(out, byte(parsed))
	}
	return out, nil
}

func parseStartupProbeTargets(value string) ([]byte, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil, nil
	}
	parts := strings.FieldsFunc(value, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n'
	})
	targets := make([]byte, 0, len(parts))
	seen := make(map[byte]struct{}, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(strings.ToLower(part))
		if part == "" {
			continue
		}
		parsed, err := strconv.ParseUint(part, 0, 8)
		if err != nil {
			return nil, fmt.Errorf("invalid startup-probe-targets address %q", part)
		}
		target := byte(parsed)
		if target < 0x03 || target >= 0xFE || target == 0xAA || target == 0xA9 || isInitiatorCapableAddress(target) {
			return nil, fmt.Errorf("startup-probe-targets address 0x%02X outside target-capable range", target)
		}
		if _, ok := seen[target]; ok {
			continue
		}
		seen[target] = struct{}{}
		targets = append(targets, target)
	}
	return targets, nil
}

// wireAdapterDirect creates and starts the adapter multiplexer if the
// transport protocol is adapter-direct. It configures both active and
// passive transports in cfg before gateway construction.
//
// Returns a closer function for the multiplexer, the instance-scoped
// activeTxnClassifier (the mux), or nils if not in adapter-direct mode.
// The classifier is threaded explicitly into startDiscoveryScanLoopFn
// at the call site in run() — never captured in a package-level closure —
// so classifier state is strictly instance-local (Codex PR #502 P2).

// flagList splits a comma-separated flag value into its distinct entries.
func flagList(value string) []string {
	parts := strings.Split(value, ",")
	seen := make(map[string]struct{}, len(parts))
	entries := make([]string, 0, len(parts))
	for _, part := range parts {
		entry := strings.TrimSpace(part)
		if entry == "" {
			continue
		}
		if _, ok := seen[entry]; ok {
			continue
		}
		seen[entry] = struct{}{}
		entries = append(entries, entry)
	}
	return entries
}
