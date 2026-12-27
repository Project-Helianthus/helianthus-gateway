package ebusgateway

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	vaillantproviders "github.com/Project-Helianthus/helianthus-ebusreg/providers/vaillant"
	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
)

type TransportProtocol string

const (
	TransportENH           TransportProtocol = "enh"
	TransportENS           TransportProtocol = "ens"
	TransportUDPPlain      TransportProtocol = "udp-plain"
	TransportTCPPlain      TransportProtocol = "tcp-plain"
	TransportEbusdTCP      TransportProtocol = "ebusd-tcp"
	TransportAdapterDirect TransportProtocol = "adapter-direct"
	// transportAdapterDirectENS is the private canonical form of the
	// documented adapter-direct-ens:// URI. It preserves mux wire-family
	// selection after URI stripping without widening the public enum surface.
	transportAdapterDirectENS TransportProtocol = "adapter-direct-ens"

	DefaultSemanticZonePresenceMissThreshold = 3
	DefaultSemanticZonePresenceHitThreshold  = 2
	DefaultSemanticDHWStaleTTL               = 15 * time.Minute
	DefaultSemanticEnergyInterval            = 5 * time.Minute
	DefaultSemanticRegulatorRecheckInterval  = 60 * time.Second
	DefaultSemanticRegulatorAbsenceGrace     = 5 * time.Minute

	// DefaultPassiveCompanionCorroborationInterval is the minimum time
	// between two positive acknowledgement observations of one source
	// before the address-table inserter admits that source's canonical
	// companion without an identity witness.
	DefaultPassiveCompanionCorroborationInterval = 5 * time.Second

	DefaultSemanticReadFailureBudget      = 2
	DefaultSemanticReadOpenCooldown       = 15 * time.Second
	DefaultSemanticReadHalfOpenProbeLimit = 1

	DefaultMetricsPath                             = "/metrics"
	DefaultObserveFirstRecentMessageCapacity       = 1024
	DefaultObserveFirstPeriodicityCapacity         = 256
	DefaultObserveFirstPeriodicityStaleTTL         = time.Hour
	DefaultObserveFirstSeriesBudget                = 1024
	DefaultObserveFirstWarmupConnectedWindow       = 30 * time.Second
	DefaultObserveFirstWarmupCompletedTransactions = 20
	DefaultObserveFirstWarmupPostResetWindow       = 5 * time.Second
	DefaultObserveFirstWarmupPostResetTransactions = 10
	DefaultObserveFirstWarmupOuterWindow           = 5 * time.Minute

	// Default values for startup-admission escalation thresholds (frozen per
	// AD17 in startup-admission-discovery-w17-26.locked):
	//
	// The continuous_threshold_s value is frozen at 5 minutes (not
	// operator-tunable). The state_min_stability_s is operator-tunable but
	// bounded by AD22 invariant: state_min_stability_s * 5 <= continuous_threshold_s.
	StartupAdmissionContinuousThresholdSeconds      = 300
	StartupAdmissionStateMinStabilitySecondsDefault = 30
	StartupAdmissionStateMinStabilitySecondsMin     = 5
	StartupAdmissionStateMinStabilitySecondsMax     = 60
)

// ErrStartupAdmissionStabilityInvariant is returned when
// state_min_stability_s violates the AD22 5:1 invariant against
// continuous_threshold_s.
var ErrStartupAdmissionStabilityInvariant = errors.New("startup admission: state_min_stability_s * 5 must be <= continuous_threshold_s (AD22)")

type TransportConfig struct {
	Protocol     TransportProtocol
	Network      string
	Address      string
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	DialTimeout  time.Duration
	Dial         func(ctx context.Context, network, address string, timeout time.Duration) (net.Conn, error)
}

// M2MGraphQLConfig configures the dedicated public M2M API listener. The field
// and CLI prefix retain their pre-v1 name. The listener serves GraphQL only.
// An all-zero value is disabled. Any partially populated value is rejected by
// the command runtime rather than being silently enabled. An enabled listener
// requires the listen address, server identity, server certificate and key and
// at least one allowed asset. Client certificates are not authenticated.
type M2MGraphQLConfig struct {
	ListenAddr     string
	ServerName     string
	ServerCertFile string
	ServerKeyFile  string
	AllowedAssets  []string
}

// PortalPVConfig enables the Portal PV BFF. It is disabled by default.
type PortalPVConfig struct {
	SemanticEnabled bool
	M2MURL          string
	M2MServerName   string
	M2MCAFile       string
	M2MClientCert   string
	M2MClientKey    string
	AssetRef        string
}

// PortalStorageConfig is an independently disabled, read-only BFF for the
// versioned SemReg storage projection. It deliberately does not expose any
// operation or native fallback fields.
type PortalStorageConfig = PortalPVConfig

func (config PortalPVConfig) Validate() error {
	fields := []string{config.M2MURL, config.M2MServerName, config.M2MCAFile, config.M2MClientCert, config.M2MClientKey, config.AssetRef}
	if !config.SemanticEnabled {
		for _, field := range fields {
			if strings.TrimSpace(field) != "" {
				return errors.New("disabled Portal PV semantic configuration contains active fields")
			}
		}
		return nil
	}
	for _, field := range fields {
		if strings.TrimSpace(field) == "" {
			return errors.New("enabled Portal PV semantic configuration is incomplete")
		}
	}
	return nil
}

// ValidatePortalPV enforces that the Portal semantic BFF can only target the
// configured dedicated M2M listener and one of its admitted assets.
func (cfg Config) ValidatePortalPV() error {
	if err := cfg.PortalPV.Validate(); err != nil {
		return err
	}
	if !cfg.PortalPV.SemanticEnabled {
		return nil
	}
	if cfg.M2MGraphQL.Disabled() {
		return errors.New("portal PV semantic BFF requires the dedicated M2M listener")
	}
	if err := cfg.M2MGraphQL.Validate(); err != nil {
		return errors.New("portal PV semantic BFF requires a valid dedicated M2M listener")
	}
	if cfg.PortalPV.M2MServerName != cfg.M2MGraphQL.ServerName {
		return errors.New("portal PV semantic BFF server identity does not match the dedicated M2M listener")
	}
	parsedURL, err := url.Parse(cfg.PortalPV.M2MURL)
	if err != nil || !parsedURL.IsAbs() || parsedURL.Scheme != "https" || parsedURL.Host == "" ||
		parsedURL.User != nil || parsedURL.RawQuery != "" || parsedURL.Fragment != "" || parsedURL.Opaque != "" ||
		parsedURL.ForceQuery || parsedURL.Path != "/graphql/m2m/v1" || parsedURL.RawPath != "" {
		return errors.New("portal PV semantic BFF URL is invalid")
	}
	hostname := parsedURL.Hostname()
	loopback := strings.EqualFold(hostname, "localhost")
	if address := net.ParseIP(hostname); address != nil {
		loopback = address.IsLoopback()
	}
	if !loopback {
		return errors.New("portal PV semantic BFF URL must use a loopback host")
	}
	_, listenerPort, err := net.SplitHostPort(cfg.M2MGraphQL.ListenAddr)
	if err != nil || listenerPort == "" || parsedURL.Port() == "" || parsedURL.Port() != listenerPort {
		return errors.New("portal PV semantic BFF URL port does not match the dedicated M2M listener")
	}
	for _, asset := range cfg.M2MGraphQL.AllowedAssets {
		if asset == cfg.PortalPV.AssetRef {
			return nil
		}
	}
	return errors.New("portal PV semantic BFF asset is not admitted by the dedicated M2M listener")
}

func (cfg Config) ValidatePortalStorage() error {
	copy := cfg
	copy.PortalPV = cfg.PortalStorage
	if err := copy.ValidatePortalPV(); err != nil {
		return err
	}
	producer := cfg.ModbusTCPConfig.GrowattBMSRS485
	if producer.Enabled && !cfg.M2MGraphQL.Disabled() {
		if !growattStorageOperationFitsDeadline(producer.MaxQuiescence, producer.ResponseTimeout, 10*time.Second, 750*time.Millisecond) {
			return errors.New("growatt storage GraphQL requires MaxQuiescence plus four reads plus 250ms processing and 500ms response headroom below the M2M server deadline")
		}
	}
	if !cfg.PortalStorage.SemanticEnabled {
		return nil
	}
	if !producer.Enabled || producer.AssetID != cfg.PortalStorage.AssetRef {
		return errors.New("portal storage semantic BFF requires the enabled matching Growatt BMS RS-485 producer")
	}
	if !growattStorageOperationFitsDeadline(producer.MaxQuiescence, producer.ResponseTimeout, 5*time.Second, 500*time.Millisecond) {
		return errors.New("portal storage semantic BFF requires MaxQuiescence plus four Growatt reads plus 500ms headroom below the M2M deadline")
	}
	return nil
}

// growattStorageOperationFitsDeadline checks the entire public RTU operation:
// recovery can consume one MaxQuiescence interval before its four serial reads.
// The subtraction/division formulation avoids overflowing time.Duration while
// preserving the strict response-deadline boundary.
func growattStorageOperationFitsDeadline(maxQuiescence, responseTimeout, deadline, headroom time.Duration) bool {
	if maxQuiescence < 0 || responseTimeout <= 0 || deadline <= headroom {
		return false
	}
	budget := deadline - headroom
	if maxQuiescence >= budget {
		return false
	}
	return responseTimeout <= (budget-maxQuiescence-time.Nanosecond)/4
}

func (config M2MGraphQLConfig) Disabled() bool {
	return config.ListenAddr == "" && config.ServerName == "" &&
		config.ServerCertFile == "" && config.ServerKeyFile == "" && len(config.AllowedAssets) == 0
}

func (config M2MGraphQLConfig) Validate() error {
	if config.Disabled() {
		return nil
	}
	if strings.TrimSpace(config.ListenAddr) == "" || strings.TrimSpace(config.ServerName) == "" ||
		strings.TrimSpace(config.ServerCertFile) == "" || strings.TrimSpace(config.ServerKeyFile) == "" ||
		len(config.AllowedAssets) == 0 {
		return errors.New("M2M GraphQL configuration is incomplete")
	}
	assets := make(map[string]struct{}, len(config.AllowedAssets))
	for _, asset := range config.AllowedAssets {
		if strings.TrimSpace(asset) == "" {
			return errors.New("M2M GraphQL configuration contains an empty allowed asset")
		}
		if _, duplicate := assets[asset]; duplicate {
			return errors.New("M2M GraphQL configuration contains a duplicate allowed asset")
		}
		assets[asset] = struct{}{}
	}
	return nil
}

type LocalAddressSnapshot struct {
	Address byte
	Known   bool
	Epoch   uint64
}

type LocalBusAddressSnapshotter interface {
	LocalAddressSnapshot() LocalAddressSnapshot
}

// StartupSourceOverride configures opt-in static-source admission on
// source-selection-capable direct transports per AD09. Default (unset) preserves
// the standard source-address selector warmup path.
type StartupSourceOverride struct {
	// Source is the static source address to use for all Helianthus-
	// originated active frames on source-selection-capable direct transports when
	// this override is set. When nil, override is unset.
	Source *uint8

	// Validate, when true, runs the source-address selector in advisory-only mode in
	// parallel with the override path so the companion-target conflict
	// heuristic can still detect a mismatch and emit a WARN log. Does
	// NOT gate active traffic (active frames fire immediately with the
	// override source). Default: false.
	Validate bool
}

type Config struct {
	ebusConfigurationPresence *bool

	Transport        transport.RawTransport
	PassiveTransport transport.RawTransport // pre-configured passive transport (adapter-direct mode)
	ProxyListenAddr  string                 // TCP listen address for ENH proxy clients (empty disables)
	TransportConfig  TransportConfig
	// HeatingAdapterUnset records that the operator gave an empty adapter
	// address: the heating instance is listed and not started, and the empty
	// address is kept.
	HeatingAdapterUnset      bool
	M2MGraphQL               M2MGraphQLConfig
	PortalPV                 PortalPVConfig
	PortalStorage            PortalStorageConfig
	PortalConfigRoot         string // Host-owned, existing directory for the separate Portal desired record.
	ModbusTCPConfig          ModbusTCPConfig
	BusConfig                protocol.BusConfig
	QueueCapacity            int
	Providers                []registry.PlaneProvider
	ScanOnStart              bool
	ScanSource               byte
	ScanSourceAuto           bool
	StartupProbeTargets      []byte
	StartupCompanionTarget   byte
	ScanTimeout              time.Duration
	ScanRequestTimeout       time.Duration
	ScanInterval             time.Duration
	BackgroundScanInterval   time.Duration
	BootLiveTimeout          time.Duration
	StateMinStabilitySeconds int
	StartupSource            StartupSourceOverride
	DiagnosticFullRangeRetry bool
	// PrometheusEVSEEnabled enables only the detached EVSE SemReg observation
	// section. It neither configures acquisition nor grants a native runtime.
	PrometheusEVSEEnabled bool
	// SemanticInterval is a legacy single-interval semantic polling configuration.
	// Prefer SemanticDiscoveryInterval / SemanticConfigInterval / SemanticStateInterval.
	SemanticInterval                       time.Duration
	SemanticDiscoveryInterval              time.Duration
	SemanticConfigInterval                 time.Duration
	SemanticStateInterval                  time.Duration
	SemanticEnergyInterval                 time.Duration
	SemanticRequestTimeout                 time.Duration
	SemanticReadBreakerFailureBudget       int
	SemanticReadBreakerFailureBudgetSet    bool
	SemanticReadBreakerOpenCooldown        time.Duration
	SemanticReadBreakerHalfOpenProbeLimit  int
	SemanticZonePresenceMissThreshold      int
	SemanticZonePresenceHitThreshold       int
	SemanticDHWStaleTTL                    time.Duration
	SemanticRegulatorRecheckInterval       time.Duration
	SemanticRegulatorAbsenceGrace          time.Duration
	SemanticCachePath                      string
	BroadcastListen                        bool
	PassiveAbsenceThreshold                time.Duration
	PassiveTransactionWatchdog             time.Duration
	PassiveReconnectInitialDelay           time.Duration
	PassiveReconnectMaxDelay               time.Duration
	PassiveDedupActivePublishBudget        time.Duration
	PassiveDedupPassiveDeliveryBudget      time.Duration
	PassiveDedupPendingGraceTimeout        time.Duration
	PassiveDedupActiveFingerprintRetention time.Duration
	PassiveDedupPendingCapacity            int
	PassiveDedupRecoveryHysteresis         time.Duration
	PassiveDedupRecoveryEventThreshold     int
	LocalAddressSnapshotter                LocalBusAddressSnapshotter
	AdmittedSource                         func() byte
	HTTPAddr                               string
	MetricsPath                            string
	GraphQLPath                            string
	SnapshotPath                           string
	SubscriptionPath                       string
	MCPPath                                string
	UIPath                                 string
	PortalPath                             string
	MDNSAdvertise                          bool
	MDNSInstance                           string
	InstanceGUID                           string
	// InstanceGUIDSource is the AD27 provenance tag passed by the
	// add-on alongside InstanceGUID. One of: "runtime_state",
	// "legacy_migrated", "generated", "cli-override". Empty when the
	// flag wasn't supplied (older add-on, direct CLI invocation), in
	// which case the Manager defaults to "cli-override" with a
	// deprecation log.
	InstanceGUIDSource string
	// RuntimeStatePath overrides /data/runtime_state.json for tests +
	// alternate deployments. Empty uses the runtimestate package default.
	RuntimeStatePath                        string
	ObserveFirstEnabled                     bool
	PassiveStateDirectApply                 bool
	PassiveConfigDirectApply                bool
	ExternalWritePolicy                     ObserveFirstExternalWritePolicy
	ObserveFirstFlags                       ObserveFirstFeatureFlags
	ObserveFirstRecentMessageCapacity       int
	ObserveFirstPeriodicityCapacity         int
	ObserveFirstPeriodicityStaleTTL         time.Duration
	ObserveFirstSeriesBudget                int
	ObserveFirstWarmupConnectedWindow       time.Duration
	ObserveFirstWarmupCompletedTransactions int
	ObserveFirstWarmupPostResetWindow       time.Duration
	ObserveFirstWarmupPostResetTransactions int
	ObserveFirstWarmupOuterWindow           time.Duration

	// PassiveCompanionCorroborationInterval is the minimum time between the
	// first qualifying positive acknowledgement of a source and a later one
	// before the source's canonical companion is admitted. Zero or negative
	// falls back to DefaultPassiveCompanionCorroborationInterval.
	PassiveCompanionCorroborationInterval time.Duration

	// EnableStaticSeedTable, when true, plants the
	// helianthus-ebusreg/vaillant/productids static seed entries
	// into the registry at gateway startup. Used to deterministically
	// surface Vaillant addresses that don't respond to active scan
	// (e.g. NETX3 broadcast face 0x04 / 0xFF, SOL00 0xEC). Default
	// false to preserve the strict observe-first AD05 contract;
	// operators opt in via the addon config / CLI flag.
	//
	// Phase post-C P3 (live validation 2026-05-08): NETX3's 0x04
	// face was absent from the registry because broadcast-source
	// frames never carry an ACKCorrelation that would flow through
	// the inserter. Static seed bypasses that gate.
	EnableStaticSeedTable bool

	// PhantomInitiatorRejectBytes is a comma-separated list of hex bytes
	// (e.g. "0x71,0xFD") that the adapter-direct mux's IsKnownInitiatorByte
	// predicate rejects as transient bit-arbitration AND-collision
	// artifacts. When an external session's FAILED winner byte matches
	// one of these values, the byte is suppressed instead of forwarded
	// — preventing downstream consumers (ebusd's bus reconstructor)
	// from mistaking the phantom for a real initiator and advancing
	// their state machine into a stuck state.
	//
	// Default "0x71" preserves the live-HA test bus behavior observed
	// in batch-27 iter7 (F-30): gateway 0x7F AND-collided with
	// initiator 0xF1 yields 0x71, which is NOT a real initiator on
	// that bus. Empty string disables filtering entirely on deployments
	// where 0x71 IS a real initiator. Multi-byte CSV (e.g. "0x71,0xFD")
	// extends rejection to additional phantoms — operators should set
	// this explicitly when deploying onto a bus whose topology differs
	// from the reference. Per Codex P2 thread on PR #634 (batch-24).
	PhantomInitiatorRejectBytes string
}

func DefaultConfig() Config {
	dedupDefaults := defaultPassiveDedupBudgets(protocol.DefaultBusConfig().RetryEnvelope())
	featureFlags := DefaultObserveFirstFeatureFlags()
	return Config{
		TransportConfig: TransportConfig{
			Protocol:     TransportENH,
			Network:      "unix",
			Address:      "/var/run/ebusd/ebusd.socket",
			ReadTimeout:  5 * time.Second,
			WriteTimeout: 5 * time.Second,
			DialTimeout:  5 * time.Second,
		},
		BusConfig:   protocol.DefaultBusConfig(),
		Providers:   vaillantproviders.Default(),
		ScanOnStart: true,
		// Use a non-ebusd default to allow running alongside ebusd without address conflicts.
		ScanSource:  0xF0,
		ScanTimeout: 3 * time.Minute,
		// Per-request scan timeout must accommodate bus/transport latency.
		// 150ms is too aggressive for real-world ENH over TCP setups.
		ScanRequestTimeout:                      400 * time.Millisecond,
		ScanInterval:                            30 * time.Second,
		BackgroundScanInterval:                  2 * time.Hour,
		BootLiveTimeout:                         2 * time.Minute,
		StateMinStabilitySeconds:                StartupAdmissionStateMinStabilitySecondsDefault,
		SemanticInterval:                        1 * time.Minute,
		SemanticDiscoveryInterval:               10 * time.Minute,
		SemanticConfigInterval:                  5 * time.Minute,
		SemanticStateInterval:                   1 * time.Minute,
		SemanticEnergyInterval:                  DefaultSemanticEnergyInterval,
		SemanticRequestTimeout:                  2 * time.Second,
		SemanticReadBreakerFailureBudget:        DefaultSemanticReadFailureBudget,
		SemanticReadBreakerOpenCooldown:         DefaultSemanticReadOpenCooldown,
		SemanticReadBreakerHalfOpenProbeLimit:   DefaultSemanticReadHalfOpenProbeLimit,
		SemanticZonePresenceMissThreshold:       DefaultSemanticZonePresenceMissThreshold,
		SemanticZonePresenceHitThreshold:        DefaultSemanticZonePresenceHitThreshold,
		SemanticDHWStaleTTL:                     DefaultSemanticDHWStaleTTL,
		SemanticRegulatorRecheckInterval:        DefaultSemanticRegulatorRecheckInterval,
		SemanticRegulatorAbsenceGrace:           DefaultSemanticRegulatorAbsenceGrace,
		SemanticCachePath:                       "./semantic_cache.json",
		PassiveAbsenceThreshold:                 10 * time.Second,
		PassiveTransactionWatchdog:              1 * time.Second,
		PassiveReconnectInitialDelay:            1 * time.Second,
		PassiveReconnectMaxDelay:                30 * time.Second,
		PassiveDedupActivePublishBudget:         dedupDefaults.ActivePublishBudget,
		PassiveDedupPassiveDeliveryBudget:       dedupDefaults.PassiveDeliveryBudget,
		PassiveDedupPendingGraceTimeout:         dedupDefaults.PendingGraceTimeout,
		PassiveDedupActiveFingerprintRetention:  dedupDefaults.ActiveFingerprintRetention,
		PassiveDedupPendingCapacity:             dedupDefaults.PendingCapacity,
		PassiveDedupRecoveryHysteresis:          dedupDefaults.RecoveryHysteresis,
		PassiveDedupRecoveryEventThreshold:      dedupDefaults.RecoveryEventThreshold,
		PassiveCompanionCorroborationInterval:   DefaultPassiveCompanionCorroborationInterval,
		HTTPAddr:                                ":8080",
		MetricsPath:                             DefaultMetricsPath,
		GraphQLPath:                             "/graphql",
		SnapshotPath:                            "/snapshot",
		SubscriptionPath:                        "/graphql/subscriptions",
		MCPPath:                                 "/mcp",
		UIPath:                                  "/ui",
		PortalPath:                              "/portal",
		PortalConfigRoot:                        "/data",
		MDNSAdvertise:                           true,
		MDNSInstance:                            "helianthus",
		InstanceGUID:                            "",
		InstanceGUIDSource:                      "",
		RuntimeStatePath:                        "",
		ObserveFirstEnabled:                     featureFlags.ObserveFirstEnabled(),
		PassiveStateDirectApply:                 true,
		PassiveConfigDirectApply:                featureFlags.PassiveConfigDirectApply(),
		ExternalWritePolicy:                     featureFlags.ExternalWritePolicy(),
		ObserveFirstFlags:                       featureFlags,
		ObserveFirstRecentMessageCapacity:       DefaultObserveFirstRecentMessageCapacity,
		ObserveFirstPeriodicityCapacity:         DefaultObserveFirstPeriodicityCapacity,
		ObserveFirstPeriodicityStaleTTL:         DefaultObserveFirstPeriodicityStaleTTL,
		ObserveFirstSeriesBudget:                DefaultObserveFirstSeriesBudget,
		ObserveFirstWarmupConnectedWindow:       DefaultObserveFirstWarmupConnectedWindow,
		ObserveFirstWarmupCompletedTransactions: DefaultObserveFirstWarmupCompletedTransactions,
		ObserveFirstWarmupPostResetWindow:       DefaultObserveFirstWarmupPostResetWindow,
		ObserveFirstWarmupPostResetTransactions: DefaultObserveFirstWarmupPostResetTransactions,
		ObserveFirstWarmupOuterWindow:           DefaultObserveFirstWarmupOuterWindow,
		// F-30 default preserves the live HA test bus behavior
		// (gateway 0x7F & initiator 0xF1 = 0x71). Operators on
		// different buses should override via the
		// --phantom-initiator-reject-bytes CLI flag — empty disables
		// filtering, CSV (e.g. "0x71,0xFD") extends it.
		PhantomInitiatorRejectBytes: "0x71",
	}
}

// Timing units and defaults of the passive duplicate matching budgets.
const (
	dedupAttemptBudgetUnit            = 250 * time.Millisecond
	dedupCollisionResyncBudgetUnit    = 125 * time.Millisecond
	dedupPublicationSlack             = 250 * time.Millisecond
	dedupPendingMatchSlack            = 250 * time.Millisecond
	defaultDedupPassiveDeliveryBudget = 500 * time.Millisecond
	defaultDedupPendingCapacity       = 256
	dedupRecoveryHealthyWindow        = 5 * time.Second
	dedupRecoveryMinimumEvents        = 10
)

type dedupTimingBudgets struct {
	LogicalRequestEnvelope     time.Duration
	ActivePublishBudget        time.Duration
	PassiveDeliveryBudget      time.Duration
	PendingGraceTimeout        time.Duration
	ActiveFingerprintRetention time.Duration
	PendingCapacity            int
	RecoveryHysteresis         time.Duration
	RecoveryEventThreshold     int
}

func deriveDedupTimingBudgets(envelope protocol.BusRetryEnvelope) (dedupTimingBudgets, error) {
	logicalEnvelope := logicalRequestRetryEnvelope(envelope)
	if logicalEnvelope <= 0 {
		return dedupTimingBudgets{}, fmt.Errorf("dedup retry envelope invalid")
	}
	activePublish := logicalEnvelope + dedupPublicationSlack
	pendingGrace := maxDuration(activePublish, defaultDedupPassiveDeliveryBudget) + dedupPendingMatchSlack
	return dedupTimingBudgets{
		LogicalRequestEnvelope:     logicalEnvelope,
		ActivePublishBudget:        activePublish,
		PassiveDeliveryBudget:      defaultDedupPassiveDeliveryBudget,
		PendingGraceTimeout:        pendingGrace,
		ActiveFingerprintRetention: pendingGrace + defaultDedupPassiveDeliveryBudget,
		PendingCapacity:            defaultDedupPendingCapacity,
		RecoveryHysteresis:         dedupRecoveryHealthyWindow,
		RecoveryEventThreshold:     dedupRecoveryMinimumEvents,
	}, nil
}

func defaultPassiveDedupBudgets(envelope protocol.BusRetryEnvelope) dedupTimingBudgets {
	budgets, err := deriveDedupTimingBudgets(envelope)
	if err != nil {
		return dedupTimingBudgets{
			PendingCapacity:        defaultDedupPendingCapacity,
			RecoveryHysteresis:     dedupRecoveryHealthyWindow,
			RecoveryEventThreshold: dedupRecoveryMinimumEvents,
		}
	}
	return budgets
}

func logicalRequestRetryEnvelope(envelope protocol.BusRetryEnvelope) time.Duration {
	policy := envelope.InitiatorTarget
	if envelope.InitiatorInitiator.TimeoutRetries+envelope.InitiatorInitiator.NACKRetries >
		envelope.InitiatorTarget.TimeoutRetries+envelope.InitiatorTarget.NACKRetries {
		policy = envelope.InitiatorInitiator
	}

	timeoutRetries := maxInt(policy.TimeoutRetries, 0)
	nackRetries := maxInt(policy.NACKRetries, 0)
	collisionResync := maxInt(envelope.CollisionResyncSYNCount, 0)

	return time.Duration(1+timeoutRetries+nackRetries)*dedupAttemptBudgetUnit +
		time.Duration(collisionResync)*dedupCollisionResyncBudgetUnit
}

func maxDuration(left, right time.Duration) time.Duration {
	if left >= right {
		return left
	}
	return right
}

func maxInt(left, right int) int {
	if left >= right {
		return left
	}
	return right
}

// passiveCompanionCorroborationInterval returns the configured companion
// corroboration interval, or the default when it is zero or negative.
func (cfg Config) passiveCompanionCorroborationInterval() time.Duration {
	if cfg.PassiveCompanionCorroborationInterval <= 0 {
		return DefaultPassiveCompanionCorroborationInterval
	}
	return cfg.PassiveCompanionCorroborationInterval
}

func applyDefaults(cfg Config) Config {
	if cfg.BusConfig == (protocol.BusConfig{}) {
		cfg.BusConfig = protocol.DefaultBusConfig()
	}
	if cfg.Providers == nil {
		cfg.Providers = vaillantproviders.Default()
	}
	if cfg.ScanSource == 0 && !cfg.ScanSourceAuto {
		cfg.ScanSource = 0xF0
	}
	if cfg.ScanTimeout == 0 {
		cfg.ScanTimeout = 3 * time.Minute
	}
	if cfg.ScanRequestTimeout == 0 {
		cfg.ScanRequestTimeout = 150 * time.Millisecond
	}
	if cfg.ScanInterval == 0 {
		cfg.ScanInterval = 30 * time.Second
	}
	if cfg.BackgroundScanInterval < 0 {
		cfg.BackgroundScanInterval = 0
	}
	if cfg.BootLiveTimeout == 0 {
		cfg.BootLiveTimeout = 2 * time.Minute
	}
	if cfg.StateMinStabilitySeconds == 0 {
		cfg.StateMinStabilitySeconds = StartupAdmissionStateMinStabilitySecondsDefault
	}
	if cfg.SemanticInterval == 0 {
		cfg.SemanticInterval = 1 * time.Minute
	}
	if cfg.SemanticStateInterval == 0 {
		cfg.SemanticStateInterval = cfg.SemanticInterval
	}
	if cfg.SemanticConfigInterval == 0 {
		cfg.SemanticConfigInterval = 5 * time.Minute
	}
	if cfg.SemanticDiscoveryInterval == 0 {
		cfg.SemanticDiscoveryInterval = 10 * time.Minute
	}
	if cfg.SemanticEnergyInterval <= 0 {
		cfg.SemanticEnergyInterval = DefaultSemanticEnergyInterval
	}
	if cfg.SemanticRequestTimeout == 0 {
		cfg.SemanticRequestTimeout = 2 * time.Second
	}
	if !cfg.SemanticReadBreakerFailureBudgetSet && cfg.SemanticReadBreakerFailureBudget == 0 {
		cfg.SemanticReadBreakerFailureBudget = DefaultSemanticReadFailureBudget
	}
	if cfg.SemanticReadBreakerOpenCooldown == 0 {
		cfg.SemanticReadBreakerOpenCooldown = DefaultSemanticReadOpenCooldown
	}
	if cfg.SemanticReadBreakerHalfOpenProbeLimit == 0 {
		cfg.SemanticReadBreakerHalfOpenProbeLimit = DefaultSemanticReadHalfOpenProbeLimit
	}
	if cfg.SemanticZonePresenceMissThreshold <= 0 {
		cfg.SemanticZonePresenceMissThreshold = DefaultSemanticZonePresenceMissThreshold
	}
	if cfg.SemanticZonePresenceHitThreshold <= 0 {
		cfg.SemanticZonePresenceHitThreshold = DefaultSemanticZonePresenceHitThreshold
	}
	if cfg.SemanticDHWStaleTTL <= 0 {
		cfg.SemanticDHWStaleTTL = DefaultSemanticDHWStaleTTL
	}
	if cfg.SemanticRegulatorRecheckInterval <= 0 {
		cfg.SemanticRegulatorRecheckInterval = DefaultSemanticRegulatorRecheckInterval
	}
	if cfg.SemanticRegulatorAbsenceGrace <= 0 {
		cfg.SemanticRegulatorAbsenceGrace = DefaultSemanticRegulatorAbsenceGrace
	}
	if cfg.SemanticCachePath == "" {
		cfg.SemanticCachePath = "./semantic_cache.json"
	}
	if cfg.PassiveAbsenceThreshold <= 0 {
		cfg.PassiveAbsenceThreshold = 10 * time.Second
	}
	if cfg.PassiveTransactionWatchdog <= 0 {
		cfg.PassiveTransactionWatchdog = 1 * time.Second
	}
	if cfg.PassiveReconnectInitialDelay <= 0 {
		cfg.PassiveReconnectInitialDelay = 1 * time.Second
	}
	if cfg.PassiveReconnectMaxDelay <= 0 {
		cfg.PassiveReconnectMaxDelay = 30 * time.Second
	}
	dedupDefaults := defaultPassiveDedupBudgets(cfg.BusConfig.RetryEnvelope())
	if cfg.PassiveDedupActivePublishBudget <= 0 {
		cfg.PassiveDedupActivePublishBudget = dedupDefaults.ActivePublishBudget
	}
	if cfg.PassiveDedupPassiveDeliveryBudget <= 0 {
		cfg.PassiveDedupPassiveDeliveryBudget = dedupDefaults.PassiveDeliveryBudget
	}
	if cfg.PassiveDedupPendingGraceTimeout <= 0 {
		cfg.PassiveDedupPendingGraceTimeout = dedupDefaults.PendingGraceTimeout
	}
	if cfg.PassiveDedupActiveFingerprintRetention <= 0 {
		cfg.PassiveDedupActiveFingerprintRetention = dedupDefaults.ActiveFingerprintRetention
	}
	if cfg.PassiveDedupPendingCapacity <= 0 {
		cfg.PassiveDedupPendingCapacity = dedupDefaults.PendingCapacity
	}
	if cfg.PassiveDedupRecoveryHysteresis <= 0 {
		cfg.PassiveDedupRecoveryHysteresis = dedupDefaults.RecoveryHysteresis
	}
	if cfg.PassiveDedupRecoveryEventThreshold <= 0 {
		cfg.PassiveDedupRecoveryEventThreshold = dedupDefaults.RecoveryEventThreshold
	}
	cfg.PassiveCompanionCorroborationInterval = cfg.passiveCompanionCorroborationInterval()
	if cfg.Transport == nil {
		if cfg.TransportConfig.Protocol == "" {
			cfg.TransportConfig.Protocol = TransportENH
		}
		if cfg.TransportConfig.Network == "" {
			cfg.TransportConfig.Network = "unix"
		}
		if cfg.TransportConfig.Address == "" && !cfg.HeatingAdapterUnset {
			cfg.TransportConfig.Address = "/var/run/ebusd/ebusd.socket"
		}
		if cfg.TransportConfig.ReadTimeout == 0 {
			cfg.TransportConfig.ReadTimeout = 5 * time.Second
		}
		if cfg.TransportConfig.WriteTimeout == 0 {
			cfg.TransportConfig.WriteTimeout = 5 * time.Second
		}
		if cfg.TransportConfig.DialTimeout == 0 {
			cfg.TransportConfig.DialTimeout = 5 * time.Second
		}
	}
	if cfg.HTTPAddr == "" {
		cfg.HTTPAddr = ":8080"
	}
	if cfg.MetricsPath == "" {
		cfg.MetricsPath = DefaultMetricsPath
	}
	if cfg.GraphQLPath == "" {
		cfg.GraphQLPath = "/graphql"
	}
	if cfg.SnapshotPath == "" {
		cfg.SnapshotPath = "/snapshot"
	}
	if cfg.SubscriptionPath == "" {
		cfg.SubscriptionPath = "/graphql/subscriptions"
	}
	if cfg.MCPPath == "" {
		cfg.MCPPath = "/mcp"
	}
	if cfg.UIPath == "" {
		cfg.UIPath = "/ui"
	}
	if cfg.PortalPath == "" {
		cfg.PortalPath = "/portal"
	}
	if cfg.MDNSInstance == "" {
		cfg.MDNSInstance = "helianthus"
	}
	cfg.InstanceGUID = strings.TrimSpace(cfg.InstanceGUID)
	if cfg.ObserveFirstRecentMessageCapacity <= 0 {
		cfg.ObserveFirstRecentMessageCapacity = DefaultObserveFirstRecentMessageCapacity
	}
	if cfg.ObserveFirstPeriodicityCapacity <= 0 {
		cfg.ObserveFirstPeriodicityCapacity = DefaultObserveFirstPeriodicityCapacity
	}
	if cfg.ObserveFirstPeriodicityStaleTTL <= 0 {
		cfg.ObserveFirstPeriodicityStaleTTL = DefaultObserveFirstPeriodicityStaleTTL
	}
	if cfg.ObserveFirstSeriesBudget <= 0 {
		cfg.ObserveFirstSeriesBudget = DefaultObserveFirstSeriesBudget
	}
	// When PassiveTransport is pre-configured (adapter-direct mode), zero
	// warmup thresholds are intentional — warmup is skipped because the
	// passive stream only sees third-party traffic and warmup would stall.
	// Preserve the explicit zeros; only apply defaults for other modes.
	//
	// This guard is correct: PassiveTransport is ONLY set by
	// wireAdapterDirect() in main.go — proxy and ebusd-tcp modes leave
	// it nil, so warmup defaults are always applied for those transports.
	if cfg.PassiveTransport == nil {
		if cfg.ObserveFirstWarmupConnectedWindow <= 0 {
			cfg.ObserveFirstWarmupConnectedWindow = DefaultObserveFirstWarmupConnectedWindow
		}
		if cfg.ObserveFirstWarmupCompletedTransactions <= 0 {
			cfg.ObserveFirstWarmupCompletedTransactions = DefaultObserveFirstWarmupCompletedTransactions
		}
		if cfg.ObserveFirstWarmupPostResetWindow <= 0 {
			cfg.ObserveFirstWarmupPostResetWindow = DefaultObserveFirstWarmupPostResetWindow
		}
		if cfg.ObserveFirstWarmupPostResetTransactions <= 0 {
			cfg.ObserveFirstWarmupPostResetTransactions = DefaultObserveFirstWarmupPostResetTransactions
		}
	}
	if cfg.ObserveFirstWarmupOuterWindow <= 0 {
		cfg.ObserveFirstWarmupOuterWindow = DefaultObserveFirstWarmupOuterWindow
	}
	flags := NormalizeObserveFirstFeatureFlags(cfg.ObserveFirstEnabled, cfg.PassiveStateDirectApply, cfg.PassiveConfigDirectApply, cfg.ExternalWritePolicy)
	if cfg.ExternalWritePolicy == "" && !cfg.ObserveFirstEnabled && !cfg.PassiveStateDirectApply && !cfg.PassiveConfigDirectApply && cfg.ObserveFirstFlags.configured() {
		flags = NormalizeObserveFirstFeatureFlagsFromView(cfg.ObserveFirstFlags)
	}
	cfg.ObserveFirstFlags = flags
	cfg.ObserveFirstEnabled = flags.ObserveFirstEnabled()
	cfg.PassiveStateDirectApply = flags.PassiveStateDirectApply()
	cfg.PassiveConfigDirectApply = flags.PassiveConfigDirectApply()
	cfg.ExternalWritePolicy = flags.ExternalWritePolicy()
	return cfg
}

// ValidateStartupAdmissionStability enforces AD22.
func ValidateStartupAdmissionStability(stateMinStabilitySeconds int) error {
	if stateMinStabilitySeconds < StartupAdmissionStateMinStabilitySecondsMin || stateMinStabilitySeconds > StartupAdmissionStateMinStabilitySecondsMax {
		return fmt.Errorf("%w: state_min_stability_s=%d out of range [%d, %d]",
			ErrStartupAdmissionStabilityInvariant,
			stateMinStabilitySeconds,
			StartupAdmissionStateMinStabilitySecondsMin,
			StartupAdmissionStateMinStabilitySecondsMax)
	}
	if stateMinStabilitySeconds*5 > StartupAdmissionContinuousThresholdSeconds {
		return fmt.Errorf("%w: got state_min_stability_s=%d, continuous_threshold_s=%d",
			ErrStartupAdmissionStabilityInvariant,
			stateMinStabilitySeconds,
			StartupAdmissionContinuousThresholdSeconds)
	}
	return nil
}
