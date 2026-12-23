package main

// These tests characterize startup ordering, runtime-state identity and the
// operator surfaces. Startup uses the owning driver on a scripted local
// endpoint. The status cases retain their isolated fixtures.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/releasecheck"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mdns"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
)

const (
	rccGUID      = "00000000-0000-4000-8000-0000000000c1"
	rccGUIDOther = "00000000-0000-4000-8000-0000000000c2"
	// rccFailSafe bounds channel waits that complete immediately on current
	// production; it is never used to establish ordering.
	rccFailSafe = 10 * time.Second
)

type rccPinned struct {
	label     string
	got       string
	want      string
	changesBy string
}

func requireRCCPinned(t *testing.T, pins []rccPinned) {
	t.Helper()
	failed := false
	for _, pin := range pins {
		if pin.got != pin.want {
			failed = true
			t.Errorf("%s drifted (changes when: %s)\n want: %s\n  got: %s", pin.label, pin.changesBy, pin.want, pin.got)
		}
	}
	if failed {
		var observed strings.Builder
		for _, pin := range pins {
			fmt.Fprintf(&observed, "%s: %q\n", pin.label, pin.got)
		}
		t.Logf("--- observed ---\n%s--- observed ---", observed.String())
	}
}

type rccRecorder struct {
	mu     sync.Mutex
	events []string
}

func (recorder *rccRecorder) add(format string, args ...any) {
	recorder.mu.Lock()
	recorder.events = append(recorder.events, fmt.Sprintf(format, args...))
	recorder.mu.Unlock()
}

func (recorder *rccRecorder) joined() string {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	return strings.Join(recorder.events, " -> ")
}

func rccFileState(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return "absent"
	}
	var file struct {
		Meta struct {
			InstanceGUID string `json:"instance_guid"`
		} `json:"meta"`
	}
	if json.Unmarshal(data, &file) != nil {
		return "corrupt"
	}
	if file.Meta.InstanceGUID == "" {
		return "present(guid=empty)"
	}
	if file.Meta.InstanceGUID == rccGUID {
		return "present(guid=configured)"
	}
	return "present(guid=other)"
}

type rccConfig = ebusgateway.Config
type rccBusObservability = ebusgateway.BusObservabilityStore

type rccDialMode int

const (
	rccDialHealthyAfterRelease rccDialMode = iota
	rccDialBlockedUntilCanceled
	rccDialFailing
)

type rccLifecycleOptions struct {
	dial              rccDialMode
	scanOnStart       bool
	cancelAt          string // "http" or "background"
	releaseDialAtHTTP bool
	// observability makes the observe-first wiring return a bus
	// observability store instead of none.
	observability bool
	// configure, when set, adjusts the gateway configuration before run.
	configure func(*ebusgateway.Config)
}

type rccLifecycleResult struct {
	events    string
	runErr    error
	dialCalls int32
}

// runRCCLifecycle records the state file and the actual owned transport at
// each boundary. No startup hook substitutes for the driver's scan.
func runRCCLifecycle(t *testing.T, options rccLifecycleOptions) rccLifecycleResult {
	t.Helper()
	originalHTTP := startHTTPServerFn
	originalRelease := startGatewayReleaseChecker
	t.Cleanup(func() {
		startHTTPServerFn = originalHTTP
		startGatewayReleaseChecker = originalRelease
	})

	statePath := filepath.Join(t.TempDir(), "runtime_state.json")
	recorder := &rccRecorder{}
	ctx, cancel := context.WithTimeout(context.Background(), 3*rccFailSafe)
	defer cancel()
	initStarted := make(chan struct{})
	httpReady := make(chan struct{})
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuseArbitration.Store(true)
	var initOnce sync.Once
	initReply := func(_ int, _ int) []byte {
		initOnce.Do(func() {
			recorder.add("owned_transport(runtime_state=%s)", rccFileState(statePath))
			close(initStarted)
		})
		switch options.dial {
		case rccDialFailing:
			frame := scriptEncode(scriptReplyFault, 0x01)
			return frame[:]
		case rccDialBlockedUntilCanceled:
			return nil
		default:
			if !options.releaseDialAtHTTP {
				return scriptReset(0x01)
			}
			select {
			case <-httpReady:
				return scriptReset(0x01)
			case <-ctx.Done():
				return nil
			}
		}
	}
	endpoint.initReply.Store(&initReply)

	startGatewayReleaseChecker = func(*releasecheck.Checker, context.Context) {
		recorder.add("release_checker(runtime_state=%s)", rccFileState(statePath))
	}
	startHTTPServerFn = func(_ context.Context, _ rccConfig, builder *graphql.Builder, _ *graphql.BroadcastHub, _ graphql.SemanticProvider, schedule mcp.ScheduleWriter, _ mcp.ConfigWriter, _ *rccBusObservability) (*http.Server, mdns.Advertiser, error) {
		constructionStarted := false
		select {
		case <-initStarted:
			constructionStarted = true
		case <-ctx.Done():
		}
		_, admitted := builder.AdmittedMutationSource()
		writeResult, _ := schedule.SetZoneTimeProgram(context.Background(), 0, 0, nil)
		recorder.add("http_shell(runtime_state=%s construction_started=%v admitted=%v schedule_write=%s)",
			rccFileState(statePath), constructionStarted, admitted, writeResult.Error)
		close(httpReady)
		if options.dial != rccDialHealthyAfterRelease || options.cancelAt == "http" || !options.scanOnStart {
			cancel()
			if options.dial == rccDialBlockedUntilCanceled {
				endpoint.drop()
			}
		}
		return nil, nil, nil
	}

	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.TransportConfig.DialTimeout = time.Second
	cfg.BroadcastListen = options.observability
	cfg.ObserveFirstEnabled = false
	cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	cfg.ScanOnStart = options.scanOnStart
	cfg.ScanInterval = time.Hour
	cfg.StartupProbeTargets = []byte{connectedSiteAddresses.heatSource}
	cfg.RuntimeStatePath = statePath
	cfg.InstanceGUID = rccGUID
	cfg.InstanceGUIDSource = "runtime_state"
	if options.configure != nil {
		options.configure(&cfg)
	}

	done := make(chan error, 1)
	go func() { done <- run(ctx, cfg) }()
	var runErr error
	exited := false
	if options.dial == rccDialHealthyAfterRelease && options.scanOnStart && options.cancelAt != "http" {
		awaitConnectedCondition(t, ctx, "owned startup scan after HTTP", func() bool {
			select {
			case runErr = <-done:
				exited = true
				return true
			case <-httpReady:
				if endpoint.requestCount(1, scriptRequestStart) == 0 {
					return false
				}
				scan, err := heatingFactory().StartupScanSignals(heatingInstanceKey)
				if err != nil {
					return false
				}
				select {
				case <-scan.FirstPassDone:
					return true
				default:
					return false
				}
			default:
				return false
			}
		})
		if !exited {
			recorder.add("owned_discovery_scan")
			cancel()
		}
	}
	if !exited {
		select {
		case runErr = <-done:
		case <-time.After(3 * rccFailSafe):
			t.Fatalf("runGatewayLifecycle did not return; trace so far: %s", recorder.joined())
		}
	}
	if options.dial != rccDialHealthyAfterRelease && endpoint.requestCount(1, scriptRequestStart) != 0 {
		recorder.add("unexpected_owned_scan")
	}
	return rccLifecycleResult{events: recorder.joined(), runErr: runErr, dialCalls: int32(endpoint.sessionCount())}
}

func rccErr(err error) string {
	if err == nil {
		return "nil"
	}
	return "error"
}

// TestRuntimeControlCharacterizationLifecycleOrderingHealthy pins the startup
// order for a delayed but healthy eBUS endpoint with startup scan enabled.
func TestRuntimeControlCharacterizationLifecycleOrderingHealthy(t *testing.T) {
	result := runRCCLifecycle(t, rccLifecycleOptions{dial: rccDialHealthyAfterRelease, scanOnStart: true, releaseDialAtHTTP: true})
	requireRCCPinned(t, []rccPinned{
		{
			label: "startup order",
			got:   result.events,
			want: "release_checker(runtime_state=absent)" +
				" -> owned_transport(runtime_state=present(guid=configured))" +
				" -> http_shell(runtime_state=present(guid=configured) construction_started=true admitted=false schedule_write=source selection not active)" +
				" -> owned_discovery_scan",
			changesBy: "1a.2 registry seam or 1b durable control reorders sidecars, runtime-state load, driver start, HTTP shell or the WaitRunning-gated scan phase",
		},
		{label: "run result", got: rccErr(result.runErr), want: "nil", changesBy: "1b durable control returns a service-level stop error"},
		{label: "dial attempts", got: fmt.Sprint(result.dialCalls), want: "1", changesBy: "the owning driver opens more than one connection with passive observation disabled"},
	})
}

// TestRuntimeControlCharacterizationSlowAndFailingBootstrapShell pins the
// HTTP-shell-first behaviour when eBUS construction is slow or failing.
func TestRuntimeControlCharacterizationSlowAndFailingBootstrapShell(t *testing.T) {
	const shellPrefix = "release_checker(runtime_state=absent)" +
		" -> owned_transport(runtime_state=present(guid=configured))" +
		" -> http_shell(runtime_state=present(guid=configured) construction_started=true admitted=false schedule_write=source selection not active)"
	cases := []struct {
		name      string
		options   rccLifecycleOptions
		want      string
		changesBy string
	}{
		{
			name:      "slow_construction_scan_on_start_canceled_before_running",
			options:   rccLifecycleOptions{dial: rccDialBlockedUntilCanceled, scanOnStart: true},
			want:      shellPrefix,
			changesBy: "1b durable control starts the semantic poller or scans without waiting for the first RUNNING generation (WaitRunning gate today returns before any scan work when canceled)",
		},
		{
			name:      "failing_construction_scan_on_start_canceled_before_running",
			options:   rccLifecycleOptions{dial: rccDialFailing, scanOnStart: true},
			want:      shellPrefix,
			changesBy: "1b durable control changes WaitRunning gating while the driver is in BACKOFF",
		},
		{
			// G5 shell integration (#1222): post-start work is owned by an
			// admitted generation, so a failing endpoint runs none of it
			// with or without startup scan; the shell still starts.
			name:      "failing_construction_without_startup_scan",
			options:   rccLifecycleOptions{dial: rccDialFailing, scanOnStart: false},
			want:      shellPrefix,
			changesBy: "a later change runs post-start eBUS work without an admitted generation",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := runRCCLifecycle(t, tc.options)
			requireRCCPinned(t, []rccPinned{
				{label: "startup order", got: result.events, want: tc.want, changesBy: tc.changesBy},
				{label: "run result", got: rccErr(result.runErr), want: "nil", changesBy: "1b durable control reports bootstrap failure as a process error (today the eBUS failure is categorical driver state, never fatal)"},
				{label: "construction attempted", got: fmt.Sprint(result.dialCalls >= 1), want: "true", changesBy: "1a.2 registry seam defers construction until a control request"},
			})
		})
	}
}

// TestRuntimeControlCharacterizationStatusSurfaces pins GraphQL daemon/adapter
// status and the MCP runtime status data produced by the gateway status
// providers before and after an admission.
func TestRuntimeControlCharacterizationStatusSurfaces(t *testing.T) {
	buildInfo := gatewayBuildInfo{ReleaseVersion: "0.0.0-char", BuildID: "char-build"}
	semantic := graphql.NewLiveSemanticProvider()
	semantic.SetAdapterHardwareInfo(&graphql.AdapterHardwareInfo{FirmwareVersion: "char-adapter-1"})

	cases := []struct {
		name      string
		semantic  graphql.SemanticProvider
		admitted  func() (byte, bool)
		updates   func() bool
		want      string
		changesBy string
	}{
		{
			name:      "pre_admission_no_adapter_identity",
			admitted:  func() (byte, bool) { return 0, false },
			want:      `graphql={"adapter_status":{"firmware_version":"","initiator_address":"","status":"unknown","updates_available":false},"daemon_status":{"firmware_version":"0.0.0-char","initiator_address":"","status":"running","updates_available":false}} mcp={"adapter_status":{"firmware_version":"","status":"unknown","updates_available":false},"daemon_status":{"firmware_version":"0.0.0-char","initiator_address":"auto","status":"running","updates_available":false},"vaillant_regulator_capability":"UNKNOWN"}`,
			changesBy: "1b durable control unifies the pre-admission initiator projection (GraphQL empty vs MCP auto today) or adds driver state to status",
		},
		{
			name:      "admitted_with_adapter_identity_and_cached_update",
			semantic:  semantic,
			admitted:  func() (byte, bool) { return 0x1A, true },
			updates:   func() bool { return true },
			want:      `graphql={"adapter_status":{"firmware_version":"char-adapter-1","initiator_address":"","status":"running","updates_available":false},"daemon_status":{"firmware_version":"0.0.0-char","initiator_address":"0x1A","status":"running","updates_available":true}} mcp={"adapter_status":{"firmware_version":"char-adapter-1","status":"running","updates_available":false},"daemon_status":{"firmware_version":"0.0.0-char","initiator_address":"0x1A","status":"running","updates_available":true},"vaillant_regulator_capability":"UNKNOWN"}`,
			changesBy: "1b durable control or 1c bridge changes admitted status projection",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			builder := graphql.NewBuilder(nil, nil)
			builder.SetStatusProvider(newRuntimeStatusProviderForBuild(tc.semantic, tc.admitted, buildInfo, tc.updates))
			handler, err := graphql.NewHandler(builder)
			if err != nil {
				t.Fatalf("graphql.NewHandler() error = %v", err)
			}
			request := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{ daemon_status { status firmware_version updates_available initiator_address } adapter_status { status firmware_version updates_available initiator_address } }"}`))
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			var graphQLPayload struct {
				Data   map[string]any `json:"data"`
				Errors any            `json:"errors"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &graphQLPayload); err != nil || graphQLPayload.Errors != nil {
				t.Fatalf("GraphQL response = %s (err=%v)", response.Body.String(), err)
			}
			graphQLData, _ := json.Marshal(graphQLPayload.Data)

			server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
			if err != nil {
				t.Fatalf("mcp.NewServer() error = %v", err)
			}
			server.SetStatusProvider(newMCPRuntimeStatusProviderForBuild(tc.semantic, tc.admitted, buildInfo, tc.updates))
			envelope := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_runtime_status_get", `{}`)
			mcpData, _ := json.Marshal(envelope["data"])
			requireRCCPinned(t, []rccPinned{{
				label:     "status surfaces",
				got:       fmt.Sprintf("graphql=%s mcp=%s", graphQLData, mcpData),
				want:      tc.want,
				changesBy: tc.changesBy,
			}})
		})
	}
}

// TestRuntimeControlCharacterizationPortalReadiness pins the readiness
// projection and how Portal health/bootstrap expose it.
func TestRuntimeControlCharacterizationPortalReadiness(t *testing.T) {
	ready := func() string { return "READY" }
	degraded := func() string { return "DEGRADED" }
	cases := []struct {
		name      string
		proxy     func() string
		status    runtimecontrol.DriverStatus
		want      string
		changesBy string
	}{
		{name: "eebus_disabled_no_proxy", status: runtimecontrol.DriverStatus{ObservedState: drivermanager.ObservedDisabled},
			want:      `readiness={"process_readiness":"READY","http_readiness":"READY","proxy_readiness":"DISABLED","eebus_readiness":"DISABLED"} eebus_admin_capability=false eebus_admin_endpoint=""`,
			changesBy: "1b durable control derives process/HTTP readiness from service state instead of constant READY"},
		{name: "eebus_starting_proxy_degraded", proxy: degraded, status: runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedStarting},
			want:      `readiness={"process_readiness":"READY","http_readiness":"READY","proxy_readiness":"DEGRADED","eebus_readiness":"STARTING"} eebus_admin_capability=false eebus_admin_endpoint=""`,
			changesBy: "1b durable control exposes STARTING as not-ready process readiness"},
		{name: "eebus_running_proxy_ready", proxy: ready, status: runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedRunning},
			want:      `readiness={"process_readiness":"READY","http_readiness":"READY","proxy_readiness":"READY","eebus_readiness":"READY"} eebus_admin_capability=true eebus_admin_endpoint="/eebus-admin"`,
			changesBy: "1c bridge changes how eeBUS admin availability is gated"},
		{name: "eebus_backoff_without_reason", proxy: ready, status: runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedBackoff},
			want:      `readiness={"process_readiness":"READY","http_readiness":"READY","proxy_readiness":"READY","eebus_readiness":"DEGRADED","eebus_degraded_reason":"UNKNOWN_STARTUP_FAILURE"} eebus_admin_capability=false eebus_admin_endpoint=""`,
			changesBy: "1b durable control distinguishes BACKOFF from DEGRADED in readiness"},
		{name: "eebus_degraded_with_reason", status: runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedFailed, Reason: drivermanager.ReasonConfigInvalid},
			want:      `readiness={"process_readiness":"READY","http_readiness":"READY","proxy_readiness":"DISABLED","eebus_readiness":"DEGRADED","eebus_degraded_reason":"CONFIGURATION_INVALID"} eebus_admin_capability=false eebus_admin_endpoint=""`,
			changesBy: "eeBUS degraded reason vocabulary changes"},
		{name: "eebus_stopped", status: runtimecontrol.DriverStatus{Enabled: true, ObservedState: drivermanager.ObservedStopped},
			want:      `readiness={"process_readiness":"READY","http_readiness":"READY","proxy_readiness":"DISABLED","eebus_readiness":"DEGRADED","eebus_degraded_reason":"UNKNOWN_STARTUP_FAILURE"} eebus_admin_capability=false eebus_admin_endpoint=""`,
			changesBy: "1b durable control reports an operator-stopped sidecar as STOPPED instead of DEGRADED"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			peer := tc.status
			proxy := tc.proxy
			handler := portal.NewHandler(portal.Options{
				GatewayVersion: "0.0.0-char",
				BuildID:        "char-build",
				EEBusAdminPath: "/eebus-admin",
				Readiness:      func() portal.RuntimeReadiness { return projectGatewayReadiness(proxy, peer) },
			})
			health := httptest.NewRecorder()
			handler.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
			var healthPayload map[string]json.RawMessage
			if err := json.Unmarshal(health.Body.Bytes(), &healthPayload); err != nil {
				t.Fatalf("health body = %s: %v", health.Body.String(), err)
			}
			var timeUTC string
			_ = json.Unmarshal(healthPayload["time_utc"], &timeUTC)
			if _, err := time.Parse(time.RFC3339, timeUTC); err != nil {
				t.Errorf("health time_utc %q is not RFC 3339 (changes when: health drops wall-clock time)", timeUTC)
			}
			var status, version, build string
			_ = json.Unmarshal(healthPayload["status"], &status)
			_ = json.Unmarshal(healthPayload["gateway_version"], &version)
			_ = json.Unmarshal(healthPayload["build_id"], &build)

			bootstrap := httptest.NewRecorder()
			handler.ServeHTTP(bootstrap, httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil))
			var bootstrapPayload struct {
				Capabilities map[string]bool   `json:"capabilities"`
				Endpoints    map[string]string `json:"endpoints"`
			}
			if err := json.Unmarshal(bootstrap.Body.Bytes(), &bootstrapPayload); err != nil {
				t.Fatalf("bootstrap body = %s: %v", bootstrap.Body.String(), err)
			}
			requireRCCPinned(t, []rccPinned{
				{label: "health envelope", got: fmt.Sprintf("status=%s version=%s build=%s code=%d", status, version, build, health.Code),
					want: "status=ok version=0.0.0-char build=char-build code=200", changesBy: "1b durable control reports service state in health status"},
				{label: "readiness", got: fmt.Sprintf("readiness=%s eebus_admin_capability=%v eebus_admin_endpoint=%q", healthPayload["readiness"], bootstrapPayload.Capabilities["eebus_admin"], bootstrapPayload.Endpoints["eebus_admin"]),
					want: tc.want, changesBy: tc.changesBy},
			})
		})
	}
}

// TestRuntimeControlCharacterizationRuntimeStateGUID pins how the configured
// instance GUID is normalised and persisted by runtime-state initialisation.
func TestRuntimeControlCharacterizationRuntimeStateGUID(t *testing.T) {
	normalizations := []struct {
		input string
		want  string
	}{
		{input: "  " + strings.ToUpper(rccGUID) + "  ", want: rccGUID},
		{input: "", want: ""},
		{input: "00000000-0000-1000-8000-0000000000c1", want: "error"},
		{input: "not-a-guid", want: "error"},
	}
	var normalized []string
	for _, tc := range normalizations {
		got, err := normalizeInstanceGUID(tc.input)
		if err != nil {
			got = "error"
		}
		normalized = append(normalized, fmt.Sprintf("%q=>%q", strings.TrimSpace(tc.input), got))
	}

	type guidCase struct {
		name     string
		existing string
		guid     string
		want     string
	}
	persisted := func(t *testing.T, tc guidCase) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "runtime_state.json")
		if tc.existing != "" {
			body := fmt.Sprintf(`{"schema_version":1,"meta":{"instance_guid":%q,"written_at":"2001-02-03T04:05:06Z"}}`, tc.existing)
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatalf("write fixture: %v", err)
			}
		}
		cfg := ebusgateway.DefaultConfig()
		cfg.RuntimeStatePath = path
		cfg.InstanceGUID = tc.guid
		cfg.InstanceGUIDSource = "runtime_state"
		manager, state := initRuntimeStateManager(context.Background(), cfg, gatewayBuildInfo{ReleaseVersion: "0.0.0-char", BuildID: "char-build"})
		stopCtx, cancel := context.WithTimeout(context.Background(), rccFailSafe)
		defer cancel()
		defer func() { _ = manager.Stop(stopCtx) }()
		loaded := state.Meta.InstanceGUID
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Sprintf("loaded=%q persisted=<none>", loaded)
		}
		var file struct {
			Meta struct {
				InstanceGUID string `json:"instance_guid"`
			} `json:"meta"`
		}
		_ = json.Unmarshal(data, &file)
		return fmt.Sprintf("loaded=%q persisted=%q", loaded, file.Meta.InstanceGUID)
	}
	cases := []guidCase{
		{name: "configured_fresh_install", guid: rccGUID, want: `loaded="" persisted="` + rccGUID + `"`},
		{name: "unconfigured_retains_persisted", existing: rccGUIDOther, want: `loaded="` + rccGUIDOther + `" persisted="` + rccGUIDOther + `"`},
		{name: "unconfigured_fresh_install", want: `loaded="" persisted=""`},
		{name: "configured_overrides_persisted", existing: rccGUIDOther, guid: rccGUID, want: `loaded="` + rccGUIDOther + `" persisted="` + rccGUID + `"`},
	}
	pins := []rccPinned{{
		label:     "normalizeInstanceGUID",
		got:       strings.Join(normalized, " "),
		want:      `"` + strings.ToUpper(rccGUID) + `"=>"` + rccGUID + `" ""=>"" "00000000-0000-1000-8000-0000000000c1"=>"error" "not-a-guid"=>"error"`,
		changesBy: "1b durable control derives the GUID itself or accepts non-v4 identifiers",
	}}
	for _, tc := range cases {
		pins = append(pins, rccPinned{
			label:     "runtime-state GUID " + tc.name,
			got:       persisted(t, tc),
			want:      tc.want,
			changesBy: "1b durable control generates a GUID when none is configured, or makes the persisted GUID authoritative over the configured one",
		})
	}
	requireRCCPinned(t, pins)
}
