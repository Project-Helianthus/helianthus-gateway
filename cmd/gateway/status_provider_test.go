package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

func TestFormatConfiguredInitiator(t *testing.T) {
	tests := []struct {
		name   string
		source byte
		auto   bool
		want   string
	}{
		{name: "explicit_source", source: 0xF0, auto: false, want: "0xF0"},
		{name: "auto_unresolved", source: 0x00, auto: true, want: "auto"},
		{name: "auto_policy_ebusd", source: 0x31, auto: true, want: "0x31"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := formatConfiguredInitiator(test.source, test.auto)
			if got != test.want {
				t.Fatalf("formatConfiguredInitiator(0x%02x, auto=%v) = %q; want %q", test.source, test.auto, got, test.want)
			}
		})
	}
}

func TestRuntimeStatusProviderIncludesInitiatorAddress(t *testing.T) {
	provider := newRuntimeStatusProvider(nil, func() (byte, bool) { return 0xF7, true })
	daemon := provider.DaemonStatus()
	adapter := provider.AdapterStatus()
	if daemon.InitiatorAddress != "0xF7" {
		t.Fatalf("daemon initiatorAddress = %q; want 0xF7", daemon.InitiatorAddress)
	}
	if adapter.InitiatorAddress != "" {
		t.Fatalf("adapter initiatorAddress = %q; want empty", adapter.InitiatorAddress)
	}
}

func TestRuntimeStatusProviderRequiresLiveAdmission(t *testing.T) {
	var admitted atomic.Uint32
	provider := newRuntimeStatusProvider(nil, func() (byte, bool) {
		source := admitted.Load()
		return byte(source), source != 0
	})
	if got := provider.DaemonStatus().InitiatorAddress; got != "" {
		t.Fatalf("pre-admission daemon initiatorAddress = %q, want unavailable", got)
	}
	admitted.Store(0x77)
	if got := provider.DaemonStatus().InitiatorAddress; got != "0x77" {
		t.Fatalf("admitted daemon initiatorAddress = %q, want 0x77", got)
	}
	admitted.Store(0)
	if got := provider.DaemonStatus().InitiatorAddress; got != "" {
		t.Fatalf("withdrawn daemon initiatorAddress = %q, want unavailable", got)
	}
}

func TestIssue851MainWiresOneManagedSourceAuthorityToEveryEBusSurface(t *testing.T) {
	_, text := lifecycleCompositionSources(t, token.NewFileSet())
	staleWiring := []string{
		"admitted: builder.AdmittedMutationSource",
		"SetAdmittedRPCSourceProvider(builder.AdmittedMutationSource)",
		"newMCPRuntimeStatusProvider(semanticProvider, builder.AdmittedMutationSource)",
		"installVaillantB503(mcpServer, gateway, &cfg, builder.AdmittedMutationSource)",
	}
	for _, stale := range staleWiring {
		if strings.Contains(text, stale) {
			t.Errorf("source-dependent surface bypasses the live admission authority: %s", stale)
		}
	}
}

func TestRuntimeStatusProviderReflectsAdapterFirmwareVersion(t *testing.T) {
	semantic := graphql.NewLiveSemanticProvider()
	semantic.SetAdapterHardwareInfo(&graphql.AdapterHardwareInfo{
		FirmwareVersion:    "0x31",
		InfoSupported:      true,
		VersionResponseLen: 5,
	})

	provider := newRuntimeStatusProvider(semantic, nil)
	adapter := provider.AdapterStatus()
	if adapter.Status != "running" {
		t.Fatalf("adapter status = %q; want running", adapter.Status)
	}
	if adapter.FirmwareVersion != "0x31" {
		t.Fatalf("adapter firmwareVersion = %q; want 0x31", adapter.FirmwareVersion)
	}
}

func TestIssue469DaemonStatusUsesEmbeddedReleaseAndSharedCachedComparison(t *testing.T) {
	var cacheReads atomic.Int32
	updatesAvailable := func() bool {
		cacheReads.Add(1)
		return true
	}
	buildInfo := gatewayBuildInfo{ReleaseVersion: "0.6.56", BuildID: "test-build"}
	graphQLProvider := newRuntimeStatusProviderForBuild(nil, nil, buildInfo, updatesAvailable)
	mcpProvider := newMCPRuntimeStatusProviderForBuild(nil, nil, buildInfo, updatesAvailable)

	graphQLDaemon := graphQLProvider.DaemonStatus()
	mcpDaemon := mcpProvider.DaemonStatus()
	if graphQLDaemon.FirmwareVersion != buildInfo.ReleaseVersion || mcpDaemon.FirmwareVersion != buildInfo.ReleaseVersion {
		t.Fatalf("daemon firmware GraphQL/MCP = %q/%q; want embedded release %q", graphQLDaemon.FirmwareVersion, mcpDaemon.FirmwareVersion, buildInfo.ReleaseVersion)
	}
	if !graphQLDaemon.UpdatesAvailable || !mcpDaemon.UpdatesAvailable {
		t.Fatalf("daemon updates GraphQL/MCP = %v/%v; want cached true", graphQLDaemon.UpdatesAvailable, mcpDaemon.UpdatesAvailable)
	}
	if cacheReads.Load() != 2 {
		t.Fatalf("cached comparison reads = %d; want one per status provider call", cacheReads.Load())
	}
	if got := graphQLProvider.AdapterStatus().UpdatesAvailable; got {
		t.Fatal("adapter updatesAvailable changed without an authoritative adapter catalog")
	}
}

func TestIssue469MCPRuntimeStatusSerializesCachedDaemonReleaseGolden(t *testing.T) {
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error = %v", err)
	}
	server.SetStatusProvider(newMCPRuntimeStatusProviderForBuild(
		nil,
		nil,
		gatewayBuildInfo{ReleaseVersion: "0.6.56", BuildID: "test-build"},
		func() bool { return true },
	))

	envelope := mcpCallToolEnvelope(t, server.Handler(), "helianthus_runtime_status_get", `{}`)
	meta, ok := envelope["meta"].(map[string]any)
	if !ok {
		t.Fatalf("runtime status meta = %T; want object", envelope["meta"])
	}
	if timestamp, _ := meta["data_timestamp"].(string); timestamp == "" {
		t.Fatal("runtime status data_timestamp is empty")
	}
	meta["data_timestamp"] = "<runtime>"
	// The digest covers the data bytes as served.
	data := driverToolResult(t, server.Handler(), "helianthus_runtime_status_get", map[string]any{}).data
	if sum := sha256.Sum256(data); meta["data_hash"] != hex.EncodeToString(sum[:]) {
		t.Fatalf("runtime status data_hash = %v, want the digest of %s", meta["data_hash"], data)
	}
	meta["data_hash"] = "<sha256 of data>"

	got, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		t.Fatalf("marshal runtime status envelope: %v", err)
	}
	want, err := os.ReadFile(filepath.Join("testdata", "issue469_runtime_status.golden.json"))
	if err != nil {
		t.Fatalf("read runtime status golden: %v", err)
	}
	if string(got)+"\n" != string(want) {
		t.Fatalf("runtime status golden mismatch\nwant:\n%s\ngot:\n%s", want, got)
	}
}

func TestIssue469GraphQLDaemonStatusMatchesMCPRuntimeStatus(t *testing.T) {
	buildInfo := gatewayBuildInfo{ReleaseVersion: "0.6.56", BuildID: "test-build"}
	updatesAvailable := func() bool { return true }

	builder := graphql.NewBuilder(nil, nil)
	builder.SetStatusProvider(newRuntimeStatusProviderForBuild(nil, nil, buildInfo, updatesAvailable))
	graphQLHandler, err := graphql.NewHandler(builder)
	if err != nil {
		t.Fatalf("graphql.NewHandler() error = %v", err)
	}
	graphQLRequest := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{ daemon_status { firmware_version updates_available } }"}`))
	graphQLRequest.Header.Set("Content-Type", "application/json")
	graphQLResponse := httptest.NewRecorder()
	graphQLHandler.ServeHTTP(graphQLResponse, graphQLRequest)
	if graphQLResponse.Code != http.StatusOK {
		t.Fatalf("GraphQL status = %d; want %d body=%s", graphQLResponse.Code, http.StatusOK, graphQLResponse.Body.String())
	}

	var graphQLPayload map[string]any
	if err := json.Unmarshal(graphQLResponse.Body.Bytes(), &graphQLPayload); err != nil {
		t.Fatalf("unmarshal GraphQL response: %v body=%s", err, graphQLResponse.Body.String())
	}
	if errorsValue, exists := graphQLPayload["errors"]; exists && errorsValue != nil {
		t.Fatalf("GraphQL errors = %#v", errorsValue)
	}
	gotGolden, err := json.MarshalIndent(graphQLPayload, "", "  ")
	if err != nil {
		t.Fatalf("marshal GraphQL response: %v", err)
	}
	wantGolden, err := os.ReadFile(filepath.Join("testdata", "issue469_graphql_daemon_status.golden.json"))
	if err != nil {
		t.Fatalf("read GraphQL daemon status golden: %v", err)
	}
	if string(gotGolden)+"\n" != string(wantGolden) {
		t.Fatalf("GraphQL daemon status golden mismatch\nwant:\n%s\ngot:\n%s", wantGolden, gotGolden)
	}

	data, ok := graphQLPayload["data"].(map[string]any)
	if !ok {
		t.Fatalf("GraphQL data = %T; want object", graphQLPayload["data"])
	}
	snake, ok := data["daemon_status"].(map[string]any)
	if !ok {
		t.Fatalf("GraphQL daemon_status = %T; want object", data["daemon_status"])
	}

	mcpServer, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error = %v", err)
	}
	mcpServer.SetStatusProvider(newMCPRuntimeStatusProviderForBuild(nil, nil, buildInfo, updatesAvailable))
	mcpEnvelope := mcpCallToolEnvelope(t, mcpServer.Handler(), "helianthus_runtime_status_get", `{}`)
	mcpData, ok := mcpEnvelope["data"].(map[string]any)
	if !ok {
		t.Fatalf("MCP runtime data = %T; want object", mcpEnvelope["data"])
	}
	mcpDaemon, ok := mcpData["daemon_status"].(map[string]any)
	if !ok {
		t.Fatalf("MCP daemon_status = %T; want object", mcpData["daemon_status"])
	}

	if got, want := snake["firmware_version"], mcpDaemon["firmware_version"]; got != want {
		t.Fatalf("GraphQL daemon_status firmware_version = %#v; MCP firmware_version = %#v", got, want)
	}
	if got, want := snake["updates_available"], mcpDaemon["updates_available"]; got != want {
		t.Fatalf("GraphQL daemon_status updates_available = %#v; MCP updates_available = %#v", got, want)
	}
	for _, query := range []string{
		`{ daemonStatus { __typename } }`,
		`{ daemon_status { firmwareVersion } }`,
		`{ daemon_status { updatesAvailable } }`,
	} {
		body, err := json.Marshal(map[string]string{"query": query})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(string(body)))
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		graphQLHandler.ServeHTTP(response, request)
		var rejected struct {
			Errors []json.RawMessage `json:"errors"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &rejected); err != nil || len(rejected.Errors) == 0 {
			t.Fatalf("withdrawn name accepted: query=%s response=%s error=%v", query, response.Body.String(), err)
		}
	}

}

func TestRuntimeGatewayIdentityProviderExposesConfiguredGUID(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.InstanceGUID = "4d9336aa-f125-4f12-8b07-fcd18dbfcb10"

	provider := newRuntimeGatewayIdentityProvider(cfg)
	identity := provider.GatewayIdentity()
	if identity.InstanceGUID != "4d9336aa-f125-4f12-8b07-fcd18dbfcb10" {
		t.Fatalf("gateway identity GUID = %q; want configured GUID", identity.InstanceGUID)
	}
}

// -----------------------------------------------------------------------------
// AD24 invariant test (runtime-state-w19-26.locked):
//
// "ebus.self is HISTORICAL HINT ONLY. The current admitted source is
// exclusively the in-memory SourceAddressSelection.Source from the current
// session, AFTER SourceAddressSelector validation succeeds. No surface
// (loader, GraphQL, MCP, metrics) may expose runtime_state.ebus.self as the
// current admitted source until the current session's SourceAddressSelector
// validation passes."
//
// These tests pin the gateway-side surface contract: even when a
// runtime-state cache holds ebus.self.last_admitted_source = X, BEFORE the
// selector validates a candidate, GraphQL daemon status MUST keep the source
// unavailable, MCP may report its documented "auto" state, and neither may
// expose the cached X.
// -----------------------------------------------------------------------------

func TestAD24_DaemonInitiatorAddressDoesNotLeakCachedHint(t *testing.T) {
	// Simulate the boot sequence on a source-selection-capable transport:
	// runtime-state cache has a prior admitted source, but the live
	// session has not yet completed SourceAddressSelector validation, so
	// cfg.ScanSource is still in its "auto" pre-selection state.
	cachedHint, ok := runtimestate.HintFromState(&runtimestate.State{
		SchemaVersion: 1,
		EBus: &runtimestate.EBusNamespace{
			SchemaVersion: 1,
			Self: &runtimestate.Self{
				LastAdmittedSource: 0x77,
				SelectionMethod:    runtimestate.SelectionMethodWarmup,
			},
		},
	})
	if !ok || cachedHint != 0x77 {
		t.Fatalf("HintFromState fixture broken: got hint=0x%02x ok=%v", cachedHint, ok)
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.ScanSource = 0x00     // pre-selection auto
	cfg.ScanSourceAuto = true // pre-selection auto

	provider := newRuntimeStatusProvider(nil, nil)
	daemon := provider.DaemonStatus()
	if daemon.InitiatorAddress != "" {
		t.Errorf("AD24 violation: daemon InitiatorAddress = %q; want unavailable "+
			"(cached hint 0x%02x must NOT leak into the daemon-status surface "+
			"before SourceAddressSelector validation completes)",
			daemon.InitiatorAddress, cachedHint)
	}

	// Belt-and-suspenders: the MCP daemon-status surface and the GraphQL
	// gateway-identity surface are independent constructions; verify them
	// too. None of them takes a runtimestate.State / Manager as input —
	// the package-level coupling enforces AD24 by construction (Codex
	// reviewers should flag any change that introduces a runtimestate
	// import here without an explicit hint-only audit).
	mcpProvider := newMCPRuntimeStatusProvider(nil, func() (byte, bool) { return 0, false })
	mcpDaemon := mcpProvider.DaemonStatus()
	if mcpDaemon.InitiatorAddress != "auto" {
		t.Errorf("AD24 violation: MCP daemon InitiatorAddress = %q; want \"auto\"",
			mcpDaemon.InitiatorAddress)
	}

	identityProvider := newRuntimeGatewayIdentityProvider(cfg)
	identity := identityProvider.GatewayIdentity()
	// gatewayIdentity has no source-address field today — the AD24 rule
	// is partly enforced by the type itself. If a future PR adds a
	// "currentInitiator" or "admittedSource" field to graphql.GatewayIdentity,
	// this test should be expanded to verify the field reflects the live admission,
	// NOT a runtimestate cached value.
	if identity.InstanceGUID != cfg.InstanceGUID {
		t.Errorf("gatewayIdentity GUID = %q; want %q (sanity)", identity.InstanceGUID, cfg.InstanceGUID)
	}
}

func TestAD24_DaemonInitiatorAddressReflectsValidatedSourcePostSelection(t *testing.T) {
	// After validation succeeds (or an explicit source is admitted), GraphQL
	// reports only the live admission authority. Runtime-state and copied config
	// remain irrelevant to the transition.
	provider := newRuntimeStatusProvider(nil, func() (byte, bool) { return 0x77, true })
	daemon := provider.DaemonStatus()
	if daemon.InitiatorAddress != "0x77" {
		t.Errorf("post-selection daemon InitiatorAddress = %q; want \"0x77\"",
			daemon.InitiatorAddress)
	}
}

func TestMCPRuntimeStatusProviderReadsLiveAdmissionThroughEarlyHTTPHandler(t *testing.T) {
	var admitted atomic.Uint32
	provider := newMCPRuntimeStatusProvider(nil, func() (byte, bool) {
		source := admitted.Load()
		return byte(source), source != 0
	})
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error = %v", err)
	}
	server.SetStatusProvider(provider)

	initiatorAddress := func() string {
		envelope := mcpCallToolEnvelope(t, server.Handler(), "helianthus_runtime_status_get", `{}`)
		data, ok := envelope["data"].(map[string]any)
		if !ok {
			t.Fatalf("runtime status data = %T, want object", envelope["data"])
		}
		daemon, ok := data["daemon_status"].(map[string]any)
		if !ok {
			t.Fatalf("daemon_status = %T, want object", data["daemon_status"])
		}
		value, _ := daemon["initiator_address"].(string)
		return value
	}

	if got := initiatorAddress(); got != "auto" {
		t.Fatalf("pre-admission MCP initiator_address = %q, want auto", got)
	}
	admitted.Store(0x77)
	if got := initiatorAddress(); got != "0x77" {
		t.Fatalf("post-admission MCP initiator_address = %q, want 0x77", got)
	}
}

func TestRuntimeStatusProviderKeepsUnknownWithoutAdapterIdentity(t *testing.T) {
	semantic := graphql.NewLiveSemanticProvider()
	semantic.SetAdapterHardwareInfo(&graphql.AdapterHardwareInfo{})

	provider := newRuntimeStatusProvider(semantic, nil)
	adapter := provider.AdapterStatus()
	if adapter.Status != "unknown" {
		t.Fatalf("adapter status = %q; want unknown", adapter.Status)
	}
	if adapter.FirmwareVersion != "" {
		t.Fatalf("adapter firmwareVersion = %q; want empty", adapter.FirmwareVersion)
	}
}

func TestRuntimeStatusProviderGatesAdapterStatusOnNativeAdmission(t *testing.T) {
	semantic := graphql.NewLiveSemanticProvider()
	semantic.SetAdapterHardwareInfo(&graphql.AdapterHardwareInfo{FirmwareVersion: "fw-retained-1"})
	admitted := func() (byte, bool) { return 0x31, true }

	var state string
	factory := &instanceStatusFixture{}
	status := &adapterInstanceStatus{factory: factory, hostState: func() string { return state }}
	gql := newRuntimeStatusProviderForControl(semantic, admitted, gatewayBuildInfo{ReleaseVersion: "0.0.0-test"}, nil, status.lifecycle)
	m := newMCPRuntimeStatusProviderForControl(semantic, admitted, gatewayBuildInfo{ReleaseVersion: "0.0.0-test"}, nil, status.lifecycle, status.condition)
	for _, test := range []struct {
		name, state, condition, want string
	}{
		{name: "registered, never started", state: "STOPPED", want: adapterStatusStopped},
		{name: "admitted generation", state: "RUNNING", want: "running"},
		{name: "stopped after admission", state: "STOPPED", want: adapterStatusStopped},
		{name: "disabled", state: "DISABLED", want: adapterStatusStopped},
		{name: "failed construction", state: "FAILED", want: adapterStatusUnavailable},
		{name: "starting", state: "STARTING", want: adapterStatusUnavailable},
		{name: "retrying", state: "BACKOFF", want: adapterStatusUnavailable},
		{name: "stopping", state: "STOPPING", want: adapterStatusUnavailable},
		{name: "unavailable", want: adapterStatusUnavailable},
		{name: "degraded without condition", state: "DEGRADED", want: "running"},
		{name: "degraded with condition", state: "DEGRADED", condition: "startup scan failed", want: adapterStatusDegraded},
		{name: "running with condition", state: "RUNNING", condition: "startup scan failed", want: adapterStatusDegraded},
	} {
		t.Run(test.name, func(t *testing.T) {
			state, factory.condition = test.state, test.condition
			gqlAdapter, mcpAdapter := gql.AdapterStatus(), m.AdapterStatus()
			if gqlAdapter.Status != test.want || mcpAdapter.Status != test.want || mcpAdapter.Condition != test.condition {
				t.Fatalf("adapter status graphql=%+v mcp=%+v; want %q with MCP condition %q", gqlAdapter, mcpAdapter, test.want, test.condition)
			}
			if gqlAdapter.FirmwareVersion != "fw-retained-1" || mcpAdapter.FirmwareVersion != "fw-retained-1" {
				t.Fatalf("retained firmware changed: graphql=%q mcp=%q", gqlAdapter.FirmwareVersion, mcpAdapter.FirmwareVersion)
			}
			if daemon := gql.DaemonStatus(); daemon.Status != "running" {
				t.Fatalf("daemon status = %q; want running", daemon.Status)
			}
		})
	}

	unbound := newRuntimeStatusProviderForControl(semantic, admitted, gatewayBuildInfo{}, nil, (&adapterInstanceStatus{}).lifecycle)
	if got := unbound.AdapterStatus().Status; got != "running" {
		t.Fatalf("adapter status without a factory = %q; want the historical firmware projection", got)
	}
}
