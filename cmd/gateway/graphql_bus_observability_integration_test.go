package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/releasecheck"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mdns"
)

func TestGraphQLBusObservabilityProviderAdapter_ParityWithMCPAdapter(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.BroadcastListen = true
	cfg.TransportConfig.Protocol = ebusgateway.TransportENS
	cfg.SemanticStateInterval = 7 * time.Minute

	store := ebusgateway.NewBusObservabilityStore(cfg)
	if store == nil {
		t.Fatal("NewBusObservabilityStore() = nil")
	}
	startupAt := time.Date(2026, time.March, 12, 17, 45, 0, 0, time.UTC)
	store.SetStartupSurfaceProvider(func() *ebusgateway.BusObservabilityStartup {
		return &ebusgateway.BusObservabilityStartup{
			LastUpdatedAt: &startupAt,
			Phase:         string(graphql.SemanticStartupPhaseLiveReady),
			CacheEpoch:    4,
			LiveEpoch:     9,
		}
	})
	store.RecordBusAdmissionTransition("active", 0x7F, 0x08, "active_probe_passed")

	if err := store.OnBusEvent(protocol.BusEvent{
		Kind: protocol.BusEventAttemptComplete,
		Request: protocol.Frame{
			Source:    0x08,
			Target:    0x15,
			Primary:   0xB5,
			Secondary: 0x09,
			Data:      []byte{0x03},
		},
		HasRequest: true,
	}); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}

	base := time.Date(2026, time.March, 12, 18, 0, 0, 0, time.UTC)
	store.OnPassiveClassifiedEvent(testPassiveTransactionEvent(base.Add(10*time.Second), 0x10, 0x08, 0xB5, 0x24))
	store.OnPassiveClassifiedEvent(testPassiveTransactionEvent(base.Add(20*time.Second), 0x10, 0x08, 0xB5, 0x24))

	got := graphQLSnapshotToMCPShape(t, newGraphQLBusObservabilityProvider(store).Snapshot())
	want := newMCPBusObservabilityProvider(store).Snapshot()

	if !reflect.DeepEqual(normalizeMCPBusSnapshot(got), normalizeMCPBusSnapshot(want)) {
		t.Fatalf("GraphQL/MCP bus observability parity mismatch\nwant: %#v\ngot:  %#v", want, got)
	}

	// Issue #1526: the startup reason reaches both surfaces unchanged.
	store.SetStartupSurfaceProvider(func() *ebusgateway.BusObservabilityStartup {
		return &ebusgateway.BusObservabilityStartup{
			LastUpdatedAt: &startupAt,
			Phase:         string(graphql.SemanticStartupPhaseDegraded),
			CacheEpoch:    0,
			LiveEpoch:     0,
			Reason:        graphql.SemanticStartupReasonNoSupportedHeatSourcePath,
		}
	})
	got = graphQLSnapshotToMCPShape(t, newGraphQLBusObservabilityProvider(store).Snapshot())
	want = newMCPBusObservabilityProvider(store).Snapshot()
	if !reflect.DeepEqual(normalizeMCPBusSnapshot(got), normalizeMCPBusSnapshot(want)) {
		t.Fatalf("GraphQL/MCP bus observability parity mismatch with a startup reason\nwant: %#v\ngot:  %#v", want, got)
	}
	if want.Summary == nil || want.Summary.Status == nil || want.Summary.Status.Startup == nil ||
		want.Summary.Status.Startup.Reason != graphql.SemanticStartupReasonNoSupportedHeatSourcePath {
		t.Fatalf("MCP startup block = %#v; want reason %s", want.Summary, graphql.SemanticStartupReasonNoSupportedHeatSourcePath)
	}
}

func TestRun_WiresBusObservabilityIntoGraphQLQueries(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := listener.Close(); err != nil {
			t.Errorf("close test listener: %v", err)
		}
	}()
	originalHTTP, originalRelease := startHTTPServerFn, startGatewayReleaseChecker
	t.Cleanup(func() {
		startHTTPServerFn, startGatewayReleaseChecker = originalHTTP, originalRelease
	})
	startGatewayReleaseChecker = func(*releasecheck.Checker, context.Context) {}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	startHTTPServerFn = func(_ context.Context, cfg ebusgateway.Config, builder *graphql.Builder, hub *graphql.BroadcastHub, semanticProvider graphql.SemanticProvider, scheduleWriter mcp.ScheduleWriter, _ mcp.ConfigWriter, busObservability *ebusgateway.BusObservabilityStore) (*http.Server, mdns.Advertiser, error) {
		if busObservability == nil || !busObservability.HasOwnedBusSource() {
			t.Fatal("control plane did not receive the instance-owned collector")
		}
		if err := listener.SetDeadline(time.Now().Add(scriptBound)); err != nil {
			t.Fatal(err)
		}
		accept := func() *net.TCPConn {
			t.Helper()
			conn, err := listener.AcceptTCP()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		accept()
		passive := accept()
		waitOwnedBusRead(t, "passive endpoint", func() bool {
			return busObservability.Snapshot().Summary.Status.Capability.TapConnected
		})
		event := testPassiveTransactionEvent(time.Time{}, 0x10, 0x08, 0xB5, 0x09)
		symbols := append([]byte{scriptIdleSymbol}, escapeOwnedFixtureBytes(gatewayWireupFrameBytes(event.Request))...)
		symbols = append(symbols, 0)
		symbols = append(symbols, escapeOwnedFixtureBytes(gatewayWireupResponseSegmentBytes(event.Response.Data))...)
		symbols = append(symbols, 0, scriptIdleSymbol)
		if _, err := passive.Write(symbols); err != nil {
			t.Fatal(err)
		}
		waitOwnedBusRead(t, "instance collector message", func() bool {
			return busObservability.Snapshot().Summary.Messages.Count == 1
		})
		waitOwnedBusRead(t, "settled startup admission", func() bool {
			summary := busObservability.Snapshot().Summary
			return summary.Status.BusAdmission != nil && summary.Status.BusAdmission.State == "degraded"
		})
		waitOwnedBusRead(t, "active admission overlay", func() bool {
			return busObservability.RecordBusAdmissionTransition("active", 0x7F, 0x08, "active_probe_passed")
		})
		handler, _, _, err := newHTTPControlPlaneGraphQLHandlers(builder, hub, func() (mcp.Registry, mcp.Invoker) {
			return emptyMCPRegistry{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}

		body := bytes.NewBufferString(`{"query":"{ owned: ` + busViewField + `(instance: \"primary\") { bus_summary { last_updated_at messages { count capacity } status { last_updated_at transport_class publisher_cadence_sec publisher_cadence_source capability { active_supported } bus_admission { source_selection { state outcome selected_source companion_target reason active_probe { target status } retryable automatic_retry_scheduled next_action } } startup { last_updated_at phase cache_epoch live_epoch reason } feature_flags { last_updated_at } } } bus_messages(limit: 1) { count items { family source_address target_address } } } }"}`)
		req := httptest.NewRequest(http.MethodPost, cfg.GraphQLPath, body)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("graphql status = %d; want %d body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		var response struct {
			Data struct {
				Owned struct {
					BusSummary struct {
						LastUpdatedAt string `json:"last_updated_at"`
						Messages      struct {
							Count    int `json:"count"`
							Capacity int `json:"capacity"`
						} `json:"messages"`
						Status struct {
							LastUpdatedAt          string  `json:"last_updated_at"`
							TransportClass         string  `json:"transport_class"`
							PublisherCadenceSec    float64 `json:"publisher_cadence_sec"`
							PublisherCadenceSource string  `json:"publisher_cadence_source"`
							Capability             struct {
								ActiveSupported bool `json:"active_supported"`
							} `json:"capability"`
							BusAdmission struct {
								SourceSelection struct {
									State           string `json:"state"`
									Outcome         string `json:"outcome"`
									SelectedSource  int    `json:"selected_source"`
									CompanionTarget int    `json:"companion_target"`
									Reason          string `json:"reason"`
									ActiveProbe     struct {
										Target int    `json:"target"`
										Status string `json:"status"`
									} `json:"active_probe"`
									Retryable               bool   `json:"retryable"`
									AutomaticRetryScheduled bool   `json:"automatic_retry_scheduled"`
									NextAction              string `json:"next_action"`
								} `json:"source_selection"`
							} `json:"bus_admission"`
							Startup struct {
								LastUpdatedAt string  `json:"last_updated_at"`
								Phase         string  `json:"phase"`
								CacheEpoch    string  `json:"cache_epoch"`
								LiveEpoch     string  `json:"live_epoch"`
								Reason        *string `json:"reason"`
							} `json:"startup"`
							FeatureFlags struct {
								LastUpdatedAt string `json:"last_updated_at"`
							} `json:"feature_flags"`
						} `json:"status"`
					} `json:"bus_summary"`
					BusMessages struct {
						Count int `json:"count"`
						Items []struct {
							Family        string `json:"family"`
							SourceAddress int    `json:"source_address"`
							TargetAddress int    `json:"target_address"`
						} `json:"items"`
					} `json:"bus_messages"`
				} `json:"owned"`
			} `json:"data"`
			Errors []any `json:"errors"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
			t.Fatalf("graphql response unmarshal: %v body=%s", err, rec.Body.String())
		}
		if len(response.Errors) != 0 {
			t.Fatalf("graphql errors = %#v; want none", response.Errors)
		}
		if response.Data.Owned.BusSummary.Messages.Count != 1 {
			t.Fatalf("bus_summary.messages.count = %d; want 1", response.Data.Owned.BusSummary.Messages.Count)
		}
		if response.Data.Owned.BusSummary.Status.TransportClass == "" {
			t.Fatal("bus_summary.status.transport_class empty; want wired store summary")
		}
		if response.Data.Owned.BusSummary.Status.PublisherCadenceSec != 420 {
			t.Fatalf("bus_summary.status.publisher_cadence_sec = %v; want 420", response.Data.Owned.BusSummary.Status.PublisherCadenceSec)
		}
		if response.Data.Owned.BusSummary.Status.PublisherCadenceSource != "config.semantic_state_interval" {
			t.Fatalf("bus_summary.status.publisher_cadence_source = %q; want config.semantic_state_interval", response.Data.Owned.BusSummary.Status.PublisherCadenceSource)
		}
		if !response.Data.Owned.BusSummary.Status.Capability.ActiveSupported {
			t.Fatal("bus_summary.status.capability.active_supported = false; want true")
		}
		sourceSelection := response.Data.Owned.BusSummary.Status.BusAdmission.SourceSelection
		if sourceSelection.State != "active" ||
			sourceSelection.Outcome != "active_probe_passed" ||
			sourceSelection.SelectedSource != 0x7F ||
			sourceSelection.CompanionTarget != 0x08 ||
			sourceSelection.Reason != "active_probe_passed" ||
			sourceSelection.ActiveProbe.Target != 0x08 ||
			sourceSelection.ActiveProbe.Status != "active_probe_passed" ||
			sourceSelection.Retryable ||
			sourceSelection.AutomaticRetryScheduled ||
			sourceSelection.NextAction != "" {
			t.Fatalf("bus_summary.status.bus_admission.source_selection = %+v; want active admitted source-selection parity", sourceSelection)
		}
		if response.Data.Owned.BusSummary.Status.Startup.Phase != string(graphql.SemanticStartupPhaseBootInit) {
			t.Fatalf("bus_summary.status.startup.phase = %q; want BOOT_INIT", response.Data.Owned.BusSummary.Status.Startup.Phase)
		}
		if response.Data.Owned.BusSummary.Status.Startup.CacheEpoch != "0" || response.Data.Owned.BusSummary.Status.Startup.LiveEpoch != "0" {
			t.Fatalf("bus_summary.status.startup epochs = (%s,%s); want (0,0)", response.Data.Owned.BusSummary.Status.Startup.CacheEpoch, response.Data.Owned.BusSummary.Status.Startup.LiveEpoch)
		}
		if reason := response.Data.Owned.BusSummary.Status.Startup.Reason; reason != nil {
			t.Fatalf("bus_summary.status.startup.reason = %q; want null without a startup reason", *reason)
		}
		if response.Data.Owned.BusSummary.Status.Startup.LastUpdatedAt == "" {
			t.Fatal("bus_summary.status.startup.last_updated_at empty; want timestamp")
		}
		if _, err := time.Parse(time.RFC3339Nano, response.Data.Owned.BusSummary.Status.Startup.LastUpdatedAt); err != nil {
			t.Fatalf("bus_summary.status.startup.last_updated_at parse: %v", err)
		}
		if response.Data.Owned.BusSummary.LastUpdatedAt == "" {
			t.Fatal("bus_summary.last_updated_at empty; want timestamp")
		}
		if _, err := time.Parse(time.RFC3339Nano, response.Data.Owned.BusSummary.LastUpdatedAt); err != nil {
			t.Fatalf("bus_summary.last_updated_at parse: %v", err)
		}
		if response.Data.Owned.BusSummary.Status.LastUpdatedAt == "" {
			t.Fatal("bus_summary.status.last_updated_at empty; want timestamp")
		}
		if _, err := time.Parse(time.RFC3339Nano, response.Data.Owned.BusSummary.Status.LastUpdatedAt); err != nil {
			t.Fatalf("bus_summary.status.last_updated_at parse: %v", err)
		}
		if response.Data.Owned.BusSummary.Status.FeatureFlags.LastUpdatedAt == "" {
			t.Fatal("bus_summary.status.feature_flags.last_updated_at empty; want timestamp")
		}
		if _, err := time.Parse(time.RFC3339Nano, response.Data.Owned.BusSummary.Status.FeatureFlags.LastUpdatedAt); err != nil {
			t.Fatalf("bus_summary.status.feature_flags.last_updated_at parse: %v", err)
		}
		if response.Data.Owned.BusMessages.Count != 1 || len(response.Data.Owned.BusMessages.Items) != 1 {
			t.Fatalf("bus_messages = %+v; want one wired item", response.Data.Owned.BusMessages)
		}
		if response.Data.Owned.BusMessages.Items[0].Family != "B509" {
			t.Fatalf("bus_messages.items[0].family = %q; want B509", response.Data.Owned.BusMessages.Items[0].Family)
		}

		legacyAlias := "bus" + "Admission"
		legacyCompanion := "companion" + "Target"
		legacyBody := bytes.NewBufferString(
			`{"query":"{ ` + busViewField + `(instance: \"primary\") { bus_summary { status { ` + legacyAlias + ` { state source ` + legacyCompanion + ` reason } } } } }"}`,
		)
		legacyReq := httptest.NewRequest(http.MethodPost, cfg.GraphQLPath, legacyBody)
		legacyReq.Header.Set("Content-Type", "application/json")
		legacyRec := httptest.NewRecorder()
		handler.ServeHTTP(legacyRec, legacyReq)
		if legacyRec.Code != http.StatusOK {
			t.Fatalf("legacy graphql status = %d; want %d body=%s", legacyRec.Code, http.StatusOK, legacyRec.Body.String())
		}
		var legacyResponse struct {
			Errors []any `json:"errors"`
		}
		if err := json.Unmarshal(legacyRec.Body.Bytes(), &legacyResponse); err != nil {
			t.Fatalf("legacy graphql response unmarshal: %v body=%s", err, legacyRec.Body.String())
		}
		if len(legacyResponse.Errors) == 0 {
			t.Fatalf("legacy %s query succeeded; want schema rejection body=%s", legacyAlias, legacyRec.Body.String())
		}

		cancel()
		return nil, nil, nil
	}

	cfg := ebusgateway.DefaultConfig()
	cfg.TransportConfig.Protocol = ebusgateway.TransportTCPPlain
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = listener.Addr().String()
	cfg.GraphQLPath = "/graphql"
	cfg.BroadcastListen = true
	cfg.ScanSource = 0
	cfg.ScanSourceAuto = false
	cfg.StateMinStabilitySeconds = ebusgateway.StartupAdmissionStateMinStabilitySecondsMin
	cfg.MDNSAdvertise = false
	cfg.PortalConfigRoot = t.TempDir()
	cfg.SemanticCachePath = filepath.Join(cfg.PortalConfigRoot, "cache.json")
	withRuntimeControlTestState(t, &cfg)
	cfg.ScanOnStart = false
	cfg.SemanticStateInterval = 7 * time.Minute

	if err := run(ctx, cfg); err != nil {
		t.Fatalf("run error = %v", err)
	}
}

func graphQLSnapshotToMCPShape(t *testing.T, snapshot graphql.BusObservabilitySnapshot) mcp.BusObservabilitySnapshot {
	t.Helper()

	out := mcp.BusObservabilitySnapshot{
		Summary: graphQLSummaryToMCP(snapshot.Summary),
	}
	if len(snapshot.Messages) > 0 {
		out.Messages = make([]mcp.BusMessage, len(snapshot.Messages))
		for i, item := range snapshot.Messages {
			out.Messages[i] = mcp.BusMessage{
				Scope:         item.Scope,
				Family:        item.Family,
				FrameType:     item.FrameType,
				Outcome:       item.Outcome,
				ObservedAt:    parseGraphQLTime(t, item.ObservedAt),
				SourceAddress: item.SourceAddress,
				TargetAddress: item.TargetAddress,
				RequestLen:    item.RequestLen,
				ResponseLen:   item.ResponseLen,
			}
		}
	}
	if len(snapshot.Periodicity) > 0 {
		out.Periodicity = make([]mcp.BusPeriodicityEntry, len(snapshot.Periodicity))
		for i, item := range snapshot.Periodicity {
			out.Periodicity[i] = mcp.BusPeriodicityEntry{
				SourceBucket: item.SourceBucket,
				TargetBucket: item.TargetBucket,
				Primary:      item.Primary,
				Secondary:    item.Secondary,
				Family:       item.Family,
				State:        item.State,
				LastSeen:     parseGraphQLTime(t, item.LastSeen),
				SampleCount:  item.SampleCount,
				LastInterval: item.LastInterval,
				MeanInterval: item.MeanInterval,
				MinInterval:  item.MinInterval,
				MaxInterval:  item.MaxInterval,
			}
		}
	}
	return out
}

func graphQLSummaryToMCP(summary *graphql.BusSummary) *mcp.BusSummary {
	if summary == nil {
		return nil
	}
	out := &mcp.BusSummary{
		LastUpdatedAt: cloneTimePtr(summary.LastUpdatedAt),
		Status:        graphQLStatusToMCP(summary.Status),
		Messages: mcp.BusBoundedListSummary{
			Count:    summary.Messages.Count,
			Capacity: summary.Messages.Capacity,
		},
		Periodicity: mcp.BusBoundedListSummary{
			Count:    summary.Periodicity.Count,
			Capacity: summary.Periodicity.Capacity,
		},
		Counters: mcp.BusObservabilityCounters{
			SeriesBudgetOverflowTotal:      summary.Counters.SeriesBudgetOverflowTotal,
			PeriodicityBudgetOverflowTotal: summary.Counters.PeriodicityBudgetOverflowTotal,
		},
	}
	if len(summary.Errors) > 0 {
		out.Errors = make([]mcp.BusErrorAggregate, len(summary.Errors))
		for i, e := range summary.Errors {
			out.Errors[i] = mcp.BusErrorAggregate{Scope: e.Scope, Class: e.Class, Phase: e.Phase, Count: e.Count}
		}
	}
	if len(summary.Frames) > 0 {
		out.Frames = make([]mcp.BusFrameAggregate, len(summary.Frames))
		for i, f := range summary.Frames {
			out.Frames[i] = mcp.BusFrameAggregate{Scope: f.Scope, Source: f.Source, Target: f.Target, Family: f.Family, FrameType: f.FrameType, Count: f.Count}
		}
	}
	if summary.Busy != nil {
		busy := &mcp.BusBusyAggregate{TotalSeconds: summary.Busy.TotalSeconds}
		for _, w := range summary.Busy.Windows {
			busy.Windows = append(busy.Windows, mcp.BusBusyWindow{Window: w.Window, Ratio: w.Ratio})
		}
		out.Busy = busy
	}
	if summary.Reconstructor != nil {
		recon := &mcp.BusReconstructorAggregate{}
		for _, r := range summary.Reconstructor.Recoveries {
			recon.Recoveries = append(recon.Recoveries, mcp.BusReconstructorRecovery{Reason: r.Reason, Count: r.Count})
		}
		out.Reconstructor = recon
	}
	return out
}

func normalizeMCPBusSnapshot(snapshot mcp.BusObservabilitySnapshot) mcp.BusObservabilitySnapshot {
	if snapshot.Summary != nil {
		normalized := *snapshot.Summary
		normalized.LastUpdatedAt = cloneTimePtr(normalized.LastUpdatedAt)
		if snapshot.Summary.Status != nil {
			status := *snapshot.Summary.Status
			status.LastUpdatedAt = cloneTimePtr(status.LastUpdatedAt)
			if status.Startup != nil {
				status.Startup.LastUpdatedAt = cloneTimePtr(status.Startup.LastUpdatedAt)
			}
			status.Degraded.Reasons = append([]string(nil), snapshot.Summary.Status.Degraded.Reasons...)
			status.FeatureFlags.LastUpdatedAt = cloneTimePtr(status.FeatureFlags.LastUpdatedAt)
			status.FeatureFlags.Normalizations = append([]string(nil), snapshot.Summary.Status.FeatureFlags.Normalizations...)
			normalized.Status = &status
		}
		snapshot.Summary = &normalized
	}
	for i := range snapshot.Messages {
		snapshot.Messages[i].ObservedAt = snapshot.Messages[i].ObservedAt.UTC()
	}
	for i := range snapshot.Periodicity {
		snapshot.Periodicity[i].LastSeen = snapshot.Periodicity[i].LastSeen.UTC()
	}
	return snapshot
}

func graphQLStatusToMCP(status *graphql.BusObservabilityStatus) *mcp.BusObservabilityStatus {
	if status == nil {
		return nil
	}
	var startup *mcp.BusObservabilityStartup
	if status.Startup != nil {
		startup = &mcp.BusObservabilityStartup{
			LastUpdatedAt: cloneTimePtr(status.Startup.LastUpdatedAt),
			Phase:         status.Startup.Phase,
			CacheEpoch:    status.Startup.CacheEpoch,
			LiveEpoch:     status.Startup.LiveEpoch,
			Reason:        status.Startup.Reason,
		}
	}
	var admission *mcp.BusAdmission
	if status.BusAdmission != nil {
		admission = &mcp.BusAdmission{
			SourceSelection: graphQLAdmissionSourceSelectionToMCP(status.BusAdmission.SourceSelection),
		}
	}
	return &mcp.BusObservabilityStatus{
		LastUpdatedAt:          cloneTimePtr(status.LastUpdatedAt),
		TransportClass:         status.TransportClass,
		PublisherCadenceSec:    status.PublisherCadenceSec,
		PublisherCadenceSource: status.PublisherCadenceSource,
		Capability: mcp.BusObservabilityCapability{
			ActiveSupported:    status.Capability.ActiveSupported,
			PassiveSupported:   status.Capability.PassiveSupported,
			BroadcastSupported: status.Capability.BroadcastSupported,
			PassiveAvailable:   status.Capability.PassiveAvailable,
			PassiveState:       status.Capability.PassiveState,
			PassiveReason:      status.Capability.PassiveReason,
			EndpointState:      status.Capability.EndpointState,
			TapConnected:       status.Capability.TapConnected,
		},
		Warmup: mcp.BusObservabilityWarmup{
			State:                 status.Warmup.State,
			Blocker:               status.Warmup.Blocker,
			ElapsedSeconds:        status.Warmup.ElapsedSeconds,
			CompletedTransactions: status.Warmup.CompletedTransactions,
			RequiredTransactions:  status.Warmup.RequiredTransactions,
			CompletionMode:        status.Warmup.CompletionMode,
		},
		TimingQuality: mcp.BusObservabilityTimingQuality{
			Active:      status.TimingQuality.Active,
			Passive:     status.TimingQuality.Passive,
			Busy:        status.TimingQuality.Busy,
			Periodicity: status.TimingQuality.Periodicity,
		},
		Degraded: mcp.BusObservabilityDegraded{
			Active:  status.Degraded.Active,
			Reasons: append([]string(nil), status.Degraded.Reasons...),
		},
		BusAdmission: admission,
		Startup:      startup,
		FeatureFlags: mcp.ObserveFirstFeatureFlagState{
			ObserveFirstEnabled:      status.FeatureFlags.ObserveFirstEnabled,
			PassiveStateDirectApply:  status.FeatureFlags.PassiveStateDirectApply,
			PassiveConfigDirectApply: status.FeatureFlags.PassiveConfigDirectApply,
			ExternalWritePolicy:      status.FeatureFlags.ExternalWritePolicy,
			LastUpdatedAt:            cloneTimePtr(status.FeatureFlags.LastUpdatedAt),
			Normalizations:           append([]string(nil), status.FeatureFlags.Normalizations...),
		},
	}
}

func graphQLAdmissionSourceSelectionToMCP(selection *graphql.BusAdmissionSourceSelection) *mcp.BusAdmissionSourceSelection {
	if selection == nil {
		return nil
	}
	out := &mcp.BusAdmissionSourceSelection{
		State:                   selection.State,
		Mode:                    selection.Mode,
		Outcome:                 selection.Outcome,
		Reason:                  selection.Reason,
		SelectedSource:          cloneUint8Ptr(selection.SelectedSource),
		FailedSource:            cloneUint8Ptr(selection.FailedSource),
		CompanionTarget:         cloneUint8Ptr(selection.CompanionTarget),
		Retryable:               selection.Retryable,
		NextAction:              selection.NextAction,
		LastSuccessfulSource:    cloneUint8Ptr(selection.LastSuccessfulSource),
		AutomaticRetryScheduled: selection.AutomaticRetryScheduled,
	}
	if selection.ActiveProbe != nil {
		out.ActiveProbe = &mcp.BusAdmissionActiveProbe{
			Target: cloneUint8Ptr(selection.ActiveProbe.Target),
			Opcode: selection.ActiveProbe.Opcode,
			Status: selection.ActiveProbe.Status,
		}
	}
	if len(selection.RejectedCandidates) > 0 {
		out.RejectedCandidates = make([]mcp.BusAdmissionRejectedCandidate, 0, len(selection.RejectedCandidates))
		for _, candidate := range selection.RejectedCandidates {
			out.RejectedCandidates = append(out.RejectedCandidates, mcp.BusAdmissionRejectedCandidate{
				Source:             candidate.Source,
				Reason:             candidate.Reason,
				OccupancyState:     candidate.OccupancyState,
				EvidenceProvenance: candidate.EvidenceProvenance,
			})
		}
	}
	return out
}

func parseGraphQLTime(t *testing.T, value string) time.Time {
	t.Helper()
	if value == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		t.Fatalf("time.Parse(%q): %v", value, err)
	}
	return parsed
}

func testPassiveTransactionEvent(observedAt time.Time, source, target, primary, secondary byte) ebusgateway.PassiveClassifiedEvent {
	return ebusgateway.PassiveClassifiedEvent{
		Kind:      ebusgateway.PassiveClassifiedEventTransaction,
		FrameType: protocol.FrameTypeInitiatorTarget,
		Request: protocol.Frame{
			Source:    source,
			Target:    target,
			Primary:   primary,
			Secondary: secondary,
			Data:      []byte{0x01},
		},
		Response: protocol.Frame{
			Source:    target,
			Target:    source,
			Primary:   primary,
			Secondary: secondary,
			Data:      []byte{0x02},
		},
		HasRequest:  true,
		HasResponse: true,
		Timing: ebusgateway.PassiveTimingMarkers{
			RequestStart:  observedAt.Add(-50 * time.Millisecond),
			RequestEnd:    observedAt.Add(-25 * time.Millisecond),
			ResponseStart: observedAt.Add(-20 * time.Millisecond),
			ResponseEnd:   observedAt.Add(-5 * time.Millisecond),
			Terminal:      observedAt,
		},
		ObservedAt: observedAt,
	}
}

func cloneUint8Ptr(value *uint8) *uint8 {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}
