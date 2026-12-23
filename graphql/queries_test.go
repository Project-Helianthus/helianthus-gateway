package graphql

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	"github.com/Project-Helianthus/helianthus-ebusgo/types"
	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-ebusreg/schema"
	"github.com/Project-Helianthus/helianthus-gateway"
	graphqlgo "github.com/graphql-go/graphql"
	graphqlclient "github.com/machinebox/graphql"
)

var canonicalQueryRootFields = []string{
	"gateway_identity",
	"watch_summary",
}

// newBusViewHandler serves the bus fields behind the instance view, which no
// root of the schema serves, so the tests can query them.
func newBusViewHandler(t *testing.T, builder *Builder) http.Handler {
	t.Helper()
	schema, err := graphqlgo.NewSchema(graphqlgo.SchemaConfig{
		Query: graphqlgo.NewObject(graphqlgo.ObjectConfig{Name: "query", Fields: busViewFields(builder)}),
	})
	if err != nil {
		t.Fatalf("NewSchema error = %v", err)
	}
	return newInvokeHTTPHandler(builder, &schema)
}

type testBusObservabilityProvider struct {
	snapshot BusObservabilitySnapshot
}

func (provider testBusObservabilityProvider) Snapshot() BusObservabilitySnapshot {
	return cloneBusObservabilitySnapshot(provider.snapshot)
}

type testGatewayIdentityProvider struct {
	identity GatewayIdentity
}

func (provider testGatewayIdentityProvider) GatewayIdentity() GatewayIdentity {
	return provider.identity
}

type driftingBusObservabilityProvider struct {
	mu    sync.Mutex
	calls int
}

func (provider *driftingBusObservabilityProvider) Snapshot() BusObservabilitySnapshot {
	provider.mu.Lock()
	defer provider.mu.Unlock()

	provider.calls++
	sequence := provider.calls
	family := fmt.Sprintf("snapshot-%d", sequence)

	return BusObservabilitySnapshot{
		Summary: &BusSummary{
			Messages:    BusBoundedListSummary{Count: sequence, Capacity: 16},
			Periodicity: BusBoundedListSummary{Count: sequence, Capacity: 8},
		},
		Messages: []BusMessage{
			{
				Family: family,
			},
		},
		Periodicity: []BusPeriodicityEntry{
			{
				Family: family,
			},
		},
	}
}

func (provider *driftingBusObservabilityProvider) CallCount() int {
	provider.mu.Lock()
	defer provider.mu.Unlock()
	return provider.calls
}

func TestQueryResolvers_Integration(t *testing.T) {
	provider := mockProvider{
		planes: []registry.Plane{
			mockPlane{
				name: "heating",
				methods: []registry.Method{
					mockMethod{
						name:     "get_status",
						readOnly: true,
						template: mockTemplate{primary: 0xB5, secondary: 0x04},
						response: schemaSelector("status"),
					},
				},
			},
		},
	}

	gateway, err := ebusgateway.New(context.Background(), ebusgateway.Config{
		Transport: transport.NewLoopback(),
		Providers: []registry.PlaneProvider{provider},
	})
	if err != nil {
		t.Fatalf("gateway.New error = %v", err)
	}
	defer func() {
		if err := gateway.Close(); err != nil {
			t.Fatalf("gateway.Close error = %v", err)
		}
	}()

	gateway.Registry.Register(registry.DeviceInfo{
		Address:         0x10,
		Manufacturer:    "vaillant",
		DeviceID:        "device-a",
		SerialNumber:    "serial-a",
		SoftwareVersion: "1.0",
		HardwareVersion: "7603",
	})
	gateway.Registry.Register(registry.DeviceInfo{
		Address:         0x11,
		Manufacturer:    "vaillant",
		DeviceID:        "device-a",
		SerialNumber:    "serial-a",
		SoftwareVersion: "1.0",
		HardwareVersion: "7603",
	})

	builder := NewBuilder(gateway.Registry, nil)
	builder.SetGatewayIdentityProvider(testGatewayIdentityProvider{
		identity: GatewayIdentity{InstanceGUID: "4d9336aa-f125-4f12-8b07-fcd18dbfcb10"},
	})
	if err := builder.Start(context.Background()); err != nil {
		t.Fatalf("builder.Start error = %v", err)
	}

	handler, err := NewHandler(builder)
	if err != nil {
		t.Fatalf("NewHandler error = %v", err)
	}

	server := httptest.NewServer(handler)
	defer server.Close()

	client := graphqlclient.NewClient(server.URL)
	busServer := httptest.NewServer(newBusViewHandler(t, builder))
	defer busServer.Close()
	busClient := graphqlclient.NewClient(busServer.URL)
	builder.SetSemanticProvider(newClockedProvider())
	updatedAt := time.Date(2026, time.March, 12, 18, 30, 0, 0, time.UTC)
	selectedSource := uint8(0x7F)
	companionTarget := uint8(0x08)
	builder.SetBusObservabilityProvider(testBusObservabilityProvider{
		snapshot: BusObservabilitySnapshot{
			Summary: &BusSummary{
				LastUpdatedAt: &updatedAt,
				Status: &BusObservabilityStatus{
					LastUpdatedAt:          &updatedAt,
					TransportClass:         "ens",
					PublisherCadenceSec:    420,
					PublisherCadenceSource: "config.semantic_state_interval",
					Startup: &BusObservabilityStartup{
						LastUpdatedAt: &updatedAt,
						Phase:         string(SemanticStartupPhaseLiveReady),
						CacheEpoch:    2,
						LiveEpoch:     5,
					},
					Capability: BusObservabilityCapability{
						ActiveSupported:    true,
						PassiveSupported:   true,
						BroadcastSupported: true,
						PassiveAvailable:   false,
						PassiveState:       "warming_up",
						PassiveReason:      "unsupported_or_misconfigured",
						EndpointState:      "temporarily_disconnected",
						TapConnected:       false,
					},
					Warmup: BusObservabilityWarmup{
						State:                 "warming_up",
						Blocker:               "completed_transactions",
						ElapsedSeconds:        12.5,
						CompletedTransactions: 2,
						RequiredTransactions:  5,
						CompletionMode:        "thresholds_met",
					},
					TimingQuality: BusObservabilityTimingQuality{
						Active:      "wire_estimated",
						Passive:     "wire_estimated",
						Busy:        "wire_estimated",
						Periodicity: "wire_estimated",
					},
					Degraded: BusObservabilityDegraded{
						Active:  true,
						Reasons: []string{"unsupported_or_misconfigured", "dedup_degraded"},
					},
					BusAdmission: &BusAdmission{
						State:           "active",
						Source:          selectedSource,
						CompanionTarget: companionTarget,
						Reason:          "active_probe_passed",
						SourceSelection: &BusAdmissionSourceSelection{
							State:                   "active",
							Outcome:                 "active_probe_passed",
							Reason:                  "active_probe_passed",
							SelectedSource:          &selectedSource,
							CompanionTarget:         &companionTarget,
							ActiveProbe:             &BusAdmissionActiveProbe{Target: &companionTarget, Status: "active_probe_passed"},
							LastSuccessfulSource:    &selectedSource,
							AutomaticRetryScheduled: false,
						},
					},
					FeatureFlags: ObserveFirstFeatureFlagState{
						ObserveFirstEnabled:      true,
						PassiveStateDirectApply:  false,
						PassiveConfigDirectApply: false,
						ExternalWritePolicy:      "record_only",
						LastUpdatedAt:            &updatedAt,
						Normalizations: []string{
							"config_requires_state",
							"state_disabled_forces_record_only",
						},
					},
				},
				Messages:    BusBoundedListSummary{Count: 2, Capacity: 1024},
				Periodicity: BusBoundedListSummary{Count: 2, Capacity: 256},
				Counters: BusObservabilityCounters{
					SeriesBudgetOverflowTotal:      1,
					PeriodicityBudgetOverflowTotal: 2,
				},
			},
			Messages: []BusMessage{
				{
					Scope:         "active",
					Family:        "B509",
					FrameType:     "initiator_target",
					Outcome:       "success",
					ObservedAt:    "2026-03-12T18:00:00Z",
					SourceAddress: 8,
					TargetAddress: 21,
					RequestLen:    1,
					ResponseLen:   2,
				},
				{
					Scope:         "passive",
					Family:        "B524",
					FrameType:     "initiator_target",
					Outcome:       "success",
					ObservedAt:    "2026-03-12T18:00:05Z",
					SourceAddress: 21,
					TargetAddress: 38,
					RequestLen:    2,
					ResponseLen:   3,
				},
			},
			Periodicity: []BusPeriodicityEntry{
				{
					SourceBucket: "controller",
					TargetBucket: "boiler",
					Primary:      0xB5,
					Secondary:    0x09,
					Family:       "B509",
					State:        "available",
					LastSeen:     "2026-03-12T18:00:02Z",
					SampleCount:  2,
					LastInterval: "10s",
					MeanInterval: "10s",
					MinInterval:  "10s",
					MaxInterval:  "10s",
				},
				{
					SourceBucket: "controller",
					TargetBucket: "module",
					Primary:      0xB5,
					Secondary:    0x16,
					Family:       "B524",
					State:        "warming_up",
					LastSeen:     "2026-03-12T18:00:06Z",
					SampleCount:  3,
					LastInterval: "5s",
					MeanInterval: "5s",
					MinInterval:  "5s",
					MaxInterval:  "5s",
				},
			},
		},
	})

	t.Run("service_status", func(t *testing.T) {
		request := graphqlclient.NewRequest(`
				query {
					daemon_status {
						status
						firmware_version
						updates_available
						initiator_address
					}
					adapter_status {
						status
						firmware_version
						updates_available
				}
			}
		`)

		var response struct {
			DaemonStatus struct {
				Status           string `json:"status"`
				FirmwareVersion  string `json:"firmware_version"`
				UpdatesAvailable bool   `json:"updates_available"`
				InitiatorAddress string `json:"initiator_address"`
			} `json:"daemon_status"`
			AdapterStatus struct {
				Status           string `json:"status"`
				FirmwareVersion  string `json:"firmware_version"`
				UpdatesAvailable bool   `json:"updates_available"`
			} `json:"adapter_status"`
		}

		if err := client.Run(context.Background(), request, &response); err != nil {
			t.Fatalf("status query error = %v", err)
		}

		if response.DaemonStatus.Status == "" {
			t.Fatalf("daemon status empty")
		}
		if response.DaemonStatus.InitiatorAddress != "" {
			t.Fatalf("daemon initiator_address = %q; want empty for static provider", response.DaemonStatus.InitiatorAddress)
		}
		if response.AdapterStatus.Status == "" {
			t.Fatalf("adapter status empty")
		}
	})

	t.Run("query_root_inventory", func(t *testing.T) {
		request := graphqlclient.NewRequest(`
			query {
				__schema {
					queryType {
						fields {
							name
						}
					}
				}
			}
		`)

		var response struct {
			Schema struct {
				QueryType struct {
					Fields []struct {
						Name string `json:"name"`
					} `json:"fields"`
				} `json:"queryType"`
			} `json:"__schema"`
		}

		if err := client.Run(context.Background(), request, &response); err != nil {
			t.Fatalf("query root introspection error = %v", err)
		}

		got := make(map[string]bool, len(response.Schema.QueryType.Fields))
		for _, field := range response.Schema.QueryType.Fields {
			got[field.Name] = true
		}

		for _, name := range canonicalQueryRootFields {
			if !got[name] {
				t.Fatalf("query root missing %q in introspection: %#v", name, got)
			}
		}
	})

	t.Run("bus_observability", func(t *testing.T) {
		request := graphqlclient.NewRequest(`
			query {
				bus_summary {
					last_updated_at
						status {
							last_updated_at
							transport_class
							publisher_cadence_sec
							publisher_cadence_source
							startup {
							last_updated_at
							phase
							cache_epoch
							live_epoch
						}
						capability {
							active_supported
							passive_supported
							broadcast_supported
							passive_available
							passive_state
							passive_reason
							endpoint_state
							tap_connected
						}
						warmup {
							state
							blocker
							elapsed_seconds
							completed_transactions
							required_transactions
							completion_mode
						}
						timing_quality {
							active
							passive
							busy
							periodicity
						}
							degraded {
								active
								reasons
							}
							bus_admission {
								source_selection {
									state
									outcome
									reason
									selected_source
									companion_target
										active_probe {
											target
											status
										}
									retryable
									last_successful_source
									automatic_retry_scheduled
								}
							}
							feature_flags {
								last_updated_at
							observe_first_enabled
							passive_state_direct_apply
							passive_config_direct_apply
							external_write_policy
							normalizations
						}
					}
					messages {
						count
						capacity
					}
					periodicity {
						count
						capacity
					}
					counters {
						series_budget_overflow_total
						periodicity_budget_overflow_total
					}
				}
				bus_messages(limit: 1) {
					status {
						capability {
							passive_state
							passive_reason
						}
						timing_quality {
							passive
							periodicity
						}
					}
					count
					capacity
					items {
						scope
						family
						frame_type
						outcome
						observed_at
						source_address
						target_address
						request_len
						response_len
					}
				}
				bus_periodicity(limit: 1) {
					status {
						warmup {
							state
						}
						degraded {
							active
						}
					}
					count
					capacity
					items {
						source_bucket
						target_bucket
						primary
						secondary
						family
						state
						last_seen
						sample_count
						last_interval
						mean_interval
						min_interval
						max_interval
					}
				}
			}
		`)

		var response struct {
			BusSummary struct {
				LastUpdatedAt string `json:"last_updated_at"`
				Status        struct {
					LastUpdatedAt          string  `json:"last_updated_at"`
					TransportClass         string  `json:"transport_class"`
					PublisherCadenceSec    float64 `json:"publisher_cadence_sec"`
					PublisherCadenceSource string  `json:"publisher_cadence_source"`
					Startup                struct {
						LastUpdatedAt string `json:"last_updated_at"`
						Phase         string `json:"phase"`
						CacheEpoch    string `json:"cache_epoch"`
						LiveEpoch     string `json:"live_epoch"`
					} `json:"startup"`
					Capability struct {
						PassiveState  string `json:"passive_state"`
						PassiveReason string `json:"passive_reason"`
						EndpointState string `json:"endpoint_state"`
					} `json:"capability"`
					Warmup struct {
						State                 string  `json:"state"`
						Blocker               string  `json:"blocker"`
						ElapsedSeconds        float64 `json:"elapsed_seconds"`
						CompletedTransactions int     `json:"completed_transactions"`
						RequiredTransactions  int     `json:"required_transactions"`
					} `json:"warmup"`
					TimingQuality struct {
						Passive     string `json:"passive"`
						Periodicity string `json:"periodicity"`
					} `json:"timing_quality"`
					Degraded struct {
						Active  bool     `json:"active"`
						Reasons []string `json:"reasons"`
					} `json:"degraded"`
					BusAdmission struct {
						SourceSelection struct {
							State           string `json:"state"`
							Outcome         string `json:"outcome"`
							Reason          string `json:"reason"`
							SelectedSource  int    `json:"selected_source"`
							CompanionTarget int    `json:"companion_target"`
							ActiveProbe     struct {
								Target int    `json:"target"`
								Status string `json:"status"`
							} `json:"active_probe"`
							Retryable               bool `json:"retryable"`
							LastSuccessfulSource    int  `json:"last_successful_source"`
							AutomaticRetryScheduled bool `json:"automatic_retry_scheduled"`
						} `json:"source_selection"`
					} `json:"bus_admission"`
					FeatureFlags struct {
						LastUpdatedAt            string   `json:"last_updated_at"`
						ObserveFirstEnabled      bool     `json:"observe_first_enabled"`
						PassiveStateDirectApply  bool     `json:"passive_state_direct_apply"`
						PassiveConfigDirectApply bool     `json:"passive_config_direct_apply"`
						ExternalWritePolicy      string   `json:"external_write_policy"`
						Normalizations           []string `json:"normalizations"`
					} `json:"feature_flags"`
				} `json:"status"`
				Messages struct {
					Count    int `json:"count"`
					Capacity int `json:"capacity"`
				} `json:"messages"`
				Periodicity struct {
					Count    int `json:"count"`
					Capacity int `json:"capacity"`
				} `json:"periodicity"`
				Counters struct {
					SeriesBudgetOverflowTotal      string `json:"series_budget_overflow_total"`
					PeriodicityBudgetOverflowTotal string `json:"periodicity_budget_overflow_total"`
				} `json:"counters"`
			} `json:"bus_summary"`
			BusMessages struct {
				Status struct {
					Capability struct {
						PassiveState  string `json:"passive_state"`
						PassiveReason string `json:"passive_reason"`
					} `json:"capability"`
					TimingQuality struct {
						Passive     string `json:"passive"`
						Periodicity string `json:"periodicity"`
					} `json:"timing_quality"`
				} `json:"status"`
				Count    int `json:"count"`
				Capacity int `json:"capacity"`
				Items    []struct {
					Family        string `json:"family"`
					ObservedAt    string `json:"observed_at"`
					SourceAddress int    `json:"source_address"`
					TargetAddress int    `json:"target_address"`
				} `json:"items"`
			} `json:"bus_messages"`
			BusPeriodicity struct {
				Status struct {
					Warmup struct {
						State string `json:"state"`
					} `json:"warmup"`
				} `json:"status"`
				Count    int `json:"count"`
				Capacity int `json:"capacity"`
				Items    []struct {
					Family      string `json:"family"`
					Primary     int    `json:"primary"`
					Secondary   int    `json:"secondary"`
					LastSeen    string `json:"last_seen"`
					SampleCount int    `json:"sample_count"`
				} `json:"items"`
			} `json:"bus_periodicity"`
		}

		if err := busClient.Run(context.Background(), request, &response); err != nil {
			t.Fatalf("bus observability query error = %v", err)
		}
		if response.BusSummary.Status.TransportClass != "ens" {
			t.Fatalf("transport_class = %q; want ens", response.BusSummary.Status.TransportClass)
		}
		if response.BusSummary.Status.PublisherCadenceSec != 420 {
			t.Fatalf("publisher_cadence_sec = %v; want 420", response.BusSummary.Status.PublisherCadenceSec)
		}
		if response.BusSummary.Status.PublisherCadenceSource != "config.semantic_state_interval" {
			t.Fatalf("publisher_cadence_source = %q; want config.semantic_state_interval", response.BusSummary.Status.PublisherCadenceSource)
		}
		if response.BusSummary.Status.Capability.PassiveState != "warming_up" {
			t.Fatalf("passive_state = %q; want warming_up", response.BusSummary.Status.Capability.PassiveState)
		}
		if response.BusSummary.Status.Warmup.Blocker != "completed_transactions" {
			t.Fatalf("warmup.blocker = %q; want completed_transactions", response.BusSummary.Status.Warmup.Blocker)
		}
		if response.BusSummary.Status.TimingQuality.Passive != "wire_estimated" {
			t.Fatalf("timing_quality.passive = %q; want wire_estimated", response.BusSummary.Status.TimingQuality.Passive)
		}
		if !response.BusSummary.Status.Degraded.Active || len(response.BusSummary.Status.Degraded.Reasons) != 2 {
			t.Fatalf("degraded = %+v; want active with 2 reasons", response.BusSummary.Status.Degraded)
		}
		sourceSelection := response.BusSummary.Status.BusAdmission.SourceSelection
		if sourceSelection.State != "active" ||
			sourceSelection.Outcome != "active_probe_passed" ||
			sourceSelection.Reason != "active_probe_passed" ||
			sourceSelection.SelectedSource != 0x7F ||
			sourceSelection.CompanionTarget != 0x08 ||
			sourceSelection.ActiveProbe.Target != 0x08 ||
			sourceSelection.ActiveProbe.Status != "active_probe_passed" ||
			sourceSelection.Retryable ||
			sourceSelection.LastSuccessfulSource != 0x7F ||
			sourceSelection.AutomaticRetryScheduled {
			t.Fatalf("bus_admission.source_selection = %+v; want GraphQL parity admission status", sourceSelection)
		}
		if response.BusSummary.Status.FeatureFlags.ExternalWritePolicy != "record_only" {
			t.Fatalf("feature_flags.external_write_policy = %q; want record_only", response.BusSummary.Status.FeatureFlags.ExternalWritePolicy)
		}
		if response.BusSummary.Status.FeatureFlags.PassiveStateDirectApply {
			t.Fatal("feature_flags.passive_state_direct_apply = true; want false")
		}
		if len(response.BusSummary.Status.FeatureFlags.Normalizations) != 2 {
			t.Fatalf("feature_flags.normalizations = %v; want 2 entries", response.BusSummary.Status.FeatureFlags.Normalizations)
		}
		if response.BusSummary.Messages.Count != 2 || response.BusSummary.Messages.Capacity != 1024 {
			t.Fatalf("messages summary = %+v; want count=2 capacity=1024", response.BusSummary.Messages)
		}
		if response.BusSummary.Periodicity.Count != 2 || response.BusSummary.Periodicity.Capacity != 256 {
			t.Fatalf("periodicity summary = %+v; want count=2 capacity=256", response.BusSummary.Periodicity)
		}
		if response.BusSummary.Counters.SeriesBudgetOverflowTotal != "1" || response.BusSummary.Counters.PeriodicityBudgetOverflowTotal != "2" {
			t.Fatalf("counters = %+v; want 1/2 as strings", response.BusSummary.Counters)
		}
		if response.BusSummary.LastUpdatedAt != updatedAt.Format(time.RFC3339Nano) {
			t.Fatalf("bus_summary.last_updated_at = %q; want %s", response.BusSummary.LastUpdatedAt, updatedAt.Format(time.RFC3339Nano))
		}
		if response.BusSummary.Status.LastUpdatedAt != updatedAt.Format(time.RFC3339Nano) {
			t.Fatalf("bus_summary.status.last_updated_at = %q; want %s", response.BusSummary.Status.LastUpdatedAt, updatedAt.Format(time.RFC3339Nano))
		}
		if response.BusSummary.Status.Startup.LastUpdatedAt != updatedAt.Format(time.RFC3339Nano) {
			t.Fatalf("bus_summary.status.startup.last_updated_at = %q; want %s", response.BusSummary.Status.Startup.LastUpdatedAt, updatedAt.Format(time.RFC3339Nano))
		}
		if response.BusSummary.Status.FeatureFlags.LastUpdatedAt != updatedAt.Format(time.RFC3339Nano) {
			t.Fatalf("bus_summary.status.feature_flags.last_updated_at = %q; want %s", response.BusSummary.Status.FeatureFlags.LastUpdatedAt, updatedAt.Format(time.RFC3339Nano))
		}

		if response.BusMessages.Count != 2 || response.BusMessages.Capacity != 1024 {
			t.Fatalf("bus_messages wrapper = %+v; want count=2 capacity=1024", response.BusMessages)
		}
		if len(response.BusMessages.Items) != 1 || response.BusMessages.Items[0].Family != "B524" {
			t.Fatalf("bus_messages items = %+v; want trimmed B524 item", response.BusMessages.Items)
		}
		if response.BusMessages.Items[0].ObservedAt != "2026-03-12T18:00:05Z" {
			t.Fatalf("bus_messages observed_at = %q; want 2026-03-12T18:00:05Z", response.BusMessages.Items[0].ObservedAt)
		}
		if response.BusMessages.Status.Capability.PassiveReason != "unsupported_or_misconfigured" {
			t.Fatalf("bus_messages passive_reason = %q; want unsupported_or_misconfigured", response.BusMessages.Status.Capability.PassiveReason)
		}

		if response.BusPeriodicity.Count != 2 || response.BusPeriodicity.Capacity != 256 {
			t.Fatalf("bus_periodicity wrapper = %+v; want count=2 capacity=256", response.BusPeriodicity)
		}
		if len(response.BusPeriodicity.Items) != 1 || response.BusPeriodicity.Items[0].Family != "B524" {
			t.Fatalf("bus_periodicity items = %+v; want trimmed B524 item", response.BusPeriodicity.Items)
		}
		if response.BusPeriodicity.Items[0].LastSeen != "2026-03-12T18:00:06Z" {
			t.Fatalf("bus_periodicity last_seen = %q; want 2026-03-12T18:00:06Z", response.BusPeriodicity.Items[0].LastSeen)
		}
		if response.BusPeriodicity.Status.Warmup.State != "warming_up" {
			t.Fatalf("bus_periodicity warmup.state = %q; want warming_up", response.BusPeriodicity.Status.Warmup.State)
		}
	})

	t.Run("bus_observability_empty_provider_uses_zero_value_wrappers", func(t *testing.T) {
		builder := NewBuilder(mockRegistry{}, nil)

		handler := newBusViewHandler(t, builder)

		req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{ bus_summary { status { transport_class } messages { count capacity } periodicity { count capacity } counters { series_budget_overflow_total periodicity_budget_overflow_total } } bus_messages { status { transport_class } count capacity items { family } } bus_periodicity { status { transport_class } count capacity items { family } } }"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want %d body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		var response struct {
			Data struct {
				BusSummary *struct {
					Status *struct {
						TransportClass string `json:"transport_class"`
					} `json:"status"`
					Messages struct {
						Count    int `json:"count"`
						Capacity int `json:"capacity"`
					} `json:"messages"`
					Periodicity struct {
						Count    int `json:"count"`
						Capacity int `json:"capacity"`
					} `json:"periodicity"`
					Counters struct {
						SeriesBudgetOverflowTotal      string `json:"series_budget_overflow_total"`
						PeriodicityBudgetOverflowTotal string `json:"periodicity_budget_overflow_total"`
					} `json:"counters"`
				} `json:"bus_summary"`
				BusMessages *struct {
					Status *struct {
						TransportClass string `json:"transport_class"`
					} `json:"status"`
					Count    int `json:"count"`
					Capacity int `json:"capacity"`
					Items    []struct {
						Family string `json:"family"`
					} `json:"items"`
				} `json:"bus_messages"`
				BusPeriodicity *struct {
					Status *struct {
						TransportClass string `json:"transport_class"`
					} `json:"status"`
					Count    int `json:"count"`
					Capacity int `json:"capacity"`
					Items    []struct {
						Family string `json:"family"`
					} `json:"items"`
				} `json:"bus_periodicity"`
			} `json:"data"`
			Errors []any `json:"errors"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
			t.Fatalf("json.Unmarshal response: %v body=%s", err, rec.Body.String())
		}
		if len(response.Errors) != 0 {
			t.Fatalf("errors = %#v; want none", response.Errors)
		}
		if response.Data.BusSummary == nil {
			t.Fatalf("bus_summary = nil; want zero-value wrapper")
		}
		if response.Data.BusSummary.Status != nil {
			t.Fatalf("bus_summary.status = %+v; want nil for unwired observability", response.Data.BusSummary.Status)
		}
		if response.Data.BusSummary.Messages.Count != 0 || response.Data.BusSummary.Messages.Capacity != 0 {
			t.Fatalf("bus_summary.messages = %+v; want zero-value wrapper", response.Data.BusSummary.Messages)
		}
		if response.Data.BusSummary.Periodicity.Count != 0 || response.Data.BusSummary.Periodicity.Capacity != 0 {
			t.Fatalf("bus_summary.periodicity = %+v; want zero-value wrapper", response.Data.BusSummary.Periodicity)
		}
		if response.Data.BusSummary.Counters.SeriesBudgetOverflowTotal != "0" || response.Data.BusSummary.Counters.PeriodicityBudgetOverflowTotal != "0" {
			t.Fatalf("bus_summary.counters = %+v; want 0/0 as strings", response.Data.BusSummary.Counters)
		}
		if response.Data.BusMessages == nil {
			t.Fatalf("bus_messages = nil; want bounded zero-value wrapper")
		}
		if response.Data.BusMessages.Status != nil {
			t.Fatalf("bus_messages.status = %+v; want nil for unwired observability", response.Data.BusMessages.Status)
		}
		if response.Data.BusMessages.Count != 0 || response.Data.BusMessages.Capacity != 0 || len(response.Data.BusMessages.Items) != 0 {
			t.Fatalf("bus_messages = %+v; want count=0 capacity=0 empty items", response.Data.BusMessages)
		}
		if response.Data.BusPeriodicity == nil {
			t.Fatalf("bus_periodicity = nil; want bounded zero-value wrapper")
		}
		if response.Data.BusPeriodicity.Status != nil {
			t.Fatalf("bus_periodicity.status = %+v; want nil for unwired observability", response.Data.BusPeriodicity.Status)
		}
		if response.Data.BusPeriodicity.Count != 0 || response.Data.BusPeriodicity.Capacity != 0 || len(response.Data.BusPeriodicity.Items) != 0 {
			t.Fatalf("bus_periodicity = %+v; want count=0 capacity=0 empty items", response.Data.BusPeriodicity)
		}
	})

	t.Run("bus_observability_shared_snapshot_per_operation", func(t *testing.T) {
		builder := NewBuilder(mockRegistry{}, nil)
		provider := &driftingBusObservabilityProvider{}
		builder.SetBusObservabilityProvider(provider)

		handler := newBusViewHandler(t, builder)

		req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{ bus_summary { messages { count } periodicity { count } } bus_messages { count items { family } } bus_periodicity { count items { family } } }"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want %d body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		var response struct {
			Data struct {
				BusSummary struct {
					Messages struct {
						Count int `json:"count"`
					} `json:"messages"`
					Periodicity struct {
						Count int `json:"count"`
					} `json:"periodicity"`
				} `json:"bus_summary"`
				BusMessages struct {
					Count int `json:"count"`
					Items []struct {
						Family string `json:"family"`
					} `json:"items"`
				} `json:"bus_messages"`
				BusPeriodicity struct {
					Count int `json:"count"`
					Items []struct {
						Family string `json:"family"`
					} `json:"items"`
				} `json:"bus_periodicity"`
			} `json:"data"`
			Errors []any `json:"errors"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
			t.Fatalf("json.Unmarshal response: %v body=%s", err, rec.Body.String())
		}
		if len(response.Errors) != 0 {
			t.Fatalf("errors = %#v; want none", response.Errors)
		}
		if provider.CallCount() != 1 {
			t.Fatalf("Snapshot() calls = %d; want 1 shared snapshot per operation", provider.CallCount())
		}
		if response.Data.BusSummary.Messages.Count != 1 || response.Data.BusSummary.Periodicity.Count != 1 {
			t.Fatalf("bus_summary = %+v; want snapshot-1 counts", response.Data.BusSummary)
		}
		if response.Data.BusMessages.Count != 1 || len(response.Data.BusMessages.Items) != 1 || response.Data.BusMessages.Items[0].Family != "snapshot-1" {
			t.Fatalf("bus_messages = %+v; want count=1 family=snapshot-1", response.Data.BusMessages)
		}
		if response.Data.BusPeriodicity.Count != 1 || len(response.Data.BusPeriodicity.Items) != 1 || response.Data.BusPeriodicity.Items[0].Family != "snapshot-1" {
			t.Fatalf("bus_periodicity = %+v; want count=1 family=snapshot-1", response.Data.BusPeriodicity)
		}
	})

	t.Run("bus_observability_snapshot_cache_does_not_leak_across_requests", func(t *testing.T) {
		builder := NewBuilder(mockRegistry{}, nil)
		provider := &driftingBusObservabilityProvider{}
		builder.SetBusObservabilityProvider(provider)

		handler := newBusViewHandler(t, builder)

		type operationResponse struct {
			Data struct {
				BusSummary struct {
					Messages struct {
						Count int `json:"count"`
					} `json:"messages"`
					Periodicity struct {
						Count int `json:"count"`
					} `json:"periodicity"`
				} `json:"bus_summary"`
				BusMessages struct {
					Count int `json:"count"`
					Items []struct {
						Family string `json:"family"`
					} `json:"items"`
				} `json:"bus_messages"`
				BusPeriodicity struct {
					Count int `json:"count"`
					Items []struct {
						Family string `json:"family"`
					} `json:"items"`
				} `json:"bus_periodicity"`
			} `json:"data"`
			Errors []any `json:"errors"`
		}

		run := func() operationResponse {
			req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{ bus_summary { messages { count } periodicity { count } } bus_messages { count items { family } } bus_periodicity { count items { family } } }"}`))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d; want %d body=%s", rec.Code, http.StatusOK, rec.Body.String())
			}

			var response operationResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
				t.Fatalf("json.Unmarshal response: %v body=%s", err, rec.Body.String())
			}
			if len(response.Errors) != 0 {
				t.Fatalf("errors = %#v; want none", response.Errors)
			}
			return response
		}

		first := run()
		if provider.CallCount() != 1 {
			t.Fatalf("Snapshot() calls after first request = %d; want 1", provider.CallCount())
		}
		if first.Data.BusSummary.Messages.Count != 1 || first.Data.BusSummary.Periodicity.Count != 1 {
			t.Fatalf("first bus_summary = %+v; want snapshot-1 counts", first.Data.BusSummary)
		}
		if first.Data.BusMessages.Count != 1 || len(first.Data.BusMessages.Items) != 1 || first.Data.BusMessages.Items[0].Family != "snapshot-1" {
			t.Fatalf("first bus_messages = %+v; want count=1 family=snapshot-1", first.Data.BusMessages)
		}
		if first.Data.BusPeriodicity.Count != 1 || len(first.Data.BusPeriodicity.Items) != 1 || first.Data.BusPeriodicity.Items[0].Family != "snapshot-1" {
			t.Fatalf("first bus_periodicity = %+v; want count=1 family=snapshot-1", first.Data.BusPeriodicity)
		}

		second := run()
		if provider.CallCount() != 2 {
			t.Fatalf("Snapshot() calls after second request = %d; want 2", provider.CallCount())
		}
		if second.Data.BusSummary.Messages.Count != 2 || second.Data.BusSummary.Periodicity.Count != 2 {
			t.Fatalf("second bus_summary = %+v; want snapshot-2 counts", second.Data.BusSummary)
		}
		if second.Data.BusMessages.Count != 2 || len(second.Data.BusMessages.Items) != 1 || second.Data.BusMessages.Items[0].Family != "snapshot-2" {
			t.Fatalf("second bus_messages = %+v; want count=2 family=snapshot-2", second.Data.BusMessages)
		}
		if second.Data.BusPeriodicity.Count != 2 || len(second.Data.BusPeriodicity.Items) != 1 || second.Data.BusPeriodicity.Items[0].Family != "snapshot-2" {
			t.Fatalf("second bus_periodicity = %+v; want count=2 family=snapshot-2", second.Data.BusPeriodicity)
		}
	})

	t.Run("bus_observability_counters_allow_uint64_values", func(t *testing.T) {
		builder := NewBuilder(mockRegistry{}, nil)
		builder.SetBusObservabilityProvider(testBusObservabilityProvider{
			snapshot: BusObservabilitySnapshot{
				Summary: &BusSummary{
					Counters: BusObservabilityCounters{
						SeriesBudgetOverflowTotal:      1<<31 + 7,
						PeriodicityBudgetOverflowTotal: 1<<40 + 9,
					},
				},
			},
		})

		t.Run("gateway_identity", func(t *testing.T) {
			request := graphqlclient.NewRequest(`
				query {
					gateway_identity {
						instance_guid
					}
				}
			`)

			var response struct {
				GatewayIdentity struct {
					InstanceGUID string `json:"instance_guid"`
				} `json:"gateway_identity"`
			}

			if err := client.Run(context.Background(), request, &response); err != nil {
				t.Fatalf("gateway identity query error = %v", err)
			}
			if response.GatewayIdentity.InstanceGUID != "4d9336aa-f125-4f12-8b07-fcd18dbfcb10" {
				t.Fatalf("gateway identity instance_guid = %q; want configured GUID", response.GatewayIdentity.InstanceGUID)
			}
		})

		handler := newBusViewHandler(t, builder)

		req := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(`{"query":"{ bus_summary { counters { series_budget_overflow_total periodicity_budget_overflow_total } } }"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want %d body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		var response struct {
			Data struct {
				BusSummary struct {
					Counters struct {
						SeriesBudgetOverflowTotal      string `json:"series_budget_overflow_total"`
						PeriodicityBudgetOverflowTotal string `json:"periodicity_budget_overflow_total"`
					} `json:"counters"`
				} `json:"bus_summary"`
			} `json:"data"`
			Errors []any `json:"errors"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
			t.Fatalf("json.Unmarshal response: %v body=%s", err, rec.Body.String())
		}
		if len(response.Errors) != 0 {
			t.Fatalf("errors = %#v; want none", response.Errors)
		}
		if response.Data.BusSummary.Counters.SeriesBudgetOverflowTotal != "2147483655" {
			t.Fatalf("series_budget_overflow_total = %q; want 2147483655", response.Data.BusSummary.Counters.SeriesBudgetOverflowTotal)
		}
		if response.Data.BusSummary.Counters.PeriodicityBudgetOverflowTotal != "1099511627785" {
			t.Fatalf("periodicity_budget_overflow_total = %q; want 1099511627785", response.Data.BusSummary.Counters.PeriodicityBudgetOverflowTotal)
		}
	})

}

type mockProvider struct {
	planes []registry.Plane
}

func (provider mockProvider) Name() string {
	return "mock"
}

func (provider mockProvider) Match(registry.DeviceInfo) bool {
	return true
}

func (provider mockProvider) CreatePlanes(registry.DeviceInfo) []registry.Plane {
	return provider.planes
}

func (provider mockProvider) CreateProjections(info registry.DeviceInfo, planes []registry.Plane) []registry.Projection {
	projection, ok := mockProjection(info)
	if !ok {
		return nil
	}
	return []registry.Projection{projection}
}

func mockProjection(info registry.DeviceInfo) (registry.Projection, bool) {
	base := []registry.PathSegment{
		{Name: "ebus"},
		{Name: fmt.Sprintf("addr@%02X", info.Address)},
		{Name: fmt.Sprintf("device@%s", info.DeviceID)},
	}
	canonicalRoot := registry.ProjectionPath{Plane: registry.ServicePlane, Segments: base}
	rootPath := registry.ProjectionPath{Plane: "Observability", Segments: base}
	root, err := registry.NewNode(rootPath, canonicalRoot)
	if err != nil {
		return registry.Projection{}, false
	}

	childSegments := append(append([]registry.PathSegment(nil), base...), registry.PathSegment{Name: "method@get_status"})
	canonicalChild := registry.ProjectionPath{Plane: registry.ServicePlane, Segments: childSegments}
	childPath := registry.ProjectionPath{Plane: "Observability", Segments: childSegments}
	child, err := registry.NewNode(childPath, canonicalChild)
	if err != nil {
		return registry.Projection{}, false
	}
	edge, err := registry.NewEdge("Observability", root.ID, child.ID)
	if err != nil {
		return registry.Projection{}, false
	}
	projection, err := registry.NewProjection("Observability", []registry.Node{root, child}, []registry.Edge{edge})
	if err != nil {
		return registry.Projection{}, false
	}
	return projection, true
}

func schemaSelector(name string) schema.SchemaSelector {
	return schema.SchemaSelector{
		Default: schema.Schema{
			Fields: []schema.SchemaField{
				{Name: name, Type: types.DATA1b{}},
			},
		},
	}
}
