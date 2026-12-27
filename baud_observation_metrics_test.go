package ebusgateway

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
)

// Embedding the unimplemented I/O interface makes any accidental device access
// fail immediately. Only the transport-owned snapshot is available to callers.
type m37CounterTransport struct {
	transport.RawTransport
	snapshot transport.BaudObservabilitySnapshot
}

func (source *m37CounterTransport) BaudObservabilitySnapshot() transport.BaudObservabilitySnapshot {
	return source.snapshot
}

var _ transport.BaudObservability = (*m37CounterTransport)(nil)

func m37AssertUnavailable(t *testing.T, store *BusObservabilityStore) string {
	t.Helper()
	metrics := store.RenderPrometheus()
	var baudLines []string
	for _, line := range strings.Split(metrics, "\n") {
		if strings.Contains(line, "ebus_baud_") {
			baudLines = append(baudLines, line)
		}
	}
	want := "# HELP ebus_baud_observation_available Whether a current qualified native baud timing observation is available.\n" +
		"# TYPE ebus_baud_observation_available gauge\n" +
		"ebus_baud_observation_available 0"
	if got := strings.Join(baudLines, "\n"); got != want {
		t.Fatalf("baud exposition =\n%s\nwant exactly:\n%s", got, want)
	}
	return metrics
}

func TestM37BaudObservationUnavailableWithoutTimingOwner(t *testing.T) {
	t.Run("absent counters", func(t *testing.T) {
		m37AssertUnavailable(t, newHostAssertionStore(DefaultConfig()))
	})
	t.Run("unsupported counters", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Transport = &struct{ transport.RawTransport }{}
		m37AssertUnavailable(t, newHostAssertionStore(cfg))
	})
	t.Run("absent collector", func(t *testing.T) {
		var store *BusObservabilityStore
		if got := store.RenderPrometheus(); got != "" {
			t.Fatalf("absent collector rendered %q", got)
		}
	})
}

func TestM37TransportCounterFieldsCannotEstablishMeasuredBaud(t *testing.T) {
	cases := []struct {
		name     string
		snapshot transport.BaudObservabilitySnapshot
	}{
		{"zero counters", transport.BaudObservabilitySnapshot{}},
		{"ConfiguredBaud", transport.BaudObservabilitySnapshot{ConfiguredBaud: 1234}},
		{"ConfiguredBaudKnown", transport.BaudObservabilitySnapshot{ConfiguredBaudKnown: true}},
		{"configured baud with known flag", transport.BaudObservabilitySnapshot{ConfiguredBaud: 4321, ConfiguredBaudKnown: true}},
		{"ReceivedSymbolsTotal", transport.BaudObservabilitySnapshot{ReceivedSymbolsTotal: 101}},
		{"ENHFramingErrorsTotal", transport.BaudObservabilitySnapshot{ENHFramingErrorsTotal: 103}},
		{"ENHParserResetsTotal", transport.BaudObservabilitySnapshot{ENHParserResetsTotal: 107}},
		{"AdapterResetResponsesTotal", transport.BaudObservabilitySnapshot{AdapterResetResponsesTotal: 109}},
		{"EscapeDecodeFaultsTotal", transport.BaudObservabilitySnapshot{EscapeDecodeFaultsTotal: 113}},
		{"EscapeRecoveriesTotal", transport.BaudObservabilitySnapshot{EscapeRecoveriesTotal: 127}},
		{"EscapeBudgetExhaustedTotal", transport.BaudObservabilitySnapshot{EscapeBudgetExhaustedTotal: 131}},
		{"EscapePendingTimeoutsTotal", transport.BaudObservabilitySnapshot{EscapePendingTimeoutsTotal: 137}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := &m37CounterTransport{snapshot: tc.snapshot}
			cfg := DefaultConfig()
			cfg.Transport = source
			store := newHostAssertionStore(cfg)
			for range 2 {
				m37AssertUnavailable(t, store)
			}
			if got := source.BaudObservabilitySnapshot(); got != tc.snapshot {
				t.Fatalf("scrapes mutated transport counters: got %+v, want %+v", got, tc.snapshot)
			}
		})
	}
}

func TestM37BaudObservationReconnectResetAndTraffic(t *testing.T) {
	source := &m37CounterTransport{snapshot: transport.BaudObservabilitySnapshot{
		ConfiguredBaud: 4321, ConfiguredBaudKnown: true,
		ReceivedSymbolsTotal: 101, ENHFramingErrorsTotal: 103,
		ENHParserResetsTotal: 107, AdapterResetResponsesTotal: 109,
		EscapeDecodeFaultsTotal: 113, EscapeRecoveriesTotal: 127,
		EscapeBudgetExhaustedTotal: 131, EscapePendingTimeoutsTotal: 137,
	}}
	cfg := DefaultConfig()
	cfg.Transport = source
	reads := &busReadFixture{snapshot: []byte(`{"summary":{"status":{}}}`)}
	store := NewOwnedBusObservabilityStore(cfg, reads, "fixture")
	initial := source.BaudObservabilitySnapshot()

	// Connection counters as the owned read source exposes them.
	type connectionCounters struct {
		ConnectAttemptCount, ConnectCount, ConnectFailureCount uint64
	}
	stages := []struct {
		name   string
		status connectionCounters
	}{
		{"startup", connectionCounters{}},
		{"connected", connectionCounters{ConnectAttemptCount: 1, ConnectCount: 1}},
		{"disconnected", connectionCounters{ConnectAttemptCount: 3, ConnectCount: 1, ConnectFailureCount: 2}},
		{"reconnected", connectionCounters{ConnectAttemptCount: 4, ConnectCount: 2, ConnectFailureCount: 2}},
		{"adapter reset", connectionCounters{ConnectAttemptCount: 4, ConnectCount: 2, ConnectFailureCount: 2}},
	}
	for _, stage := range stages {
		t.Run(stage.name, func(t *testing.T) {
			samples := map[string]uint64{
				"ebus_passive_tap_reconnect_attempts_total":  stage.status.ConnectAttemptCount,
				"ebus_passive_tap_reconnect_successes_total": stage.status.ConnectCount,
				"ebus_passive_tap_reconnect_failures_total":  stage.status.ConnectFailureCount,
			}
			var exposition strings.Builder
			for name, value := range samples {
				fmt.Fprintf(&exposition, "%s %d\n", name, value)
			}
			reads.metrics = exposition.String()
			for range 2 {
				metrics := m37AssertUnavailable(t, store)
				for name, value := range samples {
					want := fmt.Sprintf("\n%s %d\n", name, value)
					if !strings.Contains(metrics, want) {
						t.Fatalf("missing exact lifecycle sample %q", want)
					}
				}
			}
			if got := source.BaudObservabilitySnapshot(); got != initial {
				t.Fatalf("lifecycle/scrape changed cumulative transport counters: got %+v, want %+v", got, initial)
			}
		})
	}

	// Application frames and retained busy timing cannot qualify physical baud.
	reads.snapshot = []byte(`{"summary":{"status":{},"messages":{"count":1},"busy":{"ratio":0.5}}}`)
	reads.metrics += "synthetic_messages_total 1\n"
	source.snapshot.ReceivedSymbolsTotal += 29
	source.snapshot.ENHParserResetsTotal++
	source.snapshot.AdapterResetResponsesTotal++
	afterTraffic := source.BaudObservabilitySnapshot()
	first := m37AssertUnavailable(t, store)
	second := m37AssertUnavailable(t, store)
	if first != second {
		t.Fatal("repeated scrapes changed metrics without a source update")
	}
	if got := source.BaudObservabilitySnapshot(); got != afterTraffic {
		t.Fatalf("application traffic/scrapes double counted events: got %+v, want %+v", got, afterTraffic)
	}
	// A fresh transport/store starts a new counter epoch, not a baud estimate.
	cfg.Transport = &m37CounterTransport{}
	m37AssertUnavailable(t, newHostAssertionStore(cfg))
}

func TestBaudConfiguredPresenceBeforeDefaults(t *testing.T) {
	cases := []struct {
		name    string
		cfg     Config
		present bool
	}{
		{name: "no eBUS"},
		{name: "Modbus only", cfg: Config{ModbusTCPConfig: ModbusTCPConfig{Enabled: true}}},
		{name: "protocol without counters", cfg: Config{TransportConfig: TransportConfig{Protocol: TransportENH}}, present: true},
		{name: "address without counters", cfg: Config{TransportConfig: TransportConfig{Address: "synthetic-endpoint"}}, present: true},
		{name: "injected active transport", cfg: Config{Transport: &m37CounterTransport{}}, present: true},
		{name: "injected passive transport", cfg: Config{PassiveTransport: &m37CounterTransport{}}, present: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newHostAssertionStore(tc.cfg)
			store.DeclareTransportRuntime(declaredRuntimeProtocol)
			// Other runtime readiness cannot establish eBUS configuration.
			for _, protocol := range []TransportRuntimeProtocol{TransportRuntimeProtocolModbusTCP, declaredRuntimeProtocol} {
				store.SetTransportRuntimeStatus(TransportRuntimeStatus{Protocol: protocol, State: TransportRuntimeStateReady, Reason: TransportRuntimeReasonNone, Outcome: TransportRuntimeOutcomeAvailable})
			}
			for range 2 {
				if tc.present {
					m37AssertUnavailable(t, store)
				} else if got := store.RenderPrometheus(); strings.Contains(got, "ebus_baud_") {
					t.Fatalf("unconfigured eBUS emitted baud metadata or samples:\n%s", got)
				}
			}
		})
	}
}

// Any transport I/O through the embedded nil interface panics. Counter reads
// also panic: configuration presence must not probe transport capabilities.
type baudConfiguredNoProbeTransport struct {
	transport.RawTransport
}

func (*baudConfiguredNoProbeTransport) BaudObservabilitySnapshot() transport.BaudObservabilitySnapshot {
	panic("scrape queried transport counters")
}

func TestBaudConfiguredStoppedAndScrapeDoesNoIO(t *testing.T) {
	cfg := Config{
		Transport: &baudConfiguredNoProbeTransport{},
		TransportConfig: TransportConfig{Dial: func(context.Context, string, string, time.Duration) (net.Conn, error) {
			panic("scrape dialed transport")
		}},
	}
	store := newHostAssertionStore(cfg)
	m37AssertUnavailable(t, store)
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	// Retirement never removes configuration or supplies a timing window.
	for _, protocol := range []TransportRuntimeProtocol{TransportRuntimeProtocolModbusTCP, declaredRuntimeProtocol} {
		store.SetTransportRuntimeStatus(TransportRuntimeStatus{Protocol: protocol, State: TransportRuntimeStateRetired, Reason: TransportRuntimeReasonShutdown, Outcome: TransportRuntimeOutcomeUnavailable})
	}
	for range 2 {
		m37AssertUnavailable(t, store)
	}
}
