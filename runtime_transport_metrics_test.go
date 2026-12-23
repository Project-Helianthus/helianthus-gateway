package ebusgateway

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

// declaredRuntimeProtocol stands for the label that a hosted driver brings.
const declaredRuntimeProtocol TransportRuntimeProtocol = "fixture_peer"

// Mutations the cases catch: an undeclared label admitted, a declaration
// without its disabled row, and a repeated declaration that resets a status.
func TestTransportRuntimeMetricsAdmitsOnlyDeclaredProtocols(t *testing.T) {
	store := NewBusObservabilityStore(DefaultConfig())
	ready := TransportRuntimeStatus{Protocol: declaredRuntimeProtocol, State: TransportRuntimeStateReady, Reason: TransportRuntimeReasonNone, Outcome: TransportRuntimeOutcomeAvailable}
	const declared = `helianthus_transport_runtime_status{outcome=%q,protocol="fixture_peer",reason=%q,state=%q} 1` + "\n"
	rows := func() string {
		var rows strings.Builder
		for line := range strings.Lines(store.RenderPrometheus()) {
			if strings.HasPrefix(line, "helianthus_transport_runtime_status{") {
				rows.WriteString(line)
			}
		}
		return rows.String()
	}
	builtIn := rows()
	if strings.Count(builtIn, "\n") != 1 {
		t.Fatalf("rows before a declaration = %s", builtIn)
	}
	assertRows := func(step, want string) {
		t.Helper()
		if got := rows(); got != want {
			t.Fatalf("%s: rows = %s; want %s", step, got, want)
		}
	}
	store.SetTransportRuntimeStatus(ready)
	assertRows("undeclared", builtIn)
	store.DeclareTransportRuntime("")
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	assertRows("declared", builtIn+fmt.Sprintf(declared, "unavailable", "not_configured", "disabled"))
	store.SetTransportRuntimeStatus(ready)
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	assertRows("declared again", builtIn+fmt.Sprintf(declared, "available", "none", "ready"))
}

func TestTransportRuntimeMetricsRenderDetachedFiniteSnapshot(t *testing.T) {
	store := NewBusObservabilityStore(DefaultConfig())
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	store.SetTransportRuntimeStatus(TransportRuntimeStatus{
		Protocol: TransportRuntimeProtocolModbusTCP,
		State:    TransportRuntimeStateReady,
		Reason:   TransportRuntimeReasonNone,
		Outcome:  TransportRuntimeOutcomeAvailable,
	})
	store.SetTransportRuntimeStatus(TransportRuntimeStatus{
		Protocol: declaredRuntimeProtocol,
		State:    TransportRuntimeStateDegraded,
		Reason:   TransportRuntimeReasonStartupFailed,
		Outcome:  TransportRuntimeOutcomeUnavailable,
	})

	metrics := store.RenderPrometheus()
	for _, want := range []string{
		`helianthus_transport_runtime_status{outcome="available",protocol="modbus_tcp",reason="none",state="ready"} 1`,
		`helianthus_transport_runtime_status{outcome="unavailable",protocol="fixture_peer",reason="startup_failed",state="degraded"} 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("missing detached runtime snapshot %q:\n%s", want, metrics)
		}
	}
	if got := strings.Count(metrics, "\nhelianthus_transport_runtime_status{"); got != 2 {
		t.Fatalf("runtime metric samples = %d; want fixed two-protocol budget", got)
	}
}

func TestTransportRuntimeMetricsRejectUnboundedLabels(t *testing.T) {
	store := NewBusObservabilityStore(DefaultConfig())
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	store.SetTransportRuntimeStatus(TransportRuntimeStatus{
		Protocol: TransportRuntimeProtocolModbusTCP,
		State:    TransportRuntimeState("peer-192.0.2.1"),
		Reason:   "dial tcp://private.example:1502",
		Outcome:  TransportRuntimeOutcomeAvailable,
	})

	metrics := store.RenderPrometheus()
	if strings.Contains(metrics, "192.0.2.1") || strings.Contains(metrics, "private.example") {
		t.Fatalf("runtime metric leaked unbounded input:\n%s", metrics)
	}
	want := `helianthus_transport_runtime_status{outcome="unknown",protocol="modbus_tcp",reason="unknown",state="unknown"} 1`
	if !strings.Contains(metrics, want) {
		t.Fatalf("invalid runtime status did not fail closed to unknown:\n%s", metrics)
	}
}

func TestTransportRuntimeMetricsScrapeIsStableDuringLifecycleReplacement(t *testing.T) {
	store := NewBusObservabilityStore(DefaultConfig())
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	statuses := []TransportRuntimeStatus{
		{Protocol: declaredRuntimeProtocol, State: TransportRuntimeStateStarting, Reason: TransportRuntimeReasonNone, Outcome: TransportRuntimeOutcomePending},
		{Protocol: declaredRuntimeProtocol, State: TransportRuntimeStateReady, Reason: TransportRuntimeReasonNone, Outcome: TransportRuntimeOutcomeAvailable},
		{Protocol: declaredRuntimeProtocol, State: TransportRuntimeStateRetired, Reason: TransportRuntimeReasonShutdown, Outcome: TransportRuntimeOutcomeUnavailable},
	}
	var writers sync.WaitGroup
	writers.Add(1)
	go func() {
		defer writers.Done()
		for index := 0; index < 1000; index++ {
			store.SetTransportRuntimeStatus(statuses[index%len(statuses)])
		}
	}()
	for index := 0; index < 1000; index++ {
		metrics := store.RenderPrometheus()
		if got := strings.Count(metrics, "\nhelianthus_transport_runtime_status{"); got != 2 {
			t.Fatalf("scrape %d emitted %d runtime samples; want exactly two", index, got)
		}
	}
	writers.Wait()
}

func TestTransportRuntimeMetricsRejectsStaleDeclaredLifecycleRevision(t *testing.T) {
	store := NewBusObservabilityStore(DefaultConfig())
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	store.SetTransportRuntimeStatus(TransportRuntimeStatus{Protocol: declaredRuntimeProtocol, State: TransportRuntimeStateReady, Reason: TransportRuntimeReasonNone, Outcome: TransportRuntimeOutcomeAvailable, Revision: 2})
	store.SetTransportRuntimeStatus(TransportRuntimeStatus{Protocol: declaredRuntimeProtocol, State: TransportRuntimeStateDegraded, Reason: TransportRuntimeReasonStartupFailed, Outcome: TransportRuntimeOutcomeUnavailable, Revision: 1})
	metrics := store.RenderPrometheus()
	if !strings.Contains(metrics, `protocol="fixture_peer",reason="none",state="ready"`) || strings.Contains(metrics, `protocol="fixture_peer",reason="startup_failed",state="degraded"`) {
		t.Fatalf("stale revision overwrote ready snapshot:\n%s", metrics)
	}
}

func TestTransportRuntimeMetricsAcceptsNewerInvalidDeclaredRevisionAsUnknown(t *testing.T) {
	store := NewBusObservabilityStore(DefaultConfig())
	store.DeclareTransportRuntime(declaredRuntimeProtocol)
	store.SetTransportRuntimeStatus(TransportRuntimeStatus{Protocol: declaredRuntimeProtocol, State: TransportRuntimeStateReady, Reason: TransportRuntimeReasonNone, Outcome: TransportRuntimeOutcomeAvailable, Revision: 1})
	store.SetTransportRuntimeStatus(TransportRuntimeStatus{Protocol: declaredRuntimeProtocol, State: TransportRuntimeState("invalid"), Reason: "invalid", Outcome: TransportRuntimeOutcomeAvailable, Revision: 2})
	metrics := store.RenderPrometheus()
	if !strings.Contains(metrics, `protocol="fixture_peer",reason="unknown",state="unknown"`) || strings.Contains(metrics, `protocol="fixture_peer",reason="none",state="ready"`) {
		t.Fatalf("newer invalid status did not replace old ready state:\n%s", metrics)
	}
}
