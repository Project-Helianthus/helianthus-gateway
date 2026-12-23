package ebusgateway

import (
	"strings"
	"testing"
)

func metricLine(t *testing.T, store *BusObservabilityStore, series string, want string) {
	t.Helper()
	for _, line := range strings.Split(store.RenderPrometheus(), "\n") {
		if strings.HasPrefix(line, series+" ") {
			if line != series+" "+want {
				t.Errorf("%s = %q; want %q", series, strings.TrimPrefix(line, series+" "), want)
			}
			return
		}
	}
	if want != "0" {
		t.Errorf("series %s missing; want %s", series, want)
	}
}

const echoMismatchErrorSeries = `ebus_errors_total{class="echo_mismatch",phase="request",scope="active"}`

func subclassSeries(name string) string {
	return `ebus_active_echo_mismatch_subclass_total{subclass="` + name + `"}`
}

// Kills: swapped or dropped diagnostics, a step label that is not lead or
// suffix, and address- or serial-bearing labels.
func TestAdaptermuxDiagnosticsExported(t *testing.T) {
	t.Parallel()
	testBusObservabilityRoutes(t, func(t *testing.T, store *BusObservabilityStore) {
		store.SetAdaptermuxDiagProvider(func() AdaptermuxDiagSnapshot {
			return AdaptermuxDiagSnapshot{
				InactiveReasonCounts:      map[string]uint64{"transaction_done": 11, "max_ownership": 12},
				StaleActiveBytesDiscarded: 13,
				InterWriteDrainTotal:      14,
				ForeignInitiatorReleases:  15,
				EscapePairLeadFailures:    16,
				EscapePairSuffixFailures:  17,
			}
		})
		metricLine(t, store, `ebus_adaptermux_transaction_endings_total{reason="transaction_done"}`, "11")
		metricLine(t, store, `ebus_adaptermux_transaction_endings_total{reason="max_ownership"}`, "12")
		metricLine(t, store, `ebus_adaptermux_stale_active_bytes_discarded_total`, "13")
		metricLine(t, store, `ebus_adaptermux_inter_write_drained_bytes_total`, "14")
		metricLine(t, store, `ebus_adaptermux_foreign_initiator_releases_total`, "15")
		metricLine(t, store, `ebus_adaptermux_escape_pair_verify_failures_total{step="lead"}`, "16")
		metricLine(t, store, `ebus_adaptermux_escape_pair_verify_failures_total{step="suffix"}`, "17")
	})
}
