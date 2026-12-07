package ebusgateway

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestLentWatchEfficiencyMatchesNativeMetrics(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ObserveFirstEnabled = true
	cfg.PassiveStateDirectApply = true
	documents, native := NewBusObservabilityStore(cfg), NewBusObservabilityStore(cfg)
	observedAt := time.Unix(0, 0).UTC()
	documents.now = func() time.Time { return observedAt }
	native.now = documents.now

	key := NewB524WatchKey(21, 6, 3, 0, 28)
	descriptor := watchEfficiencyStateFastDescriptor(key)
	keyDoc := fmt.Sprintf(`{"Canonical":%q,"Family":%q}`, key.Canonical(), key.Family())
	descriptorDoc := fmt.Sprintf(`{"Key":%s,"SemanticClass":%q,"FreshnessProfile":%q,"DecoderID":%q,"CorrelationPolicy":%q,"DirectApplyPolicy":%q}`,
		keyDoc, descriptor.SemanticClass, descriptor.FreshnessProfile, descriptor.DecoderID, descriptor.CorrelationPolicy, descriptor.DirectApplyPolicy)
	readDoc := fmt.Sprintf(`{"Key":%s,"Descriptor":%s,"HasDescriptor":true,"MaxAge":%d,"ObservedAt":%q,"Stats":{"ServedFromShadow":true,"ServedFromPassiveShadow":true}}`,
		keyDoc, descriptorDoc, 10*time.Second, observedAt.Format(time.RFC3339))
	applyDoc := fmt.Sprintf(`{"Key":%s,"Descriptor":%s,"HasDescriptor":true,"ObservedAt":%q,"CandidateEvaluated":true,"Accepted":true}`,
		keyDoc, descriptorDoc, observedAt.Format(time.RFC3339))

	if err := ObserveLentWatchRead(documents, []byte(readDoc)); err != nil {
		t.Fatal(err)
	}
	if err := ObserveLentWatchDirectApply(documents, []byte(applyDoc)); err != nil {
		t.Fatal(err)
	}
	native.ObserveWatchRead(WatchEfficiencyReadEvent{
		Key: key, Descriptor: descriptor, HasDescriptor: true, MaxAge: 10 * time.Second, ObservedAt: observedAt,
		Stats: SemanticReadExecutionStats{ServedFromShadow: true, ServedFromPassiveShadow: true},
	})
	native.ObserveWatchDirectApply(WatchEfficiencyDirectApplyEvent{
		Key: key, Descriptor: descriptor, HasDescriptor: true, ObservedAt: observedAt, CandidateEvaluated: true, Accepted: true,
	})

	ambiguous := fmt.Sprintf(`{"Key":%s,"Descriptor":{"Key":null},"HasDescriptor":true}`, keyDoc)
	if err := ObserveLentWatchRead(documents, []byte(ambiguous)); err != nil {
		t.Fatal(err)
	}
	native.ObserveWatchRead(WatchEfficiencyReadEvent{Key: key, HasDescriptor: true})

	metrics := documents.RenderPrometheus()
	nativeMetrics := native.RenderPrometheus()
	for _, expected := range []string{
		`passive_hits_total{family="B524",freshness_profile="state_fast"} 1`,
		`direct_apply_total{family="B524",freshness_profile="state_fast"} 1`,
		`active_reads_avoided_total{family="B524",freshness_profile="state_fast"} 2`,
		`ambiguous_total{family="B524",reason="missing_runtime_descriptor"} 1`,
	} {
		if !strings.Contains(metrics, "\n"+expected+"\n") || !strings.Contains(nativeMetrics, "\n"+expected+"\n") {
			t.Errorf("missing sample %q in document or native metrics", expected)
		}
	}
	for _, observe := range []func(WatchEfficiencyObserver, []byte) error{ObserveLentWatchRead, ObserveLentWatchDirectApply} {
		for _, invalid := range []string{`{"Key":`, `{"Descriptor":{"Key":{"Family":4}}}`} {
			if err := observe(documents, []byte(invalid)); err == nil {
				t.Errorf("document %q decoded successfully", invalid)
			}
		}
	}
	if after := documents.RenderPrometheus(); after != metrics {
		t.Fatal("an invalid document changed the metrics")
	}
}

type lentWatchEventRecorder struct {
	reads   []WatchEfficiencyReadEvent
	applies []WatchEfficiencyDirectApplyEvent
}

func (recorder *lentWatchEventRecorder) ObserveWatchRead(event WatchEfficiencyReadEvent) {
	recorder.reads = append(recorder.reads, event)
}

func (recorder *lentWatchEventRecorder) ObserveWatchDirectApply(event WatchEfficiencyDirectApplyEvent) {
	recorder.applies = append(recorder.applies, event)
}

func TestLentWatchEfficiencyPreservesDocumentFields(t *testing.T) {
	recorder := &lentWatchEventRecorder{}
	read := `{
		"Key":{"Canonical":"requested","Family":"read-family"},
		"Descriptor":{"Key":{"Canonical":"described","Family":"descriptor-family"},"SemanticClass":"state","FreshnessProfile":"state_fast","DecoderID":"decoder","CorrelationPolicy":"correlation","DirectApplyPolicy":"policy","FreshnessTTL":750000000},
		"HasDescriptor":true,"MaxAge":3000000000,"ObservedAt":"1970-01-01T00:00:01.5Z",
		"Stats":{"ServedFromShadow":true,"ActiveFetchAttempted":true,"ActiveFetchSucceeded":true,"ActiveFetchDuration":2000000}
	}`
	apply := `{
		"Key":{"Canonical":"requested","Family":"apply-family"},
		"Descriptor":{"Key":{"Canonical":"applied","Family":"descriptor-family"}},
		"HasDescriptor":true,"ObservedAt":"1970-01-01T00:00:02.5Z","CandidateEvaluated":true,"Accepted":false
	}`
	if err := ObserveLentWatchRead(recorder, []byte(read)); err != nil {
		t.Fatal(err)
	}
	if err := ObserveLentWatchDirectApply(recorder, []byte(apply)); err != nil {
		t.Fatal(err)
	}
	if err := ObserveLentWatchDirectApply(recorder, []byte(`{"Key":null,"Descriptor":{"Key":null}}`)); err != nil {
		t.Fatal(err)
	}
	if len(recorder.reads) != 1 || len(recorder.applies) != 2 {
		t.Fatalf("recorded %d reads and %d direct applies; want 1 and 2", len(recorder.reads), len(recorder.applies))
	}

	readEvent, applyEvent := recorder.reads[0], recorder.applies[0]
	requireLentWatchKey(t, readEvent.Key, "requested", "read-family")
	requireLentWatchKey(t, readEvent.Descriptor.Key, "described", "descriptor-family")
	requireLentWatchKey(t, applyEvent.Key, "requested", "apply-family")
	requireLentWatchKey(t, applyEvent.Descriptor.Key, "applied", "descriptor-family")
	if absent := recorder.applies[1]; absent.Key != nil || absent.Descriptor.Key != nil {
		t.Errorf("null keys = %v and %v; want nil interfaces", absent.Key, absent.Descriptor.Key)
	}
	wantStats := SemanticReadExecutionStats{
		ServedFromShadow: true, ActiveFetchAttempted: true, ActiveFetchSucceeded: true, ActiveFetchDuration: 2 * time.Millisecond,
	}
	if !readEvent.HasDescriptor || readEvent.MaxAge != 3*time.Second || readEvent.Stats != wantStats || !readEvent.ObservedAt.Equal(time.Unix(1, 500000000)) {
		t.Errorf("decoded read = %+v", readEvent)
	}
	desc := readEvent.Descriptor
	if desc.SemanticClass != WatchSemanticClassState || desc.FreshnessProfile != WatchFreshnessProfileStateFast || desc.DecoderID != "decoder" ||
		desc.CorrelationPolicy != "correlation" || desc.DirectApplyPolicy != "policy" || desc.FreshnessTTL == nil || *desc.FreshnessTTL != 750*time.Millisecond {
		t.Errorf("decoded descriptor = %+v", desc)
	}
	if !applyEvent.HasDescriptor || !applyEvent.CandidateEvaluated || applyEvent.Accepted || !applyEvent.ObservedAt.Equal(time.Unix(2, 500000000)) {
		t.Errorf("decoded direct apply = %+v", applyEvent)
	}
}

func requireLentWatchKey(t *testing.T, key WatchKey, canonical string, family WatchFamily) {
	t.Helper()
	if key == nil || key.Canonical() != canonical || key.String() != canonical || key.Family() != family {
		t.Fatalf("key = %#v; want canonical %q and family %q", key, canonical, family)
	}
}
