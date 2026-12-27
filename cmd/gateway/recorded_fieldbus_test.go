package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

type recordedFieldbusRecord struct {
	raw      []byte
	sequence uint64
	offset   time.Duration
}

// Each open receives its own input. A test can enqueue a late record on a
// retired input independently of the input attached to its replacement.
type recordedFieldbusInput struct {
	index    int
	records  chan recordedFieldbusRecord
	waiting  chan struct{}
	canceled chan struct{}
	closed   chan struct{}
	closes   atomic.Int32
}

func newRecordedFieldbusInput(index int) *recordedFieldbusInput {
	return &recordedFieldbusInput{
		index: index, records: make(chan recordedFieldbusRecord, 1),
		waiting: make(chan struct{}, 1), canceled: make(chan struct{}), closed: make(chan struct{}),
	}
}

func (s *recordedFieldbusInput) receive(ctx context.Context) ([]byte, uint64, time.Duration, error) {
	select {
	case s.waiting <- struct{}{}:
	default:
	}
	select {
	case record := <-s.records:
		return record.raw, record.sequence, record.offset, nil
	case <-ctx.Done():
		close(s.canceled)
		return nil, 0, 0, ctx.Err()
	}
}

func (s *recordedFieldbusInput) close() error {
	if s.closes.Add(1) == 1 {
		close(s.closed)
	}
	return nil
}

func (s *recordedFieldbusInput) enqueue(t *testing.T, ctx context.Context, record recordedFieldbusRecord) {
	t.Helper()
	record.raw = bytes.Clone(record.raw)
	select {
	case s.records <- record:
	case <-ctx.Done():
		t.Fatalf("queue recorded input %d: %v", s.index, ctx.Err())
	}
}

func (s *recordedFieldbusInput) deliver(t *testing.T, ctx context.Context, record recordedFieldbusRecord) {
	t.Helper()
	s.enqueue(t, ctx, record)
	// The driver enters the next Receive after processing this record.
	waitRecordedFieldbusEvent(t, ctx, s.waiting, "next receive")
}

type recordedFieldbusSources struct {
	inputs map[string][]*recordedFieldbusInput
	mu     sync.Mutex
	opens  map[string]int
}

func (s *recordedFieldbusSources) open(name string) (int, func(context.Context) ([]byte, uint64, time.Duration, error), func() error, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ordinal := s.opens[name]
	s.opens[name] = ordinal + 1
	inputs := s.inputs[name]
	if ordinal >= len(inputs) {
		return 0, nil, nil, fmt.Errorf("unexpected open %d for recorded source %q", ordinal+1, name)
	}
	if ordinal > 0 {
		select {
		case <-inputs[ordinal-1].closed:
		default:
			return 0, nil, nil, fmt.Errorf("recorded source %q reopened before the previous close", name)
		}
	}
	input := inputs[ordinal]
	return input.index, input.receive, input.close, nil
}

func waitRecordedFieldbusEvent(t *testing.T, ctx context.Context, event <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-event:
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", name, ctx.Err())
	}
}

func startRecordedFieldbusHost(t *testing.T, ctx context.Context, instances []gatewayHostInstance, kind driver.DriverKind, origin time.Time, sources *recordedFieldbusSources) *gatewayHost {
	t.Helper()
	factories := gatewayDriverFactories()
	index := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, kind)
	})
	if index < 0 {
		t.Fatalf("no registered factory for %s", kind)
	}
	factory, err := newRecordedFieldbusFactory(origin, sources.open)
	if err != nil {
		t.Fatal(err)
	}
	factories[index] = factory
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime_state.json"), instances, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), rctlBound)
		defer cancel()
		if err := host.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := host.site.WaitInitial(ctx); err != nil {
		t.Fatal(err)
	}
	return host
}

func TestManagedRecordedFieldbusLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	origin := time.Now().Add(-time.Second)
	raw, err := os.ReadFile("testdata/offline_acceptance/fieldbus-record.bin")
	if err != nil {
		t.Fatal(err)
	}
	first := referenceFieldbusInstance(t)
	first.Instance, first.Transport = "recorded-first", json.RawMessage(`{"interface":"recorded-a"}`)
	second := first
	second.Instance, second.Transport = "recorded-second", json.RawMessage(`{"interface":"recorded-b"}`)
	firstRef, secondRef := hostInstanceRef(first), hostInstanceRef(second)
	declare := func(instance gatewayHostInstance) string {
		return fmt.Sprintf(`{"kind":%q,"instance":%q,"transport":%s,"options":%s}`,
			instance.Kind, instance.Instance, instance.Transport, instance.Options)
	}
	cfg, flags := parseGatewayFlagSet(t, "-host-instances=["+declare(first)+","+declare(second)+"]")
	previous := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = previous })
	sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), rctlGUID, nil, nil)
	retired, peer, replacement := newRecordedFieldbusInput(7), newRecordedFieldbusInput(11), newRecordedFieldbusInput(7)
	sources := &recordedFieldbusSources{
		inputs: map[string][]*recordedFieldbusInput{"recorded-a": {retired, replacement}, "recorded-b": {peer}},
		opens:  make(map[string]int),
	}
	host := startRecordedFieldbusHost(t, ctx, sidecars.hostInstances, firstRef.Driver, origin, sources)
	before := waitForGatewayHostState(t, ctx, host, firstRef, life.ObservedRunning)
	peerBefore, peerChanged, err := host.site.Watch(secondRef)
	if err != nil || peerBefore.ObservedState != life.ObservedRunning {
		t.Fatalf("peer status = %+v, error = %v", peerBefore, err)
	}
	waitRecordedFieldbusEvent(t, ctx, retired.waiting, "first source receive")
	waitRecordedFieldbusEvent(t, ctx, peer.waiting, "peer source receive")
	retired.deliver(t, ctx, recordedFieldbusRecord{raw: raw, sequence: 10, offset: 100 * time.Millisecond})
	peer.deliver(t, ctx, recordedFieldbusRecord{raw: raw, sequence: 20, offset: 200 * time.Millisecond})

	requireRecoveryFixtureDecision(t, ctx, host.site, firstRef, life.MethodRestart, before.DesiredRevision)
	waitRecordedFieldbusEvent(t, ctx, retired.canceled, "retired receive cancellation")
	waitRecordedFieldbusEvent(t, ctx, retired.closed, "retired input close")
	waitRecordedFieldbusEvent(t, ctx, replacement.waiting, "replacement source receive")
	after := waitForGatewayHostState(t, ctx, host, firstRef, life.ObservedRunning)
	if before.Epoch == after.Epoch && before.Generation == after.Generation {
		t.Fatalf("restart reused the original lifecycle: %+v", after)
	}
	retired.enqueue(t, ctx, recordedFieldbusRecord{raw: raw, sequence: 11, offset: 300 * time.Millisecond})
	replacement.deliver(t, ctx, recordedFieldbusRecord{raw: raw, sequence: 1, offset: 400 * time.Millisecond})
	if got := len(retired.records); got != 1 {
		t.Fatalf("retired input has %d queued records, want one late record", got)
	}
	select {
	case <-peerChanged:
		t.Fatal("peer lifecycle changed during the first instance restart")
	default:
	}
	if got := peer.closes.Load(); got != 0 {
		t.Fatalf("peer closed %d times during the first instance restart", got)
	}

	if err := host.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, input := range []*recordedFieldbusInput{retired, peer, replacement} {
		waitRecordedFieldbusEvent(t, ctx, input.canceled, "receive cancellation")
		waitRecordedFieldbusEvent(t, ctx, input.closed, "input close")
		if got := input.closes.Load(); got != 1 {
			t.Errorf("input %d closed %d times, want one", input.index, got)
		}
	}
	sources.mu.Lock()
	defer sources.mu.Unlock()
	if want := map[string]int{"recorded-a": 2, "recorded-b": 1}; !maps.Equal(sources.opens, want) {
		t.Fatalf("source opens = %v, want %v", sources.opens, want)
	}
}
