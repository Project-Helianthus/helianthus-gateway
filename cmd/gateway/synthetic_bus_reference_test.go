package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"sync"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
)

// syntheticBus is an independent reference for the read surface of a running
// bus owner. It retains the observations a test supplies and derives message,
// periodicity and busy records from its own rules, so a comparison with the
// owner or with a served surface never uses the implementation under test.
type syntheticBus struct {
	mu                             sync.Mutex
	messageLimit, periodicityLimit int
	status                         gatewaycore.BusObservabilityStatus
	updated                        time.Time
	messages                       []gatewaycore.BusMessageRecord
	series                         []gatewaycore.BusPeriodicityEntry
	busy                           time.Duration
	evidence                       gatewaycore.IdentificationEvidenceSnapshot
	exposition                     string // metric families of the owner, set by a test
}

// newSyntheticBusStore returns a host store that reads a new synthetic bus.
func newSyntheticBusStore(cfg gatewaycore.Config) (*gatewaycore.BusObservabilityStore, *syntheticBus) {
	now := time.Now().UTC()
	bus := &syntheticBus{
		messageLimit:     cfg.ObserveFirstRecentMessageCapacity,
		periodicityLimit: cfg.ObserveFirstPeriodicityCapacity,
		updated:          now,
		status: gatewaycore.BusObservabilityStatus{
			TransportClass: string(cfg.TransportConfig.Protocol),
			Capability: gatewaycore.BusObservabilityCapability{
				ActiveSupported: true, PassiveSupported: cfg.BroadcastListen, BroadcastSupported: cfg.BroadcastListen,
				PassiveState: "warming_up", EndpointState: "unknown",
			},
			Warmup:        gatewaycore.BusObservabilityWarmup{State: "warming_up"},
			TimingQuality: gatewaycore.BusObservabilityTimingQuality{Active: "estimated", Passive: "estimated", Busy: "estimated", Periodicity: "estimated"},
			FeatureFlags:  cfg.ObserveFirstFlags.StateAt(now),
		},
	}
	return gatewaycore.NewOwnedBusObservabilityStore(cfg, bus, heatingInstanceKey), bus
}

// newSyntheticHostStore returns a host store over a bus without observations,
// for tests of the state that the gateway itself owns.
func newSyntheticHostStore(cfg gatewaycore.Config) *gatewaycore.BusObservabilityStore {
	store, _ := newSyntheticBusStore(cfg)
	return store
}

// observe retains one completed transaction seen by the passive listener.
func (bus *syntheticBus) observe(event gatewaycore.PassiveClassifiedEvent) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	family := syntheticFamily(event.Request.Primary, event.Request.Secondary)
	bus.retain("passive", family, event)
	if start, end := event.Timing.RequestStart, event.Timing.Terminal; end.After(start) {
		bus.busy += end.Sub(start)
	}
	for i := range bus.series {
		entry := &bus.series[i]
		if entry.Primary != event.Request.Primary || entry.Secondary != event.Request.Secondary ||
			entry.SourceBucket != syntheticAddress(event.Request.Source) || entry.TargetBucket != syntheticAddress(event.Request.Target) {
			continue
		}
		if interval := event.ObservedAt.Sub(entry.LastSeen); interval > 0 {
			total := entry.MeanInterval*time.Duration(entry.SampleCount) + interval
			entry.SampleCount++
			entry.LastInterval, entry.MeanInterval = interval, total/time.Duration(entry.SampleCount)
			entry.MaxInterval = max(entry.MaxInterval, interval)
			if entry.MinInterval == 0 || interval < entry.MinInterval {
				entry.MinInterval = interval
			}
		}
		entry.LastSeen = event.ObservedAt
		return
	}
	bus.series = append(bus.series, gatewaycore.BusPeriodicityEntry{
		SourceBucket: syntheticAddress(event.Request.Source), TargetBucket: syntheticAddress(event.Request.Target),
		Primary: event.Request.Primary, Secondary: event.Request.Secondary,
		Family: family, State: "warming_up", LastSeen: event.ObservedAt,
	})
	if excess := len(bus.series) - bus.periodicityLimit; excess > 0 {
		bus.series = slices.Delete(bus.series, 0, excess)
	}
}

// attempt retains one completed request of the active scope.
func (bus *syntheticBus) attempt(event gatewaycore.PassiveClassifiedEvent) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	bus.retain("active", syntheticFamily(event.Request.Primary, event.Request.Secondary), event)
}

func (bus *syntheticBus) retain(scope, family string, event gatewaycore.PassiveClassifiedEvent) {
	record := gatewaycore.BusMessageRecord{
		Scope: scope, Family: family, FrameType: "initiator_target", Outcome: "success", ObservedAt: event.ObservedAt,
		Source: event.Request.Source, Target: event.Request.Target,
		// Addresses, command, length and checksum surround the request data;
		// a length and a checksum surround the response data.
		RequestLen: 6 + len(event.Request.Data),
	}
	if event.HasResponse {
		record.ResponseLen = 2 + len(event.Response.Data)
	}
	bus.messages = append(bus.messages, record)
	if excess := len(bus.messages) - bus.messageLimit; excess > 0 {
		bus.messages = slices.Delete(bus.messages, 0, excess)
	}
	if event.ObservedAt.After(bus.updated) {
		bus.updated = event.ObservedAt.UTC()
	}
}

// withdraw makes passive observation unavailable and keeps retained records.
func (bus *syntheticBus) withdraw(reason string) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	bus.status.Capability.PassiveAvailable = false
	bus.status.Capability.PassiveState, bus.status.Capability.PassiveReason = "unavailable", reason
	bus.status.Warmup.State = "unavailable"
	bus.status.TimingQuality.Passive, bus.status.TimingQuality.Busy, bus.status.TimingQuality.Periodicity = "unavailable", "unavailable", "unavailable"
	bus.status.Degraded = gatewaycore.BusObservabilityDegraded{Active: true, Reasons: []string{reason}}
}

// identify retains one directed identification exchange in address order.
func (bus *syntheticBus) identify(at time.Time, source, target byte, response ...byte) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	bus.evidence.SessionID = "synthetic-session"
	exchanges := append(slices.Clone(bus.evidence.Exchanges), gatewaycore.IdentificationExchange{
		Address: target, Sequence: uint64(len(bus.evidence.Exchanges) + 1), SessionID: bus.evidence.SessionID, CapturedAt: at,
		Request: []byte{source, target, 7, 4, 0}, Response: append([]byte{byte(len(response))}, response...),
	})
	sort.SliceStable(exchanges, func(i, j int) bool { return exchanges[i].Address < exchanges[j].Address })
	bus.evidence.Exchanges = exchanges
}

func (bus *syntheticBus) setIdentification(evidence gatewaycore.IdentificationEvidenceSnapshot) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	bus.evidence = evidence
}

func (bus *syntheticBus) snapshot() gatewaycore.BusObservabilitySnapshot {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	updated := bus.updated
	status := bus.status
	status.LastUpdatedAt = &updated
	periodicity := slices.Clone(bus.series)
	sort.SliceStable(periodicity, func(i, j int) bool { return periodicity[i].LastSeen.Before(periodicity[j].LastSeen) })
	return gatewaycore.BusObservabilitySnapshot{
		Summary: gatewaycore.BusObservabilitySummary{
			LastUpdatedAt: &updated, Status: status,
			Messages:    gatewaycore.BusObservabilityBoundedList{Count: len(bus.messages), Capacity: bus.messageLimit},
			Periodicity: gatewaycore.BusObservabilityBoundedList{Count: len(bus.series), Capacity: bus.periodicityLimit},
			Busy:        &gatewaycore.BusBusyAggregate{TotalSeconds: bus.busy.Seconds()},
		},
		Messages: slices.Clone(bus.messages), Periodicity: periodicity,
	}
}

func (bus *syntheticBus) BusSnapshot(string) ([]byte, error) { return json.Marshal(bus.snapshot()) }

func (bus *syntheticBus) BusSummary(string) ([]byte, error) {
	return json.Marshal(bus.snapshot().Summary)
}

func (bus *syntheticBus) BusMessages(string) ([]byte, error) {
	return json.Marshal(bus.snapshot().Messages)
}

func (bus *syntheticBus) BusPeriodicity(string) ([]byte, error) {
	return json.Marshal(bus.snapshot().Periodicity)
}

func (bus *syntheticBus) BusProtocolSpecimens(string, string) ([]byte, error) {
	return []byte("[]"), nil
}

func (bus *syntheticBus) BusIdentificationEvidence(string) ([]byte, error) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	return json.Marshal(bus.evidence)
}

func (bus *syntheticBus) BusMetrics(string) (string, error) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	return bus.exposition, nil
}

func syntheticAddress(address byte) string { return fmt.Sprintf("0x%02x", address) }

// syntheticFamily names a command by its two bytes. The manufacturer page
// 0xB5 is written with its short prefix.
func syntheticFamily(primary, secondary byte) string {
	if primary == 0xB5 {
		return fmt.Sprintf("B5%02X", secondary)
	}
	return fmt.Sprintf("%02X%02X", primary, secondary)
}

// The reference is itself checked against hand-written records, so a fault in
// it cannot silently agree with a fault in the owner.
func TestSyntheticBusRetainsHandWrittenRecords(t *testing.T) {
	cfg := gatewaycore.DefaultConfig()
	cfg.BroadcastListen = true
	cfg.ObserveFirstRecentMessageCapacity, cfg.ObserveFirstPeriodicityCapacity = 3, 2
	store, bus := newSyntheticBusStore(cfg)
	at := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
	for _, step := range []struct {
		after     time.Duration
		secondary byte
	}{{0, 4}, {2 * time.Second, 4}, {5 * time.Second, 5}, {6 * time.Second, 4}} {
		bus.observe(testPassiveTransactionEvent(at.Add(step.after), 0x10, 0x08, 7, step.secondary))
	}
	snapshot := store.Snapshot()
	message := func(after time.Duration, family string) gatewaycore.BusMessageRecord {
		return gatewaycore.BusMessageRecord{Scope: "passive", Family: family, FrameType: "initiator_target", Outcome: "success",
			ObservedAt: at.Add(after), Source: 0x10, Target: 0x08, RequestLen: 7, ResponseLen: 3}
	}
	if want := []gatewaycore.BusMessageRecord{message(2*time.Second, "0704"), message(5*time.Second, "0705"), message(6*time.Second, "0704")}; !slices.Equal(snapshot.Messages, want) {
		t.Fatalf("messages = %+v\nwant %+v", snapshot.Messages, want)
	}
	want := []gatewaycore.BusPeriodicityEntry{
		{Family: "0705", LastSeen: at.Add(5 * time.Second)},
		{Family: "0704", LastSeen: at.Add(6 * time.Second),
			SampleCount: 2, LastInterval: 4 * time.Second, MeanInterval: 3 * time.Second, MinInterval: 2 * time.Second, MaxInterval: 4 * time.Second},
	}
	for i, secondary := range []byte{5, 4} {
		want[i].SourceBucket, want[i].TargetBucket, want[i].State = "0x10", "0x08", "warming_up"
		want[i].Primary, want[i].Secondary = 7, secondary
	}
	if !slices.Equal(snapshot.Periodicity, want) {
		t.Fatalf("periodicity = %+v\nwant %+v", snapshot.Periodicity, want)
	}
	if busy := snapshot.Summary.Busy; busy == nil || busy.TotalSeconds != 0.2 || !snapshot.Summary.LastUpdatedAt.Equal(at.Add(6*time.Second)) {
		t.Fatalf("summary = %+v", snapshot.Summary)
	}
}
