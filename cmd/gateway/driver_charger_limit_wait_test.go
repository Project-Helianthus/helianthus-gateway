package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticoperations"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/operation"
)

// TestChargerCurrentLimitSubmittedDuringARead: a current limit that is submitted
// while a read holds the charger line waits for the line. It is written when the
// read ends within the time of the request, and nothing is written when that
// time runs out first.
func TestChargerCurrentLimitSubmittedDuringARead(t *testing.T) {
	var device recordedDeviceData
	if err := json.Unmarshal(recordedFile(t, "m2m/device-data.json"), &device); err != nil {
		t.Fatal(err)
	}
	// The set of a limit of 12 A for 900 s without a pause, which the recorded
	// readback confirms. With this firmware layout the reply can equal the
	// request.
	set, err := hex.DecodeString("10640e320cca01090a07080c1084071800")
	if err != nil {
		t.Fatal(err)
	}
	set = managedRTUSeal(set)
	composition := readPageComposition(t)
	for name, tc := range map[string]struct {
		timeout time.Duration
		status  semanticoperations.Status
		writes  int
	}{
		"the read ends in time": {timeout: 3 * time.Second, status: semanticoperations.StatusReadbackConfirmed, writes: 1},
		"the time runs out":     {timeout: 100 * time.Millisecond, status: semanticoperations.StatusFailed},
	} {
		t.Run(name, func(t *testing.T) {
			photovoltaic, plant := servePageGatewayPeers(t)
			synctest.Test(t, func(t *testing.T) {
				gateway := openPageGateway(t, device, composition, photovoltaic, plant)
				charger := gateway.lines.lines[device.Charger.SerialPath]
				var snapshot semreg.Snapshot
				capability := func() (semreg.CapabilityInstance, bool) {
					raw, ok := gateway.bindings.chargerCurrentRead(t.Context(), device.Charger.AssetRef)
					if !ok {
						return semreg.CapabilityInstance{}, false
					}
					var answer struct{ Snapshot semreg.Snapshot }
					if err := json.Unmarshal(raw, &answer); err != nil {
						t.Fatal(err)
					}
					snapshot = answer.Snapshot
					at := slices.IndexFunc(snapshot.Capabilities, func(instance semreg.CapabilityInstance) bool {
						return instance.Definition.ID == "evse.capability.set_allocated_current"
					})
					if at < 0 {
						return semreg.CapabilityInstance{}, false
					}
					return snapshot.Capabilities[at], true
				}
				waitFor(t, "writable current limit", func() bool { _, ok := capability(); return ok })
				time.Sleep(time.Second)
				synctest.Wait()

				// Hold the first read of the next cycle on the line.
				charger.mu.Lock()
				charger.holding = true
				charger.replies[string(set)] = set
				charger.mu.Unlock()
				held := func() bool {
					charger.mu.Lock()
					defer charger.mu.Unlock()
					return charger.held != nil
				}
				for range 6000 {
					if synctest.Wait(); held() {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				if !held() {
					t.Fatal("no read of a cycle")
				}
				instance, ok := capability()
				if !ok {
					t.Fatal("the capability left during a read")
				}
				sent := charger.requests()

				router := &hostSemanticOperationRouter{tree: gateway.bindings.host.site.Tree}
				request := semanticoperations.Request{
					AssetID: semreg.AssetID(device.Charger.AssetRef), BindingID: instance.BindingID, CapabilityInstanceID: instance.InstanceID,
					Operation: semreg.DefinitionRef{Pack: instance.Definition.Pack, ID: "evse.operation.set_allocated_current", Version: instance.Definition.Version},
					Arguments: []semreg.TypedField{{ID: "evse.limit.allocated_current", Value: semreg.Value{Kind: semreg.ValueQuantity,
						Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: "12"}, Unit: "unit.ampere"}}}},
					ExpectedSemanticRevision: snapshot.Revisions.Semantic, ExpectedCapabilityRevision: snapshot.Revisions.Capabilities,
					ExpectedCapabilityInstanceRevision: instance.Revision, ExpectedSourceEpochID: instance.SourceEpochID,
					ExpectedDriverGeneration: instance.DriverGeneration, Preconditions: []operation.Precondition{}, Timeout: tc.timeout,
				}
				type routed struct {
					result semanticoperations.Result
					err    error
				}
				done := make(chan routed, 1)
				go func() {
					result, err := router.Route(context.Background(), request)
					done <- routed{result, err}
				}()
				time.Sleep(200 * time.Millisecond)
				synctest.Wait()
				if charger.requests() != sent {
					t.Fatalf("%d requests were sent while the read held the line", charger.requests()-sent)
				}
				if tc.writes > 0 {
					if len(done) != 0 {
						t.Fatalf("the command did not wait: %+v", <-done)
					}
					charger.release()
				}
				answer := <-done
				if tc.writes == 0 {
					charger.release()
				}
				time.Sleep(time.Second)
				synctest.Wait()

				if answer.err != nil || answer.result.Status != tc.status {
					encoded, _ := json.Marshal(answer.result)
					charger.mu.Lock()
					defer charger.mu.Unlock()
					t.Fatalf("result %s, %v, unknown %v sent %x", encoded, answer.err, charger.unknown, charger.sent[sent-1:])
				}
				charger.mu.Lock()
				defer charger.mu.Unlock()
				isSet := func(sentFrame []byte) bool { return bytes.Equal(sentFrame, set) }
				writes := 0
				for _, sentFrame := range charger.sent {
					if isSet(sentFrame) {
						writes++
					}
				}
				if writes != tc.writes {
					t.Fatalf("%d writes of the limit, want %d", writes, tc.writes)
				}
				// The write is the next request on the line after the held read.
				if tc.writes > 0 && !isSet(charger.sent[sent]) {
					t.Fatalf("after the held read the line carried %x", charger.sent[sent])
				}
			})
		})
	}
}
