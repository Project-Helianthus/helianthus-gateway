package main

// The driver withdraws its passive view before replacing a generation. The
// retained gateway publication method is still covered independently below.

import (
	"context"
	"go/ast"
	"go/token"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

// reconstructorClosed reports whether Close ran on the handle: a closed
// reconstructor refuses new subscribers.
func reconstructorClosed(handle *ebusgateway.PassiveTransactionReconstructor) bool {
	subscription, err := handle.Subscribe("generation_fence_probe", ebusgateway.PassiveSubscriberNonCritical, 1)
	if err != nil {
		return true
	}
	subscription.Close()
	return false
}

func TestPassiveReconstructorGenerationFenceAdvisoryWarmup(t *testing.T) {
	checkOwnedPassiveReplacement(t, nil)
}

func TestPassiveReconstructorGenerationFencePassiveObserveFirst(t *testing.T) {
	checkOwnedPassiveReplacement(t, 49)
}

func checkOwnedPassiveReplacement(t *testing.T, override any) {
	t.Helper()
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuseArbitration.Store(true)
	logs := captureProcessLogs(t)
	process := startEbusregProcess(t, logs, endpoint, ebusgateway.TransportENH, map[string]any{
		"broadcast_listen": true, "observe_first": true, "startup_source_override": override,
	})
	waitOwnedBusRead(t, "first passive connection", func() bool { return endpoint.sessionCount() == 2 })
	before := process.status()
	process.decide(life.MethodStop, before.DesiredRevision)
	stopped := process.waitStatus("STOPPED", func(status life.Status) bool {
		return status.ObservedState == life.ObservedStopped
	})
	if _, err := heatingFactory().BusSummary(heatingInstanceKey); err == nil {
		t.Fatal("stopped generation continued serving its passive view")
	}
	waitOwnedBusRead(t, "closed predecessor sessions", func() bool {
		endpoint.mu.Lock()
		defer endpoint.mu.Unlock()
		return len(endpoint.sessions) == 0
	})
	process.decide(life.MethodStart, stopped.DesiredRevision)
	process.waitRunning()
	waitOwnedBusRead(t, "replacement passive connection", func() bool { return endpoint.sessionCount() == 4 })
	if got := endpoint.requestCount(4, scriptRequestStart); got != 0 {
		t.Fatalf("replacement passive connection sent %d arbitration requests", got)
	}
}

func TestPassiveReconstructorGenerationFenceLiveGenerationPublishesOnce(t *testing.T) {
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuseArbitration.Store(true)
	logs := captureProcessLogs(t)
	process := startEbusregProcess(t, logs, endpoint, ebusgateway.TransportENH, map[string]any{
		"observe_first": true, "broadcast_listen": true,
	})
	store := process.shell.ownedObservability
	first := process.waitRunning()
	waitOwnedBusRead(t, "first passive connection", func() bool {
		summary := store.Snapshot().Summary
		return endpoint.sessionCount() == 2 && summary.Status.Capability.TapConnected
	})
	emit := func(session int, source byte) {
		t.Helper()
		event := testPassiveTransactionEvent(time.Time{}, source, 8, 0xB5, 0x09)
		request := escapeOwnedFixtureBytes(gatewayWireupFrameBytes(event.Request))
		segment := escapeOwnedFixtureBytes(gatewayWireupResponseSegmentBytes(event.Response.Data))
		symbols := append([]byte{scriptIdleSymbol}, request...)
		symbols = append(symbols, 0)
		symbols = append(symbols, segment...)
		symbols = append(symbols, 0, scriptIdleSymbol)
		frames := make([][2]byte, 0, len(symbols))
		for _, symbol := range symbols {
			frames = append(frames, scriptEncode(scriptReplyReceived, symbol))
		}
		endpoint.mu.Lock()
		var connection *scriptedSession
		for candidate := range endpoint.sessions {
			if candidate.index == session {
				connection = candidate
				break
			}
		}
		endpoint.mu.Unlock()
		if connection == nil {
			t.Fatalf("passive session %d is missing", session)
		}
		if err := connection.write(frames...); err != nil {
			t.Fatal(err)
		}
		waitOwnedBusRead(t, "current passive message", func() bool {
			snapshot := store.Snapshot()
			for _, message := range snapshot.Messages {
				if message.Source == source {
					return true
				}
			}
			return false
		})
	}
	emit(2, 0x10)

	process.decide(life.MethodRestart, first.DesiredRevision)
	process.waitStatus("RUNNING successor", func(status life.Status) bool {
		return status.ObservedState == life.ObservedRunning && (status.Epoch != first.Epoch || status.Generation > first.Generation)
	})
	waitOwnedBusRead(t, "replacement passive connection", func() bool {
		return endpoint.sessionCount() == 4 && store.Snapshot().Summary.Status.Capability.TapConnected
	})
	emit(4, 0x71)
	for _, message := range store.Snapshot().Messages {
		if message.Source == 0x10 {
			t.Fatal("retained public view still serves the retired session's message")
		}
	}
}

// (d) The retained owner's publication method refuses a handle from a fenced
// generation and closes it, and publishes a live generation's handle open.
func TestPassiveReconstructorGenerationFencePublishMethod(t *testing.T) {
	retained := newRetainedTestConsumers(t, context.Background(), retainedTestOptions(t))

	fencedScope, fence := retainedTestScope(t)
	fence()
	refused := startRetainedTestReconstructor(t)
	if retained.publishReconstructor(fencedScope, refused) {
		t.Fatal("fenced generation published its reconstructor")
	}
	if retained.currentReconstructor() != nil {
		t.Fatal("fenced generation's reconstructor became the retained handle")
	}
	if !reconstructorClosed(refused) {
		t.Fatal("reconstructor refused for a fenced generation is still open")
	}

	liveScope, _ := retainedTestScope(t)
	published := startRetainedTestReconstructor(t)
	if !retained.publishReconstructor(liveScope, published) {
		t.Fatal("live generation could not publish its reconstructor")
	}
	if retained.currentReconstructor() != published || reconstructorClosed(published) {
		t.Fatal("live generation's reconstructor is not the open retained handle")
	}
}

// Both generation steps that create the reconstructor publish it only through
// the retained owner's fenced publication method, and the lifecycle shell
// creates none itself.
func TestPassiveReconstructorGenerationFenceTasksPublishThroughOwner(t *testing.T) {
	files, _ := lifecycleCompositionSources(t, token.NewFileSet())
	lifecycle := lifecycleFunctionDecl(t, files, "runGatewayLifecycle")
	if got := lifecycleIdentCallCount(lifecycle.Body, "startPassiveTransactionReconstructor"); got != 0 {
		t.Fatalf("runGatewayLifecycle creates the reconstructor %d times; want it only in the generation owners", got)
	}
	for _, step := range []string{"advisoryWarmupReconstructor", "runPassiveObserveFirst"} {
		method := lifecycleMethodDecl(t, files, "ebusGenerationOwners", step)
		if got := lifecycleIdentCallCount(method.Body, "startPassiveTransactionReconstructor"); got != 1 {
			t.Fatalf("(*ebusGenerationOwners).%s creates the reconstructor %d times; want 1", step, got)
		}
		calls := lifecycleSelectorCallPositions(method.Body)
		if got := len(calls["publishReconstructor"]); got != 1 {
			t.Fatalf("(*ebusGenerationOwners).%s publishes the reconstructor through the owner %d times; want 1", step, got)
		}
	}
	publish := lifecycleMethodDecl(t, files, "retainedEBusConsumers", "publishReconstructor")
	inner := lifecycleSelectorCallPositions(publish.Body)
	if len(inner["Commit"]) != 1 || len(inner["Close"]) != 1 {
		t.Fatalf("(*retainedEBusConsumers).publishReconstructor must commit once and close the refused handle: %v", inner)
	}
}

// lifecycleIdentCallCount counts the calls to the package-level function or
// variable name inside node.
func lifecycleIdentCallCount(node ast.Node, name string) int {
	count := 0
	ast.Inspect(node, func(child ast.Node) bool {
		if call, ok := child.(*ast.CallExpr); ok {
			if ident, ok := call.Fun.(*ast.Ident); ok && ident.Name == name {
				count++
			}
		}
		return true
	})
	return count
}
