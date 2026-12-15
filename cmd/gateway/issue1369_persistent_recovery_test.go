package main

// Issue #1369: while ebus.primary is desired RUNNING, retryable failures
// keep recovery active. After the five fast attempts the series continues with capped
// exponential backoff; every attempt is logged with its number, phase and
// reason, every failure with its error class and cause text, and the service
// view (the source of helianthus_runtime_list and the Portal readback) shows
// BACKOFF with the next attempt's number and due time. Only a failure that
// retrying cannot heal ends FAILED, with its own reason; an operator RESTART
// during the backoff recovers at once and resets the schedule.
//
// The process tests use the real host and a scripted loopback endpoint. The
// scheduler test supplies the owning factory's actual policy to the same
// lifecycle manager with a controlled clock, jitter and wait.

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// The isolated budget characterization supplies its own wait when required.
func withIssue1369Seams(t *testing.T) {
	t.Helper()
	previous := ebusDriverRetryClock
	now := time.Now().UTC().Truncate(time.Second)
	ebusDriverRetryClock = ebusRetryClock{
		now:    func() time.Time { return now },
		jitter: func(time.Duration) time.Duration { return 0 },
		wait:   func(context.Context, time.Duration) bool { return false },
	}
	t.Cleanup(func() { ebusDriverRetryClock = previous })
}

// issue1369ExpectedDelay is the delay of the n-th retry (from zero) of a
// series under the production policy, for a jitter at its extreme of the
// given sign. It is written out from the policy's statement, not from the
// implementation: nominal = initial * 2^index capped, a jitter of a fifth of
// the nominal, the result clamped to the phase.
func issue1369ExpectedDelay(n, sign int) time.Duration {
	initial, ceiling, index := time.Second, 30*time.Second, n
	if n >= 5 {
		ceiling, index = 5*time.Minute, n-5
	}
	nominal := initial
	for i := 0; i < index && nominal < ceiling; i++ {
		nominal *= 2
	}
	if nominal > ceiling {
		nominal = ceiling
	}
	delay := nominal + time.Duration(sign)*nominal/5
	if delay < initial {
		delay = initial
	}
	if delay > ceiling {
		delay = ceiling
	}
	return delay
}

func TestIssue1369AdapterDirectStallHealsAfterFastAttemptsWithoutRestart(t *testing.T) {
	p := recoverAfterLoss(t, processClasses[0], true, 7)
	requireOneRecoveryDelegation(t, p)
	requireRecoveredAdapterInfo(t, p)
}

func TestIssue1369ProxyClassLossHealsAfterFastAttemptsWithoutRestart(t *testing.T) {
	p := recoverAfterLoss(t, processClasses[1], false, 6)
	requireRecoveredAdapterInfo(t, p)
}

// A started runtime whose replacement always fails. The transported process
// cases below exercise the same policy with real connections and decisions.
type retryCapRuntime struct{}

func (retryCapRuntime) Start(context.Context) (uint64, error) { return 1, nil }
func (retryCapRuntime) Replace(context.Context) (uint64, error) {
	return 1, errors.New("scripted refusal")
}
func (retryCapRuntime) Stop(context.Context) error { return nil }
func (retryCapRuntime) Generation() uint64         { return 1 }
func (retryCapRuntime) Revision() uint64           { return 1 }
func (retryCapRuntime) SafetyQuarantined() bool    { return false }

func TestIssue1369PersistentBackoffCapAndJitterBoundsUntilExplicitStop(t *testing.T) {
	t.Run("scheduled delays", func(t *testing.T) {
		endpoint := newScriptedEndpoint(t, false)
		cfg := rccOwnedConfig()
		cfg.TransportConfig.Address = endpoint.bound()
		instance := heatingHostInstance(cfg, true)
		plans, err := newOwningHeatingFactory().Plan(driver.Config{
			Instance: instance.Instance, Enabled: true, Transport: instance.Transport, Options: instance.Options,
		})
		if err != nil || len(plans) != 1 {
			t.Fatalf("driver plan = %+v, %v", plans, err)
		}
		policy := plans[0].RetryPolicy
		if policy.Budget != 5 || policy.InitialDelay != time.Second || policy.MaxDelay != 30*time.Second ||
			policy.JitterRatio != 0.2 || !policy.Persistent.Enabled || policy.Persistent.InitialDelay != time.Second ||
			policy.Persistent.MaxDelay != 5*time.Minute {
			t.Fatalf("driver retry policy = %+v", policy)
		}

		const total = 20
		type scheduled struct {
			delay  time.Duration
			status life.Snapshot
			ok     bool
		}
		schedules := make(chan scheduled, total)
		canceled := make(chan struct{})
		ref := heatingRef.ID()
		now := time.Now().UTC().Truncate(time.Second)
		var manager *life.Manager
		jitters, waits := 0, 0
		failure := life.Failure{Reason: life.Reason{Code: life.ReasonDependencyUnavailable, Retryable: true}}
		manager, err = life.NewManager(life.ManagerConfig{
			Drivers: []life.ManagedConfig{{
				ID: string(ref), Enabled: true, Runtime: retryCapRuntime{}, Retry: policy,
				ClassifyError: func(error) life.Failure { return failure },
			}},
			Now: func() time.Time { return now },
			RetryJitter: func(limit time.Duration) time.Duration {
				jitters++
				if jitters%2 == 0 {
					return -limit
				}
				return limit
			},
			RetryWait: func(ctx context.Context, delay time.Duration) bool {
				waits++
				status, ok := manager.Snapshot(string(ref))
				schedules <- scheduled{delay, status, ok}
				if waits == total {
					<-ctx.Done()
					close(canceled)
					return false
				}
				return ctx.Err() == nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), scriptBound)
		t.Cleanup(cancel)
		t.Cleanup(func() {
			if err := manager.Shutdown(context.WithoutCancel(ctx)); err != nil {
				t.Error(err)
			}
		})
		if err := manager.Start(ctx, string(ref)); err != nil {
			t.Fatal(err)
		}
		if !manager.ReportFailure(string(ref), life.Correlation{Generation: 1}, failure) {
			t.Fatal("native loss of the current generation was refused")
		}
		for index := 0; index < total; index++ {
			select {
			case retry := <-schedules:
				status, schedule := retry.status, retry.status.Retry
				if !retry.ok || schedule == nil || status.ObservedState != life.ObservedBackoff ||
					status.Reason.Code != life.ReasonRetryScheduled || status.DesiredState != life.DesiredRunning ||
					status.SafetyQuarantined || schedule.Attempt != index+1 ||
					schedule.BudgetRemaining != max(0, 5-index) || !schedule.Persistent {
					t.Fatalf("attempt %d schedule = %+v (%+v), found %t", index+1, status, schedule, retry.ok)
				}
				sign := 1
				if index%2 == 1 {
					sign = -1
				}
				if want := issue1369ExpectedDelay(index, sign); retry.delay != want || !schedule.NotBeforeUTC.Equal(now.Add(want)) {
					t.Fatalf("attempt %d delay/due = %s/%s, want %s/%s", index+1, retry.delay, schedule.NotBeforeUTC, want, now.Add(want))
				}
			case <-ctx.Done():
				t.Fatalf("attempt %d was never scheduled: %v", index+1, ctx.Err())
			}
		}
		if err := manager.Stop(ctx, string(ref)); err != nil {
			t.Fatal(err)
		}
		select {
		case <-canceled:
		case <-ctx.Done():
			t.Fatal("stop did not cancel the persistent wait")
		}
		status, ok := manager.Snapshot(string(ref))
		if !ok || status.ObservedState != life.ObservedStopped || status.DesiredState != life.DesiredStopped || status.Retry != nil {
			t.Fatalf("snapshot after stop = %+v, found %t", status, ok)
		}
		if waits != total || len(schedules) != 0 {
			t.Fatalf("schedule continued after stop: %d waits, %d unread", waits, len(schedules))
		}
	})

	t.Run("host stop during backoff", func(t *testing.T) {
		logs := captureProcessLogs(t)
		endpoint := newScriptedEndpoint(t, false)
		endpoint.refuse()
		p := startEbusregProcess(t, logs, endpoint, processClasses[1].protocol, nil)
		first := p.waitBackoff(1)
		p.requireRecoveringView(first, 1)
		const pending = 6
		waiting := p.waitBackoff(pending)
		p.requireRecoveringView(waiting, pending)
		logs.waitMatch(t, 0, p.backoff(pending))
		p.decide(life.MethodStop, waiting.DesiredRevision)
		stopped := p.waitStatus("STOPPED", func(s life.Status) bool { return s.ObservedState == life.ObservedStopped })
		if stopped.DesiredState != life.DesiredStopped || stopped.NextAttempt != 0 || !stopped.NextAttemptUTC.IsZero() {
			t.Fatalf("host stop kept a retry schedule: %+v", stopped)
		}
		requireRecoveryMemberLines(t, logs, endpoint, pending-1)
		p.requireBackoffSchedule(0)
		p.requireClean()
	})
}

func TestIssue1369RestartDuringPersistentBackoffRecoversAndResetsSchedule(t *testing.T) {
	logs := captureProcessLogs(t)
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuseArbitration.Store(true)
	p := startEbusregProcess(t, logs, endpoint, processClasses[1].protocol, map[string]any{"request_timeout": "100ms"})
	first := p.waitRunning()
	endpoint.refuse()
	endpoint.drop()
	const waitingAttempt = 7
	var waiting life.Status
	for attempt := 1; attempt <= waitingAttempt; attempt++ {
		waiting = p.waitBackoff(attempt)
		p.requireRecoveringView(waiting, attempt)
		if waiting.Epoch != first.Epoch || waiting.DesiredRevision != first.DesiredRevision {
			t.Fatalf("retry %d changed the epoch or desired revision: %+v", attempt, waiting)
		}
	}

	endpoint.open()
	p.decide(life.MethodRestart, waiting.DesiredRevision)
	restarted := p.waitStatus("RUNNING in the replacement epoch", func(s life.Status) bool {
		return s.ObservedState == life.ObservedRunning && s.DesiredRevision > waiting.DesiredRevision
	})
	if restarted.Epoch == waiting.Epoch || restarted.NextAttempt != 0 || !restarted.NextAttemptUTC.IsZero() {
		t.Fatalf("restarted status = %+v, want a new epoch with no retry", restarted)
	}
	requireRecoveryMemberLines(t, logs, endpoint, waitingAttempt-1)
	p.requireBackoffSchedule(0)
	requireRecoveredAdapterInfo(t, p)

	offset := len(logs.text())
	logs.onLine(p.attemptFailed(1, regexp.QuoteMeta(processRefused)), endpoint.open)
	endpoint.refuse()
	endpoint.drop()
	p.requireRecoveringView(p.waitBackoff(1), 1)
	p.requireRecoveringView(p.waitBackoff(2), 2)
	p.requireRecoveredView(restarted, offset)
	logs.requireOrdered(t, offset, p.attempts("transport_closed", [2]string{"dial_refused", regexp.QuoteMeta(processRefused)})...)
	p.requireBackoffSchedule(offset)
	requireRecoveredAdapterInfo(t, p)
	p.requireClean()
}
