package main

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

// modbusStartRetryPolicy is the bounded backoff between the re-issued starts
// of a Modbus host instance whose START failed: Initial before the first
// retry, doubling per retry up to Max. Retries continue while the driver is
// desired RUNNING, so an endpoint that comes up late is still reached.
type modbusStartRetryPolicy struct {
	Initial time.Duration
	Max     time.Duration
}

// gatewayModbusStartRetryPolicy is the production policy; tests shorten it.
var gatewayModbusStartRetryPolicy = modbusStartRetryPolicy{Initial: 5 * time.Second, Max: 5 * time.Minute}

// modbusStartRetryDecideBudget bounds one re-issued RESTART decision.
const modbusStartRetryDecideBudget = 10 * time.Second

// delay is the backoff before retry n, counted from one.
func (p modbusStartRetryPolicy) delay(n int) time.Duration {
	d := p.Initial
	for i := 1; i < n && d < p.Max; i++ {
		d *= 2
	}
	if d > p.Max {
		d = p.Max
	}
	return d
}

// modbusStartRetryable reports a failed START that a later attempt may cure:
// the endpoint or a dependency was unavailable, or the service's own retry
// budget ran out. The driver names no reason for an endpoint that does not
// answer, and the host reports such a start as INTERNAL_ERROR, so that reason
// is retried too. Configuration and close failures, quarantine and withheld
// drivers are never retried.
func modbusStartRetryable(status runtimecontrol.DriverStatus) bool {
	if !status.Enabled || status.DesiredState != runtimecontrol.DesiredRunning || status.ObservedState != drivermanager.ObservedFailed || status.SafetyQuarantined {
		return false
	}
	switch status.Reason {
	case drivermanager.ReasonProviderUnavailable, drivermanager.ReasonDependencyUnavailable,
		drivermanager.ReasonRuntimeNotReady, drivermanager.ReasonRetryExhausted, drivermanager.ReasonInternalError:
		return true
	}
	return false
}

// modbusStartRetryDriver is one supervised instance's failure series. due is
// zero while no retry is scheduled. revision is the desired revision of the
// last counted failure and the one its RESTART expects: every retry opens a
// new desired revision, so one failure is counted once.
type modbusStartRetryDriver struct {
	attempts int
	revision runtimecontrol.DesiredRevision
	due      time.Time
}

// modbusStartRetry re-issues the START of the Modbus host instances whose
// start failed, because their plans carry no retry policy. It follows the
// lifecycle catalog of the host: a failure observed while the instance is
// desired RUNNING schedules one ordinary RESTART decision against the failed
// desired revision, exactly as an operator restart. The retry is therefore
// durable, visible as a new desired revision, and refused once anything else
// changed the instance. A STOP, disable, quarantine or non-transient failure
// cancels the scheduled retry; RUNNING ends the series.
type modbusStartRetry struct {
	declarations *declaredInstanceSnapshots
	policy       modbusStartRetryPolicy
	drivers      map[runtimecontrol.DriverID]*modbusStartRetryDriver
	now          func() time.Time
	cancel       context.CancelFunc
	done         chan struct{}
}

func startModbusStartRetry(declarations *declaredInstanceSnapshots, ids []runtimecontrol.DriverID, policy modbusStartRetryPolicy) *modbusStartRetry {
	if declarations == nil || len(ids) == 0 || policy.Initial <= 0 || policy.Max < policy.Initial {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	retry := &modbusStartRetry{declarations: declarations, policy: policy, drivers: make(map[runtimecontrol.DriverID]*modbusStartRetryDriver, len(ids)), now: time.Now, cancel: cancel, done: make(chan struct{})}
	for _, id := range ids {
		if _, ok := declarations.refs[id]; ok {
			retry.drivers[id] = &modbusStartRetryDriver{}
		}
	}
	go retry.run(ctx)
	return retry
}

// Close stops scheduling and joins an in-flight decision.
func (retry *modbusStartRetry) Close() {
	if retry == nil {
		return
	}
	retry.cancel()
	<-retry.done
}

func (retry *modbusStartRetry) run(ctx context.Context) {
	defer close(retry.done)
	for {
		_, changed := retry.declarations.watch()
		var wake <-chan time.Time
		var timer *time.Timer
		if next := retry.step(ctx); !next.IsZero() {
			timer = time.NewTimer(max(next.Sub(retry.now()), 0))
			wake = timer.C
		}
		select {
		case <-ctx.Done():
		case <-changed:
		case <-wake:
		}
		if timer != nil {
			timer.Stop()
		}
		if ctx.Err() != nil {
			return
		}
	}
}

// step reads every supervised instance once, decides the retries that are due
// and returns the earliest one still scheduled, zero when none is.
func (retry *modbusStartRetry) step(ctx context.Context) time.Time {
	var next time.Time
	for id, state := range retry.drivers {
		ref := retry.declarations.refs[id]
		status := retry.declarations.status(id, ref, 0)
		switch {
		case modbusStartRetryable(status):
			if state.revision != status.DesiredRevision {
				retry.schedule(id, state, status)
			}
		case status.DesiredState != runtimecontrol.DesiredRunning || status.ObservedState == drivermanager.ObservedRunning || status.ObservedState == drivermanager.ObservedDegraded:
			*state = modbusStartRetryDriver{}
		case status.ObservedState == drivermanager.ObservedFailed:
			state.due = time.Time{}
		default:
			// An attempt is in flight. Its failure counts again.
			state.revision, state.due = 0, time.Time{}
		}
		if !state.due.IsZero() && !retry.now().Before(state.due) {
			state.due = time.Time{}
			retry.restart(ctx, id, ref, state, status)
		}
		if !state.due.IsZero() && (next.IsZero() || state.due.Before(next)) {
			next = state.due
		}
	}
	return next
}

func (retry *modbusStartRetry) schedule(id runtimecontrol.DriverID, state *modbusStartRetryDriver, status runtimecontrol.DriverStatus) {
	state.attempts++
	delay := retry.policy.delay(state.attempts)
	state.revision, state.due = status.DesiredRevision, retry.now().Add(delay)
	log.Printf("Modbus driver start failed; retrying driver=%s reason=%s attempt=%d delay=%s", id, status.Reason, state.attempts, delay)
}

func (retry *modbusStartRetry) restart(ctx context.Context, id runtimecontrol.DriverID, ref life.Ref, state *modbusStartRetryDriver, status runtimecontrol.DriverStatus) {
	decideCtx, cancel := context.WithTimeout(ctx, modbusStartRetryDecideBudget)
	_, err := retry.declarations.setDesired(decideCtx, ref, life.MethodRestart, life.DesiredRevision(state.revision))
	cancel()
	if err == nil || ctx.Err() != nil {
		return
	}
	var refusal *life.Refusal
	if errors.As(err, &refusal) && !refusal.Retryable() {
		return
	}
	// A decision that was not accepted leaves the failure standing: rearm the
	// retry of the same failure without counting another one.
	log.Printf("Modbus driver start retry not accepted; driver=%s attempt=%d", id, state.attempts)
	state.due = retry.now().Add(retry.policy.delay(state.attempts))
}
