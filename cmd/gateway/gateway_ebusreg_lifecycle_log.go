package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

const lifecycleTimeLayout = "2006-01-02T15:04:05.000Z07:00"

type lifecycleObservation struct {
	state       life.ObservedState
	reason      life.ReasonCode
	quarantined bool
	nextAttempt int
	nextAt      time.Time
}

func (o lifecycleObservation) same(other lifecycleObservation) bool {
	return o.state == other.state && o.reason == other.reason && o.quarantined == other.quarantined &&
		o.nextAttempt == other.nextAttempt && o.nextAt.Equal(other.nextAt)
}

// lifecycleLog prints the lifecycle transitions of the instance from the host
// status. Its state is guarded by the lock of the recovery lines.
type lifecycleLog struct {
	epoch life.SourceEpoch
	last  lifecycleObservation
	// engaged reports that the epoch has been native: it ran, or its opening
	// start failed into a scheduled retry.
	engaged bool
	// retried is the epoch whose opening start failed into a scheduled retry.
	retried life.SourceEpoch
	budget  int
	// admitted is the generation of the latest start the host admitted.
	admitted int
	// recovered is the epoch whose latest admitted generation has a recovered
	// line written and no RUNNING line yet.
	recovered life.SourceEpoch
	// ran is the epoch of the latest generation the host admitted: the epoch
	// has been native even if the watcher never sampled RUNNING.
	ran life.SourceEpoch
}

// noteRetry records that the epoch's opening start failed into a scheduled retry.
func (c *lifecycleLog) noteRetry(epoch life.SourceEpoch) {
	c.retried = epoch
}

// lifecycleLines appends the line of a transition of the host status, after
// the lines of the journal that the same read produced.
func (l *recoveryLines) lifecycleLines(status life.Status) {
	c := &l.lifecycle
	if status.Epoch == "" {
		return
	}
	if status.Epoch != c.epoch {
		c.epoch, c.engaged = status.Epoch, false
		c.last = lifecycleObservation{state: life.ObservedRunning, reason: life.ReasonNone}
	}
	if !c.engaged && c.retried == status.Epoch {
		c.engaged, c.last = true, lifecycleObservation{}
	}
	if c.ran != "" && c.ran == status.Epoch {
		c.engaged = true
	}
	if c.recovered != "" && c.recovered == status.Epoch {
		// A recovered line was written: the epoch ran, even if the watch
		// never saw the BACKOFF between.
		c.engaged = true
	}
	if l.startsPending() {
		return
	}
	observed := lifecycleObservation{state: status.ObservedState, reason: status.Reason, quarantined: status.SafetyQuarantined}
	if status.ObservedState == life.ObservedBackoff && status.NextAttempt > 0 && !status.NextAttemptUTC.IsZero() {
		observed.nextAttempt, observed.nextAt = status.NextAttempt, status.NextAttemptUTC.UTC()
	}
	if observed.same(c.last) {
		// The epoch ran, and a recovery the watch never saw as BACKOFF
		// still owes the RUNNING line of its recovered generation.
		if status.ObservedState == life.ObservedRunning {
			c.engaged = true
			if c.recovered == status.Epoch && !l.admissionPending() {
				l.printRunningRecovered()
			}
		}
		return
	}
	switch status.ObservedState {
	case life.ObservedBackoff:
		c.engaged = true
		l.printLifecycleBackoff(observed)
	case life.ObservedRunning:
		if c.engaged {
			if l.admissionPending() {
				return
			}
			l.printRunningRecovered()
		}
		c.engaged = true
	case life.ObservedDegraded:
		c.engaged = true
		l.printf("lifecycle DEGRADED (reason=%s)", observed.reason)
	case life.ObservedFailed:
		if !c.engaged {
			return
		}
		l.printf("lifecycle FAILED (reason=%s, safety_quarantined=%t); retrying cannot heal this condition, automatic recovery ended, request helianthus_runtime_restart once it is corrected", observed.reason, observed.quarantined)
	case life.ObservedStarting:
		if !c.engaged {
			return
		}
	default:
		return
	}
	c.last = observed
}

// printRunningRecovered writes the RUNNING line of the latest admitted
// generation. After a journal gap no admission is known, and no line is
// written rather than one that names a generation the host did not admit.
func (l *recoveryLines) printRunningRecovered() {
	c := &l.lifecycle
	c.recovered = ""
	if c.admitted == 0 {
		return
	}
	l.printf("lifecycle RUNNING (generation=%d, recovered)", c.admitted)
}

// retrySchedule is a retry that the host journal recorded for a failed start
// or a lost generation: the ordinal and the due time that its BACKOFF status
// carries. It ties that status to the attempt that follows the failed or lost
// one, whichever series and whichever read the status arrives with.
type retrySchedule struct {
	epoch       life.SourceEpoch
	nextAttempt int
	nextAt      time.Time
	// after is the failed or lost start while it is still queued: the attempt
	// that follows it is the successor. It is nil when that start was rendered on
	// an earlier read, and the next attempt rendered is the successor.
	after *recoveryAttempt
	// successor is the attempt whose lines this read renders first after the
	// failed one, and successorAt the position of its first line in the output.
	successor   *recoveryAttempt
	successorAt int
	printed     bool
}

// markSuccessor records where the lines of the attempt being rendered begin,
// for the schedules whose failed start precedes it.
func (l *recoveryLines) markSuccessor(attempt *recoveryAttempt) {
	for _, schedule := range l.schedules {
		if schedule.successor != nil || schedule.after == attempt {
			continue
		}
		if schedule.after != nil && l.byStart[schedule.after.start] == schedule.after {
			continue
		}
		schedule.successor, schedule.successorAt = attempt, len(l.output)
	}
}

func (l *recoveryLines) dropSchedulesOutside(epoch life.SourceEpoch) {
	kept := l.schedules[:0]
	for _, schedule := range l.schedules {
		if schedule.epoch == epoch {
			kept = append(kept, schedule)
		}
	}
	clear(l.schedules[len(kept):])
	l.schedules = kept
}

// settleSchedules ends a read: a schedule whose successor began, or whose
// BACKOFF was written, cannot be the status of a later read, which is taken
// after the journal page of this one.
func (l *recoveryLines) settleSchedules() {
	kept := l.schedules[:0]
	for _, schedule := range l.schedules {
		successor := schedule.successor
		if schedule.printed || (successor != nil && (successor.printedStart || l.byStart[successor.start] != successor)) {
			continue
		}
		schedule.successor, schedule.successorAt = nil, -1
		kept = append(kept, schedule)
	}
	clear(l.schedules[len(kept):])
	l.schedules = kept
}

func (l *recoveryLines) scheduleOf(observed lifecycleObservation) *retrySchedule {
	for _, schedule := range l.schedules {
		if !schedule.printed && schedule.nextAttempt == observed.nextAttempt && schedule.nextAt.Equal(observed.nextAt) {
			return schedule
		}
	}
	return nil
}

// insertLine places a line at a position of the output and keeps the recorded
// positions of the successors that follow it.
func (l *recoveryLines) insertLine(at int, line string) {
	l.output = append(l.output, "")
	copy(l.output[at+1:], l.output[at:])
	l.output[at] = line
	for _, schedule := range l.schedules {
		if schedule.successor != nil && schedule.successorAt >= at {
			schedule.successorAt++
		}
	}
}

func (l *recoveryLines) printLifecycleBackoff(observed lifecycleObservation) {
	if observed.nextAttempt == 0 {
		l.printf("lifecycle BACKOFF (reason=%s)", observed.reason)
		return
	}
	line := l.backoffLine(observed)
	// The status may have been read before the journal page. The journal names
	// the retry that this BACKOFF scheduled, for a failed start and for a lost
	// generation alike, so the line precedes the lines of the attempt that
	// followed it, whatever the page holds after it, and a later series of the
	// page, even one that reuses the ordinal, is not given this schedule.
	if schedule := l.scheduleOf(observed); schedule != nil {
		schedule.printed = true
		if schedule.successor != nil {
			l.insertLine(schedule.successorAt, line)
			return
		}
		l.output = append(l.output, line)
		return
	}
	// The journal holds no schedule for this status (its page was lost to a gap,
	// or the schedule's read was already settled): the next attempt's ordinal and
	// due time are known only from the status. The line then precedes that
	// attempt's lines within the series that the page's latest loss or start
	// failure opened.
	attempt := fmt.Sprintf("%s: recovery attempt %d (", l.prefix, observed.nextAttempt)
	at := -1
	for index := len(l.output) - 1; index >= 0; index-- {
		text := l.output[index]
		if strings.HasPrefix(text, attempt) {
			at = index
			break
		}
		if strings.HasPrefix(text, l.prefix+": connection lost (") || strings.HasPrefix(text, l.prefix+": start attempt ") {
			break
		}
	}
	if at < 0 {
		l.output = append(l.output, line)
		return
	}
	l.insertLine(at, line)
}

func (l *recoveryLines) backoffLine(observed lifecycleObservation) string {
	delay := observed.nextAt.Sub(l.clock())
	if delay < 0 {
		delay = 0
	}
	phase := "persistent"
	if observed.nextAttempt <= l.lifecycle.budget {
		phase = "fast"
	}
	return fmt.Sprintf("%s: lifecycle BACKOFF (reason=%s, next_attempt=%d, next_attempt_at=%s, delay=%s, phase=%s)",
		l.prefix, observed.reason, observed.nextAttempt, observed.nextAt.Format(lifecycleTimeLayout), delay.Round(time.Millisecond), phase)
}

func (l *recoveryLines) clock() time.Time {
	if l.now != nil {
		return l.now()
	}
	return time.Now()
}

// startsPending reports a finished start whose failure line waits for the
// host's decision: its BACKOFF line follows that line.
func (l *recoveryLines) startsPending() bool {
	for _, attempt := range l.queue {
		if attempt.finished && attempt.failure != nil && !attempt.printedStart && !attempt.lent {
			return true
		}
	}
	return false
}

// admissionPending reports a started generation that the host has not
// decided yet: its recovered line precedes the RUNNING line.
func (l *recoveryLines) admissionPending() bool {
	for _, attempt := range l.queue {
		if attempt.finished && attempt.generation != 0 && !attempt.lent && !attempt.admitted && !attempt.lost && !attempt.retired {
			return true
		}
	}
	return false
}

// unitFailure is a start-up unit that the driver reported failed.
type unitFailure struct {
	attempt *recoveryAttempt
	name    string
	err     error
}

// unitFailed records the failure that the driver's hook reports for the
// instance. It does not call the host and does not log. The driver may report
// a unit before it calls Started, so the generation is read when the line is
// written: a failure of a start that did not succeed has none, and the start's
// own failure line names it.
func (l *recoveryLines) unitFailed(owner *recoveryLogInstance, name string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	attempt := owner.attempt
	if attempt == nil {
		return
	}
	l.failures = append(l.failures, unitFailure{attempt: attempt, name: name, err: err})
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// failureLines prints the failed units whose generation's lines were printed.
func (l *recoveryLines) failureLines(status life.Status) {
	// A BACKOFF read may still be the one that preceded the start: the host's
	// decision on a started generation is its admission, loss or retirement.
	settled := status.ObservedState == life.ObservedStopped || status.ObservedState == life.ObservedFailed
	kept := l.failures[:0]
	for _, failure := range l.failures {
		attempt := failure.attempt
		gone := l.byStart[attempt.start] != attempt
		if !attempt.finished {
			kept = append(kept, failure)
			continue
		}
		if attempt.lent || attempt.generation == 0 {
			continue
		}
		if !gone && (!attempt.printedStart || (!attempt.admitted && !attempt.retired && !attempt.lost && !settled)) {
			kept = append(kept, failure)
			continue
		}
		l.output = append(l.output, generationTaskFailureLine(failure.name, uint64(attempt.generation), failure.err))
	}
	clear(l.failures[len(kept):])
	l.failures = kept
}
