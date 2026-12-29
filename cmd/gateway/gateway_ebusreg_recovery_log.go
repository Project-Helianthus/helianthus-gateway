package main

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// recoveryLogFactory exposes the exact host Start identity to the callback recorder.
type recoveryLogFactory struct {
	driver.Factory
	lines       *recoveryLines
	publication *ownedHeatingPublication
	bind        func(driver.InstanceKey) error
}

func (f recoveryLogFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := f.Factory.Construct(ctx, plan)
	if err != nil || instance == nil || plan.Driver != f.lines.ref.Driver || plan.Instance != f.lines.ref.Instance {
		return instance, err
	}
	wrapped := &recoveryLogInstance{
		Instance: instance, lines: f.lines, policy: plan.RetryPolicy,
		publication: f.publication,
	}
	if source, ok := f.Factory.(unitFailureSource); ok {
		if err := source.AttachStartupUnitFailure(plan.Instance, wrapped.unitFailed); err != nil {
			return nil, discardUnstartedInstance(ctx, instance, err)
		}
	}
	if f.bind != nil {
		if err := f.bind(plan.Instance); err != nil {
			return nil, discardUnstartedInstance(ctx, instance, err)
		}
	}
	return wrapped, nil
}

func discardUnstartedInstance(ctx context.Context, instance driver.Instance, err error) error {
	report := instance.Stop(context.WithoutCancel(ctx))
	return errors.Join(err, report.Err)
}

// unitFailureSource is the driver's registration of the hook that reports a
// failed start-up unit of the instance just constructed.
type unitFailureSource interface {
	AttachStartupUnitFailure(key driver.InstanceKey, hook func(name string, err error)) error
}

type recoveryLogInstance struct {
	driver.Instance
	lines       *recoveryLines
	policy      driver.RetryPolicy
	publication *ownedHeatingPublication
	// attempt is the latest start of this instance, guarded by the lock of lines.
	attempt *recoveryAttempt
	// declared is set once the host read a terminal failure detail from the
	// driver, which it does before it records the loss.
	declared atomic.Bool
}

func (i *recoveryLogInstance) unitFailed(name string, err error) {
	i.lines.unitFailed(i, name, err)
}

func (i *recoveryLogInstance) Start(ctx context.Context, session driver.Session) error {
	start, ok := life.NativeStartFromContext(ctx)
	if !ok {
		return i.Instance.Start(ctx, session)
	}
	attempt := i.lines.begin(start, i.policy)
	i.lines.mu.Lock()
	i.attempt, attempt.declared = attempt, &i.declared
	i.lines.mu.Unlock()
	if i.publication != nil {
		i.publication.begin(start)
	}
	err := i.Instance.Start(ctx, session)
	i.lines.finish(attempt)
	return err
}

func (i *recoveryLogInstance) Stop(ctx context.Context) driver.CloseReport {
	if i.publication != nil {
		i.lines.mu.Lock()
		attempt := i.attempt
		i.lines.mu.Unlock()
		if attempt != nil {
			// Publication cleanup cannot replace the native close report.
			if err := i.publication.withdraw(attempt.start); err != nil {
				i.lines.logf("%v", err)
			}
		}
	}
	return i.Instance.Stop(ctx)
}

func (i *recoveryLogInstance) FenceWithdrawal() {
	if instance, ok := i.Instance.(interface{ FenceWithdrawal() }); ok {
		instance.FenceWithdrawal()
	}
}

func (i *recoveryLogInstance) TerminalFailure() <-chan struct{} {
	if source, ok := i.Instance.(driver.TerminalFailureSource); ok {
		return source.TerminalFailure()
	}
	return nil
}

func (i *recoveryLogInstance) TerminalFailureDetail() driver.FailureDetail {
	source, ok := i.Instance.(driver.TerminalFailureDetailSource)
	if !ok {
		return driver.FailureDetail{}
	}
	detail := source.TerminalFailureDetail()
	if detail != (driver.FailureDetail{}) {
		i.declared.Store(true)
	}
	return detail
}

type recoveryAttempt struct {
	start            life.NativeStart
	policy           driver.RetryPolicy
	generation       int
	failure          *recoveryFailure
	trigger          string
	finished         bool
	admitted         bool
	retryScheduled   bool
	lost             bool
	retired          bool
	earlyLoss        bool
	printedStart     bool
	printedAdmission bool
	// admissionNoted is set once the start's admission reached the lifecycle
	// lines: a start is admitted once, and its loss is final, so a later read of
	// the same queued start does not admit it again.
	admissionNoted bool
	// declared reports that the driver of this start declared a terminal failure;
	// it is nil for a start that no instance runs.
	declared *atomic.Bool
}

type recoveryFailure struct {
	category, cause, handshake string
	rejected                   bool
}

type recoveryLines struct {
	prefix  string
	ref     life.Ref
	logf    func(string, ...any)
	journal life.AdmissionObservation
	wake    chan struct{}

	mu           sync.Mutex
	cursor       uint64
	starting     *recoveryAttempt
	queue        []*recoveryAttempt
	byStart      map[life.NativeStart]*recoveryAttempt
	byGeneration map[int]*recoveryAttempt
	output       []string
	failures     []unitFailure
	lifecycle    lifecycleLog
	schedules    []*retrySchedule
	// executed are the schedules whose retry was written without their BACKOFF,
	// and scheduled counts the schedules recorded.
	executed  []*retrySchedule
	scheduled uint64
	// marks are the attempt lines written by the current read, and series counts
	// the lines that opened a series: structured positions for placing a status
	// that no journal schedule names.
	marks  []attemptMark
	series int
	now    func() time.Time

	epoch          life.SourceEpoch
	hostGeneration life.DriverGeneration
	starts         int
	attempts       int
	reason         string
	awaiting       bool
	// closing is set for the shutdown's last write: no loss report follows it.
	closing bool
}

func newRecoveryLines(view *driverInstanceView, ref life.Ref, logf func(string, ...any)) *recoveryLines {
	return &recoveryLines{
		prefix: string(view.ID()), ref: ref, logf: logf, wake: make(chan struct{}, 1),
		byStart: make(map[life.NativeStart]*recoveryAttempt), byGeneration: make(map[int]*recoveryAttempt),
	}
}

func (l *recoveryLines) context(ctx context.Context) context.Context {
	return life.WithAdmissionObservation(ctx, &l.journal)
}

func (l *recoveryLines) begin(start life.NativeStart, policy driver.RetryPolicy) *recoveryAttempt {
	l.mu.Lock()
	defer l.mu.Unlock()
	attempt := &recoveryAttempt{start: start, policy: policy}
	l.lifecycle.budget = policy.Budget
	l.queue = append(l.queue, attempt)
	l.byStart[start] = attempt
	l.starting = attempt
	return attempt
}

func (l *recoveryLines) finish(attempt *recoveryAttempt) {
	l.mu.Lock()
	attempt.finished = true
	l.starting = nil
	l.mu.Unlock()
	l.wakeFollower()
}

func (l *recoveryLines) wakeFollower() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// The driver callbacks record facts without calling the host or writing logs.
// They belong to the start that the driver is running, which l.starting
// identifies whatever the journal has reported or lost.
func (l *recoveryLines) Started(generation int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if attempt := l.starting; attempt != nil {
		attempt.generation = generation
		l.byGeneration[generation] = attempt
	}
}

func (l *recoveryLines) Failed(category, cause, handshake string, rejected bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.starting != nil {
		l.starting.failure = &recoveryFailure{category: category, cause: cause, handshake: handshake, rejected: rejected}
	}
}

func (l *recoveryLines) Lost(trigger string, generation int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	attempt := l.byGeneration[generation]
	if attempt == nil {
		return
	}
	attempt.trigger = trigger
	// The report may precede or follow the host's observation of the terminal
	// signal. Compare against admission already recorded at the callback, even if
	// the host admits during the interval before observing that signal.
	admitted := attempt.admitted
	for _, event := range l.journal.Read(l.cursor).Events {
		if event.Start == attempt.start && event.Kind == life.NativeAdmitted {
			admitted = true
		}
	}
	attempt.earlyLoss = !admitted
	// The host's loss and retirement may have been read already, and nothing
	// else need change before the retry.
	l.wakeFollower()
}

func (l *recoveryLines) follow(ctx context.Context, site *host.Site) {
	var changed <-chan struct{}
	// stopping is set once the context ends: the loop reads and writes once
	// more, so a fact recorded while the previous output was written is not
	// dropped by the shutdown that follows it.
	stopping := false
	for {
		// Read status with the queue locked so terminal state from an earlier
		// lifetime cannot settle a start that finished after the read.
		l.mu.Lock()
		var status life.Status
		var err error
		if changed == nil {
			status, changed, err = site.Watch(l.ref)
		} else {
			status, err = site.Snapshot(l.ref)
		}
		if err != nil {
			l.mu.Unlock()
			return
		}
		recorded, output := l.refreshLocked(status)
		l.mu.Unlock()
		l.emit(output)
		if stopping {
			return
		}
		select {
		case <-ctx.Done():
			stopping = true
		case <-changed:
			changed = nil
		case <-recorded:
		case <-l.wake:
		}
	}
}

// drain writes the failed units that the driver reported after the last read
// of follow: the host's close joins the driver's start-up work only after the
// watcher ended. The caller waits for follow to return and for the host to
// close, so no other writer is running and every native owner has stopped.
func (l *recoveryLines) drain() {
	l.mu.Lock()
	l.closing = true
	// A start that finished after the last read has not been rendered yet:
	// its lines precede its failed units.
	_, output := l.refreshLocked(life.Status{ObservedState: life.ObservedStopped})
	l.mu.Unlock()
	l.emit(output)
}

// closeOut is the shutdown's last write, after the host's close joined the
// driver's start-up work: a unit it reported after the watcher's last read is
// written once the watcher ended. A start the host refused leaves no watcher
// (followed is nil), and the units its instances reported are written all the
// same.
func (l *recoveryLines) closeOut(followed <-chan struct{}) {
	if followed != nil {
		<-followed
	}
	l.drain()
}

func (l *recoveryLines) refreshLocked(status life.Status) (<-chan struct{}, []string) {
	page := l.journal.Read(l.cursor)
	l.cursor = page.Next
	return l.settleLocked(page, status)
}

func (l *recoveryLines) settleLocked(page life.AdmissionPage, status life.Status) (<-chan struct{}, []string) {
	l.renderPage(page, status)
	// The loss line of a declared failure precedes the lifecycle and failed-unit
	// lines that follow from it; they are written once the report arrived.
	if !l.declaredLossUnreported() {
		l.lifecycleLines(status)
		l.failureLines(status)
	}
	l.settleSchedules()
	output := l.output
	l.output, l.marks = nil, nil
	return page.Changed, output
}

func (l *recoveryLines) emit(output []string) {
	for _, line := range output {
		l.logf("%s", line)
	}
}

func (l *recoveryLines) renderPage(page life.AdmissionPage, status life.Status) {
	if page.Gap {
		clear(l.byStart)
		clear(l.byGeneration)
		l.queue = nil
		// The gap invalidates the decisions the journal lost. The start that the
		// driver is still running is not one of them: no decision about it can
		// have been recorded, and its callbacks, failed units and replacement
		// loss keep that exact start.
		if attempt := l.starting; attempt != nil {
			l.queue = append(l.queue, attempt)
			l.byStart[attempt.start] = attempt
			if attempt.generation != 0 {
				l.byGeneration[attempt.generation] = attempt
			}
		}
		l.schedules, l.executed = nil, nil
		l.resetSeries()
		l.starts = 0
		l.lifecycle.admitted, l.lifecycle.recovered = 0, ""
		return
	}
	l.recordDecisions(page.Events)
	for len(l.queue) > 0 {
		attempt := l.queue[0]
		var next *recoveryAttempt
		if len(l.queue) > 1 {
			next = l.queue[1]
		}
		if !attempt.finished || !l.render(attempt, next, status) {
			break
		}
		delete(l.byStart, attempt.start)
		delete(l.byGeneration, attempt.generation)
		l.queue[0] = nil
		l.queue = l.queue[1:]
	}
	if status.DesiredState == life.DesiredStopped {
		l.resetSeries()
		l.starts = 0
	}
}

func (l *recoveryLines) recordDecisions(events []life.AdmissionEvent) {
	for _, event := range events {
		attempt := l.byStart[event.Start]
		// The schedule is kept with the identity of the failed start, even when
		// that start was rendered on an earlier read: a BACKOFF status is tied
		// to it by the ordinal and the due time that the event carries.
		if event.Kind == life.NativeRetryScheduled && event.NextAttempt > 0 && !event.NextAttemptUTC.IsZero() &&
			event.Start.InstanceID == l.ref.ID() {
			l.scheduled++
			l.schedules = append(l.schedules, &retrySchedule{
				seq: l.scheduled, epoch: event.Start.Epoch, hostGeneration: event.Start.HostGeneration, after: attempt,
				nextAttempt: event.NextAttempt, nextAt: event.NextAttemptUTC.UTC(), successorAt: -1,
			})
		}
		if attempt == nil {
			continue
		}
		switch event.Kind {
		case life.NativeAdmitted:
			attempt.admitted = true
		case life.NativeRetryScheduled:
			attempt.retryScheduled = true
		case life.NativeLost:
			attempt.lost = true
		case life.NativeRetired:
			attempt.retired = true
		}
	}
}

func (l *recoveryLines) render(attempt, next *recoveryAttempt, status life.Status) bool {
	start := attempt.start
	if start.Epoch != l.epoch || start.HostGeneration != l.hostGeneration {
		l.resetSeries()
		// A new source epoch also closes the boot sequence, even if the
		// watch did not deliver the intervening STOPPED state.
		if start.Epoch != l.epoch {
			l.starts = 0
		}
		l.epoch, l.hostGeneration = start.Epoch, start.HostGeneration
		l.retireExecutedOutside(start)
	}
	if !attempt.printedStart {
		l.markSuccessor(attempt)
	}
	if !attempt.printedStart {
		if l.reason == "" && attempt.failure != nil {
			return l.renderStartFailure(attempt, next, status)
		}
		if l.reason != "" {
			if l.awaiting {
				l.reason = "retry_after_admission_refused"
			}
			l.attempts++
			l.markAttempt(start.Epoch, l.attempts)
			l.printf("recovery attempt %d (reason=%s, phase=%s)", l.attempts, l.reason, recoveryPhase(l.attempts, attempt.policy.Budget))
			if failure := attempt.failure; failure != nil {
				l.printf("recovery attempt %d failed (%s)", l.attempts, failure.fields())
				l.reason, l.awaiting = "retry_after_"+failure.category, false
				return true
			}
			if attempt.generation != 0 {
				l.printf("recovery attempt %d reconnected (generation=%d); awaiting admission", l.attempts, attempt.generation)
				l.awaiting = true
			}
		}
		attempt.printedStart = true
	}
	if attempt.admitted && !attempt.earlyLoss && !attempt.printedAdmission {
		if l.awaiting {
			l.printf("recovered on attempt %d (generation=%d)", l.attempts, attempt.generation)
			l.lifecycle.recovered = attempt.start.Epoch
		}
		l.resetSeries()
		l.starts = 0
		attempt.printedAdmission = true
	}
	if attempt.admitted && attempt.generation != 0 {
		if !attempt.admissionNoted {
			attempt.admissionNoted = true
			l.lifecycle.admitted = attempt.generation
		}
		if attempt.lost || attempt.retired {
			// The generation ran and ended before the watcher may have read
			// RUNNING: its epoch is engaged for the terminal lines.
			l.lifecycle.ran = attempt.start.Epoch
		}
	}
	if l.awaitsLossReport(attempt) && (next == nil || !next.finished) {
		// The driver closes its terminal signal before it calls Lost, so the
		// host's loss and retirement can be read first. The start stays queued,
		// so its loss line precedes the lines of its retry. A later start that
		// returned ends the wait: no report came and no loss line is written.
		return false
	}
	if attempt.lost && attempt.trigger != "" {
		l.series++
		l.printf("connection lost (reason=%s, generation=%d); %s", attempt.trigger, attempt.generation, recoverySchedule(attempt.policy))
		if !l.awaiting {
			l.attempts, l.reason = 0, attempt.trigger
		}
		if attempt.admitted && !attempt.earlyLoss && l.lifecycle.admitted == attempt.generation {
			// The watcher may hold a RUNNING status that was read before this
			// page: the loss ends the generation, so no RUNNING line follows it.
			l.lifecycle.admitted, l.lifecycle.recovered = 0, ""
		}
		l.starts = 0
		attempt.lost = false
	}
	return attempt.retired || next != nil
}

// awaitsLossReport reports a loss that the host recorded for a started
// generation and that the driver has not reported.
func (l *recoveryLines) awaitsLossReport(attempt *recoveryAttempt) bool {
	return !l.closing && attempt.lost && attempt.trigger == "" && attempt.generation != 0
}

// declaredLossUnreported reports that the oldest queued start awaits the report
// of a failure that its driver declared. A driver that declared none delays no
// line.
func (l *recoveryLines) declaredLossUnreported() bool {
	if len(l.queue) == 0 {
		return false
	}
	attempt := l.queue[0]
	return l.awaitsLossReport(attempt) && attempt.declared != nil && attempt.declared.Load()
}

func (l *recoveryLines) renderStartFailure(attempt, next *recoveryAttempt, status life.Status) bool {
	start, failure := attempt.start, attempt.failure
	sameLifetime := status.Epoch == start.Epoch && status.Generation == start.HostGeneration
	settled := next != nil || status.ObservedState == life.ObservedStopped ||
		(sameLifetime && status.ObservedState == life.ObservedFailed)
	if !attempt.retryScheduled && !failure.rejected && !settled {
		return false
	}
	l.starts++
	l.series++
	if attempt.retryScheduled {
		l.lifecycle.noteRetry(start.Epoch)
		l.printf("start attempt %d failed (%s); %s", l.starts, failure.fields(), recoverySchedule(attempt.policy))
		l.reason = "retry_after_" + failure.category
	} else {
		l.printf("start attempt %d failed (%s)", l.starts, failure.fields())
	}
	return true
}

func (l *recoveryLines) resetSeries() {
	l.attempts, l.reason, l.awaiting = 0, "", false
}

func (l *recoveryLines) printf(format string, args ...any) {
	l.output = append(l.output, l.prefix+": "+fmt.Sprintf(format, args...))
}

func recoveryPhase(attempt, budget int) string {
	if attempt <= budget {
		return "fast"
	}
	return "persistent"
}

func recoverySchedule(policy driver.RetryPolicy) string {
	if policy.Persistent.Enabled {
		return fmt.Sprintf("recovery continues while desired RUNNING (%d fast attempts, then backoff from %s doubling to %s)", policy.Budget, policy.Persistent.InitialDelay, policy.Persistent.MaxDelay)
	}
	return fmt.Sprintf("bounded recovery scheduled (at most %d attempts)", policy.Budget)
}

const recoveryErrorTextLimit = 160

var recoveryEndpointLike = regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://\S*|\S+@\S+|\[[0-9a-f:.%]*\](:[0-9]+)?|\b[0-9]{1,3}(\.[0-9]{1,3}){3}(:[0-9]+)?\b|\b[a-z0-9-]+(\.[a-z0-9-]+)*:[0-9]{1,5}\b`)

func recoveryErrorText(cause string) string {
	text := strings.Join(strings.Fields(recoveryEndpointLike.ReplaceAllString(cause, "<redacted>")), " ")
	if len(text) > recoveryErrorTextLimit {
		text = text[:recoveryErrorTextLimit]
	}
	return text
}

func recoveryHandshakeSuffix(handshake string) string {
	if handshake == "" {
		return ""
	}
	return ", handshake=(" + handshake + ")"
}

func (f *recoveryFailure) fields() string {
	return fmt.Sprintf("class=%s, error=%q%s", f.category, recoveryErrorText(f.cause), recoveryHandshakeSuffix(f.handshake))
}
