package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

var lifecycleBase = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

func lifecycleFixture() (*recoveryLines, *driverInstanceView, *[]string) {
	lines, view, output := newRecoveryLinesFixture()
	lines.now = func() time.Time { return lifecycleBase }
	return lines, view, output
}

func lifecycleBackoff(next int, due time.Duration) life.Status {
	return life.Status{
		DesiredState: life.DesiredRunning, ObservedState: life.ObservedBackoff, Reason: life.ReasonRetryScheduled,
		Epoch: "one", NextAttempt: next, NextAttemptUTC: lifecycleBase.Add(due),
	}
}

func lifecycleRunning() life.Status {
	return life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedRunning, Reason: life.ReasonNone, Epoch: "one"}
}

// lifecycleLostGeneration runs a first generation that was admitted and then
// lost, and leaves the retry scheduled.
func lifecycleLostGeneration(lines *recoveryLines) {
	first := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(11)
	lines.Lost("adapter_connection_lost", 11)
	lines.finish(first, false)
	first.admitted, first.lost, first.retired = true, true, true
	lines.refresh(lifecycleBackoff(1, 1500*time.Millisecond))
}

const lifecycleLossLine = "connection lost (reason=adapter_connection_lost, generation=11); " + recoveryFixtureSchedule
const lifecycleFirstBackoff = "lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt=1, next_attempt_at=2026-12-12T10:00:01.500Z, delay=1.5s, phase=fast)"

func countLines(output []string, fragment string) int {
	count := 0
	for _, line := range output {
		if strings.Contains(line, fragment) {
			count++
		}
	}
	return count
}

// The recovered line of a generation precedes the RUNNING line of the same
// generation, whichever of the two the watcher learns first.
func TestLifecycleLinesRecoveredLineBeforeRunning(t *testing.T) {
	lines, view, output := lifecycleFixture()
	lifecycleLostGeneration(lines)

	second := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(22)
	lines.finish(second, false)
	// The host shows RUNNING before the admission reaches the journal.
	lines.refresh(lifecycleRunning())
	for _, line := range *output {
		if strings.Contains(line, "recovered on attempt") || strings.Contains(line, "lifecycle RUNNING") {
			t.Fatalf("logged before the admission of the generation: %q", line)
		}
	}
	second.admitted = true
	lines.refresh(lifecycleRunning())
	lines.refresh(lifecycleRunning())

	requireRecoveryLines(t, view, *output, []string{
		lifecycleLossLine,
		lifecycleFirstBackoff,
		"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
		"recovery attempt 1 reconnected (generation=22); awaiting admission",
		"recovered on attempt 1 (generation=22)",
		"lifecycle RUNNING (generation=22, recovered)",
	})

	// The watcher read RUNNING for the recovered generation before the journal
	// page that holds both its admission and its later loss: the loss is the
	// last line of that generation, now and on every later refresh with the
	// same stale status, and a genuinely later admission still writes its own
	// recovered and RUNNING lines.
	lines, view, output = lifecycleFixture()
	lifecycleLostGeneration(lines)
	second = lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(22)
	lines.finish(second, false)
	second.admitted = true
	lines.Lost("adapter_connection_lost", 22)
	second.lost, second.retired = true, true
	lines.refresh(lifecycleRunning())
	lines.refresh(lifecycleRunning())
	wantLost := []string{
		lifecycleLossLine,
		lifecycleFirstBackoff,
		"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
		"recovery attempt 1 reconnected (generation=22); awaiting admission",
		"recovered on attempt 1 (generation=22)",
		"connection lost (reason=adapter_connection_lost, generation=22); " + recoveryFixtureSchedule,
	}
	requireRecoveryLines(t, view, *output, wantLost)

	third := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(33)
	lines.finish(third, false)
	third.admitted = true
	lines.refresh(lifecycleRunning())
	lines.refresh(lifecycleRunning())
	requireRecoveryLines(t, view, *output, append(wantLost,
		"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
		"recovery attempt 1 reconnected (generation=33); awaiting admission",
		"recovered on attempt 1 (generation=33)",
		"lifecycle RUNNING (generation=33, recovered)",
	))

	// One read consumes the recovered generation's loss while the host still
	// serves the older BACKOFF, and a later read holds its retirement with a
	// delayed RUNNING: the lost generation stays lost whether or not another read
	// comes between, no RUNNING line follows the loss, and a genuinely later
	// admission still writes its own recovered and RUNNING lines.
	for _, refreshBetween := range []bool{false, true} {
		t.Run(fmt.Sprintf("loss and retirement on separate reads, refresh between %t", refreshBetween), func(t *testing.T) {
			lines, view, output := lifecycleFixture()
			lifecycleLostGeneration(lines)
			second := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
			lines.Started(22)
			lines.finish(second, false)
			second.admitted = true
			lines.Lost("adapter_connection_lost", 22)
			second.lost = true
			lines.refresh(lifecycleBackoff(1, 1500*time.Millisecond))
			if refreshBetween {
				lines.refresh(lifecycleBackoff(1, 1500*time.Millisecond))
			}
			second.retired = true
			lines.refresh(lifecycleRunning())
			lines.refresh(lifecycleRunning())
			wantLost := []string{
				lifecycleLossLine,
				lifecycleFirstBackoff,
				"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
				"recovery attempt 1 reconnected (generation=22); awaiting admission",
				"recovered on attempt 1 (generation=22)",
				"connection lost (reason=adapter_connection_lost, generation=22); " + recoveryFixtureSchedule,
			}
			requireRecoveryLines(t, view, *output, wantLost)

			third := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
			lines.Started(33)
			lines.finish(third, false)
			third.admitted = true
			lines.refresh(lifecycleRunning())
			lines.refresh(lifecycleRunning())
			requireRecoveryLines(t, view, *output, append(wantLost,
				"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
				"recovery attempt 1 reconnected (generation=33); awaiting admission",
				"recovered on attempt 1 (generation=33)",
				"lifecycle RUNNING (generation=33, recovered)",
			))
		})
	}
}

// A loss replayed when the generation is bound is not a recovery: its
// recovered line is withheld, the series goes on, and the RUNNING line of the
// generation is still written.
func TestLifecycleLinesReplayedLossIsNotRecovery(t *testing.T) {
	lines, _, output := lifecycleFixture()
	lifecycleLostGeneration(lines)

	second := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(22)
	lines.Lost("adapter_connection_lost", 22)
	lines.finish(second, false)
	second.admitted, second.lost = true, true
	lines.refresh(lifecycleRunning())

	text := strings.Join(*output, "\n")
	if strings.Contains(text, "recovered on attempt") {
		t.Fatalf("replayed loss reported as recovery:\n%s", text)
	}
	if !lines.awaiting || lines.attempts != 1 {
		t.Fatalf("the series was reset: awaiting=%t attempts=%d\n%s", lines.awaiting, lines.attempts, text)
	}
	if got := countLines(*output, "lifecycle RUNNING (generation=22, recovered)"); got != 1 {
		t.Fatalf("RUNNING line written %d times; want once\n%s", got, text)
	}
}

// The first RUNNING of an epoch whose opening start failed into a scheduled
// retry is the recovered RUNNING, even when the watch never showed the
// BACKOFF. An epoch that opened RUNNING writes none.
func TestLifecycleLinesFirstRunningOfARecoveringBootIsRecovered(t *testing.T) {
	for _, tc := range []struct {
		name       string
		recovering bool
		want       int
	}{
		{"opened in recovery", true, 1},
		{"opened running", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lines, _, output := lifecycleFixture()
			var generation life.DriverGeneration
			if tc.recovering {
				failed := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
				lines.Failed("dial_refused", "connect: connection refused", "", false)
				lines.finish(failed, false)
				failed.retryScheduled = true
				lines.refresh(life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedStarting, Epoch: "one", Generation: generation})
			}
			next := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
			lines.Started(33)
			lines.finish(next, false)
			next.admitted = true
			lines.refresh(lifecycleRunning())
			lines.refresh(lifecycleRunning())
			if got := countLines(*output, "lifecycle RUNNING (generation=33, recovered)"); got != tc.want {
				t.Fatalf("RUNNING lines = %d; want %d; lines:\n%s", got, tc.want, strings.Join(*output, "\n"))
			}
		})
	}
}

func TestLifecycleLinesBackoffDelayAndPhaseFollowTheHostClock(t *testing.T) {
	lines, view, output := lifecycleFixture()
	lines.lifecycle.budget = 5
	lines.refresh(lifecycleBackoff(5, 1500*time.Millisecond))
	lines.refresh(lifecycleBackoff(6, 2*time.Second+400*time.Microsecond))
	// A due time already past the clock never prints a negative delay.
	lines.refresh(lifecycleBackoff(7, -time.Second))
	lines.refresh(lifecycleBackoff(7, -time.Second))
	short := lifecycleBackoff(0, 0)
	short.NextAttemptUTC = time.Time{}
	lines.refresh(short)
	requireRecoveryLines(t, view, *output, []string{
		"lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt=5, next_attempt_at=2026-12-12T10:00:01.500Z, delay=1.5s, phase=fast)",
		"lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt=6, next_attempt_at=2026-12-12T10:00:02.000Z, delay=2s, phase=persistent)",
		"lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt=7, next_attempt_at=2026-12-12T09:59:59.000Z, delay=0s, phase=persistent)",
		"lifecycle BACKOFF (reason=RETRY_SCHEDULED)",
	})
}

func TestLifecycleLinesDegradedAndFailedAfterAnEngagedEpoch(t *testing.T) {
	lines, view, output := lifecycleFixture()
	lines.refresh(lifecycleRunning())
	degraded := lifecycleRunning()
	degraded.ObservedState, degraded.Reason = life.ObservedDegraded, "SAMPLE_REASON"
	lines.refresh(degraded)
	failed := lifecycleRunning()
	failed.ObservedState, failed.Reason, failed.SafetyQuarantined = life.ObservedFailed, "CLOSE_UNCONFIRMED", true
	lines.refresh(failed)
	requireRecoveryLines(t, view, *output, []string{
		"lifecycle DEGRADED (reason=SAMPLE_REASON)",
		"lifecycle FAILED (reason=CLOSE_UNCONFIRMED, safety_quarantined=true); retrying cannot heal this condition, automatic recovery ended, request helianthus_runtime_restart once it is corrected",
	})
}

// An epoch that opened RUNNING ran: a direct transition to FAILED, with no
// BACKOFF or DEGRADED between, still writes the failure and the restart request.
func TestLifecycleLinesRunningThenFailedDirectlyWritesTheFailedLine(t *testing.T) {
	lines, view, output := lifecycleFixture()
	lines.refresh(lifecycleRunning())
	failed := lifecycleRunning()
	failed.ObservedState, failed.Reason, failed.SafetyQuarantined = life.ObservedFailed, "CLOSE_UNCONFIRMED", true
	lines.refresh(failed)
	lines.refresh(failed)
	requireRecoveryLines(t, view, *output, []string{
		"lifecycle FAILED (reason=CLOSE_UNCONFIRMED, safety_quarantined=true); retrying cannot heal this condition, automatic recovery ended, request helianthus_runtime_restart once it is corrected",
	})
}

// A recovery whose intermediate states the watch coalesced leaves the status
// RUNNING/NONE as before the loss; the replacement still gets its RUNNING line
// after its recovered line.
func TestLifecycleLinesCoalescedRecoveryWritesRunningAfterRecovered(t *testing.T) {
	lines, view, output := lifecycleFixture()
	lines.refresh(lifecycleRunning())
	first := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(11)
	lines.finish(first, false)
	first.admitted = true
	lines.refresh(lifecycleRunning())
	lines.Lost("adapter_connection_lost", 11)
	first.lost, first.retired = true, true
	second := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(22)
	lines.finish(second, false)
	second.admitted = true
	lines.refresh(lifecycleRunning())
	lines.refresh(lifecycleRunning())
	requireRecoveryLines(t, view, *output, []string{
		lifecycleLossLine,
		"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
		"recovery attempt 1 reconnected (generation=22); awaiting admission",
		"recovered on attempt 1 (generation=22)",
		"lifecycle RUNNING (generation=22, recovered)",
	})
}

// After the admission journal overran, nothing establishes which generation the
// replacement is: the RUNNING line is not written with an older one.
func TestLifecycleLinesGapAfterBackoffWritesNoRunningWithoutAdmission(t *testing.T) {
	lines, view, output := lifecycleFixture()
	lifecycleLostGeneration(lines)
	lines.mu.Lock()
	lines.renderPage(life.AdmissionPage{Gap: true}, lifecycleBackoff(1, 1500*time.Millisecond))
	lines.mu.Unlock()
	lines.refresh(lifecycleRunning())
	requireRecoveryLines(t, view, *output, []string{lifecycleLossLine, lifecycleFirstBackoff})
}

// An opening start that the host refused for good never ran in its epoch, so
// it has no lifecycle line: the start attempt line names it.
func TestLifecycleLinesOpeningFailureWithoutRetryWritesNoFailedLine(t *testing.T) {
	lines, view, output := lifecycleFixture()
	attempt := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Failed("config_rejected", "invalid syntax", "", true)
	lines.finish(attempt, false)
	lines.refresh(life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedFailed, Reason: life.ReasonConfigInvalid, Epoch: "one"})
	requireRecoveryLines(t, view, *output, []string{`start attempt 1 failed (class=config_rejected, error="invalid syntax")`})
}

// A new epoch starts the transitions afresh.
func TestLifecycleLinesNewEpochOpensRunningSilently(t *testing.T) {
	lines, view, output := lifecycleFixture()
	lines.refresh(lifecycleBackoff(1, time.Second))
	opened := lifecycleRunning()
	opened.Epoch = "two"
	lines.refresh(opened)
	requireRecoveryLines(t, view, *output, []string{
		"lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt=1, next_attempt_at=2026-12-12T10:00:01.000Z, delay=1s, phase=persistent)",
	})
}

// unitFixtureFactory registers the hook of the instance it constructed last,
// as the driver's factory does, and scripts the units each instance reports
// from inside its Start.
type unitFixtureFactory struct {
	*recoveryFixtureFactory
	mu     sync.Mutex
	script [][]string
	// during runs inside the Start of the instance of the same index, after
	// its generation began.
	during map[int]func()
	// before names the units that the instance of the same index reports from
	// inside its Start, before it calls Started.
	before [][]string
	// between runs inside the Start of the instance of the same index, after
	// its early units and before it calls Started.
	between map[int]func()
	built   []*unitFixtureInstance
	attach  error
}

func (f *unitFixtureFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	built, err := f.recoveryFixtureFactory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	instance := &unitFixtureInstance{recoveryFixtureInstance: built.(*recoveryFixtureInstance)}
	if len(f.script) > len(f.built) {
		instance.inline = f.script[len(f.built)]
	}
	instance.during = f.during[len(f.built)]
	instance.between = f.between[len(f.built)]
	if len(f.before) > len(f.built) {
		instance.before = f.before[len(f.built)]
	}
	f.built = append(f.built, instance)
	return instance, nil
}

func (f *unitFixtureFactory) AttachStartupUnitFailure(_ driver.InstanceKey, hook func(string, error)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.attach != nil {
		return f.attach
	}
	latest := f.built[len(f.built)-1]
	if latest.hook != nil {
		return errors.New("instance already has a startup unit failure hook")
	}
	latest.hook = hook
	return nil
}

type unitFixtureInstance struct {
	*recoveryFixtureInstance
	hook    func(string, error)
	inline  []string
	before  []string
	between func()
	during  func()
}

// Start reports the scripted units after the embedded start, as the driver
// does for a unit that fails while its start returns.
func (i *unitFixtureInstance) Start(ctx context.Context, session driver.Session) error {
	for _, name := range i.before {
		i.hook(name, errors.New("synthetic "+name))
	}
	if i.between != nil {
		i.between()
	}
	err := i.recoveryFixtureInstance.Start(ctx, session)
	for _, name := range i.inline {
		i.hook(name, errors.New("synthetic "+name))
	}
	if i.during != nil {
		i.during()
	}
	return err
}

// late reports a unit from work the start joined.
func (i *unitFixtureInstance) late(name string) {
	i.hook(name, errors.New("synthetic "+name))
}

func startUnitFixtureHost(t *testing.T, lines *recoveryLines, script [][]string, during map[int]func(), steps ...recoveryFixtureStep) (context.Context, *host.Site, *unitFixtureFactory, []*recoveryFixtureInstance) {
	t.Helper()
	return startUnitFixtureHostWith(t, lines, func(f *unitFixtureFactory) { f.script, f.during = script, during }, steps...)
}

func startUnitFixtureHostWith(t *testing.T, lines *recoveryLines, configure func(*unitFixtureFactory), steps ...recoveryFixtureStep) (context.Context, *host.Site, *unitFixtureFactory, []*recoveryFixtureInstance) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	base := &recoveryFixtureFactory{ref: lines.ref, policy: recoveryFixturePolicy(), pending: make(chan *recoveryFixtureInstance, len(steps))}
	factory := &unitFixtureFactory{recoveryFixtureFactory: base}
	configure(factory)
	var fixtures []*recoveryFixtureInstance
	for index, step := range steps {
		instance := &recoveryFixtureInstance{
			lines: lines, generation: (index + 1) * 11, held: step.held, failure: step.failure,
			returned: make(chan struct{}), loss: make(chan struct{}),
		}
		fixtures = append(fixtures, instance)
		base.pending <- instance
	}
	site, err := host.Open(ctx, host.Config{
		StateDir: t.TempDir(), Instances: []host.InstanceConfig{{Kind: lines.ref.Driver, Instance: lines.ref.Instance, Enabled: true}},
	}, recoveryLogFactory{Factory: factory, lines: lines, lent: func(string) bool { return false }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := site.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := site.Start(lines.context(ctx)); err != nil {
		t.Fatal(err)
	}
	return ctx, site, factory, fixtures
}

func (f *unitFixtureFactory) instance(index int) *unitFixtureInstance {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.built[index]
}

func requireOutputLines(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("lines:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func taskFailureLines(output []string) []string {
	var found []string
	for _, line := range output {
		if strings.Contains(line, "generation task failed task=") {
			found = append(found, line)
		}
	}
	return found
}

func unitFailureLine(name string, generation uint64) string {
	return generationTaskFailureLine(name, generation, errors.New("synthetic "+name))
}

// A unit that fails while the start returns, and one that fails afterwards
// from the work the start joined, are printed once each with the generation of
// the start of their own instance, in the order the driver reported them. A
// failure of the replaced instance that arrives after its successor started
// keeps the generation of its own start.
func TestLifecycleLinesFailedUnitsCarryTheirOwnGeneration(t *testing.T) {
	lines, _, output := lifecycleFixture()
	var factory *unitFixtureFactory
	// The replaced instance's joined work reports while its successor starts.
	during := map[int]func(){1: func() { factory.instance(0).late("unit-during-successor-start") }}
	ctx, site, f, instances := startUnitFixtureHost(t, lines, [][]string{{"unit-a"}, {"unit-b"}}, during, recoveryFixtureStep{}, recoveryFixtureStep{})
	factory = f
	waitRecoveryFixtureAdmission(t, ctx, instances[0])
	running := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	lines.refresh(running)
	requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-a", 11)})

	instances[0].lose()
	waitRecoveryFixtureAdmission(t, ctx, instances[1])
	latest := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	factory.instance(0).late("unit-late-first")
	factory.instance(1).late("unit-late-second")
	lines.refresh(latest)
	requireOutputLines(t, taskFailureLines(*output), []string{
		unitFailureLine("unit-a", 11),
		unitFailureLine("unit-b", 22),
		unitFailureLine("unit-during-successor-start", 11),
		unitFailureLine("unit-late-first", 11),
		unitFailureLine("unit-late-second", 22),
	})
	// Each line is written once, however often the status is read again.
	lines.refresh(latest)
	if got := len(taskFailureLines(*output)); got != 5 {
		t.Fatalf("task failure lines = %d; want 5\n%s", got, strings.Join(*output, "\n"))
	}
}

// The failed unit of a start that did not succeed has no native generation:
// no task line names one, and the start attempt line carries the failure.
func TestLifecycleLinesFailedUnitOfAFailedStartWritesNoTaskLine(t *testing.T) {
	lines, view, output := lifecycleFixture()
	ctx, site, factory, instances := startUnitFixtureHost(t, lines, [][]string{{"unit-x"}, nil}, nil,
		recoveryFixtureStep{failure: recoveryFixtureRetryableFailure{}}, recoveryFixtureStep{})
	waitRecoveryFixtureAdmission(t, ctx, instances[1])
	latest := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	factory.instance(0).late("unit-y")
	lines.refresh(latest)
	if got := taskFailureLines(*output); len(got) != 0 {
		t.Fatalf("task lines for a failed start: %q", got)
	}
	requireRecoveryLines(t, view, filterPrefixed(*output, view), []string{
		recoveryFixtureBootFailure + "; " + recoveryFixtureSchedule,
		"recovery attempt 1 (reason=retry_after_dial_refused, phase=fast)",
		"recovery attempt 1 reconnected (generation=22); awaiting admission",
		"recovered on attempt 1 (generation=22)",
		"lifecycle RUNNING (generation=22, recovered)",
	})
}

// The driver may report a unit before it calls Started. When that start
// succeeds and is admitted, the failure is written once with the native
// generation the start then received.
func TestLifecycleLinesFailedUnitReportedBeforeStartedIsWrittenWithItsGeneration(t *testing.T) {
	lines, _, output := lifecycleFixture()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	base := &recoveryFixtureFactory{ref: lines.ref, policy: recoveryFixturePolicy(), pending: make(chan *recoveryFixtureInstance, 1)}
	fixture := &recoveryFixtureInstance{lines: lines, generation: 11, returned: make(chan struct{}), loss: make(chan struct{})}
	base.pending <- fixture
	factory := &unitFixtureFactory{recoveryFixtureFactory: base, before: [][]string{{"unit-early"}}}
	site, err := host.Open(ctx, host.Config{
		StateDir: t.TempDir(), Instances: []host.InstanceConfig{{Kind: lines.ref.Driver, Instance: lines.ref.Instance, Enabled: true}},
	}, recoveryLogFactory{Factory: factory, lines: lines, lent: func(string) bool { return false }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := site.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := site.Start(lines.context(ctx)); err != nil {
		t.Fatal(err)
	}
	waitRecoveryFixtureAdmission(t, ctx, fixture)
	running := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	lines.refresh(running)
	lines.refresh(running)
	requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-early", 11)})
}

// An admitted generation that is lost into a safety quarantine before the
// watcher's first read still ran: the loss line is followed by the FAILED line
// and the restart request.
func TestLifecycleLinesFirstReadAfterAdmissionAndQuarantineWritesFailedLine(t *testing.T) {
	lines, view, output := lifecycleFixture()
	first := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(11)
	lines.Lost("adapter_connection_lost", 11)
	lines.finish(first, false)
	first.admitted, first.lost, first.retired = true, true, true
	failed := lifecycleRunning()
	failed.ObservedState, failed.Reason, failed.SafetyQuarantined = life.ObservedFailed, "CLOSE_UNCONFIRMED", true
	lines.refresh(failed)
	lines.refresh(failed)
	requireRecoveryLines(t, view, *output, []string{
		lifecycleLossLine,
		"lifecycle FAILED (reason=CLOSE_UNCONFIRMED, safety_quarantined=true); retrying cannot heal this condition, automatic recovery ended, request helianthus_runtime_restart once it is corrected",
	})
}

func filterPrefixed(output []string, view *driverInstanceView) []string {
	prefix := string(view.ID()) + ": "
	var kept []string
	for _, line := range output {
		if strings.HasPrefix(line, prefix) && !strings.Contains(line, "lifecycle BACKOFF") {
			kept = append(kept, line)
		}
	}
	return kept
}

// A hook the driver refuses fails the construction, so no line is lost
// silently.
func TestLifecycleLinesRefusedHookFailsTheConstruction(t *testing.T) {
	lines, _, _ := lifecycleFixture()
	base := &recoveryFixtureFactory{ref: lines.ref, policy: recoveryFixturePolicy(), pending: make(chan *recoveryFixtureInstance, 1)}
	base.pending <- &recoveryFixtureInstance{lines: lines, returned: make(chan struct{}), loss: make(chan struct{})}
	refusing := &unitFixtureFactory{recoveryFixtureFactory: base, attach: errors.New("already attempted to start")}
	wrapped := recoveryLogFactory{Factory: refusing, lines: lines, lent: func(string) bool { return false }}
	_, err := wrapped.Construct(context.Background(), driver.InstancePlan{Driver: lines.ref.Driver, Instance: lines.ref.Instance, RetryPolicy: recoveryFixturePolicy()})
	if err == nil || !strings.Contains(err.Error(), "already attempted to start") {
		t.Fatalf("construction = %v; want the refusal", err)
	}
}

// A unit that the driver reports while the watcher writes its output, just
// before the watcher's context ends, is still written once with the native
// generation of the instance that reported it. The select of the watcher
// chooses at random between a ready wake and a ready cancellation, so the
// scenario repeats.
func TestLifecycleLinesFailedUnitQueuedBeforeShutdownIsWritten(t *testing.T) {
	for round := 0; round < 30; round++ {
		t.Run(fmt.Sprintf("round%d", round), func(t *testing.T) {
			lines, _, _ := lifecycleFixture()
			var (
				mu      sync.Mutex
				output  []string
				factory *unitFixtureFactory
				calls   int
			)
			watchCtx, stop := context.WithCancel(context.Background())
			lines.logf = func(format string, args ...any) {
				mu.Lock()
				output = append(output, fmt.Sprintf(format, args...))
				calls++
				call := calls
				mu.Unlock()
				switch call {
				case 1:
					// The watcher is inside its output: the driver reports a
					// unit, then the gateway shuts down.
					factory.instance(0).late("unit-b")
					stop()
				case 2:
					// The watcher is inside its final output: the unit comes
					// from the start-up work that the host's close joins.
					factory.instance(0).late("unit-c")
				}
			}
			ctx, site, f, instances := startUnitFixtureHost(t, lines, [][]string{{"unit-a"}}, nil, recoveryFixtureStep{})
			factory = f
			waitRecoveryFixtureAdmission(t, ctx, instances[0])
			waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
			done := make(chan struct{})
			go func() {
				defer close(done)
				lines.follow(watchCtx, site)
			}()
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			stop()
			// The shutdown writes what the watcher's last read missed, once.
			lines.drain()
			lines.drain()
			mu.Lock()
			got := taskFailureLines(output)
			mu.Unlock()
			want := []string{unitFailureLine("unit-a", 11), unitFailureLine("unit-b", 11), unitFailureLine("unit-c", 11)}
			if !slices.Equal(got, want) {
				t.Fatalf("task lines:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

func indexOfLine(output []string, fragment string) int {
	for index, line := range output {
		if strings.Contains(line, fragment) {
			return index
		}
	}
	return -1
}

// A retry that finished and reported a failed unit is not settled by the
// BACKOFF read that preceded it: the unit's line waits for the admission, so
// it follows the recovered line and the RUNNING line of its generation.
func TestLifecycleLinesFailedUnitWaitsForAdmissionDespiteStaleBackoff(t *testing.T) {
	lines, _, output := lifecycleFixture()
	lifecycleLostGeneration(lines)
	second := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(22)
	lines.unitFailed(&recoveryLogInstance{lines: lines, attempt: second}, "unit-q", errors.New("synthetic unit-q"))
	lines.finish(second, false)
	// The host still shows the BACKOFF that preceded the retry.
	lines.refresh(lifecycleBackoff(1, 1500*time.Millisecond))
	if got := taskFailureLines(*output); len(got) != 0 {
		t.Fatalf("failed unit written before the admission: %q\n%s", got, strings.Join(*output, "\n"))
	}
	second.admitted = true
	lines.refresh(lifecycleRunning())
	lines.refresh(lifecycleRunning())
	requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-q", 22)})
	recovered := indexOfLine(*output, "recovered on attempt 1 (generation=22)")
	running := indexOfLine(*output, "lifecycle RUNNING (generation=22, recovered)")
	task := indexOfLine(*output, "generation task failed task=unit-q")
	if recovered < 0 || running < recovered || task < running {
		t.Fatalf("order recovered=%d running=%d task=%d\n%s", recovered, running, task, strings.Join(*output, "\n"))
	}
}

// A start that finishes after the watcher's last read, and reports a failed
// unit, is rendered by the drain that follows the host's close: its unit line
// is written once.
func TestLifecycleLinesDrainWritesTheFailedUnitOfAStartTheWatcherNeverRendered(t *testing.T) {
	lines, _, output := lifecycleFixture()
	attempt := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(11)
	lines.unitFailed(&recoveryLogInstance{lines: lines, attempt: attempt}, "unit-z", errors.New("synthetic unit-z"))
	lines.finish(attempt, false)
	attempt.admitted = true
	lines.drain()
	lines.drain()
	requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-z", 11)})
}

// A BACKOFF status read before the journal page, while the page already holds
// the retry that the BACKOFF scheduled, is written before that retry's lines.
func TestLifecycleLinesStaleBackoffPrecedesTheAttemptItScheduled(t *testing.T) {
	lines, view, output := lifecycleFixture()
	first := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(11)
	lines.Lost("adapter_connection_lost", 11)
	lines.finish(first, false)
	first.admitted, first.lost, first.retired = true, true, true
	second := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(22)
	lines.finish(second, false)
	second.admitted = true
	// The retained snapshot is the scheduled BACKOFF; the journal already holds
	// the admission of its replacement.
	lines.refresh(lifecycleBackoff(1, 1500*time.Millisecond))
	lines.refresh(lifecycleRunning())
	requireRecoveryLines(t, view, *output, []string{
		lifecycleLossLine,
		lifecycleFirstBackoff,
		"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
		"recovery attempt 1 reconnected (generation=22); awaiting admission",
		"recovered on attempt 1 (generation=22)",
		"lifecycle RUNNING (generation=22, recovered)",
	})
}

// The BACKOFF of a later series is not moved before the attempts of an earlier
// series that the same page holds.
func TestLifecycleLinesBackoffStaysAfterTheLossOfItsOwnSeries(t *testing.T) {
	lines, _, output := lifecycleFixture()
	first := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(11)
	lines.Lost("adapter_connection_lost", 11)
	lines.finish(first, false)
	first.admitted, first.lost, first.retired = true, true, true
	second := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(22)
	lines.Lost("adapter_connection_lost", 22)
	lines.finish(second, false)
	second.admitted, second.lost, second.retired = true, true, true
	lines.refresh(lifecycleBackoff(1, 1500*time.Millisecond))
	got := *output
	backoff := indexOfLine(got, "lifecycle BACKOFF")
	attempt := indexOfLine(got, "recovery attempt 1 (")
	lastLoss := -1
	for index, line := range got {
		if strings.Contains(line, "connection lost (reason=adapter_connection_lost, generation=22)") {
			lastLoss = index
		}
	}
	if backoff < 0 || attempt < 0 || lastLoss < 0 || backoff < lastLoss {
		t.Fatalf("backoff=%d attempt=%d lastLoss=%d\n%s", backoff, attempt, lastLoss, strings.Join(got, "\n"))
	}
}

// A start the host refused leaves no watcher: the shutdown still writes the
// unit that an instance reported.
func TestLifecycleLinesCloseOutWritesUnitsWithoutAWatcher(t *testing.T) {
	lines, _, output := lifecycleFixture()
	attempt := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(11)
	lines.unitFailed(&recoveryLogInstance{lines: lines, attempt: attempt}, "unit-y", errors.New("synthetic unit-y"))
	lines.finish(attempt, false)
	attempt.admitted = true
	lines.closeOut(nil)
	lines.closeOut(nil)
	requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-y", 11)})

	// With a watcher, the close-out waits for it.
	lines, _, output = lifecycleFixture()
	attempt = lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 1}, recoveryFixturePolicy())
	lines.Started(11)
	lines.unitFailed(&recoveryLogInstance{lines: lines, attempt: attempt}, "unit-w", errors.New("synthetic unit-w"))
	lines.finish(attempt, false)
	attempt.admitted = true
	followed := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		lines.closeOut(followed)
	}()
	select {
	case <-done:
		t.Fatal("close-out did not wait for the watcher")
	case <-time.After(50 * time.Millisecond):
	}
	close(followed)
	<-done
	requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-w", 11)})
}

// waitLifecycleBackoff returns the first host status that shows the BACKOFF
// of the given retry ordinal.
func waitLifecycleBackoff(t *testing.T, ctx context.Context, site *host.Site, ref life.Ref, next int) life.Status {
	t.Helper()
	for {
		status, changed, err := site.Watch(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == life.ObservedBackoff && status.NextAttempt == next {
			return status
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for the BACKOFF of attempt %d, last state %s: %v", next, status.ObservedState, ctx.Err())
		case <-changed:
		}
	}
}

// lifecycleTwoLossSchedules runs one host lifetime with two losses: the first
// loss commits retry 1, whose start fails and commits retry 2, and the retry
// after that is admitted and lost, committing retry 1 again. Build the three
// retained BACKOFF samples from committed schedules, which survive coalesced
// status reads.
func lifecycleTwoLossSchedules(t *testing.T) (lines *recoveryLines, view *driverInstanceView, output *[]string, first, stale, fresh life.Status) {
	t.Helper()
	lines, view, output = newRecoveryLinesFixture()
	policy := recoveryFixturePolicy()
	policy.InitialDelay, policy.MaxDelay = 300*time.Millisecond, 300*time.Millisecond
	release := make(chan struct{})
	ctx, site, instances := startRecoveryFixtureHost(t, lines, policy,
		recoveryFixtureStep{}, recoveryFixtureStep{failure: recoveryFixtureRetryableFailure{}}, recoveryFixtureStep{}, recoveryFixtureStep{construct: release})
	t.Cleanup(func() { close(release) })
	firstStart := waitRecoveryFixtureAdmission(t, ctx, instances[0])
	instances[0].lose()
	recovered := waitRecoveryFixtureAdmission(t, ctx, instances[2])
	// Deliberately observe RUNNING before reading any schedules. Both earlier
	// BACKOFF statuses have already been superseded in the host's watch.
	running := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	instances[2].lose()

	var schedules []life.AdmissionEvent
	var cursor uint64
	for len(schedules) < 3 {
		page := lines.journal.Read(cursor)
		if page.Gap {
			t.Fatal("lost committed retry schedules from the fixture journal")
		}
		cursor = page.Next
		for _, event := range page.Events {
			if event.Kind == life.NativeRetryScheduled && event.Start.InstanceID == lines.ref.ID() {
				schedules = append(schedules, event)
			}
		}
		if len(schedules) >= 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for three committed retry schedules, got %d: %v", len(schedules), ctx.Err())
		case <-page.Changed:
		}
	}
	if len(schedules) != 3 || schedules[0].Start != firstStart || schedules[2].Start != recovered {
		t.Fatalf("unexpected schedule origins: %+v", schedules)
	}
	for i, ordinal := range []int{1, 2, 1} {
		schedule := schedules[i]
		if schedule.NextAttempt != ordinal || schedule.NextAttemptUTC.IsZero() || schedule.Start.Epoch != running.Epoch {
			t.Fatalf("schedule %d does not identify retry %d in epoch %q: %+v", i, ordinal, running.Epoch, schedule)
		}
	}
	backoff := func(schedule life.AdmissionEvent) life.Status {
		return life.Status{
			DesiredState: running.DesiredState, ObservedState: life.ObservedBackoff, Reason: life.ReasonRetryScheduled,
			Epoch: schedule.Start.Epoch, Generation: schedule.Start.HostGeneration,
			NextAttempt: schedule.NextAttempt, NextAttemptUTC: schedule.NextAttemptUTC,
		}
	}
	first, stale, fresh = backoff(schedules[0]), backoff(schedules[1]), backoff(schedules[2])
	if stale.NextAttemptUTC.Equal(fresh.NextAttemptUTC) || first.NextAttemptUTC.Equal(fresh.NextAttemptUTC) || first.NextAttemptUTC.Equal(stale.NextAttemptUTC) {
		t.Fatalf("schedules share a deadline: first=%s stale=%s fresh=%s", first.NextAttemptUTC, stale.NextAttemptUTC, fresh.NextAttemptUTC)
	}
	return lines, view, output, first, stale, fresh
}

func lifecycleBackoffLine(status life.Status) string {
	return fmt.Sprintf("lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt=%d, next_attempt_at=%s, delay=100ms, phase=fast)",
		status.NextAttempt, status.NextAttemptUTC.UTC().Format(lifecycleTimeLayout))
}

// A BACKOFF snapshot of the first series that the watcher holds while the
// journal advances through the admission of the retry it scheduled and the
// loss of that retry's generation is written before that retry, and never
// after the loss. The BACKOFF of the loss's own series follows the loss with
// its own deadline, even when the old snapshot is read again.
func TestLifecycleLinesStaleBackoffOfAnEarlierSeriesStaysBeforeItsRetry(t *testing.T) {
	t.Run("retry after a failed start", func(t *testing.T) {
		lines, view, output, _, stale, fresh := lifecycleTwoLossSchedules(t)
		// The journal holds the whole page; the retained snapshot is the older one.
		lines.now = func() time.Time { return stale.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(stale)
		lines.refresh(stale)
		lines.now = func() time.Time { return fresh.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(fresh)
		lines.refresh(fresh)

		requireRecoveryLines(t, view, *output, []string{
			"connection lost (reason=adapter_connection_lost, generation=11); " + recoveryFixtureSchedule,
			"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
			`recovery attempt 1 failed (class=dial_refused, error="connect: connection refused")`,
			lifecycleBackoffLine(stale),
			"recovery attempt 2 (reason=retry_after_dial_refused, phase=fast)",
			"recovery attempt 2 reconnected (generation=33); awaiting admission",
			"recovered on attempt 2 (generation=33)",
			"connection lost (reason=adapter_connection_lost, generation=33); " + recoveryFixtureSchedule,
			lifecycleBackoffLine(fresh),
		})
	})

	// The schedule that the first loss committed is the only status the watcher
	// holds while the journal already shows the retry's failure, the next retry's
	// admission and the second loss: it precedes the retry it scheduled, and the
	// second loss's schedule, which reuses its ordinal 1, follows the second loss.
	t.Run("coalesced schedule of the first loss", func(t *testing.T) {
		lines, view, output, first, _, fresh := lifecycleTwoLossSchedules(t)
		lines.now = func() time.Time { return first.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(first)
		lines.refresh(first)
		lines.now = func() time.Time { return fresh.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(fresh)
		lines.refresh(fresh)

		requireRecoveryLines(t, view, *output, []string{
			"connection lost (reason=adapter_connection_lost, generation=11); " + recoveryFixtureSchedule,
			lifecycleBackoffLine(first),
			"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
			`recovery attempt 1 failed (class=dial_refused, error="connect: connection refused")`,
			"recovery attempt 2 (reason=retry_after_dial_refused, phase=fast)",
			"recovery attempt 2 reconnected (generation=33); awaiting admission",
			"recovered on attempt 2 (generation=33)",
			"connection lost (reason=adapter_connection_lost, generation=33); " + recoveryFixtureSchedule,
			lifecycleBackoffLine(fresh),
		})
	})

	// The journal page already holds the retry that the schedule of the failed
	// start announced, while the host still serves the sample before it. The retry
	// is written with that page and cannot be reordered afterwards: the matching
	// sample that the host publishes on a later read, repeated or after an empty
	// page, is a superseded sample of an executed retry and writes no line, and
	// does not hide the schedule of a later loss that reuses an ordinal.
	t.Run("delayed matching sample after its retry was rendered", func(t *testing.T) {
		lines, view, output, first, stale, fresh := lifecycleTwoLossSchedules(t)
		lines.now = func() time.Time { return first.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(first)
		lines.now = func() time.Time { return stale.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(stale)
		lines.refresh(stale)
		lines.refresh(stale)
		lines.now = func() time.Time { return fresh.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(fresh)
		lines.refresh(fresh)

		requireRecoveryLines(t, view, *output, []string{
			"connection lost (reason=adapter_connection_lost, generation=11); " + recoveryFixtureSchedule,
			lifecycleBackoffLine(first),
			"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
			`recovery attempt 1 failed (class=dial_refused, error="connect: connection refused")`,
			"recovery attempt 2 (reason=retry_after_dial_refused, phase=fast)",
			"recovery attempt 2 reconnected (generation=33); awaiting admission",
			"recovered on attempt 2 (generation=33)",
			"connection lost (reason=adapter_connection_lost, generation=33); " + recoveryFixtureSchedule,
			lifecycleBackoffLine(fresh),
		})
	})

	// The evidence of an executed retry belongs to the journal that holds it: a
	// gap invalidates it, and the same sample is then the only fact left.
	t.Run("a journal gap retires the evidence of an executed retry", func(t *testing.T) {
		lines, _, output, first, stale, _ := lifecycleTwoLossSchedules(t)
		lines.now = func() time.Time { return first.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(first)
		lines.now = func() time.Time { return stale.NextAttemptUTC.Add(-100 * time.Millisecond) }
		lines.refresh(stale)
		if got := countLines(*output, "next_attempt=2"); got != 0 {
			t.Fatalf("superseded sample written %d times before the gap", got)
		}
		forceJournalGap(lines)
		lines.refresh(stale)
		if got := countLines(*output, "next_attempt=2"); got != 1 {
			t.Fatalf("sample after a journal gap written %d times, want 1", got)
		}
	})
}

func (l *recoveryLines) settlePage(events []life.AdmissionEvent, status life.Status) {
	l.mu.Lock()
	_, output := l.settleLocked(life.AdmissionPage{Events: events}, status)
	l.mu.Unlock()
	l.emit(output)
}

// The journal names the retry after the failed attempt was rendered, and the
// old snapshot reaches the read that holds the retry's admission and loss: the
// schedule is still tied to the attempt that followed the failed one.
func TestLifecycleLinesBackoffOfAConsumedFailedAttemptStaysBeforeItsRetry(t *testing.T) {
	lines, view, output := lifecycleFixture()
	start := life.NativeStart{InstanceID: lines.ref.ID(), Epoch: "one", HostGeneration: 1}
	due := lifecycleBase.Add(2 * time.Second)

	// The first generation ran and was lost; the retry that followed failed.
	first := lines.begin(start, recoveryFixturePolicy())
	lines.Started(11)
	lines.Lost("adapter_connection_lost", 11)
	lines.finish(first, false)
	lines.settlePage([]life.AdmissionEvent{
		{Kind: life.NativeAdmitted, Start: start}, {Kind: life.NativeLost, Start: start}, {Kind: life.NativeRetired, Start: start},
	}, lifecycleBackoff(1, 1500*time.Millisecond))
	failed := lines.begin(start, recoveryFixturePolicy())
	lines.Failed("dial_refused", "connect: connection refused", "", false)
	lines.finish(failed, false)
	lines.settlePage(nil, lifecycleBackoff(1, 1500*time.Millisecond))

	// The schedule of the failed attempt arrives on a later read, and so does
	// the retry.
	lines.settlePage([]life.AdmissionEvent{{Kind: life.NativeRetryScheduled, Start: start, NextAttempt: 2, NextAttemptUTC: due}}, lifecycleBackoff(1, 1500*time.Millisecond))
	retry := lines.begin(start, recoveryFixturePolicy())
	lines.Started(22)
	retry.admitted = true
	lines.Lost("adapter_connection_lost", 22)
	lines.finish(retry, false)
	events := []life.AdmissionEvent{
		{Kind: life.NativeAdmitted, Start: start}, {Kind: life.NativeLost, Start: start}, {Kind: life.NativeRetired, Start: start},
	}
	lines.settlePage(events, lifecycleBackoff(2, 2*time.Second))
	lines.settlePage(nil, lifecycleBackoff(2, 2*time.Second))
	lines.settlePage(nil, lifecycleBackoff(1, 3*time.Second))

	requireRecoveryLines(t, view, *output, []string{
		lifecycleLossLine,
		lifecycleFirstBackoff,
		"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
		`recovery attempt 1 failed (class=dial_refused, error="connect: connection refused")`,
		"lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt=2, next_attempt_at=2026-12-12T10:00:02.000Z, delay=2s, phase=fast)",
		"recovery attempt 2 (reason=retry_after_dial_refused, phase=fast)",
		"recovery attempt 2 reconnected (generation=22); awaiting admission",
		"recovered on attempt 2 (generation=22)",
		"connection lost (reason=adapter_connection_lost, generation=22); " + recoveryFixtureSchedule,
		"lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt=1, next_attempt_at=2026-12-12T10:00:03.000Z, delay=3s, phase=fast)",
	})
}

// lifecycleTwoEpochSchedules runs a host through a loss that commits retry 1,
// a restart that begins a new epoch, and a second loss in that epoch that
// commits retry 1 again at another deadline, and returns the BACKOFF status of
// each epoch. With retryRuns the first epoch's retry starts and is admitted
// before the restart; without it the restart cancels that retry.
func lifecycleTwoEpochSchedules(t *testing.T, retryRuns bool) (lines *recoveryLines, view *driverInstanceView, output *[]string, old, fresh life.Status) {
	t.Helper()
	lines, view, output = newRecoveryLinesFixture()
	policy := recoveryFixturePolicy()
	policy.InitialDelay, policy.MaxDelay = time.Second, time.Second
	steps := []recoveryFixtureStep{{}, {}, {}}
	opening, retry := 1, 2
	if retryRuns {
		steps = append(steps, recoveryFixtureStep{})
		opening, retry = 2, 3
	}
	ctx, site, instances := startRecoveryFixtureHost(t, lines, policy, steps...)
	waitRecoveryFixtureAdmission(t, ctx, instances[0])
	instances[0].lose()
	old = waitLifecycleBackoff(t, ctx, site, lines.ref, 1)
	if retryRuns {
		waitRecoveryFixtureAdmission(t, ctx, instances[1])
		waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	}
	current, _, err := site.Watch(lines.ref)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, ctx, site, lines.ref, life.MethodRestart, current.DesiredRevision)
	waitRecoveryFixtureAdmission(t, ctx, instances[opening])
	instances[opening].lose()
	fresh = waitLifecycleBackoff(t, ctx, site, lines.ref, 1)
	waitRecoveryFixtureAdmission(t, ctx, instances[retry])
	if old.Epoch == fresh.Epoch || old.NextAttempt != fresh.NextAttempt || old.NextAttemptUTC.Equal(fresh.NextAttemptUTC) {
		t.Fatalf("epochs do not reuse the ordinal at distinct deadlines: old=%+v fresh=%+v", old, fresh)
	}
	return lines, view, output, old, fresh
}

// The watcher's snapshot is a BACKOFF of the first epoch, or of the second, and
// the journal already holds the second epoch's loss and retry. Each snapshot is
// written once, after the loss that scheduled it and before the retry of its
// own epoch, though both epochs schedule retry 1; a retry of the other epoch is
// never its successor.
func TestLifecycleLinesBackoffOfEitherEpochStaysWithinItsLifetime(t *testing.T) {
	const lost = "connection lost (reason=adapter_connection_lost, generation=%d); " + recoveryFixtureSchedule
	attemptLines := func(generation int) []string {
		return []string{
			"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
			fmt.Sprintf("recovery attempt 1 reconnected (generation=%d); awaiting admission", generation),
			fmt.Sprintf("recovered on attempt 1 (generation=%d)", generation),
		}
	}
	for _, retryRuns := range []bool{false, true} {
		name := "restart cancels the retry"
		first := []string{fmt.Sprintf(lost, 11)}
		second := []string{fmt.Sprintf(lost, 22)}
		secondAttempt := attemptLines(33)
		if retryRuns {
			name = "retry ran before the restart"
			first = append(first, attemptLines(22)...)
			second = []string{fmt.Sprintf(lost, 33)}
			secondAttempt = attemptLines(44)
		}
		t.Run(name, func(t *testing.T) {
			t.Run("snapshot of the first epoch", func(t *testing.T) {
				lines, view, output, old, _ := lifecycleTwoEpochSchedules(t, retryRuns)
				lines.now = func() time.Time { return old.NextAttemptUTC.Add(-100 * time.Millisecond) }
				lines.refresh(old)
				lines.refresh(old)
				want := append([]string{first[0], lifecycleBackoffLine(old)}, first[1:]...)
				want = append(want, second...)
				want = append(want, secondAttempt...)
				requireRecoveryLines(t, view, *output, want)
			})
			t.Run("snapshot of the second epoch", func(t *testing.T) {
				lines, view, output, _, fresh := lifecycleTwoEpochSchedules(t, retryRuns)
				lines.now = func() time.Time { return fresh.NextAttemptUTC.Add(-100 * time.Millisecond) }
				lines.refresh(fresh)
				lines.refresh(fresh)
				want := append([]string{}, first...)
				want = append(want, second...)
				want = append(want, lifecycleBackoffLine(fresh))
				want = append(want, secondAttempt...)
				requireRecoveryLines(t, view, *output, want)
			})
		})
	}
}

// forceJournalGap makes the next read of the journal report a gap, as an
// overrun of its window does, and reads it.
func forceJournalGap(lines *recoveryLines) {
	lines.mu.Lock()
	lines.cursor = ^uint64(0)
	lines.mu.Unlock()
	lines.refresh(life.Status{})
}

// A journal gap discards the decisions it lost, not the driver's own record of
// the start that is still in flight: its generation, its failed units and the
// loss that the driver reports for it stay with that exact start. The gap
// falls between the unit's report and Started, after Started, or after the
// start returned.
func TestLifecycleLinesJournalGapKeepsTheStartInFlight(t *testing.T) {
	gap := func(lines *recoveryLines) func() { return func() { forceJournalGap(lines) } }

	t.Run("gap between the failed unit and Started", func(t *testing.T) {
		lines, _, output := lifecycleFixture()
		ctx, site, _, instances := startUnitFixtureHostWith(t, lines, func(f *unitFixtureFactory) {
			f.before, f.between = [][]string{{"unit-early"}}, map[int]func(){0: gap(lines)}
		}, recoveryFixtureStep{})
		waitRecoveryFixtureStart(t, ctx, instances[0])
		running := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
		lines.refresh(running)
		lines.refresh(running)
		requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-early", 11)})
	})

	t.Run("gap after Started", func(t *testing.T) {
		lines, view, output := lifecycleFixture()
		ctx, site, _, instances := startUnitFixtureHostWith(t, lines, func(f *unitFixtureFactory) {
			f.script, f.during = [][]string{{"unit-a"}}, map[int]func(){0: gap(lines)}
		}, recoveryFixtureStep{}, recoveryFixtureStep{})
		waitRecoveryFixtureStart(t, ctx, instances[0])
		waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
		instances[0].lose()
		waitRecoveryFixtureAdmission(t, ctx, instances[1])
		running := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
		lines.refresh(running)
		lines.refresh(running)
		requireRecoveryLines(t, view, filterPrefixed(*output, view), []string{
			"connection lost (reason=adapter_connection_lost, generation=11); " + recoveryFixtureSchedule,
			"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
			"recovery attempt 1 reconnected (generation=22); awaiting admission",
			"recovered on attempt 1 (generation=22)",
			"lifecycle RUNNING (generation=22, recovered)",
		})
		requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-a", 11)})
	})

	t.Run("gap after the start returned", func(t *testing.T) {
		lines, _, output := lifecycleFixture()
		ctx, site, _, instances := startUnitFixtureHost(t, lines, [][]string{{"unit-a"}}, nil, recoveryFixtureStep{})
		waitRecoveryFixtureAdmission(t, ctx, instances[0])
		running := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
		forceJournalGap(lines)
		lines.refresh(running)
		lines.refresh(running)
		requireOutputLines(t, taskFailureLines(*output), []string{unitFailureLine("unit-a", 11)})
	})

	// The failed start has no generation: its unit is not written, and the
	// replacement that succeeds does not inherit it.
	t.Run("failed start with no generation and a succeeding replacement", func(t *testing.T) {
		lines, view, output := lifecycleFixture()
		ctx, site, _, instances := startUnitFixtureHostWith(t, lines, func(f *unitFixtureFactory) {
			f.before, f.between = [][]string{{"unit-x"}, nil}, map[int]func(){0: gap(lines)}
		}, recoveryFixtureStep{failure: recoveryFixtureRetryableFailure{}}, recoveryFixtureStep{})
		waitRecoveryFixtureAdmission(t, ctx, instances[1])
		running := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
		lines.refresh(running)
		lines.refresh(running)
		if got := taskFailureLines(*output); len(got) != 0 {
			t.Fatalf("task lines for a failed start: %q", got)
		}
		requireRecoveryLines(t, view, filterPrefixed(*output, view), []string{
			recoveryFixtureBootFailure + "; " + recoveryFixtureSchedule,
			"recovery attempt 1 (reason=retry_after_dial_refused, phase=fast)",
			"recovery attempt 1 reconnected (generation=22); awaiting admission",
			"recovered on attempt 1 (generation=22)",
			"lifecycle RUNNING (generation=22, recovered)",
		})
	})
}
