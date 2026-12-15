package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func newRecoveryLinesFixture() (*recoveryLines, *driverInstanceView, *[]string) {
	view := &driverInstanceView{id: "fixture.primary"}
	ref := life.Ref{Driver: "synthetic.recovery", Instance: "receiver"}
	var output []string
	lines := newRecoveryLines(view, ref, func(format string, args ...any) {
		output = append(output, fmt.Sprintf(format, args...))
	})
	return lines, view, &output
}

func (l *recoveryLines) refresh(status life.Status) {
	l.mu.Lock()
	_, output := l.refreshLocked(status)
	l.mu.Unlock()
	l.emit(output)
}

func requireRecoveryLines(t *testing.T, view *driverInstanceView, output, want []string) {
	t.Helper()
	prefix := string(view.ID()) + ": "
	got := make([]string, 0, len(output))
	for _, line := range output {
		fragment, ok := strings.CutPrefix(line, prefix)
		if !ok {
			t.Fatalf("line %q lacks prefix %q", line, prefix)
		}
		got = append(got, fragment)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("lines:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func recoveryFixturePolicy() driver.RetryPolicy {
	return driver.RetryPolicy{
		Budget: 5, InitialDelay: 10 * time.Millisecond, MaxDelay: time.Second, JitterRatio: -1,
		Persistent: driver.PersistentRetry{Enabled: true, InitialDelay: time.Second, MaxDelay: 5 * time.Minute},
	}
}

type recoveryFixtureFactory struct {
	ref     life.Ref
	policy  driver.RetryPolicy
	pending chan *recoveryFixtureInstance
}

func (f *recoveryFixtureFactory) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{f.ref.Driver}}
}

func (f *recoveryFixtureFactory) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	return []driver.InstancePlan{{Driver: f.ref.Driver, Instance: driver.InstanceKey(config.Instance), RetryPolicy: f.policy}}, nil
}

func (f *recoveryFixtureFactory) Construct(ctx context.Context, _ driver.InstancePlan) (driver.Instance, error) {
	select {
	case attempt := <-f.pending:
		if attempt.construct != nil {
			select {
			case <-attempt.construct:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return attempt, nil
	default:
		return nil, errors.New("unexpected synthetic start")
	}
}

type recoveryFixtureInstance struct {
	construct  <-chan struct{}
	lines      *recoveryLines
	generation int
	held       bool
	failure    error
	returned   chan struct{}
	loss       chan struct{}
	tx         driver.PublicationTransaction
}

func (i *recoveryFixtureInstance) Start(ctx context.Context, session driver.Session) error {
	if i.failure != nil {
		i.lines.Failed("dial_refused", "connect: connection refused", "", false)
		return i.failure
	}
	if i.held {
		tx, err := session.Publisher().Begin(ctx)
		if err != nil {
			return err
		}
		i.tx = tx
	}
	i.lines.Started(i.generation)
	return nil
}

func (i *recoveryFixtureInstance) TerminalFailure() <-chan struct{} {
	close(i.returned)
	return i.loss
}

func (i *recoveryFixtureInstance) lose() {
	i.lines.Lost("adapter_connection_lost", i.generation)
	close(i.loss)
}

func (*recoveryFixtureInstance) FenceWithdrawal() {}

func (i *recoveryFixtureInstance) Stop(ctx context.Context) driver.CloseReport {
	if i.tx != nil {
		err := i.tx.Abort(ctx)
		return driver.CloseReport{Confirmed: err == nil, Err: err}
	}
	return driver.CloseReport{Confirmed: true}
}

type recoveryFixtureStep struct {
	construct <-chan struct{}
	held      bool
	failure   error
}

type recoveryFixtureRetryableFailure struct{}

func (recoveryFixtureRetryableFailure) Error() string   { return "connection refused" }
func (recoveryFixtureRetryableFailure) Retryable() bool { return true }

func startRecoveryFixtureHost(t *testing.T, lines *recoveryLines, policy driver.RetryPolicy, steps ...recoveryFixtureStep) (context.Context, *host.Site, []*recoveryFixtureInstance) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	factory := &recoveryFixtureFactory{ref: lines.ref, policy: policy, pending: make(chan *recoveryFixtureInstance, len(steps))}
	var instances []*recoveryFixtureInstance
	for index, step := range steps {
		instance := &recoveryFixtureInstance{
			lines: lines, generation: (index + 1) * 11, held: step.held, failure: step.failure, construct: step.construct,
			returned: make(chan struct{}), loss: make(chan struct{}),
		}
		instances = append(instances, instance)
		factory.pending <- instance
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
	return ctx, site, instances
}

func waitRecoveryFixtureStart(t *testing.T, ctx context.Context, instance *recoveryFixtureInstance) {
	t.Helper()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-instance.returned:
	}
}

func waitRecoveryFixtureAdmission(t *testing.T, ctx context.Context, instance *recoveryFixtureInstance) life.NativeStart {
	t.Helper()
	waitRecoveryFixtureStart(t, ctx, instance)
	lines := instance.lines
	lines.mu.Lock()
	attempt := lines.byGeneration[instance.generation]
	lines.mu.Unlock()
	if attempt == nil {
		t.Fatalf("generation %d has no native start", instance.generation)
	}
	start := attempt.start
	var cursor uint64
	for {
		page := lines.journal.Read(cursor)
		cursor = page.Next
		for _, event := range page.Events {
			if event.Start == start && event.Kind == life.NativeAdmitted {
				return start
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for admission of generation %d: %v", instance.generation, ctx.Err())
		case <-page.Changed:
		}
	}
}

func waitRecoveryFixtureState(t *testing.T, ctx context.Context, site *host.Site, ref life.Ref, state life.ObservedState) life.Status {
	t.Helper()
	for {
		status, changed, err := site.Watch(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == state {
			return status
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s, last state %s: %v", state, status.ObservedState, ctx.Err())
		case <-changed:
		}
	}
}

func requireRecoveryFixtureDecision(t *testing.T, ctx context.Context, site *host.Site, ref life.Ref, method life.Method, revision life.DesiredRevision) {
	t.Helper()
	// STOPPED can be published before the terminal work slot is pruned.
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := site.SetDesired(ctx, ref, method, revision)
		if err == nil {
			return
		}
		var refusal *life.Refusal
		if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy {
			t.Fatalf("%s at desired revision %d: %v", method, revision, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s at desired revision %d: %v (last refusal: %v)", method, revision, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

const recoveryFixtureSchedule = "recovery continues while desired RUNNING (5 fast attempts, then backoff from 1s doubling to 5m0s)"
const recoveryFixtureBootFailure = `start attempt 1 failed (class=dial_refused, error="connect: connection refused")`

func TestRecoveryLinesSeriesSurvivesRefusedAdmission(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	ctx, site, instances := startRecoveryFixtureHost(t, lines, recoveryFixturePolicy(),
		recoveryFixtureStep{}, recoveryFixtureStep{held: true}, recoveryFixtureStep{}, recoveryFixtureStep{})
	first := waitRecoveryFixtureAdmission(t, ctx, instances[0])
	initial := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	instances[0].lose()
	waitRecoveryFixtureStart(t, ctx, instances[1])
	instances[1].lose()
	third := waitRecoveryFixtureAdmission(t, ctx, instances[2])
	instances[2].lose()
	waitRecoveryFixtureAdmission(t, ctx, instances[3])
	latest := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	if initial.Epoch != latest.Epoch || initial.Generation != latest.Generation {
		t.Fatalf("replacement escaped the host lifetime: initial=%+v latest=%+v", initial, latest)
	}

	// No consumer has advanced the journal cursor or processed any host snapshot.
	requireRecoveryDecisionIdentity(t, first, third)
	lines.refresh(latest)
	requireRecoveryLines(t, view, *output, []string{
		"connection lost (reason=adapter_connection_lost, generation=11); " + recoveryFixtureSchedule,
		"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
		"recovery attempt 1 reconnected (generation=22); awaiting admission",
		"connection lost (reason=adapter_connection_lost, generation=22); " + recoveryFixtureSchedule,
		"recovery attempt 2 (reason=retry_after_admission_refused, phase=fast)",
		"recovery attempt 2 reconnected (generation=33); awaiting admission",
		"recovered on attempt 2 (generation=33)",
		"connection lost (reason=adapter_connection_lost, generation=33); " + recoveryFixtureSchedule,
		"recovery attempt 1 (reason=adapter_connection_lost, phase=fast)",
		"recovery attempt 1 reconnected (generation=44); awaiting admission",
		"recovered on attempt 1 (generation=44)",
		"lifecycle RUNNING (generation=44, recovered)",
	})
}

func requireRecoveryDecisionIdentity(t *testing.T, first, replacement life.NativeStart) {
	t.Helper()
	if first == replacement || first.InstanceID != replacement.InstanceID ||
		first.Epoch != replacement.Epoch || first.HostGeneration != replacement.HostGeneration {
		t.Fatalf("fixture starts do not differ only by their native token: %+v and %+v", first, replacement)
	}
	instance, epoch, generation := first, first, first
	instance.InstanceID += ".other"
	epoch.Epoch += ".other"
	generation.HostGeneration++
	for _, changed := range []life.NativeStart{instance, epoch, generation, replacement} {
		attempt := &recoveryAttempt{start: first}
		lines := recoveryLines{byStart: map[life.NativeStart]*recoveryAttempt{first: attempt}}
		lines.recordDecisions([]life.AdmissionEvent{
			{Kind: life.NativeAdmitted, Start: changed},
			{Kind: life.NativeRetryScheduled, Start: changed},
		})
		if attempt.admitted || attempt.retryScheduled {
			t.Fatalf("decision for changed identity %+v selected %+v", changed, first)
		}
	}
}

func TestRecoveryLinesExplicitStopEndsSeries(t *testing.T) {
	for _, method := range []life.Method{life.MethodStop, life.MethodRestart} {
		t.Run(string(method), func(t *testing.T) {
			lines, view, output := newRecoveryLinesFixture()
			policy := recoveryFixturePolicy()
			policy.InitialDelay, policy.MaxDelay = 30*time.Second, 30*time.Second
			ctx, site, instances := startRecoveryFixtureHost(t, lines, policy, recoveryFixtureStep{}, recoveryFixtureStep{})
			waitRecoveryFixtureStart(t, ctx, instances[0])
			waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
			instances[0].lose()
			backoff := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedBackoff)
			if _, err := site.SetDesired(ctx, lines.ref, method, backoff.DesiredRevision); err != nil {
				t.Fatal(err)
			}
			if method == life.MethodStop {
				stopped := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedStopped)
				lines.refresh(stopped)
				requireRecoveryFixtureDecision(t, ctx, site, lines.ref, life.MethodStart, stopped.DesiredRevision)
			}
			waitRecoveryFixtureStart(t, ctx, instances[1])
			running := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
			lines.refresh(running)
			requireRecoveryLines(t, view, *output, []string{
				"connection lost (reason=adapter_connection_lost, generation=11); " + recoveryFixtureSchedule,
			})
		})
	}
}

func TestRecoveryLinesStartAttemptsAreCountedUntilRunning(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	failure := life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedFailed, Epoch: "one"}
	refused := func(generation life.DriverGeneration) {
		attempt := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: generation}, recoveryFixturePolicy())
		lines.Failed("dial_refused", "connect: connection refused", "", false)
		lines.finish(attempt, false)
		failure.Generation = generation
		lines.refresh(failure)
	}
	refused(1)
	payloadText, err := strconv.Unquote(strings.TrimPrefix(issue1373InvalidPayloadText, "error="))
	if err != nil {
		t.Fatal(err)
	}
	namespace, _, _ := strings.Cut(payloadText, ":")
	attempt := lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 2}, recoveryFixturePolicy())
	lines.Failed("handshake_timeout", namespace+": no response within timeout window", "", false)
	lines.finish(attempt, false)
	failure.Generation = 2
	lines.refresh(failure)
	attempt = lines.begin(life.NativeStart{Epoch: "one", HostGeneration: 3}, recoveryFixturePolicy())
	lines.Started(11)
	lines.finish(attempt, false)
	attempt.admitted = true
	lines.refresh(life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedRunning})
	refused(4)
	lines.refresh(life.Status{DesiredState: life.DesiredStopped, ObservedState: life.ObservedStopped})
	refused(5)
	requireRecoveryLines(t, view, *output, []string{
		`start attempt 1 failed (class=dial_refused, error="connect: connection refused")`,
		fmt.Sprintf(`start attempt 2 failed (class=handshake_timeout, error="%s: no response within timeout window")`, namespace),
		`start attempt 1 failed (class=dial_refused, error="connect: connection refused")`,
		`start attempt 1 failed (class=dial_refused, error="connect: connection refused")`,
	})
}

func TestRecoveryLinesBootOrdinalResetsAfterUnobservedStop(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	failed := recoveryFixtureStep{failure: errors.New("connection refused")}
	ctx, site, _ := startRecoveryFixtureHost(t, lines, recoveryFixturePolicy(), failed, failed)
	first := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedFailed)
	lines.refresh(first)
	if _, err := site.SetDesired(ctx, lines.ref, life.MethodStop, first.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	stopped := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedStopped)
	requireRecoveryFixtureDecision(t, ctx, site, lines.ref, life.MethodStart, stopped.DesiredRevision)
	second := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedFailed)
	if first.Epoch == second.Epoch {
		t.Fatalf("STOP followed by START reused epoch %q", first.Epoch)
	}
	lines.refresh(second)
	requireRecoveryLines(t, view, *output, []string{recoveryFixtureBootFailure, recoveryFixtureBootFailure})
}

func TestRecoveryLinesBootScheduleSurvivesCoalescedBackoff(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	ctx, site, instances := startRecoveryFixtureHost(t, lines, recoveryFixturePolicy(),
		recoveryFixtureStep{failure: recoveryFixtureRetryableFailure{}}, recoveryFixtureStep{})
	waitRecoveryFixtureAdmission(t, ctx, instances[1])
	latest := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedRunning)
	lines.refresh(latest)
	requireRecoveryLines(t, view, *output, []string{
		recoveryFixtureBootFailure + "; " + recoveryFixtureSchedule,
		"recovery attempt 1 (reason=retry_after_dial_refused, phase=fast)",
		"recovery attempt 1 reconnected (generation=22); awaiting admission",
		"recovered on attempt 1 (generation=22)",
		"lifecycle RUNNING (generation=22, recovered)",
	})
}

func TestRecoveryLinesBootScheduleEvidenceAfterSupersededBackoff(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	policy := recoveryFixturePolicy()
	policy.InitialDelay, policy.MaxDelay = 30*time.Second, 30*time.Second
	ctx, site, instances := startRecoveryFixtureHost(t, lines, policy,
		recoveryFixtureStep{failure: recoveryFixtureRetryableFailure{}}, recoveryFixtureStep{})
	backoff := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedBackoff)
	if backoff.Reason != life.ReasonRetryScheduled || backoff.NextAttempt != 1 {
		t.Fatalf("expected the owner to schedule a retry: %+v", backoff)
	}
	if _, err := site.SetDesired(ctx, lines.ref, life.MethodStop, backoff.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	stopped := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedStopped)
	if stopped.NextAttempt != 0 || !stopped.NextAttemptUTC.IsZero() {
		t.Fatalf("STOP left a pending retry: %+v", stopped)
	}
	select {
	case <-instances[1].returned:
		t.Fatal("retry ran before the explicit START")
	default:
	}
	lines.refresh(stopped)
	requireRecoveryLines(t, view, *output, []string{recoveryFixtureBootFailure + "; " + recoveryFixtureSchedule})
}

func TestRecoveryLinesBootFailureWithoutScheduledRetry(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	ctx, site, _ := startRecoveryFixtureHost(t, lines, recoveryFixturePolicy(),
		recoveryFixtureStep{failure: errors.New("connection refused")})
	failed := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedFailed)
	if _, err := site.SetDesired(ctx, lines.ref, life.MethodStop, failed.DesiredRevision); err != nil {
		t.Fatal(err)
	}
	stopped := waitRecoveryFixtureState(t, ctx, site, lines.ref, life.ObservedStopped)
	lines.refresh(stopped)
	requireRecoveryLines(t, view, *output, []string{recoveryFixtureBootFailure})
}

func TestRecoveryLinesNameNoEndpoint(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	attempt := lines.begin(life.NativeStart{Epoch: "first"}, recoveryFixturePolicy())
	cause := "connect:\tconnection refused tcp://unit.invalid:1234 token@unit.invalid [2001:db8::1]:1234 192.0.2.1 unit.invalid:1234"
	lines.Failed("dial_refused", cause, "", false)
	lines.finish(attempt, false)
	lines.refresh(life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedFailed, Epoch: attempt.start.Epoch})
	requireRecoveryLines(t, view, *output, []string{
		`start attempt 1 failed (class=dial_refused, error="connect: connection refused <redacted> <redacted> <redacted> <redacted> <redacted>")`,
	})
	if got, want := recoveryErrorText(strings.Repeat("x", 161)), strings.Repeat("x", 160); got != want {
		t.Fatalf("bounded cause length = %d, want %d", len(got), len(want))
	}
}

func TestRecoveryLinesLentAttemptIsSilent(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	attempt := lines.begin(life.NativeStart{Epoch: "first"}, recoveryFixturePolicy())
	lines.Started(11)
	lines.Lost("adapter_connection_lost", 11)
	lines.finish(attempt, true)
	attempt.admitted, attempt.lost, attempt.retired = true, true, true
	lines.refresh(life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedRunning})
	requireRecoveryLines(t, view, *output, nil)
}

func TestRecoveryLinesHandshakeSuffix(t *testing.T) {
	lines, view, output := newRecoveryLinesFixture()
	start := life.NativeStart{Epoch: "one", HostGeneration: 1}
	cause, err := strconv.Unquote(strings.TrimPrefix(issue1373InvalidPayloadText, "error="))
	if err != nil {
		t.Fatal(err)
	}
	fixtures := []string{
		"init_attempts=5, features_seen=0x00/0x00/0x00, payload_class=invalid_payload/invalid_payload",
		"init_attempts=5, features_seen=none, payload_class=invalid_payload/invalid_payload/invalid_payload/invalid_payload/invalid_payload",
		"init_attempts=1, features_seen=none, payload_class=invalid_payload",
	}
	want := []string{}
	for attemptIndex, handshake := range slices.Concat(fixtures, fixtures) {
		attempt := lines.begin(start, recoveryFixturePolicy())
		lines.Failed("invalid_payload", cause, handshake, false)
		lines.finish(attempt, false)
		lines.recordDecisions([]life.AdmissionEvent{{Kind: life.NativeRetryScheduled, Start: start}})
		lines.refresh(life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedBackoff, Reason: life.ReasonRetryScheduled, Epoch: start.Epoch, Generation: start.HostGeneration})
		fields := "class=invalid_payload, " + issue1373InvalidPayloadText + ", handshake=(" + handshake + ")"
		if attemptIndex == 0 {
			want = append(want, "start attempt 1 failed ("+fields+"); "+recoveryFixtureSchedule, "lifecycle BACKOFF (reason=RETRY_SCHEDULED)")
			continue
		}
		want = append(want,
			fmt.Sprintf("recovery attempt %d (reason=retry_after_invalid_payload, phase=fast)", attemptIndex),
			fmt.Sprintf("recovery attempt %d failed (%s)", attemptIndex, fields))
	}
	attempt := lines.begin(start, recoveryFixturePolicy())
	lines.Started(77)
	lines.finish(attempt, false)
	attempt.admitted = true
	lines.refresh(life.Status{DesiredState: life.DesiredRunning, ObservedState: life.ObservedRunning})
	want = append(want,
		"recovery attempt 6 (reason=retry_after_invalid_payload, phase=persistent)",
		"recovery attempt 6 reconnected (generation=77); awaiting admission",
		"recovered on attempt 6 (generation=77)")
	requireRecoveryLines(t, view, *output, want)
}
