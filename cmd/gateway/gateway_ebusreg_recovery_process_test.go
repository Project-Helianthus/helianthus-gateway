package main

// Process tests of the instance recovery. Each test runs the host with the
// owning factory, composed the way the process shell composes it, against a
// scripted loopback endpoint, and reads the lines the gateway logs and the
// status the host publishes. The host does not let a test inject its retry
// wait: the tests wait the real delays of the first attempts only (the policy's
// delays are one, two and four seconds, each spread by its jitter). The delays
// further on are held by the plan test of the driver and by the host's own
// tests.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

const (
	processBound    = 40 * time.Second
	processSchedule = "recovery continues while desired RUNNING (5 fast attempts, then backoff from 1s doubling to 5m0s)"
	processRefused  = `class=dial_refused, error="connect: connection refused"`
	processInvalid  = `class=invalid_payload, error="[^"]*: payload does not match expected schema"`
)

// processLogs captures the process log for ordered line assertions.
type processLogs struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	hooks []func(string)
}

func captureProcessLogs(t *testing.T) *processLogs {
	t.Helper()
	logs := &processLogs{}
	previous := log.Writer()
	log.SetOutput(logs)
	t.Cleanup(func() { log.SetOutput(previous) })
	return logs
}

func (logs *processLogs) Write(p []byte) (int, error) {
	logs.mu.Lock()
	logs.buf.Write(p)
	hooks := append([]func(string){}, logs.hooks...)
	logs.mu.Unlock()
	for _, hook := range hooks {
		hook(string(p))
	}
	return len(p), nil
}

func (logs *processLogs) text() string {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	return logs.buf.String()
}

// onLine runs fn once, the first time a line matching pattern is logged.
func (logs *processLogs) onLine(pattern string, fn func()) {
	re := regexp.MustCompile(pattern)
	var once sync.Once
	logs.mu.Lock()
	logs.hooks = append(logs.hooks, func(line string) {
		if re.MatchString(line) {
			once.Do(func() { go fn() })
		}
	})
	logs.mu.Unlock()
}

func (logs *processLogs) count(pattern string) int {
	return len(regexp.MustCompile(pattern).FindAllString(logs.text(), -1))
}

// waitMatch polls the captured log until the pattern occurs after offset.
func (logs *processLogs) waitMatch(t *testing.T, offset int, pattern string) {
	t.Helper()
	re := regexp.MustCompile(pattern)
	deadline := time.Now().Add(processBound)
	for {
		text := logs.text()
		if offset <= len(text) && re.MatchString(text[offset:]) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("log lacks %q after offset %d; log:\n%s", pattern, offset, logs.relevant(""))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// requireOrdered asserts that every pattern occurs, in order, from the offset.
// Callers list only lines whose relative order the runtime fixes.
func (logs *processLogs) requireOrdered(t *testing.T, offset int, patterns ...string) {
	t.Helper()
	text := logs.text()
	at := offset
	for _, pattern := range patterns {
		loc := regexp.MustCompile(pattern).FindStringIndex(text[at:])
		if loc == nil {
			t.Fatalf("log lacks %q after offset %d; log:\n%s", pattern, at, logs.relevant(""))
		}
		at += loc[1]
	}
}

// relevant lists the lines of the instance and of its units.
func (logs *processLogs) relevant(prefix string) string {
	var kept []string
	for _, line := range strings.Split(logs.text(), "\n") {
		if strings.Contains(line, ": connection lost") || strings.Contains(line, ": lifecycle") || strings.Contains(line, "attempt") ||
			strings.Contains(line, "generation task failed") || (prefix != "" && strings.Contains(line, prefix)) {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "\n")
}

type ebusregProcess struct {
	t        *testing.T
	ctx      context.Context
	shell    *gatewayProcessShell
	logs     *processLogs
	endpoint *scriptedEndpoint
	prefix   string
}

// startEbusregProcess composes the process shell's host with the owning
// factory over the instance of the gateway configuration and starts it. The
// options merge into the instance options.
func startEbusregProcess(t *testing.T, logs *processLogs, endpoint *scriptedEndpoint, protocol gatewaycore.TransportProtocol, options map[string]any) *ebusregProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	cfg := gatewaycore.DefaultConfig()
	cfg.RuntimeStatePath = filepath.Join(t.TempDir(), "runtime.json")
	cfg.TransportConfig.Protocol = protocol
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.TransportConfig.Dial = nil
	cfg.TransportConfig.DialTimeout = time.Second
	cfg.ScanSource = 49
	instance := heatingHostInstance(cfg, true)
	merged := map[string]any{"scan": false, "startup_source_override": 49}
	maps.Copy(merged, options)
	var err error
	if instance.Options, err = json.Marshal(merged); err != nil {
		t.Fatal(err)
	}
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	shell := &gatewayProcessShell{ctx: ctx, cfg: &cfg, sidecars: &managedSidecars{hostInstances: []gatewayHostInstance{instance}}}
	t.Cleanup(func() {
		if err := shell.runShutdown(nil); err != nil {
			t.Error(err)
		}
	})
	if err := shell.acquireSemRegHost(nil); err != nil {
		t.Fatal(err)
	}
	return &ebusregProcess{
		t: t, ctx: ctx, shell: shell, logs: logs, endpoint: endpoint,
		prefix: string(shell.primaryInstance.ID()) + ": ",
	}
}

func (p *ebusregProcess) status() life.Status {
	p.t.Helper()
	status, err := p.shell.semregHost.site.Snapshot(heatingRef)
	if err != nil {
		p.t.Fatal(err)
	}
	return status
}

// waitStatus waits, within the bound, for the host status the predicate accepts.
func (p *ebusregProcess) waitStatus(what string, accept func(life.Status) bool) life.Status {
	p.t.Helper()
	timeout := time.After(processBound)
	for {
		status, changed, err := p.shell.semregHost.site.Watch(heatingRef)
		if err != nil {
			p.t.Fatal(err)
		}
		if accept(status) {
			return status
		}
		select {
		case <-changed:
		case <-timeout:
			p.t.Fatalf("host status = %+v; want %s; log:\n%s", status, what, p.logs.relevant(""))
		}
	}
}

func (p *ebusregProcess) waitRunning() life.Status {
	p.t.Helper()
	return p.waitStatus("RUNNING", func(s life.Status) bool { return s.ObservedState == life.ObservedRunning })
}

func (p *ebusregProcess) waitBackoff(next int) life.Status {
	p.t.Helper()
	return p.waitStatus(fmt.Sprintf("BACKOFF with next attempt %d", next), func(s life.Status) bool {
		return s.ObservedState == life.ObservedBackoff && s.NextAttempt == next
	})
}

// decide requests a method of the host at the desired revision, waiting out a
// transition that is still releasing its work slot.
func (p *ebusregProcess) decide(method life.Method, revision life.DesiredRevision) {
	p.t.Helper()
	deadline := time.Now().Add(processBound)
	for {
		_, err := p.shell.semregHost.site.SetDesired(p.ctx, heatingRef, method, revision)
		if err == nil {
			return
		}
		var refusal *life.Refusal
		if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy || time.Now().After(deadline) {
			p.t.Fatalf("%s at desired revision %d: %v", method, revision, err)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (p *ebusregProcess) literal(text string) string {
	return regexp.QuoteMeta(p.prefix + text)
}

// backoff matches the lifecycle BACKOFF line of one scheduled attempt.
func (p *ebusregProcess) backoff(next int) string {
	phase := "fast"
	if next > 5 {
		phase = "persistent"
	}
	return p.literal("lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt="+strconv.Itoa(next)+", next_attempt_at=") +
		`\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z` + regexp.QuoteMeta(", delay=") + `[0-9.]+m?s` + regexp.QuoteMeta(", phase="+phase+")")
}

func (p *ebusregProcess) attemptStart(attempt int, reason string) string {
	phase := "fast"
	if attempt > 5 {
		phase = "persistent"
	}
	return p.literal(fmt.Sprintf("recovery attempt %d (reason=%s, phase=%s)", attempt, reason, phase))
}

func (p *ebusregProcess) attemptFailed(attempt int, fields string) string {
	return p.literal(fmt.Sprintf("recovery attempt %d failed (", attempt)) + fields + regexp.QuoteMeta(")")
}

func (p *ebusregProcess) loss(reason string, generation int) string {
	return p.literal(fmt.Sprintf("connection lost (reason=%s, generation=%d); %s", reason, generation, processSchedule))
}

func (p *ebusregProcess) recovered(attempt int) string {
	return p.literal(fmt.Sprintf("recovered on attempt %d (generation=", attempt)) + `\d+` + regexp.QuoteMeta(")")
}

func (p *ebusregProcess) running() string {
	return p.literal("lifecycle RUNNING (generation=") + `\d+` + regexp.QuoteMeta(", recovered)")
}

// attempts lists, in order, the lines of the failed attempts of a series and
// of the attempt that healed it: each BACKOFF, each attempt with its reason and
// each failed attempt with its fields. The class that closes a failed attempt
// is the reason of the next one.
func (p *ebusregProcess) attempts(reason string, failed ...[2]string) []string {
	var lines []string
	for n, failure := range failed {
		attempt := n + 1
		lines = append(lines, p.backoff(attempt), p.attemptStart(attempt, reason), p.attemptFailed(attempt, failure[1]))
		reason = "retry_after_" + failure[0]
	}
	attempt := len(failed) + 1
	return append(lines, p.backoff(attempt), p.attemptStart(attempt, reason),
		p.literal(fmt.Sprintf("recovery attempt %d reconnected (generation=", attempt))+`\d+`+regexp.QuoteMeta("); awaiting admission"),
		p.recovered(attempt), p.running())
}

var backoffLine = regexp.MustCompile(`lifecycle BACKOFF \(reason=\S+, next_attempt=(\d+), next_attempt_at=(\S+), delay=(\S+), phase=(\w+)\)`)

// requireBackoffSchedule asserts, for each BACKOFF line, the attempt ordinal,
// the due time in UTC and a delay that fits the fast or persistent schedule: the
// delay is the due time minus the clock of the watcher, so it is at most the
// nominal delay of the attempt spread by the policy's jitter.
func (p *ebusregProcess) requireBackoffSchedule(offset int) {
	p.t.Helper()
	found := backoffLine.FindAllStringSubmatch(p.logs.text()[offset:], -1)
	if len(found) == 0 {
		p.t.Fatalf("no BACKOFF line; log:\n%s", p.logs.relevant(""))
	}
	for _, match := range found {
		next, _ := strconv.Atoi(match[1])
		due, err := time.Parse(lifecycleTimeLayout, match[2])
		if err != nil || due.Location() != time.UTC {
			p.t.Fatalf("next_attempt_at %q is not a UTC time of the layout: %v", match[2], err)
		}
		delay, err := time.ParseDuration(match[3])
		if err != nil {
			p.t.Fatal(err)
		}
		phase, ordinal, ceiling := "fast", next, 30*time.Second
		if next > 5 {
			phase, ordinal, ceiling = "persistent", next-5, 5*time.Minute
		}
		nominal := time.Second
		for step := 1; step < ordinal && nominal < ceiling; step++ {
			nominal = min(2*nominal, ceiling)
		}
		if next < 1 || match[4] != phase || delay < 0 || delay > min(nominal+nominal/5, ceiling)+100*time.Millisecond {
			p.t.Fatalf("BACKOFF for attempt %d has delay %s; want within the jitter of %s", next, delay, nominal)
		}
	}
}

// requireClean asserts the whole captured log for the properties every
// recovery test holds: no terminal lifecycle line and no line that names the
// endpoint.
func (p *ebusregProcess) requireClean() {
	p.t.Helper()
	if p.logs.count(regexp.QuoteMeta(p.prefix+"lifecycle FAILED")) != 0 {
		p.t.Fatalf("recovery logged a terminal state:\n%s", p.logs.relevant(""))
	}
	host, port, err := net.SplitHostPort(p.endpoint.bound())
	if err != nil {
		p.t.Fatal(err)
	}
	for _, line := range strings.Split(p.logs.text(), "\n") {
		if strings.Contains(line, p.prefix) && (strings.Contains(line, host) || strings.Contains(line, ":"+port)) {
			p.t.Fatalf("line names the endpoint: %q", line)
		}
	}
}

// requireRecoveringView asserts what the host and the adapter status show while
// the instance waits for its next attempt.
func (p *ebusregProcess) requireRecoveringView(status life.Status, next int) {
	p.t.Helper()
	if status.Reason != life.ReasonRetryScheduled || status.DesiredState != life.DesiredRunning || status.SafetyQuarantined ||
		status.NextAttempt != next || status.NextAttemptUTC.IsZero() {
		p.t.Fatalf("host status while recovering = %+v; want BACKOFF/RETRY_SCHEDULED, desired RUNNING, next attempt %d", status, next)
	}
	if got := p.shell.adapterStatus.lifecycle(); got != adapterStatusUnavailable {
		p.t.Fatalf("adapter status while recovering = %q; want %q", got, adapterStatusUnavailable)
	}
}

// requireRecoveredView asserts the end of a recovery without a restart: the
// host shows RUNNING in the same epoch with the unchanged desired revision and
// no schedule.
func (p *ebusregProcess) requireRecoveredView(before life.Status, offset int) life.Status {
	p.t.Helper()
	status := p.waitRunning()
	p.logs.waitMatch(p.t, offset, p.running())
	if status.NextAttempt != 0 || !status.NextAttemptUTC.IsZero() || status.LastFailureClass != "" || status.LastFailureCause != "" ||
		status.DesiredRevision != before.DesiredRevision || status.Epoch != before.Epoch {
		p.t.Fatalf("recovered status = %+v; want no schedule, no failure and the epoch %s and desired revision %d of %+v (no restart)", status, before.Epoch, before.DesiredRevision, before)
	}
	if got := p.shell.adapterStatus.lifecycle(); got != "" {
		p.t.Fatalf("adapter status after recovery = %q", got)
	}
	return status
}

// loseConnection ends the session the way the protocol class does: the
// adapter-direct class is silenced (the slow multiplexer detection) or closed.
func loseConnection(t *testing.T, endpoint *scriptedEndpoint, stall bool) {
	t.Helper()
	if stall {
		endpoint.stall()
		return
	}
	endpoint.drop()
}

type processClass struct {
	name     string
	protocol gatewaycore.TransportProtocol
	stream   bool
	loss     string
}

var processClasses = []processClass{
	{"adapter_direct", gatewaycore.TransportAdapterDirect, true, "adapter_connection_lost"},
	{"proxy_class", gatewaycore.TransportENH, false, "transport_closed"},
}

// recoverAfterLoss loses the connection of a running instance, refuses the
// dial of the first failures attempts and lets the next one through. It asserts
// the log, the states and the schedule of the whole series.
func recoverAfterLoss(t *testing.T, class processClass, stall bool, failures int) *ebusregProcess {
	logs := captureProcessLogs(t)
	endpoint := newScriptedEndpoint(t, class.stream)
	endpoint.refuseArbitration.Store(true)
	p := startEbusregProcess(t, logs, endpoint, class.protocol, nil)
	first := p.waitRunning()
	logs.onLine(p.attemptFailed(failures, regexp.QuoteMeta(processRefused)), endpoint.open)
	offset := len(logs.text())
	endpoint.refuse()
	loseConnection(t, endpoint, stall)

	for attempt := 1; attempt <= failures+1; attempt++ {
		waiting := p.waitBackoff(attempt)
		p.requireRecoveringView(waiting, attempt)
		if waiting.Epoch != first.Epoch || waiting.DesiredRevision != first.DesiredRevision {
			t.Fatalf("retry %d changed the epoch or desired revision: %+v", attempt, waiting)
		}
	}
	p.requireRecoveredView(first, offset)

	failed := make([][2]string, failures)
	for i := range failed {
		failed[i] = [2]string{"dial_refused", regexp.QuoteMeta(processRefused)}
	}
	logs.requireOrdered(t, offset, p.loss(class.loss, 1))
	logs.requireOrdered(t, offset, p.attempts(class.loss, failed...)...)
	p.requireBackoffSchedule(offset)
	p.requireClean()
	if got := endpoint.sessionCount(); got != 2 {
		t.Fatalf("endpoint sessions = %d; want the first and the reconnect", got)
	}
	return p
}

func TestEbusregRecoveryAdapterDirectStallRecoversThroughLoggedBackoff(t *testing.T) {
	class := processClasses[0]
	t.Run("closed_connection", func(t *testing.T) {
		recoverAfterLoss(t, class, false, 1)
	})
	t.Run("silent_stall", func(t *testing.T) {
		if testing.Short() {
			t.Skip("measured slow test: the multiplexer waits thirty seconds of silence; runs in the full suite (docs/testing/slow-test-inventory.md)")
		}
		recoverAfterLoss(t, class, true, 1)
	})
}

func TestEbusregRecoveryProxyClassLossRecoversThroughLoggedBackoff(t *testing.T) {
	recoverAfterLoss(t, processClasses[1], false, 1)
}

// Every dial is refused through the first two attempts; the adapter accepts
// again before the third, which heals the series without a restart.
func TestEbusregRecoveryHealsAfterFastAttemptsWithoutRestart(t *testing.T) {
	for _, class := range processClasses {
		t.Run(class.name, func(t *testing.T) {
			recoverAfterLoss(t, class, false, 2)
		})
	}
}

// A restart during the backoff recovers at once, ends the series and resets
// the schedule: the next loss opens a new series at the first fast attempt.
func TestEbusregRecoveryRestartDuringBackoffResetsSchedule(t *testing.T) {
	logs := captureProcessLogs(t)
	endpoint := newScriptedEndpoint(t, false)
	p := startEbusregProcess(t, logs, endpoint, gatewaycore.TransportENH, nil)
	first := p.waitRunning()
	endpoint.refuse()
	endpoint.drop()
	waiting := p.waitBackoff(2)
	p.requireRecoveringView(waiting, 2)

	endpoint.open()
	p.decide(life.MethodRestart, waiting.DesiredRevision)
	restarted := p.waitStatus("RUNNING after the restart", func(s life.Status) bool {
		return s.ObservedState == life.ObservedRunning && s.DesiredRevision > waiting.DesiredRevision
	})
	if restarted.NextAttempt != 0 || !restarted.NextAttemptUTC.IsZero() || restarted.Epoch == first.Epoch {
		t.Fatalf("restarted status = %+v; want no schedule and a new epoch after %s", restarted, first.Epoch)
	}
	if endpoint.sessionCount() != 2 {
		t.Fatalf("endpoint sessions = %d; want the first and the restart's", endpoint.sessionCount())
	}
	if got := logs.count(p.attemptStart(2, "retry_after_dial_refused")); got != 0 {
		t.Fatalf("the series went on after the restart:\n%s", logs.relevant(""))
	}

	// The restart reset the schedule: the next loss opens a new series at the
	// first fast attempt with the first delay.
	offset := len(logs.text())
	logs.onLine(p.attemptFailed(1, regexp.QuoteMeta(processRefused)), endpoint.open)
	endpoint.refuse()
	endpoint.drop()
	p.requireRecoveredView(restarted, offset)
	logs.requireOrdered(t, offset,
		p.literal("connection lost (reason=transport_closed, generation=")+`\d+`+regexp.QuoteMeta("); "+processSchedule),
		p.backoff(1),
		p.attemptStart(1, "transport_closed"),
		p.attemptFailed(1, regexp.QuoteMeta(processRefused)),
		p.backoff(2),
		p.attemptStart(2, "retry_after_dial_refused"),
		p.recovered(2))
	p.requireBackoffSchedule(offset)
	p.requireClean()
}

// bootFailureLine is the start line of a boot that the endpoint refused.
func (p *ebusregProcess) bootFailureLine(fields string) string {
	return p.literal("start attempt 1 failed (") + fields + regexp.QuoteMeta("); "+processSchedule)
}

// A host that starts while the adapter is down logs the refused start, backs
// off on schedule, stays out of RUNNING while the adapter is down and runs in
// one epoch once it answers.
func TestEbusregBootDownBacksOffThenRuns(t *testing.T) {
	for _, class := range processClasses {
		t.Run(class.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, class.stream)
			endpoint.refuse()
			logs.onLine(regexp.QuoteMeta("recovery attempt 1 failed ("), endpoint.open)
			p := startEbusregProcess(t, logs, endpoint, class.protocol, nil)

			waiting := p.waitBackoff(1)
			p.requireRecoveringView(waiting, 1)
			if waiting.Epoch == "" {
				t.Fatalf("boot status = %+v; want an epoch", waiting)
			}
			running := p.requireRecoveredView(waiting, 0)
			if running.NextAttempt != 0 || endpoint.sessionCount() != 1 {
				t.Fatalf("running = %+v, endpoint sessions = %d; want the one session that came up", running, endpoint.sessionCount())
			}

			lines := []string{p.bootFailureLine(regexp.QuoteMeta(processRefused))}
			lines = append(lines, p.attempts("retry_after_dial_refused", [2]string{"dial_refused", regexp.QuoteMeta(processRefused)})...)
			logs.requireOrdered(t, 0, lines...)
			if logs.count(regexp.QuoteMeta(p.prefix+"start attempt 2")) != 0 {
				t.Fatalf("the boot logged a second start:\n%s", logs.relevant(""))
			}
			p.requireBackoffSchedule(0)
			p.requireClean()
		})
	}
}

// A restart during the boot backoff recovers at once in a new epoch, the
// refused series ends, and the schedule starts afresh at the next loss.
func TestEbusregBootRestartDuringBackoff(t *testing.T) {
	logs := captureProcessLogs(t)
	endpoint := newScriptedEndpoint(t, false)
	endpoint.refuse()
	p := startEbusregProcess(t, logs, endpoint, gatewaycore.TransportENH, nil)
	waiting := p.waitBackoff(2)
	p.requireRecoveringView(waiting, 2)

	endpoint.open()
	p.decide(life.MethodRestart, waiting.DesiredRevision)
	restarted := p.waitStatus("RUNNING after the restart", func(s life.Status) bool {
		return s.ObservedState == life.ObservedRunning && s.DesiredRevision > waiting.DesiredRevision
	})
	if restarted.NextAttempt != 0 || restarted.Epoch == waiting.Epoch {
		t.Fatalf("restarted status = %+v; want no schedule and a new epoch after %s", restarted, waiting.Epoch)
	}
	if endpoint.sessionCount() != 1 {
		t.Fatalf("endpoint sessions = %d; want one", endpoint.sessionCount())
	}
	if got := logs.count(p.attemptStart(2, "retry_after_dial_refused")); got != 0 {
		t.Fatalf("the boot recovery went on after the restart:\n%s", logs.relevant(""))
	}

	offset := len(logs.text())
	logs.onLine(p.attemptFailed(1, regexp.QuoteMeta(processRefused)), endpoint.open)
	endpoint.refuse()
	endpoint.drop()
	p.requireRecoveredView(restarted, offset)
	logs.requireOrdered(t, 0,
		p.bootFailureLine(regexp.QuoteMeta(processRefused)),
		p.literal("connection lost (reason=transport_closed, generation=")+`\d+`+regexp.QuoteMeta("); "+processSchedule),
		p.attemptStart(1, "transport_closed"),
		p.attemptStart(2, "retry_after_dial_refused"),
		p.recovered(2))
	p.requireBackoffSchedule(offset)
	p.requireClean()
}

// processHandshake scripts one way the adapter fails the init handshake and
// the fields of the attempt line it produces.
type processHandshake struct {
	name   string
	class  processClass
	reply  func(session, request int) []byte
	fields string
}

func scriptMalformed(int, int) []byte { return []byte{0x80} }

func scriptRejected(int, int) []byte {
	frame := scriptEncode(scriptReplyFault, 0x01)
	return frame[:]
}

// scriptIncident answers like the observed adapter: no features for three
// requests, then malformed payloads.
func scriptIncident(_, request int) []byte {
	if request <= 3 {
		return scriptReset(0x00)
	}
	return []byte{0x80}
}

var processHandshakes = []processHandshake{
	{"adapter_direct_features_then_malformed", processClasses[0], scriptIncident,
		processInvalid + `, handshake=\(init_attempts=5, features_seen=0x00/0x00/0x00, payload_class=invalid_payload/invalid_payload\)`},
	{"adapter_direct_rejected", processClasses[0], scriptRejected,
		processInvalid + `, handshake=\(init_attempts=5, features_seen=none, payload_class=invalid_payload/invalid_payload/invalid_payload/invalid_payload/invalid_payload\)`},
	{"proxy_class_malformed", processClasses[1], scriptMalformed,
		processInvalid + `, handshake=\(init_attempts=1, features_seen=none, payload_class=invalid_payload\)`},
	{"proxy_class_rejected", processClasses[1], scriptRejected,
		processInvalid + `, handshake=\(init_attempts=1, features_seen=none, payload_class=invalid_payload\)`},
}

// requireMuxInitLines asserts that the multiplexer's per-attempt init lines of
// every failed construction reached the process log.
func requireMuxInitLines(t *testing.T, logs *processLogs, reply func(int, int) []byte, failed int) {
	t.Helper()
	for request := 1; request <= 5; request++ {
		want := fmt.Sprintf("adaptermux: INIT attempt %d failed: ", request)
		if bytes.Equal(reply(0, request), scriptReset(0x00)) {
			want = fmt.Sprintf("adaptermux: INIT attempt %d: features=0x00 (want 0x01), retrying", request)
		}
		if got := logs.count(regexp.QuoteMeta(want)); got < failed {
			t.Fatalf("process log has %d lines %q; want one per failed construction (%d)", got, want, failed)
		}
	}
}

// The adapter answers the init handshake badly for the opening start, or after
// a loss, and for the first attempt of the series; the next attempt, answered
// well, recovers without a restart.
func TestEbusregHandshakeFailuresAreRetriedUntilTheAdapterAnswers(t *testing.T) {
	for _, tc := range processHandshakes {
		for _, boot := range []bool{true, false} {
			if !boot && tc.name != "adapter_direct_features_then_malformed" && tc.name != "proxy_class_malformed" {
				continue
			}
			name := tc.name + "_boot"
			if !boot {
				name = tc.name + "_after_loss"
			}
			t.Run(name, func(t *testing.T) {
				logs := captureProcessLogs(t)
				endpoint := newScriptedEndpoint(t, tc.class.stream)
				reply := tc.reply
				heal := func() { endpoint.initReply.Store(nil) }
				if boot {
					endpoint.initReply.Store(&reply)
				}
				logs.onLine(regexp.QuoteMeta("recovery attempt 1 failed ("), heal)
				p := startEbusregProcess(t, logs, endpoint, tc.class.protocol, nil)
				offset := 0
				var lines []string
				if boot {
					waiting := p.waitBackoff(1)
					p.requireRecoveringView(waiting, 1)
					lines = append(lines, p.bootFailureLine(tc.fields))
					lines = append(lines, p.attempts("retry_after_invalid_payload", [2]string{"invalid_payload", tc.fields})...)
				} else {
					p.waitRunning()
					endpoint.initReply.Store(&reply)
					offset = len(logs.text())
					loseConnection(t, endpoint, false)
					lines = append(lines, p.loss(tc.class.loss, 1))
					lines = append(lines, p.attempts(tc.class.loss, [2]string{"invalid_payload", tc.fields})...)
				}
				running := p.waitRunning()
				logs.waitMatch(t, offset, p.running())
				if running.NextAttempt != 0 || running.LastFailureClass != "" {
					t.Fatalf("recovered status = %+v; want no schedule", running)
				}
				logs.requireOrdered(t, offset, lines...)
				if got := endpoint.sessionCount(); got != 3 {
					t.Fatalf("endpoint sessions = %d; want the failed start, the failed retry and the healed one", got)
				}
				if tc.class.stream {
					requireMuxInitLines(t, logs, tc.reply, 1)
				}
				if logs.count("CONFIG_INVALID") != 0 {
					t.Fatalf("a handshake failure was logged as a rejected configuration:\n%s", logs.relevant(""))
				}
				p.requireBackoffSchedule(offset)
				p.requireClean()
			})
		}
	}
}

// After a loss the endpoint accepts and drops the connection of the first
// attempt, then refuses the dial of the second; the third reconnects. The text
// of a dropped connection depends on when the drop is seen (end of stream or
// reset); its class does not.
func TestEbusregClosedEndpointRecoversOnSchedule(t *testing.T) {
	for _, tc := range []struct {
		class     processClass
		handshake string
	}{
		{processClasses[0], `, handshake=\(init_attempts=5, features_seen=none, payload_class=transport_closed/transport_closed/transport_closed/transport_closed/transport_closed\)`},
		{processClasses[1], `, handshake=\(init_attempts=1, features_seen=none, payload_class=transport_closed\)`},
	} {
		t.Run(tc.class.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, tc.class.stream)
			p := startEbusregProcess(t, logs, endpoint, tc.class.protocol, nil)
			first := p.waitRunning()

			logs.onLine(regexp.QuoteMeta("recovery attempt 1 failed ("), func() {
				endpoint.refuse()
				endpoint.closeOnAccept.Store(false)
			})
			logs.onLine(regexp.QuoteMeta("recovery attempt 2 failed ("), endpoint.open)
			endpoint.closeOnAccept.Store(true)
			offset := len(logs.text())
			loseConnection(t, endpoint, false)

			p.waitBackoff(1)
			p.requireRecoveredView(first, offset)
			logs.requireOrdered(t, offset, p.loss(tc.class.loss, 1))
			logs.requireOrdered(t, offset, p.attempts(tc.class.loss,
				[2]string{"transport_closed", `class=transport_closed, error="[^"]*"` + tc.handshake},
				[2]string{"dial_refused", regexp.QuoteMeta(processRefused)})...)
			if got := endpoint.sessionCount(); got != 3 {
				t.Fatalf("endpoint sessions = %d; want the first, the dropped one and the reconnect", got)
			}
			p.requireBackoffSchedule(offset)
			p.requireClean()
		})
	}
}

// A configuration that local validation rejects fails the start before any dial
// and without a retry: an adapter-direct option that does not parse, and a
// protocol the gateway cannot open. The scripted endpoint never sees a
// connection.
func TestEbusregRejectedConfigurationFailsBeforeAnyDial(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol gatewaycore.TransportProtocol
		options  map[string]any
		fields   string
	}{
		{"adapter_direct", gatewaycore.TransportAdapterDirect, map[string]any{"phantom_initiator_reject_bytes": "0xZZ"},
			`class=config_rejected, error="invalid syntax"`},
		{"proxy_class", "enh-unsupported", nil, `class=config_rejected, error="[^"]*: payload does not match expected schema"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, true)
			p := startEbusregProcess(t, logs, endpoint, tc.protocol, tc.options)
			failed := p.waitStatus("FAILED", func(s life.Status) bool { return s.ObservedState == life.ObservedFailed })
			if failed.Reason != life.ReasonConfigInvalid || failed.SafetyQuarantined || failed.DesiredState != life.DesiredRunning || failed.NextAttempt != 0 {
				t.Fatalf("terminal status = %+v; want CONFIG_INVALID, desired RUNNING, not quarantined, no schedule", failed)
			}
			logs.waitMatch(t, 0, p.literal("start attempt 1 failed (")+tc.fields+regexp.QuoteMeta(")"))
			time.Sleep(100 * time.Millisecond)
			if endpoint.sessionCount() != 0 {
				t.Fatalf("endpoint sessions = %d; want no dial", endpoint.sessionCount())
			}
			for _, unwanted := range []string{"recovery continues", regexp.QuoteMeta(p.prefix + "recovery attempt"), "handshake=", regexp.QuoteMeta(p.prefix + "lifecycle")} {
				if got := logs.count(unwanted); got != 0 {
					t.Fatalf("a rejected configuration logged %q (%d times):\n%s", unwanted, got, logs.relevant(""))
				}
			}
			if status := p.status(); status.ObservedState == life.ObservedBackoff {
				t.Fatalf("a rejected configuration published BACKOFF: %+v", status)
			}
			p.requireClean()
		})
	}
}

// requireMember asserts the recovery member of the host status at the retry the
// host is holding: the number of the scheduled attempt, the due time that the
// BACKOFF line prints, and the closed class and address-free cause of the
// failure that scheduled it.
func (p *ebusregProcess) requireMember(attempt int, class, cause string) {
	p.t.Helper()
	status := p.waitBackoff(attempt)
	if string(status.LastFailureClass) != class || !regexp.MustCompile("^"+cause+"$").MatchString(status.LastFailureCause) {
		p.t.Fatalf("recovery member of attempt %d = %q/%q; want %s %q", attempt, status.LastFailureClass, status.LastFailureCause, class, cause)
	}
	p.logs.waitMatch(p.t, 0, regexp.QuoteMeta("lifecycle BACKOFF (reason=RETRY_SCHEDULED, next_attempt="+strconv.Itoa(attempt)+", next_attempt_at="+status.NextAttemptUTC.UTC().Format(lifecycleTimeLayout)+","))
	p.requireRecoveringView(status, attempt)
}

func (p *ebusregProcess) requireNoMember() {
	p.t.Helper()
	status := p.waitRunning()
	if status.NextAttempt != 0 || !status.NextAttemptUTC.IsZero() || status.LastFailureClass != "" || status.LastFailureCause != "" {
		p.t.Fatalf("running status = %+v; want no recovery member", status)
	}
}

// A connection lost after RUNNING: the first retry reports the loss by its
// closed trigger, the next one the refused dial, and RUNNING drops the member.
func TestEbusregRetryMemberAtEachRetryAfterLoss(t *testing.T) {
	for _, class := range processClasses {
		t.Run(class.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, class.stream)
			p := startEbusregProcess(t, logs, endpoint, class.protocol, nil)
			p.waitRunning()
			p.requireNoMember()

			endpoint.refuse()
			loseConnection(t, endpoint, false)
			p.requireMember(1, "TRANSPORT_CLOSED", regexp.QuoteMeta("connection lost ("+class.loss+")"))
			p.requireMember(2, "DIAL_FAILED", regexp.QuoteMeta("connect: connection refused"))
			endpoint.open()
			p.requireNoMember()
			p.requireClean()
		})
	}
}

// An adapter that is down when the host starts: the opening start is admitted
// into the recovery and every retry of it reports the refused dial.
func TestEbusregRetryMemberAtEachRetryAtBoot(t *testing.T) {
	for _, class := range processClasses {
		t.Run(class.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, class.stream)
			endpoint.refuse()
			p := startEbusregProcess(t, logs, endpoint, class.protocol, nil)
			p.requireMember(1, "DIAL_FAILED", regexp.QuoteMeta("connect: connection refused"))
			p.requireMember(2, "DIAL_FAILED", regexp.QuoteMeta("connect: connection refused"))
			endpoint.open()
			p.requireNoMember()
			p.requireClean()
		})
	}
}

// An adapter that is reachable but fails the init handshake publishes the class
// of that failure, and one that accepts and drops the connection publishes the
// closed transport; neither names the endpoint.
func TestEbusregHandshakeFailuresPublishTheirClass(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*scriptedEndpoint)
		class string
		cause string
	}{
		{"malformed init answer", func(e *scriptedEndpoint) { reply := scriptMalformed; e.initReply.Store(&reply) },
			"OTHER", `[a-z]+: payload does not match expected schema`},
		{"rejected init", func(e *scriptedEndpoint) { reply := scriptRejected; e.initReply.Store(&reply) },
			"OTHER", `[a-z]+: payload does not match expected schema`},
		{"connection dropped", func(e *scriptedEndpoint) { e.closeOnAccept.Store(true) },
			"TRANSPORT_CLOSED", `[a-z]+: transport connection closed`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, false)
			tc.setup(endpoint)
			logs.onLine(regexp.QuoteMeta("start attempt 1 failed ("), func() {
				endpoint.initReply.Store(nil)
				endpoint.closeOnAccept.Store(false)
			})
			p := startEbusregProcess(t, logs, endpoint, gatewaycore.TransportENH, nil)
			p.requireMember(1, tc.class, tc.cause)
			p.requireNoMember()
			p.requireClean()
		})
	}
}

// A unit of the instance's start-up that fails after the start succeeded is
// printed with the text of the generation runner and the native generation of
// the start that ran it, once. Here the configured source is the only
// candidate and the admission probe finds no answering responder.
func TestEbusregFailedStartupUnitIsLoggedWithItsNativeGeneration(t *testing.T) {
	logs := captureProcessLogs(t)
	endpoint := newScriptedEndpoint(t, false)
	p := startEbusregProcess(t, logs, endpoint, gatewaycore.TransportENH, map[string]any{"startup_source_override": nil})
	p.waitRunning()
	pattern := `generation task failed task=(\S+) native_generation=1 err=startup source admission active probe failed\n`
	logs.waitMatch(t, 0, pattern)
	found := regexp.MustCompile(pattern).FindStringSubmatch(logs.text())
	want := generationTaskFailureLine(found[1], 1, errors.New("startup source admission active probe failed"))
	if !strings.Contains(logs.text(), " "+want+"\n") {
		t.Fatalf("log lacks the shared text %q; log:\n%s", want, logs.relevant(""))
	}
	if got := logs.count(regexp.QuoteMeta(want)); got != 1 {
		t.Fatalf("the failed unit was logged %d times; want once", got)
	}
}

func TestProcessOpensOneActiveAndOnePassiveConnection(t *testing.T) {
	p := m57Start(t, m57Options{proxyTransport: true, passive: true})
	p.waitObserved(nil)
	defer func() {
		if t.Failed() {
			t.Logf("adapter connections: %d; active arbitration requests: %d", p.endpoint.sessionCount(), p.endpoint.requestCount(1, scriptRequestStart))
		}
	}()
	m06Wait(t, func() bool {
		return p.endpoint.sessionCount() >= 2 && p.endpoint.requestCount(1, scriptRequestStart) > 0
	})
	p.stopAndRequireJoined()
	if count := p.endpoint.sessionCount(); count != 2 {
		t.Fatalf("adapter connections: got %d, want one active and one passive", count)
	}
	if starts, sends := p.endpoint.requestCount(2, scriptRequestStart), p.endpoint.requestCount(2, scriptRequestSend); starts != 0 || sends != 0 {
		t.Fatalf("passive connection sent %d starts and %d symbols", starts, sends)
	}
	if calls := p.hostDialAttempts.Load(); calls != 0 {
		t.Fatalf("process attempted %d adapter dials outside the instance", calls)
	}
}

func TestOwnedRestartRetiresSilentArbitration(t *testing.T) {
	logs := captureProcessLogs(t)
	endpoint := newScriptedEndpoint(t, true)
	process := startEbusregProcess(t, logs, endpoint, processClasses[1].protocol, map[string]any{
		"scan":                  true,
		"scan_request_timeout":  "15s",
		"startup_probe_targets": []int{8},
	})
	first := process.waitRunning()
	m06Wait(t, func() bool {
		return endpoint.requestCount(1, scriptRequestStart) > 0
	})
	// The loopback peer never answers START. Restart must release the
	// in-flight arbitration and close its connection before replacing it.
	process.decide(life.MethodRestart, first.DesiredRevision)
	terminal := process.waitStatus("restart settled", func(s life.Status) bool {
		return s.DesiredRevision > first.DesiredRevision &&
			(s.SafetyQuarantined || (s.ObservedState == life.ObservedRunning && s.Epoch != first.Epoch))
	})
	if terminal.ObservedState != life.ObservedRunning || terminal.SafetyQuarantined || terminal.Epoch == first.Epoch {
		t.Fatalf("restart after unanswered arbitration: %+v; predecessor was %s", terminal, first.Epoch)
	}
	m06Wait(t, func() bool {
		endpoint.mu.Lock()
		defer endpoint.mu.Unlock()
		if endpoint.opened != 2 || len(endpoint.sessions) != 1 {
			return false
		}
		for session := range endpoint.sessions {
			return session.index == 2
		}
		return false
	})
}
