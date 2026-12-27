package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

const (
	issue1432ID   = managedSunSpecID
	issue1432Name = string(issue1432ID)
	issue1432Roof = issue1432ID + ".roof"
)

// issue1432Host is a synthetic host catalog: it holds one status per instance
// and answers the RESTART decisions of the retry supervisor.
type issue1432Host struct {
	mu       sync.Mutex
	statuses map[life.Ref]life.Status
	changed  chan struct{}
	decided  []string
	refusal  error
	onDecide func(*life.Status)
}

func newIssue1432Host(ids ...runtimecontrol.DriverID) (*issue1432Host, *declaredInstanceSnapshots) {
	h := &issue1432Host{statuses: map[life.Ref]life.Status{}, changed: make(chan struct{})}
	refs := map[runtimecontrol.DriverID]life.Ref{}
	for _, id := range ids {
		ref := hostInstanceRef(gatewayHostInstance{Kind: managedHostKind(), Instance: string(id)})
		refs[id] = ref
		h.statuses[ref] = life.Status{Enabled: true, DesiredState: life.DesiredRunning, DesiredRevision: 1, ObservedState: life.ObservedFailed, Reason: life.ReasonProviderUnavailable}
	}
	return h, &declaredInstanceSnapshots{refs: refs,
		snapshot: func(ref life.Ref) (life.Status, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			status, ok := h.statuses[ref]
			if !ok {
				return life.Status{}, errors.New("unknown instance")
			}
			return status, nil
		},
		watch: func() (life.Catalog, <-chan struct{}) {
			h.mu.Lock()
			defer h.mu.Unlock()
			return life.Catalog{}, h.changed
		},
		setDesired: func(_ context.Context, ref life.Ref, method life.Method, expected life.DesiredRevision) (life.DesiredView, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.decided = append(h.decided, fmt.Sprintf("%s %s %d", ref.Instance, method, expected))
			if h.refusal != nil {
				return life.DesiredView{}, h.refusal
			}
			status := h.statuses[ref]
			status.DesiredRevision++
			if h.onDecide != nil {
				h.onDecide(&status)
			}
			h.statuses[ref] = status
			close(h.changed)
			h.changed = make(chan struct{})
			return life.DesiredView{DesiredState: status.DesiredState, DesiredRevision: status.DesiredRevision}, nil
		},
	}
}

func (h *issue1432Host) set(id runtimecontrol.DriverID, mutate func(*life.Status)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ref := hostInstanceRef(gatewayHostInstance{Kind: managedHostKind(), Instance: string(id)})
	status := h.statuses[ref]
	mutate(&status)
	h.statuses[ref] = status
}

func (h *issue1432Host) decisions() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.decided)
}

// issue1432Retry is a supervisor stepped by hand at an injected time.
func issue1432Retry(declarations *declaredInstanceSnapshots, policy modbusStartRetryPolicy, now *time.Time) *modbusStartRetry {
	retry := &modbusStartRetry{declarations: declarations, policy: policy, now: func() time.Time { return *now }, drivers: map[runtimecontrol.DriverID]*modbusStartRetryDriver{}}
	for id := range declarations.refs {
		retry.drivers[id] = &modbusStartRetryDriver{}
	}
	return retry
}

// A Modbus endpoint that comes up after the gateway is reached without an
// operator: the host retries the failed start on the driver's times, the
// gateway's supervisor decides nothing for it, so the desired revision stands,
// and the instance that started at once is never restarted.
func TestIssue1432FailedModbusStartRecoversAfterBackoff(t *testing.T) {
	logs := captureIssue1367Logs(t)
	original := gatewayModbusStartRetryPolicy
	t.Cleanup(func() { gatewayModbusStartRetryPolicy = original })
	gatewayModbusStartRetryPolicy = modbusStartRetryPolicy{Initial: 20 * time.Millisecond, Max: 40 * time.Millisecond}
	h08FakeSiblings(t)
	late, up := h08OfflineAddress(t), h08ServePeer(t, "127.0.0.1:0")
	env := newRCtlEnv(t)
	process := env.start(rctlProcessOptions{config: func(cfg *ebusgateway.Config) {
		cfg.ModbusTCPConfig = h08V2(
			ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: "tcp://" + late, Pacing: h08Pacing()},
			ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: "sunspec", Endpoint: up.endpoint(), Pacing: h08Pacing()},
		)
	}})
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{
		issue1432ID: drivermanager.ObservedBackoff, issue1432Roof: drivermanager.ObservedRunning,
	})
	failed := h08Status(t, process, issue1432ID)
	if failed.Reason != drivermanager.ReasonRetryScheduled {
		t.Fatalf("waiting instance = %+v; want RETRY_SCHEDULED", failed)
	}
	h08ServePeer(t, late)
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{
		issue1432ID: drivermanager.ObservedRunning, issue1432Roof: drivermanager.ObservedRunning,
	})
	running, sibling := h08Status(t, process, issue1432ID), h08Status(t, process, issue1432Roof)
	if running.DesiredRevision != failed.DesiredRevision || running.DesiredState != runtimecontrol.DesiredRunning {
		t.Fatalf("recovery changed the control view: %+v -> %+v", failed, running)
	}
	if up.accepted.Load() != 1 {
		t.Fatalf("sibling restarted: %+v connections=%d", sibling, up.accepted.Load())
	}
	if strings.Contains(logs.text(), "Modbus driver start failed; retrying") {
		t.Fatalf("the supervisor scheduled a retry beside the host:\n%s", logs.text())
	}
	process.stop()
}

// An operator STOP during the backoff cancels the scheduled retry.
func TestIssue1432StopCancelsScheduledRetry(t *testing.T) {
	host, declarations := newIssue1432Host(issue1432ID)
	now := time.Unix(100, 0)
	retry := issue1432Retry(declarations, modbusStartRetryPolicy{Initial: time.Second, Max: 8 * time.Second}, &now)
	if next := retry.step(context.Background()); !next.Equal(now.Add(time.Second)) {
		t.Fatalf("next = %v", next)
	}
	host.set(issue1432ID, func(s *life.Status) {
		s.DesiredState, s.DesiredRevision, s.ObservedState = life.DesiredStopped, 2, life.ObservedStopped
	})
	now = now.Add(time.Hour)
	if next := retry.step(context.Background()); !next.IsZero() || len(host.decisions()) != 0 || *retry.drivers[issue1432ID] != (modbusStartRetryDriver{}) {
		t.Fatalf("retry after STOP: next=%v decisions=%v", next, host.decisions())
	}
}

// Closing the supervisor joins it; no retry is decided afterwards.
func TestIssue1432CloseEndsRetries(t *testing.T) {
	host, declarations := newIssue1432Host(issue1432ID)
	retry := startModbusStartRetry(declarations, []runtimecontrol.DriverID{issue1432ID}, modbusStartRetryPolicy{Initial: time.Millisecond, Max: time.Millisecond})
	m06Wait(t, func() bool { return len(host.decisions()) >= 2 })
	retry.Close()
	select {
	case <-retry.done:
	default:
		t.Fatal("supervisor still running after Close")
	}
	decided := len(host.decisions())
	time.Sleep(20 * time.Millisecond)
	if got := len(host.decisions()); got != decided {
		t.Fatalf("decision after Close: %d -> %d", decided, got)
	}
}

// Closing admission closes the supervisor of the composed process.
func TestIssue1432CloseAdmissionEndsRetries(t *testing.T) {
	h08FakeSiblings(t)
	offline := h08OfflineAddress(t)
	process := newRCtlEnv(t).start(rctlProcessOptions{config: func(cfg *ebusgateway.Config) {
		cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: "tcp://" + offline, DialTimeout: time.Second}
	}})
	h08AwaitStates(t, process, map[runtimecontrol.DriverID]drivermanager.ObservedState{issue1432ID: drivermanager.ObservedBackoff})
	if process.control.modbusRetry == nil {
		t.Fatal("no supervisor composed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	if err := process.control.CloseAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-process.control.modbusRetry.done:
	default:
		t.Fatal("supervisor still running after CloseAdmission")
	}
	process.stop()
}

func TestIssue1432BackoffDoublesToBound(t *testing.T) {
	policy := modbusStartRetryPolicy{Initial: 5 * time.Second, Max: 5 * time.Minute}
	want := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second, 160 * time.Second, 5 * time.Minute, 5 * time.Minute}
	for i, w := range want {
		if got := policy.delay(i + 1); got != w {
			t.Fatalf("delay(%d)=%s, want %s", i+1, got, w)
		}
	}
	if got := policy.delay(1 << 20); got != 5*time.Minute {
		t.Fatalf("delay is unbounded: %s", got)
	}
	if gatewayModbusStartRetryPolicy != policy {
		t.Fatalf("production policy changed: %+v", gatewayModbusStartRetryPolicy)
	}
}

// Every field of the status that the retry decision reads is varied alone
// from a retryable status; each variation must stop the retry.
func TestIssue1432RetryableStatusVariesEveryField(t *testing.T) {
	base := runtimecontrol.DriverStatus{Enabled: true, DesiredState: runtimecontrol.DesiredRunning, ObservedState: drivermanager.ObservedFailed, Reason: drivermanager.ReasonProviderUnavailable}
	if !modbusStartRetryable(base) {
		t.Fatal("base status not retryable")
	}
	for _, reason := range []drivermanager.ReasonCode{drivermanager.ReasonDependencyUnavailable, drivermanager.ReasonRuntimeNotReady, drivermanager.ReasonRetryExhausted, drivermanager.ReasonInternalError} {
		s := base
		s.Reason = reason
		if !modbusStartRetryable(s) {
			t.Fatalf("reason %s not retried", reason)
		}
	}
	refused := map[string]func(*runtimecontrol.DriverStatus){
		"disabled":         func(s *runtimecontrol.DriverStatus) { s.Enabled = false },
		"desired stopped":  func(s *runtimecontrol.DriverStatus) { s.DesiredState = runtimecontrol.DesiredStopped },
		"observed running": func(s *runtimecontrol.DriverStatus) { s.ObservedState = drivermanager.ObservedRunning },
		"observed backoff": func(s *runtimecontrol.DriverStatus) { s.ObservedState = drivermanager.ObservedBackoff },
		"quarantined":      func(s *runtimecontrol.DriverStatus) { s.SafetyQuarantined = true },
		"config invalid":   func(s *runtimecontrol.DriverStatus) { s.Reason = drivermanager.ReasonConfigInvalid },
		"close unconfirmed": func(s *runtimecontrol.DriverStatus) {
			s.Reason = drivermanager.ReasonCloseUnconfirmed
		},
	}
	for name, mutate := range refused {
		s := base
		mutate(&s)
		if modbusStartRetryable(s) {
			t.Fatalf("%s retried", name)
		}
	}
}

// The supervised set is the configured Modbus TCP records and the battery. The
// charger is not in it, and a record the Portal selection disabled or withheld
// is never supervised.
func TestIssue1432SupervisesConfiguredEndpointsOnly(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = h08V2(
		ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: h08EndpointA},
		ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: "sunspec", Endpoint: h08EndpointB},
	)
	cfg.ModbusTCPConfig = withSerialBlocks(cfg.ModbusTCPConfig)
	sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), rctlGUID, nil, nil)
	if ids := sidecars.lateStarts(); !slices.Equal(ids, []runtimecontrol.DriverID{issue1432ID, issue1432Roof, managedGrowattID}) {
		t.Fatalf("supervised %v", ids)
	}
	for name, tc := range map[string]struct {
		selected *gatewayPortalConfigRuntime
		want     []runtimecontrol.DriverID
	}{
		"disabled": {&gatewayPortalConfigRuntime{adopted: true, applied: map[runtimecontrol.DriverID]portalConfigApplication{}, selected: map[runtimecontrol.DriverID]bool{issue1432ID: false, issue1432Roof: false}}, []runtimecontrol.DriverID{managedGrowattID}},
		"withheld": {&gatewayPortalConfigRuntime{failClosed: true, applied: map[runtimecontrol.DriverID]portalConfigApplication{}}, nil},
	} {
		sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), rctlGUID, nil, tc.selected)
		if ids := sidecars.lateStarts(); !slices.Equal(ids, tc.want) {
			t.Fatalf("%s record: supervised %v", name, ids)
		}
	}
}

// A scheduled retry that belongs to an older desired revision is replaced, so
// the failure standing in the catalog is retried.
func TestIssue1432StaleScheduledRevisionIsReplaced(t *testing.T) {
	host, declarations := newIssue1432Host(issue1432ID)
	now := time.Unix(100, 0)
	retry := issue1432Retry(declarations, modbusStartRetryPolicy{Initial: time.Second, Max: 8 * time.Second}, &now)
	retry.step(context.Background())
	host.set(issue1432ID, func(s *life.Status) { s.DesiredRevision = 7 })
	if next := retry.step(context.Background()); !next.Equal(now.Add(2 * time.Second)) {
		t.Fatalf("next = %v; want the second delay", next)
	}
	now = now.Add(2 * time.Second)
	retry.step(context.Background())
	if want := []string{issue1432Name + " RESTART 7"}; !slices.Equal(host.decisions(), want) {
		t.Fatalf("decisions = %v; want %v", host.decisions(), want)
	}
}

// A failure a later attempt cannot cure cancels the scheduled retry.
func TestIssue1432PermanentFailureCancelsScheduledRetry(t *testing.T) {
	for name, mutate := range map[string]func(*life.Status){
		"configuration": func(s *life.Status) { s.Reason = life.ReasonConfigInvalid },
		"quarantine":    func(s *life.Status) { s.SafetyQuarantined = true },
	} {
		host, declarations := newIssue1432Host(issue1432ID)
		now := time.Unix(100, 0)
		retry := issue1432Retry(declarations, modbusStartRetryPolicy{Initial: time.Second, Max: 8 * time.Second}, &now)
		retry.step(context.Background())
		host.set(issue1432ID, mutate)
		now = now.Add(time.Hour)
		if next := retry.step(context.Background()); !next.IsZero() || len(host.decisions()) != 0 {
			t.Fatalf("%s: next=%v decisions=%v", name, next, host.decisions())
		}
	}
}

// A transient refusal retries the same failed START. It must not advance the
// failure series or its backoff; a refusal that is final ends the series.
func TestIssue1432BusyDecisionKeepsFailedStartCount(t *testing.T) {
	ctx := context.Background()
	host, declarations := newIssue1432Host(issue1432ID)
	host.onDecide = func(s *life.Status) { s.ObservedState, s.Reason = life.ObservedRunning, "" }
	host.refusal = &life.Refusal{Code: life.RefusalTransitionBusy, Row: 8, Reason: "terminal work slot is being pruned"}
	now := time.Unix(100, 0)
	retry := issue1432Retry(declarations, modbusStartRetryPolicy{Initial: time.Second, Max: 8 * time.Second}, &now)
	next := retry.step(ctx)
	state := retry.drivers[issue1432ID]
	for i := 0; i < 2; i++ {
		now = next
		next = retry.step(ctx)
		if state.attempts != 1 || state.revision != 1 || !next.Equal(now.Add(time.Second)) {
			t.Fatalf("busy decision counted as another failed START: %+v next=%v", *state, next)
		}
	}
	host.refusal = nil
	now = next
	if next := retry.step(ctx); !next.IsZero() {
		t.Fatalf("accepted decision left a scheduled retry: %v", next)
	}
	if next := retry.step(ctx); !next.IsZero() || *state != (modbusStartRetryDriver{}) {
		t.Fatalf("retry continued after RUNNING: %+v next=%v", *state, next)
	}
	restart := issue1432Name + " RESTART 1"
	if want := []string{restart, restart, restart}; !slices.Equal(host.decisions(), want) {
		t.Fatalf("decisions = %v; want %v", host.decisions(), want)
	}

	host, declarations = newIssue1432Host(issue1432ID)
	host.refusal = &life.Refusal{Code: life.RefusalFailedPrecondition, Row: 7, Reason: "quarantine or unresolved recovery blocks admission"}
	retry = issue1432Retry(declarations, modbusStartRetryPolicy{Initial: time.Second, Max: 8 * time.Second}, &now)
	now = retry.step(ctx)
	if next := retry.step(ctx); !next.IsZero() || len(host.decisions()) != 1 {
		t.Fatalf("final refusal rescheduled: next=%v decisions=%v", next, host.decisions())
	}
}

// A failed START is superseded by a later generation of its epoch or by the
// epoch of a later decision; every other variation of the correlation, and a
// START that has not completed or did not fail, is refused.
func TestIssue1432SupersedesFailedVariesEveryField(t *testing.T) {
	failed := runtimecontrol.LifecycleCorrelation{DriverID: issue1432ID, SourceID: "source:fixture", Epoch: "epoch:fixture-1", Generation: 2, Sequence: 3}
	sidecar := func(done, failedStart bool) *managedSidecar {
		s := &managedSidecar{key: failed, started: make(chan struct{})}
		if done {
			close(s.started)
		}
		if failedStart {
			s.startErr = errors.New("synthetic failed start")
		}
		return s
	}
	cases := []struct {
		name   string
		mutate func(*runtimecontrol.LifecycleCorrelation)
		want   bool
	}{
		{"later generation, same epoch", func(c *runtimecontrol.LifecycleCorrelation) { c.Generation = 3 }, true},
		{"same generation, same epoch", func(*runtimecontrol.LifecycleCorrelation) {}, false},
		{"earlier generation, same epoch", func(c *runtimecontrol.LifecycleCorrelation) { c.Generation = 1 }, false},
		{"new epoch, later sequence", func(c *runtimecontrol.LifecycleCorrelation) {
			c.Epoch, c.Generation, c.Sequence = "epoch:fixture-2", 1, 4
		}, true},
		{"new epoch, same sequence", func(c *runtimecontrol.LifecycleCorrelation) { c.Epoch, c.Generation = "epoch:fixture-2", 1 }, false},
		{"new epoch, earlier sequence", func(c *runtimecontrol.LifecycleCorrelation) {
			c.Epoch, c.Generation, c.Sequence = "epoch:fixture-2", 1, 2
		}, false},
		{"other driver", func(c *runtimecontrol.LifecycleCorrelation) { c.DriverID, c.Generation = managedGrowattID, 3 }, false},
		{"other source", func(c *runtimecontrol.LifecycleCorrelation) { c.SourceID, c.Generation = "source:other", 3 }, false},
	}
	for _, tc := range cases {
		c := failed
		tc.mutate(&c)
		if got := sidecar(true, true).supersedesFailedLocked(c); got != tc.want {
			t.Fatalf("%s: supersedes=%v, want %v", tc.name, got, tc.want)
		}
		if tc.want {
			if sidecar(false, true).supersedesFailedLocked(c) {
				t.Fatalf("%s: superseded a START still in flight", tc.name)
			}
			if sidecar(true, false).supersedesFailedLocked(c) {
				t.Fatalf("%s: superseded a START that succeeded", tc.name)
			}
		}
	}
}

type issue1432RetirementRuntime struct {
	m06Runtime
	stopErr     error
	quarantined bool
	binds       int
}

func (r *issue1432RetirementRuntime) Stop(context.Context) error { return r.stopErr }
func (r *issue1432RetirementRuntime) SafetyQuarantined() bool    { return r.quarantined }
func (r *issue1432RetirementRuntime) BindLifecycle(runtimecontrol.LifecycleCorrelation) error {
	r.binds++
	return nil
}

func TestIssue1432FailedRetirementRefusesSuccessor(t *testing.T) {
	for _, quarantined := range []bool{false, true} {
		name := "stop error"
		if quarantined {
			name = "quarantined"
		}
		t.Run(name, func(t *testing.T) {
			native := &issue1432RetirementRuntime{quarantined: quarantined}
			if !quarantined {
				native.stopErr = errors.New("synthetic close failure")
			}
			runtime := &managedSidecarRuntime{Runtime: native}
			manager, err := drivermanager.New(drivermanager.Config{Drivers: []drivermanager.DriverConfig{{ID: string(issue1432ID), Enabled: true, Runtime: runtime}}})
			if err != nil {
				t.Fatal(err)
			}
			predecessor := runtimecontrol.LifecycleCorrelation{DriverID: issue1432ID, SourceID: "source:fixture", Epoch: "epoch:failed", Generation: 1, Sequence: 1}
			done := make(chan struct{})
			close(done)
			sidecar := &managedSidecar{descriptor: runtimecontrol.Descriptor{DriverID: issue1432ID, Sources: []runtimecontrol.SourceID{predecessor.SourceID}}, runtime: runtime, manager: manager, key: predecessor, started: done, startErr: errors.New("synthetic start failure")}
			successor := predecessor
			successor.Epoch, successor.Sequence = "epoch:retry", 2
			err = sidecar.Start(context.Background(), successor)
			var failure *managedSidecarStartError
			if !errors.As(err, &failure) || failure.ReasonCode() != drivermanager.ReasonCloseUnconfirmed {
				t.Fatalf("unproven retirement error = %v, want a close failure", err)
			}
			if native.binds != 0 || native.starts.Load() != 0 || sidecar.key != predecessor || sidecar.started != done || sidecar.retired[sidecarGenerationKey(predecessor)] {
				t.Fatal("unproven predecessor was retired or successor was admitted")
			}
		})
	}
}

// issue1367Logs captures the process log for ordered line assertions.
type issue1367Logs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func captureIssue1367Logs(t *testing.T) *issue1367Logs {
	t.Helper()
	logs := &issue1367Logs{}
	previous := log.Writer()
	log.SetOutput(logs)
	t.Cleanup(func() { log.SetOutput(previous) })
	return logs
}

func (logs *issue1367Logs) Write(p []byte) (int, error) {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	return logs.buf.Write(p)
}

func (logs *issue1367Logs) text() string {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	return logs.buf.String()
}
