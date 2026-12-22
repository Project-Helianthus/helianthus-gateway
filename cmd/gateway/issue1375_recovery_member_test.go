package main

// Issue #1375: while ebus.primary is in BACKOFF, helianthus_runtime_list,
// helianthus_runtime_get and the Portal driver row publish the recovery
// schedule: the number of the attempt scheduled, when it is due, the closed
// class of the failure that scheduled it and that failure's address-free cause.
// Once the driver runs again every surface drops it.
//
// The tests drive the production composition against the scripted loopback
// endpoint with the host's production retry policy. They read the ordinary
// MCP endpoint over HTTP, validate the public driver object, and compare the
// Portal row with the same host schedule.

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"net"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol/contractcheck"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/miekg/dns"
)

// issue1375Drivers reads helianthus_runtime_list and helianthus_runtime_get over
// the ordinary MCP endpoint and returns the ebus.primary driver object of each.
// Every other listed driver must be free of the member, and each reading must
// be the contract's driver object.
func issue1375Drivers(t *testing.T, process *rctlProcess) (listed, got map[string]any) {
	t.Helper()
	list := process.tool(mcp.RuntimeControlListTool, `{}`)
	if list.isError {
		t.Fatalf("list = %s %s", list.code, list.message)
	}
	value, err := contractcheck.Decode(list.data)
	if err != nil {
		t.Fatal(err)
	}
	var owner map[string]any
	for _, driver := range value.(map[string]any)["drivers"].([]any) {
		object := driver.(map[string]any)
		switch object["driver_id"] {
		case primaryHeatingDriverID:
			listed = object
			continue
		case string(heatingStatusID):
			owner = object
			continue
		}
		if _, ok := object["recovery"]; ok {
			t.Fatalf("driver %v carries a recovery member", object["driver_id"])
		}
	}
	if owner == nil || !contractcheck.Driver(owner) {
		t.Fatalf("native driver row is refused by the contract: %v", owner)
	}
	for _, field := range []string{"observed_state", "reason", "recovery"} {
		if !reflect.DeepEqual(owner[field], listed[field]) {
			t.Fatalf("%s diverged between the native and retained rows: %v versus %v", field, owner[field], listed[field])
		}
	}
	get := process.tool(mcp.RuntimeControlGetTool, `{"DriverID":"`+primaryHeatingDriverID+`"}`)
	if get.isError {
		t.Fatalf("get = %s %s", get.code, get.message)
	}
	value, err = contractcheck.Decode(get.data)
	if err != nil {
		t.Fatal(err)
	}
	got = value.(map[string]any)["driver"].(map[string]any)
	for name, driver := range map[string]map[string]any{"list": listed, "get": got} {
		if driver == nil || !contractcheck.Driver(driver) {
			t.Fatalf("%s driver %v is refused by the contract's rule", name, driver)
		}
	}
	return listed, got
}

// issue1375ProcessPortalRow is the Portal row of ebus.primary as the host callback
// builds it from the service's readback.
func issue1375ProcessPortalRow(t *testing.T, process *rctlProcess) portal.ConfigDriverState {
	t.Helper()
	runtime := &gatewayPortalConfigRuntime{applied: map[runtimecontrol.DriverID]portalConfigApplication{primaryHeatingDriverID: {host: true, enabled: true}}}
	record := &portalconfig.Record{Format: portalconfig.Format, Revision: "1", Drivers: []portalconfig.Driver{{ID: primaryHeatingDriverID, Enabled: true}}}
	states := runtime.driverStates(record, func(id runtimecontrol.DriverID) (runtimecontrol.DriverStatus, bool) {
		status, err := process.lifecycle.Get(id)
		return status, err == nil
	})
	if len(states) != 1 {
		t.Fatalf("Portal rows = %d; want 1", len(states))
	}
	return states[0]
}

// issue1375RequireRecovery compares both tools and the Portal row with
// the host schedule during the observed retry interval.
func issue1375RequireRecovery(t *testing.T, process *rctlProcess, logs *processLogs, attempt int, class, cause string, trigger func()) {
	t.Helper()
	status := issue1375WaitForRetry(t, process, logs, attempt, trigger)
	if status.LastFailureClass != drivermanager.FailureClass(class) || status.LastFailureCause != cause {
		t.Fatalf("host failure = %q/%q; want %q/%q for attempt %d", status.LastFailureClass, status.LastFailureCause, class, cause, attempt)
	}
	due := status.NextAttemptUTC.UTC().Format(time.RFC3339Nano)
	listed, got := issue1375Drivers(t, process)
	for name, driver := range map[string]map[string]any{"list": listed, "get": got} {
		recovery, ok := driver["recovery"].(map[string]any)
		if !ok || driver["observed_state"] != "BACKOFF" || driver["reason"] != "RETRY_SCHEDULED" {
			t.Fatalf("%s driver = %v; want BACKOFF with a recovery member", name, driver)
		}
		if recovery["attempt"] != json.Number(itoa(attempt)) || recovery["next_attempt_at"] != due ||
			recovery["last_failure_class"] != class || recovery["last_failure_cause"] != cause {
			t.Fatalf("%s recovery = %v; want attempt %d due %s, %s %q", name, recovery, attempt, due, class, cause)
		}
	}
	row := issue1375ProcessPortalRow(t, process)
	want := portal.ConfigDriverRecovery{Attempt: attempt, NextAttemptAt: due, LastFailureClass: class, LastFailureCause: cause}
	if row.Recovery == nil || *row.Recovery != want || row.Status != "pending" || row.Reason != "backoff" {
		t.Fatalf("Portal row = %+v (recovery %+v); want pending/backoff with %+v", row, row.Recovery, want)
	}
}

func itoa(n int) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}

// issue1375RequireNoRecovery asserts that no surface publishes a schedule.
func issue1375RequireNoRecovery(t *testing.T, process *rctlProcess, state string) {
	t.Helper()
	listed, got := issue1375Drivers(t, process)
	for name, driver := range map[string]map[string]any{"list": listed, "get": got} {
		if _, ok := driver["recovery"]; ok || driver["observed_state"] != state {
			t.Fatalf("%s driver = %v; want %s without a recovery member", name, driver, state)
		}
	}
	if row := issue1375ProcessPortalRow(t, process); row.Recovery != nil {
		t.Fatalf("Portal row = %+v; want no recovery for a %s driver", row, state)
	}
}

func issue1375WaitForRetry(t *testing.T, process *rctlProcess, logs *processLogs, attempt int, trigger func()) runtimecontrol.DriverStatus {
	t.Helper()
	deadline := time.NewTimer(processBound)
	defer deadline.Stop()
	publication := process.lifecycle.current.Load()
	if trigger != nil {
		trigger()
	}
	for {
		status := process.status()
		if status.ObservedState == drivermanager.ObservedBackoff && status.NextAttempt == attempt {
			if status.NextAttemptUTC.IsZero() || status.Reason != drivermanager.ReasonRetryScheduled {
				t.Fatalf("host did not publish the schedule for attempt %d: %+v", attempt, status)
			}
			return status
		}
		if status.ObservedState == drivermanager.ObservedFailed || status.NextAttempt > attempt {
			t.Fatalf("host did not publish attempt %d: %+v\n%s", attempt, status, logs.relevant(primaryHeatingDriverID))
		}
		select {
		case <-publication.superseded:
			publication = process.lifecycle.current.Load()
		case <-deadline.C:
			t.Fatalf("host did not reach attempt %d: %+v\n%s", attempt, status, logs.relevant(primaryHeatingDriverID))
		}
	}
}

const issue1375FixtureHost = "recovery-member.invalid."
const issue1375ResolverChild = "issue1375-resolver-fixture"

// Run each cold-start scenario in its own test process. The in-memory resolver
// can then gate the real TCP dial without replacing the process-wide resolver
// of any other tests. Unrelated names receive a local negative reply.
func issue1375FixtureDial(t *testing.T) (permit func(), inChild bool) {
	t.Helper()
	if flag.Arg(0) != issue1375ResolverChild {
		parts := strings.Split(t.Name(), "/")
		for index, part := range parts {
			parts[index] = "^" + regexp.QuoteMeta(part) + "$"
		}
		ctx := context.Background()
		if deadline, ok := t.Deadline(); ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
		}
		child := exec.CommandContext(ctx, os.Args[0], "-test.run="+strings.Join(parts, "/"), "-test.v", issue1375ResolverChild)
		output, err := child.CombinedOutput()
		if err != nil {
			t.Fatalf("isolated fixture: %v\n%s", err, output)
		}
		if !bytes.Contains(output, []byte("--- PASS: "+t.Name()+" (")) {
			t.Fatalf("isolated fixture did not run %s:\n%s", t.Name(), output)
		}
		t.Logf("%s", output)
		return nil, false
	}

	permits := make(chan struct{}, 1)
	previous := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		client, peer := net.Pipe()
		go func() {
			stop := context.AfterFunc(ctx, func() { _ = peer.Close() })
			defer stop()
			defer func() { _ = peer.Close() }()
			wire := &dns.Conn{Conn: peer}
			question, err := wire.ReadMsg()
			if err != nil {
				return
			}
			answer := new(dns.Msg).SetReply(question)
			if len(question.Question) != 1 || question.Question[0].Name != issue1375FixtureHost {
				answer.Rcode = dns.RcodeNameError
			} else if question.Question[0].Qtype == dns.TypeA {
				select {
				case <-permits:
				case <-ctx.Done():
					return
				}
				answer.Answer = []dns.RR{&dns.A{
					Hdr: dns.RR_Header{Name: issue1375FixtureHost, Rrtype: dns.TypeA, Class: dns.ClassINET},
					A:   net.IPv4(127, 0, 0, 1),
				}}
			}
			_ = wire.WriteMsg(answer)
		}()
		return client, nil
	}}
	t.Cleanup(func() { net.DefaultResolver = previous })
	return func() {
		t.Helper()
		select {
		case permits <- struct{}{}:
		default:
			t.Fatal("previous fixture dial did not consume its permit")
		}
	}, true
}

func startRecoveryMemberProcess(t *testing.T, class processClass, endpoint *scriptedEndpoint, holdDial bool) *rctlProcess {
	t.Helper()
	return newRCtlEnv(t).start(rctlProcessOptions{mcp: true, config: func(cfg *ebusgateway.Config) {
		cfg.TransportConfig.Protocol = class.protocol
		cfg.TransportConfig.Address = endpoint.bound()
		if holdDial {
			_, port, err := net.SplitHostPort(cfg.TransportConfig.Address)
			if err != nil {
				t.Fatal(err)
			}
			cfg.TransportConfig.Address = net.JoinHostPort(issue1375FixtureHost, port)
			// The fixture holds DNS until the HTTP shell is ready under its
			// existing startup bound. Native retry delays are unaffected.
			cfg.TransportConfig.DialTimeout = rctlBound
		}
		cfg.TransportConfig.Dial = nil
		cfg.StartupSource.Source = &cfg.ScanSource
		cfg.ScanOnStart = false
		cfg.SemanticRequestTimeout = 100 * time.Millisecond
	}})
}

func requireRecoveryMemberLines(t *testing.T, logs *processLogs, endpoint *scriptedEndpoint, attempts int) {
	t.Helper()
	prefix := primaryHeatingDriverID + ": "
	patterns := make([]string, 0, attempts)
	for attempt := 1; attempt <= attempts; attempt++ {
		patterns = append(patterns, regexp.QuoteMeta(prefix+"recovery attempt "+itoa(attempt)+" ("))
	}
	logs.requireOrdered(t, 0, patterns...)
	if got := logs.count(regexp.QuoteMeta(prefix+"recovery attempt ") + `[0-9]+ \(`); got != attempts {
		t.Fatalf("recovery attempts = %d, want %d", got, attempts)
	}
	host, _, err := net.SplitHostPort(endpoint.bound())
	if err != nil {
		t.Fatal(err)
	}
	fixtureHost := strings.TrimSuffix(issue1375FixtureHost, ".")
	for _, line := range strings.Split(logs.text(), "\n") {
		if strings.Contains(line, prefix) && (strings.Contains(line, host) || strings.Contains(line, fixtureHost)) {
			t.Fatalf("recovery line names the endpoint: %q", line)
		}
	}
}

// After loss, the first retry exposes the closed trigger and the next
// three expose refused dials. RUNNING clears the member on every surface.
func TestIssue1375LossRecoveryPublishesTheMemberAtEachRetry(t *testing.T) {
	for _, class := range processClasses {
		t.Run(class.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, class.stream)
			endpoint.refuseArbitration.Store(true)
			process := startRecoveryMemberProcess(t, class, endpoint, false)
			process.waitObserved(drivermanager.ObservedRunning)
			issue1375RequireNoRecovery(t, process, "RUNNING")

			issue1375RequireRecovery(t, process, logs, 1, "TRANSPORT_CLOSED", "connection lost ("+class.loss+")", func() {
				endpoint.refuse()
				loseConnection(t, endpoint, class.stream)
			})
			for attempt := 2; attempt <= 4; attempt++ {
				issue1375RequireRecovery(t, process, logs, attempt, "DIAL_FAILED", "connect: connection refused", nil)
			}
			endpoint.open()
			process.waitObservedWithin(drivermanager.ObservedRunning, processBound)
			issue1375RequireNoRecovery(t, process, "RUNNING")
			requireRecoveryMemberLines(t, logs, endpoint, 4)
		})
	}
}

func TestIssue1375BootRecoveryPublishesTheMemberAtEachRetry(t *testing.T) {
	for _, class := range processClasses {
		t.Run(class.name, func(t *testing.T) {
			permit, inChild := issue1375FixtureDial(t)
			if !inChild {
				return
			}
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, class.stream)
			endpoint.refuseArbitration.Store(true)
			endpoint.refuse()

			process := startRecoveryMemberProcess(t, class, endpoint, true)
			for attempt := 1; attempt <= 3; attempt++ {
				issue1375RequireRecovery(t, process, logs, attempt, "DIAL_FAILED", "connect: connection refused", permit)
			}
			endpoint.open()
			permit()
			process.waitObservedWithin(drivermanager.ObservedRunning, processBound)
			issue1375RequireNoRecovery(t, process, "RUNNING")
			requireRecoveryMemberLines(t, logs, endpoint, 3)
		})
	}
}

func TestIssue1375HandshakeFailuresPublishTheirClass(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*scriptedEndpoint)
		class string
		cause string
	}{
		{"malformed INIT answer", func(e *scriptedEndpoint) { reply := scriptMalformed; e.initReply.Store(&reply) },
			"OTHER", "ebus: payload does not match expected schema"},
		{"rejected INIT", func(e *scriptedEndpoint) { reply := scriptRejected; e.initReply.Store(&reply) },
			"OTHER", "ebus: payload does not match expected schema"},
		{"connection dropped", func(e *scriptedEndpoint) {
			// Leave the first handshake pending until the HTTP readers are mounted.
			reply := func(int, int) []byte { return nil }
			e.initReply.Store(&reply)
		},
			"TRANSPORT_CLOSED", "ebus: transport connection closed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			permit, inChild := issue1375FixtureDial(t)
			if !inChild {
				return
			}
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, false)
			endpoint.refuseArbitration.Store(true)
			tc.setup(endpoint)
			process := startRecoveryMemberProcess(t, processClasses[1], endpoint, true)
			firstFailure := func() {
				permit()
				if tc.name == "connection dropped" {
					m06Wait(t, func() bool { return endpoint.requestCount(1, scriptRequestInit) > 0 })
					endpoint.closeOnAccept.Store(true)
					endpoint.drop()
				}
			}
			issue1375RequireRecovery(t, process, logs, 1, tc.class, tc.cause, firstFailure)
			issue1375RequireRecovery(t, process, logs, 2, tc.class, tc.cause, permit)
			endpoint.initReply.Store(nil)
			endpoint.closeOnAccept.Store(false)
			permit()
			process.waitObservedWithin(drivermanager.ObservedRunning, processBound)
			issue1375RequireNoRecovery(t, process, "RUNNING")
			requireRecoveryMemberLines(t, logs, endpoint, 2)
		})
	}
}
