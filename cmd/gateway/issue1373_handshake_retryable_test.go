package main

// Issue #1373: during a recovery and during a START, an adapter that answers
// the INIT handshake with features 0x00, rejects INIT, sends a malformed
// payload or closes the connection is degraded or restarting, not
// misconfigured. Each of these is a retryable failure: the persistent series
// of #1369 continues on schedule and reaches RUNNING once the adapter answers
// again, without a restart. CONFIG_INVALID is left only for a configuration
// that local validation rejects before any dial. The failed attempt's log
// line carries the handshake outcome: the INIT attempts inside the
// construction, the features seen and the payload class of every failed INIT
// attempt.
//
// The process tests drive the production composition against the scripted
// loopback endpoint with the host's production retry policy.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"regexp"
	"strings"
	"testing"
	"time"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

const issue1373InvalidPayloadText = `error="ebus: payload does not match expected schema"`

func requireHandshakeRecovery(t *testing.T, p *ebusregProcess, before life.Status, offset, sessions int) {
	t.Helper()
	p.requireRecoveredView(before, offset)
	if got := p.endpoint.sessionCount(); got != sessions {
		t.Fatalf("endpoint sessions = %d, want %d", got, sessions)
	}
	waitOwnedBusRead(t, "adapter information request on the recovered session", func() bool {
		return p.endpoint.requestCount(sessions, scriptRequestInfo) != 0
	})
	if p.logs.count("CONFIG_INVALID") != 0 {
		t.Fatalf("transport failure was logged as a rejected configuration:\n%s", p.logs.relevant(primaryHeatingDriverID))
	}
	p.requireBackoffSchedule(offset)
	p.requireClean()
}

// A stall or connection loss leads to two failed handshakes. The third
// attempt recovers on the original desired revision and host epoch.
func TestIssue1373FailedInitHandshakeDuringRecoveryIsRetriedUntilTheAdapterAnswers(t *testing.T) {
	if testing.Short() {
		t.Skip("measured slow test: runs in the full suite (docs/testing/slow-test-inventory.md)")
	}
	for _, tc := range processHandshakes {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, tc.class.stream)
			endpoint.refuseArbitration.Store(true)
			p := startEbusregProcess(t, logs, endpoint, tc.class.protocol, map[string]any{"request_timeout": "100ms"})
			before := p.waitRunning()
			offset := len(logs.text())
			reply := tc.reply
			endpoint.initReply.Store(&reply)
			logs.onLine(p.attemptFailed(2, tc.fields), func() { endpoint.initReply.Store(nil) })
			loseConnection(t, endpoint, tc.class.stream)

			p.requireRecoveringView(p.waitBackoff(1), 1)
			requireHandshakeRecovery(t, p, before, offset, 4)
			logs.requireOrdered(t, offset, p.loss(tc.class.loss, 1))
			failure := [2]string{"invalid_payload", tc.fields}
			logs.requireOrdered(t, offset, p.attempts(tc.class.loss, failure, failure)...)
			if tc.class.stream {
				requireMuxInitLines(t, logs, tc.reply, 2)
			}
		})
	}
}

func TestIssue1373FailedInitHandshakeAtBootEntersRecoveryAndRuns(t *testing.T) {
	for _, tc := range []processHandshake{processHandshakes[0], processHandshakes[2]} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, tc.class.stream)
			endpoint.refuseArbitration.Store(true)
			reply := tc.reply
			endpoint.initReply.Store(&reply)
			logs.onLine(regexp.QuoteMeta("recovery attempt 1 failed ("), func() { endpoint.initReply.Store(nil) })
			p := startEbusregProcess(t, logs, endpoint, tc.class.protocol, map[string]any{"request_timeout": "100ms"})

			first := p.waitBackoff(1)
			p.requireRecoveringView(first, 1)
			requireHandshakeRecovery(t, p, first, 0, 3)
			lines := []string{p.bootFailureLine(tc.fields)}
			lines = append(lines, p.attempts("retry_after_invalid_payload", [2]string{"invalid_payload", tc.fields})...)
			logs.requireOrdered(t, 0, lines...)
			if logs.count(p.literal("start attempt 2")) != 0 {
				t.Fatalf("the boot recovery logged a second start:\n%s", logs.relevant(primaryHeatingDriverID))
			}
			if tc.class.stream {
				requireMuxInitLines(t, logs, tc.reply, 2)
			}
		})
	}
}

func TestIssue1373ClosedEndpointRecoversOnSchedule(t *testing.T) {
	for _, tc := range []struct {
		class     processClass
		handshake string
	}{
		{processClasses[0], `handshake=\(init_attempts=5, features_seen=none, payload_class=transport_closed/transport_closed/transport_closed/transport_closed/transport_closed\)`},
		{processClasses[1], `handshake=\(init_attempts=1, features_seen=none, payload_class=transport_closed\)`},
	} {
		t.Run(tc.class.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, tc.class.stream)
			endpoint.refuseArbitration.Store(true)
			p := startEbusregProcess(t, logs, endpoint, tc.class.protocol, map[string]any{"request_timeout": "100ms"})
			before := p.waitRunning()
			offset := len(logs.text())
			endpoint.closeOnAccept.Store(true)
			closed := [2]string{"transport_closed", `class=transport_closed, error="[^"]*", ` + tc.handshake}
			refused := [2]string{"dial_refused", regexp.QuoteMeta(processRefused)}
			logs.onLine(p.attemptFailed(2, closed[1]), func() {
				endpoint.refuse()
				endpoint.closeOnAccept.Store(false)
			})
			logs.onLine(p.attemptFailed(6, refused[1]), endpoint.open)
			loseConnection(t, endpoint, tc.class.stream)

			p.requireRecoveringView(p.waitBackoff(1), 1)
			p.requireRecoveringView(p.waitBackoff(6), 6)
			requireHandshakeRecovery(t, p, before, offset, 4)
			logs.requireOrdered(t, offset, p.loss(tc.class.loss, 1))
			logs.requireOrdered(t, offset, p.attempts(tc.class.loss, closed, closed, refused, refused, refused, refused)...)
		})
	}
}

// A configuration that local validation rejects still fails the START with
// CONFIG_INVALID, before any dial and without a retry: an adapter-direct
// option that does not parse, and a proxy-class protocol the gateway cannot
// open. Both name the scripted endpoint, which never sees a connection.
func TestIssue1373ValidationRejectedConfigurationFailsBeforeAnyDial(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config func(*ebusgateway.Config)
		line   string
	}{
		{"adapter_direct", func(cfg *ebusgateway.Config) {
			cfg.TransportConfig.Protocol = ebusgateway.TransportAdapterDirect
			cfg.PhantomInitiatorRejectBytes = "0xZZ"
		}, `ebus.primary: start attempt 1 failed (class=config_rejected, error="invalid syntax")`},
		{"proxy_class", func(cfg *ebusgateway.Config) {
			cfg.TransportConfig.Protocol = "enh-unsupported"
		}, `ebus.primary: start attempt 1 failed (class=config_rejected, ` + issue1373InvalidPayloadText + `)`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureProcessLogs(t)
			endpoint := newScriptedEndpoint(t, true)
			env := newRCtlEnv(t)
			process := env.start(rctlProcessOptions{mcp: true, config: func(cfg *ebusgateway.Config) {
				cfg.TransportConfig.Network = "tcp"
				cfg.TransportConfig.Address = endpoint.bound()
				cfg.TransportConfig.Dial = nil
				cfg.TransportConfig.DialTimeout = time.Second
				tc.config(cfg)
			}})

			failed := process.waitObserved(drivermanager.ObservedFailed)
			if failed.Reason != drivermanager.ReasonConfigInvalid || failed.SafetyQuarantined ||
				failed.DesiredState != runtimecontrol.DesiredRunning || failed.NextAttempt != 0 || !failed.NextAttemptUTC.IsZero() {
				t.Fatalf("terminal view = %+v; want CONFIG_INVALID, desired RUNNING, no quarantine or schedule", failed)
			}
			requireIssue1367List(t, process, drivermanager.ObservedFailed, drivermanager.ReasonConfigInvalid)
			if got, reason := portalConfigReadbackStatus(failed); got != "error" || reason != "config_invalid" {
				t.Fatalf("Portal readback = %s/%s; want error/config_invalid", got, reason)
			}
			logs.requireOrdered(t, 0, regexp.QuoteMeta(tc.line))
			process.stop()
			if attempts := logs.count(regexp.QuoteMeta(primaryHeatingDriverID + ": start attempt ")); attempts != 1 {
				t.Fatalf("startup attempts = %d, want 1", attempts)
			}
			if sessions := endpoint.sessionCount(); sessions != 0 {
				t.Fatalf("endpoint sessions = %d, want 0", sessions)
			}
			for _, unwanted := range []string{"recovery continues", "recovery attempt", "handshake=", "lifecycle BACKOFF", "lifecycle RUNNING"} {
				if logs.count(regexp.QuoteMeta(unwanted)) != 0 {
					t.Fatalf("a rejected configuration logged %q:\n%s", unwanted, logs.relevant(primaryHeatingDriverID))
				}
			}
		})
	}
}

// Classification: only a configuration rejected by local validation before
// any dial is CONFIG_INVALID. Every answer of the peer, whatever it carries,
// is a retryable dependency failure; the identity mismatch and a stale or
// unavailable runtime keep their own terminal reasons.
func TestIssue1373OnlyLocalRejectionIsConfigInvalid(t *testing.T) {
	incident := fmt.Errorf("start multiplexer: %w", &ebusHandshakeFailure{
		err:     fmt.Errorf("adaptermux: initial connect: adaptermux: INIT handshake failed after 5 attempts: %w", ebuserrors.ErrInvalidPayload),
		outcome: ebusHandshakeOutcome{attempts: 5, features: []byte{0, 0, 0}, payloads: []string{"invalid_payload", "invalid_payload"}},
	})
	normalize := fmt.Errorf("invalid gateway transport endpoint: %w: %w", ebuserrors.ErrInvalidPayload, errors.New("missing scheme"))
	for name, tc := range map[string]struct {
		err       error
		retryable bool
		reason    drivermanager.ReasonCode
		class     string
	}{
		"INIT features then malformed": {incident, true, drivermanager.ReasonDependencyUnavailable, "invalid_payload"},
		"INIT rejected (proxy)": {ebusProxyHandshakeFailure(fmt.Errorf("gateway transport init failed: enh init ebus error 0x01: %w", ebuserrors.ErrInvalidPayload)),
			true, drivermanager.ReasonDependencyUnavailable, "invalid_payload"},
		"malformed payload":         {ebuserrors.ErrInvalidPayload, true, drivermanager.ReasonDependencyUnavailable, "invalid_payload"},
		"INIT timeout":              {fmt.Errorf("adaptermux: INIT handshake failed after 5 attempts: %w", ebuserrors.ErrTimeout), true, drivermanager.ReasonDependencyUnavailable, "handshake_timeout"},
		"connection dropped":        {fmt.Errorf("enh transport read closed: %w", ebuserrors.ErrTransportClosed), true, drivermanager.ReasonDependencyUnavailable, "transport_closed"},
		"adapter host error":        {fmt.Errorf("enh init host error 0x01: %w", ebuserrors.ErrAdapterHostError), true, drivermanager.ReasonDependencyUnavailable, "start_failed"},
		"unvalidated invalid input": {normalize, true, drivermanager.ReasonDependencyUnavailable, "invalid_payload"},
		"endpoint rejected":         {rejectEBusConfig(normalize), false, drivermanager.ReasonConfigInvalid, "config_rejected"},
		"option rejected wrapped":   {fmt.Errorf("start: %w", rejectEBusConfig(errors.New("invalid syntax"))), false, drivermanager.ReasonConfigInvalid, "config_rejected"},
		"rejection joined":          {errors.Join(errors.New("construction"), rejectEBusConfig(normalize)), false, drivermanager.ReasonConfigInvalid, "config_rejected"},
		"identity mismatch":         {errEBusControlHubNotLive, false, drivermanager.ReasonInternalError, "start_failed"},
		"runtime unavailable":       {transport.ErrDriverUnavailable, false, drivermanager.ReasonProviderUnavailable, "runtime_unavailable"},
		"manager unavailable":       {drivermanager.ErrUnavailable, false, drivermanager.ReasonProviderUnavailable, "start_failed"},
	} {
		failure := classifyEBusDriverError(tc.err)
		if failure.Reason.Retryable != tc.retryable || failure.Reason.Code != tc.reason {
			t.Fatalf("%s: classified %s retryable=%t; want %s retryable=%t", name, failure.Reason.Code, failure.Reason.Retryable, tc.reason, tc.retryable)
		}
		if got := ebusRecoveryFailureCategory(tc.err); got != tc.class {
			t.Fatalf("%s: class %q; want %q", name, got, tc.class)
		}
	}
	if got := ebusHandshakeText(incident); got != ", handshake=(init_attempts=5, features_seen=0x00/0x00/0x00, payload_class=invalid_payload/invalid_payload)" {
		t.Fatalf("incident handshake text = %q", got)
	}
	if got := ebusHandshakeText(rejectEBusConfig(normalize)); got != "" {
		t.Fatalf("a rejected configuration carries a handshake: %q", got)
	}
}

// The proxy-class validation agrees with the transport constructor: every
// configuration it rejects, the constructor rejects with the same sentinel
// (before its dial or right after it), and every configuration it accepts,
// empty fields filled with the defaults included, the constructor dials and
// opens without a configuration error.
func TestIssue1373ProxyClassValidationMatchesTheTransportConstructor(t *testing.T) {
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = udp.Close() }()
	for name, tc := range map[string]struct {
		config ebusgateway.TransportConfig
		valid  bool
	}{
		"enh":                {ebusgateway.TransportConfig{Protocol: ebusgateway.TransportENH, Network: "tcp", Address: "adapter.invalid:9999"}, true},
		"default protocol":   {ebusgateway.TransportConfig{Network: "tcp", Address: "adapter.invalid:9999"}, true},
		"ens":                {ebusgateway.TransportConfig{Protocol: ebusgateway.TransportENS, Network: "tcp", Address: "adapter.invalid:9999"}, true},
		"enh uri":            {ebusgateway.TransportConfig{Address: "enh://adapter.invalid:9999"}, true},
		"tcp-plain":          {ebusgateway.TransportConfig{Protocol: ebusgateway.TransportTCPPlain, Network: "tcp", Address: "adapter.invalid:9999"}, true},
		"ebusd alias":        {ebusgateway.TransportConfig{Protocol: "ebusd", Network: "tcp", Address: "adapter.invalid:8888"}, true},
		"udp-plain":          {ebusgateway.TransportConfig{Protocol: ebusgateway.TransportUDPPlain, Network: "udp", Address: udp.LocalAddr().String()}, true},
		"unknown scheme":     {ebusgateway.TransportConfig{Address: "unsupported://adapter.invalid:9999"}, false},
		"uri without port":   {ebusgateway.TransportConfig{Address: "tcp-plain://adapter.invalid"}, false},
		"default network":    {ebusgateway.TransportConfig{Protocol: ebusgateway.TransportENH, Address: "adapter.invalid:9999"}, true},
		"default address":    {ebusgateway.TransportConfig{Protocol: ebusgateway.TransportENH, Network: "tcp"}, true},
		"unknown protocol":   {ebusgateway.TransportConfig{Protocol: "enh-unsupported", Network: "tcp", Address: "adapter.invalid:9999"}, false},
		"udp-plain over tcp": {ebusgateway.TransportConfig{Protocol: ebusgateway.TransportUDPPlain, Network: "tcp", Address: "adapter.invalid:9999"}, false},
	} {
		cfg := ebusgateway.DefaultConfig()
		cfg.TransportConfig = tc.config
		cfg.TransportConfig.ReadTimeout = 50 * time.Millisecond
		cfg.TransportConfig.WriteTimeout = 50 * time.Millisecond
		_, verdict := validateEBusDriverTransport(cfg)
		if (verdict == nil) != tc.valid {
			t.Fatalf("%s: validation = %v; want valid=%t", name, verdict, tc.valid)
		}
		if verdict != nil && (!errors.Is(verdict, ebuserrors.ErrInvalidPayload) || ebusRecoveryErrorText(verdict) == "") {
			t.Fatalf("%s: validation error %v does not carry the configuration sentinel", name, verdict)
		}
		dials := 0
		cfg.TransportConfig.Dial = func(_ context.Context, network, _ string, _ time.Duration) (net.Conn, error) {
			dials++
			if strings.HasPrefix(network, "udp") {
				return net.DialUDP("udp", nil, udp.LocalAddr().(*net.UDPAddr))
			}
			client, server := net.Pipe()
			// The peer drops at once: an INIT, where the protocol has one,
			// fails with a closed transport, never with a configuration error.
			_ = server.Close()
			return client, nil
		}
		opened, closeFn, openErr := ebusgateway.OpenEBusDriverTransport(context.Background(), cfg)
		if opened != nil && closeFn != nil {
			_ = closeFn()
		}
		if tc.valid {
			if dials != 1 || errors.Is(openErr, ebuserrors.ErrInvalidPayload) {
				t.Fatalf("%s: accepted configuration: constructor dials = %d, error = %v; want one dial and no configuration error", name, dials, openErr)
			}
			continue
		}
		if !errors.Is(openErr, ebuserrors.ErrInvalidPayload) {
			t.Fatalf("%s: rejected configuration: constructor error = %v; want the configuration sentinel", name, openErr)
		}
	}
	injected := ebusgateway.DefaultConfig()
	injected.Transport = &issue1373NopTransport{}
	injected.TransportConfig = ebusgateway.TransportConfig{}
	if _, err := validateEBusDriverTransport(injected); err != nil {
		t.Fatalf("injected transport validation = %v; want nothing to validate", err)
	}
}

type issue1373NopTransport struct{ transport.RawTransport }

type issue1373FailingInitTransport struct {
	transport.RawTransport
	err   error
	calls int
}

func (raw *issue1373FailingInitTransport) Init(byte) (byte, error) {
	raw.calls++
	return 0, raw.err
}

func (*issue1373FailingInitTransport) Close() error { return nil }

func TestIssue1373InjectedInitFailureIsTerminal(t *testing.T) {
	for _, cause := range []error{ebuserrors.ErrInvalidPayload, ebuserrors.ErrTimeout, ebuserrors.ErrTransportClosed} {
		t.Run(cause.Error(), func(t *testing.T) {
			raw := &issue1373FailingInitTransport{err: cause}
			cfg := ebusgateway.DefaultConfig()
			cfg.Transport = raw
			factory := newEBusDriverFactory(cfg, ebusgateway.TransportENH, false, &ebusV8CumulativeCounter{})
			managed, err := factory(context.Background())
			if managed != nil || !errors.Is(err, cause) || raw.calls != 1 {
				t.Fatalf("construction = %v, %v; INIT calls = %d; want no generation and original INIT failure", managed, err, raw.calls)
			}
			failure := classifyEBusDriverError(err)
			if failure.Reason.Retryable || failure.Reason.Code != drivermanager.ReasonProviderUnavailable {
				t.Fatalf("injected INIT failure = %+v; want terminal PROVIDER_UNAVAILABLE", failure)
			}
			var out bytes.Buffer
			recoveryLog := ebusRecoveryLog{logf: func(format string, args ...any) {
				_, _ = fmt.Fprintf(&out, format, args...)
			}}
			recoveryLog.startFinished(err)
			if want := fmt.Sprintf("error=%q", cause.Error()); !strings.Contains(out.String(), want) {
				t.Fatalf("start failure log = %q; want original INIT cause %q", out.String(), want)
			}
			if _, err := factory(context.Background()); !errors.Is(err, transport.ErrDriverUnavailable) || raw.calls != 1 {
				t.Fatalf("consumed transport reused: error = %v, INIT calls = %d", err, raw.calls)
			}
		})
	}
}

// The adapter-direct handshake trace records every INIT attempt line of the
// multiplexer until the construction returns and passes every line to the
// process log unchanged. Each field of the outcome is varied on its own.
func TestIssue1373HandshakeTraceRecordsTheMultiplexerInitAttempts(t *testing.T) {
	var out bytes.Buffer
	previousOutput, previousFlags, previousPrefix := log.Writer(), log.Flags(), log.Prefix()
	log.SetOutput(&out)
	log.SetFlags(0)
	log.SetPrefix("gw ")
	t.Cleanup(func() {
		log.SetOutput(previousOutput)
		log.SetFlags(previousFlags)
		log.SetPrefix(previousPrefix)
	})
	failure := errors.New("adaptermux: initial connect: adaptermux: INIT handshake failed after 5 attempts: boom")
	featureLine := func(attempt int, features byte) string {
		return fmt.Sprintf("adaptermux: INIT attempt %d: features=0x%02X (want 0x%02X), retrying", attempt, features, 0x01)
	}
	failedLine := func(attempt int, cause error) string {
		return fmt.Sprintf("adaptermux: INIT attempt %d failed: %v (retrying)", attempt, cause)
	}
	for name, tc := range map[string]struct {
		lines []string
		err   error
		want  string
	}{
		"incident": {[]string{featureLine(1, 0), featureLine(2, 0), featureLine(3, 0), failedLine(4, ebuserrors.ErrInvalidPayload), failedLine(5, ebuserrors.ErrInvalidPayload)}, failure,
			"init_attempts=5, features_seen=0x00/0x00/0x00, payload_class=invalid_payload/invalid_payload"},
		"attempt count": {[]string{failedLine(1, ebuserrors.ErrInvalidPayload), failedLine(2, ebuserrors.ErrInvalidPayload)}, failure,
			"init_attempts=2, features_seen=none, payload_class=invalid_payload/invalid_payload"},
		"feature values and order": {[]string{featureLine(1, 0x02), featureLine(2, 0x80), featureLine(3, 0x00), failedLine(4, ebuserrors.ErrTimeout)}, failure,
			"init_attempts=4, features_seen=0x02/0x80/0x00, payload_class=timeout"},
		"payload classes": {[]string{
			failedLine(1, fmt.Errorf("enh init ebus error 0x01: %w", ebuserrors.ErrInvalidPayload)),
			failedLine(2, fmt.Errorf("enh transport read closed: %w", ebuserrors.ErrTransportClosed)),
			failedLine(3, fmt.Errorf("enh init host error 0x02: %w", ebuserrors.ErrAdapterHostError)),
			failedLine(4, ebuserrors.ErrAdapterReset),
			failedLine(5, errors.New("unexpected")),
		}, failure, "init_attempts=5, features_seen=none, payload_class=invalid_payload/transport_closed/adapter_host_error/adapter_reset/failed"},
		"only features": {[]string{featureLine(1, 0x00)}, failure, "init_attempts=1, features_seen=0x00, payload_class=none"},
	} {
		out.Reset()
		trace := &ebusHandshakeTrace{}
		logger := trace.logger()
		logger.Printf("adaptermux: dialing")
		for _, line := range tc.lines {
			logger.Print(line)
		}
		got := trace.finish(tc.err)
		var handshake *ebusHandshakeFailure
		if !errors.As(got, &handshake) || got.Error() != tc.err.Error() || !errors.Is(got, tc.err) {
			t.Fatalf("%s: finish = %v; want the failure with its handshake", name, got)
		}
		if handshake.outcome.String() != tc.want {
			t.Fatalf("%s: outcome = %q; want %q", name, handshake.outcome.String(), tc.want)
		}
		wantLog := "gw adaptermux: dialing\n"
		for _, line := range tc.lines {
			wantLog += "gw " + line + "\n"
		}
		if out.String() != wantLog {
			t.Fatalf("%s: process log = %q; want every line unchanged %q", name, out.String(), wantLog)
		}
		// After the construction returned nothing more is recorded, but the
		// lines still reach the process log.
		logger.Print(failedLine(9, ebuserrors.ErrInvalidPayload))
		trace.mu.Lock()
		recorded := trace.outcome.String()
		trace.mu.Unlock()
		if recorded != tc.want || !strings.HasSuffix(out.String(), "(retrying)\n") {
			t.Fatalf("%s: a line after the construction was recorded (%q) or not logged", name, recorded)
		}
	}

	trace := &ebusHandshakeTrace{}
	trace.logger().Print("adaptermux: dial tcp: connection refused")
	if got := trace.finish(failure); got != failure {
		t.Fatalf("a failure before INIT = %v; want it unchanged", got)
	}
	success := &ebusHandshakeTrace{}
	success.logger().Print(featureLine(1, 0x00))
	if got := success.finish(nil); got != nil {
		t.Fatalf("a successful construction = %v; want nil", got)
	}
}
