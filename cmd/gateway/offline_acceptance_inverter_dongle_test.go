package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"golang.org/x/sys/unix"
)

// The inverter dongle cases run the configured driver at its own request
// spacing, so one start takes minutes. Every time bound comes from the length
// of the replayed schedule.

type inverterDongleScenario struct {
	plantLoggerScenario
	Case   string
	GapMS  int `json:"gap_ms"`
	Cycles []struct {
		Name  string
		Steps []struct {
			Unit              byte
			Request, Response []byte
		}
	}
}

func loadInverterDongleScenario(t *testing.T) inverterDongleScenario {
	t.Helper()
	paths, err := filepath.Glob("testdata/*/*.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var scenario inverterDongleScenario
		if json.Unmarshal(raw, &scenario) != nil || scenario.Case != "inverter_dongle" {
			continue
		}
		scenario.Replay = path
		if len(scenario.Cycles) == 0 || scenario.Cycles[0].Name != "start_identification" || len(scenario.Cycles[0].Steps) == 0 || scenario.GapMS <= 0 {
			t.Fatal("incomplete replay schedule")
		}
		return scenario
	}
	t.Fatal("no inverter dongle replay")
	return inverterDongleScenario{}
}

func (scenario inverterDongleScenario) gap() time.Duration {
	return time.Duration(scenario.GapMS) * time.Millisecond
}

// acquisition is the time the spacing alone takes for one complete start.
func (scenario inverterDongleScenario) acquisition() time.Duration {
	return time.Duration(len(scenario.Cycles[0].Steps)-1) * scenario.gap()
}

func (scenario inverterDongleScenario) schedule() []plantLoggerWireKey {
	return scenario.requests(scenario.Cycles[0].Name)
}

// requests lists the requests of one named cycle of the replay.
func (scenario inverterDongleScenario) requests(name string) []plantLoggerWireKey {
	var keys []plantLoggerWireKey
	for _, cycle := range scenario.Cycles {
		if cycle.Name != name {
			continue
		}
		for _, step := range cycle.Steps {
			keys = append(keys, plantLoggerWireKey{step.Unit, string(step.Request)})
		}
	}
	return keys
}

// unanswered is the request that the named cycle of the replay leaves without a
// reply.
func (scenario inverterDongleScenario) unanswered(t *testing.T, name string) plantLoggerWireKey {
	t.Helper()
	for _, cycle := range scenario.Cycles {
		if cycle.Name != name {
			continue
		}
		for _, step := range cycle.Steps {
			if len(step.Response) == 0 {
				return plantLoggerWireKey{step.Unit, string(step.Request)}
			}
		}
	}
	t.Fatalf("cycle %s leaves no request unanswered", name)
	return plantLoggerWireKey{}
}

// inverterDongleLink relays one peer and withholds chosen requests from it, so
// the driver gets no reply to them on a connection that stays open.
type inverterDongleLink struct {
	address string
	mu      sync.Mutex
	seen    []plantLoggerWireKey
}

func (l *inverterDongleLink) traffic() []plantLoggerWireKey {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.seen)
}

func serveInverterDongleLink(t *testing.T, upstream string, withhold func(plantLoggerWireKey) bool) *inverterDongleLink {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	link := &inverterDongleLink{address: listener.Addr().String()}
	var wg sync.WaitGroup
	var conns []net.Conn
	wg.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			peer, err := net.Dial("tcp4", upstream)
			if err != nil {
				_ = conn.Close()
				return
			}
			link.mu.Lock()
			conns = append(conns, conn, peer)
			link.mu.Unlock()
			wg.Go(func() {
				_, _ = io.Copy(conn, peer)
				_ = conn.Close()
			})
			wg.Go(func() {
				defer func() { _ = peer.Close() }()
				for {
					var header [7]byte
					if _, err := io.ReadFull(conn, header[:]); err != nil {
						return
					}
					length := int(binary.BigEndian.Uint16(header[4:6]))
					if length < 2 || length > 254 {
						return
					}
					request := make([]byte, length-1)
					if _, err := io.ReadFull(conn, request); err != nil {
						return
					}
					key := plantLoggerWireKey{header[6], string(request)}
					link.mu.Lock()
					link.seen = append(link.seen, key)
					link.mu.Unlock()
					if withhold(key) {
						continue
					}
					if _, err := peer.Write(append(header[:], request...)); err != nil {
						return
					}
				}
			})
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		link.mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		link.mu.Unlock()
		wg.Wait()
	})
	return link
}

// inverterDongleConn is one connection of a replay peer that also reports what
// each write of the peer did on it.
type inverterDongleConn struct {
	*net.TCPConn
	number int
	wrote  func(conn *net.TCPConn, connection int, frame []byte, sent int, err error)
}

func (c inverterDongleConn) Write(frame []byte) (int, error) {
	sent, err := c.TCPConn.Write(frame)
	c.wrote(c.TCPConn, c.number, frame, sent, err)
	return sent, err
}

// serveReporting is the replay peer of serve, with its writes reported.
func (scenario inverterDongleScenario) serveReporting(t *testing.T, change plantLoggerReply, wrote func(*net.TCPConn, int, []byte, int, error)) *plantLoggerPeer {
	t.Helper()
	fixture := scenario.replay(t)
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	p := &plantLoggerPeer{listener: listener, done: make(chan struct{}), closed: make(map[int]bool)}
	p.wg.Go(func() {
		for number := 0; ; number++ {
			conn, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			p.mu.Lock()
			p.conns = append(p.conns, conn)
			p.mu.Unlock()
			p.wg.Go(func() { p.serve(inverterDongleConn{conn, number, wrote}, number, fixture.replies, change) })
		}
	})
	t.Cleanup(func() {
		close(p.done)
		_ = listener.Close()
		p.mu.Lock()
		for _, conn := range p.conns {
			_ = conn.Close()
		}
		p.mu.Unlock()
		p.wg.Wait()
		for _, key := range p.bad {
			t.Errorf("unexpected request: unit %d PDU %x", key.unit, key.pdu)
		}
	})
	return p
}

// inverterDongleReplyReset waits for the client's reset after the late reply.
// A peer can queue a write before the kernel receives the reset, so its write
// result and the pending socket error both carry evidence. Linux reports EPIPE
// for a reset after the peer has received FIN. The peer keeps its write side
// open throughout the observation.
func inverterDongleReplyReset(ctx context.Context, conn *net.TCPConn, writeErr error) error {
	if errors.Is(writeErr, unix.ECONNRESET) || errors.Is(writeErr, unix.EPIPE) {
		return nil
	}
	if writeErr != nil {
		return writeErr
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		var pending int
		var socketErr error
		if err := raw.Control(func(fd uintptr) {
			pending, socketErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ERROR)
		}); err != nil {
			return err
		}
		if socketErr != nil {
			return socketErr
		}
		switch pending {
		case int(unix.ECONNRESET), int(unix.EPIPE):
			return nil
		case 0:
		default:
			return unix.Errno(pending)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func TestInverterDongleRetiredReplyRejectsHalfClose(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	client, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	peer, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	deadline, _ := ctx.Deadline()
	for _, conn := range []*net.TCPConn{client, peer} {
		if err := conn.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	var fin [1]byte
	if n, err := peer.Read(fin[:]); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("expected the half-close to produce EOF: %d bytes, %v", n, err)
	}
	reply := []byte{0, 1, 0, 0, 0, 5, 1, 3, 2, 0, 7}
	if n, err := peer.Write(reply); n != len(reply) || err != nil {
		t.Fatalf("sending the held reply: %d bytes, %v", n, err)
	}
	witness := make(chan error, 1)
	go func() { witness <- inverterDongleReplyReset(ctx, peer, nil) }()
	received := make([]byte, len(reply))
	if _, err := io.ReadFull(client, received); err != nil || !bytes.Equal(received, reply) {
		t.Errorf("the half-closed client did not receive the held reply: %x, %v", received, err)
	}
	cancel()
	if err := <-witness; !errors.Is(err, context.Canceled) {
		t.Fatalf("the close witness did not reject the half-closed reader: %v", err)
	}
}

// inverterDonglePort stands between one configured instance and its host: it
// keeps the session of every generation and the close report of the driver, and
// it can hold the next publication of the driver below the driver's own stop.
type inverterDonglePort struct {
	mu       sync.Mutex
	sessions []driver.ResourceIdentitySession
	reports  []driver.CloseReport
	hold     atomic.Bool
	held     chan struct{}
	release  chan struct{}
	once     sync.Once
	// late, when set, receives what the host answers to the held publication,
	// which resumes once the host has asked the driver to stop.
	late chan error
}

func (p *inverterDonglePort) unhold() { p.once.Do(func() { close(p.release) }) }

func newInverterDonglePort() *inverterDonglePort {
	return &inverterDonglePort{held: make(chan struct{}), release: make(chan struct{})}
}

func (p *inverterDonglePort) recorded() ([]driver.ResourceIdentitySession, []driver.CloseReport) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.sessions), slices.Clone(p.reports)
}

type inverterDonglePortInstance struct {
	driver.Instance
	port *inverterDonglePort
}

func (i inverterDonglePortInstance) Start(ctx context.Context, session driver.Session) error {
	scoped, ok := session.(driver.ResourceIdentitySession)
	if !ok {
		return errors.New("the host session has no resource identity port")
	}
	i.port.mu.Lock()
	i.port.sessions = append(i.port.sessions, scoped)
	i.port.mu.Unlock()
	return i.Instance.Start(ctx, inverterDongleSession{scoped, i.port})
}

func (i inverterDonglePortInstance) Stop(ctx context.Context) driver.CloseReport {
	// The host has fenced the generation when it asks for the stop.
	if i.port.late != nil {
		select {
		case <-i.port.held:
			i.port.unhold()
		default:
		}
	}
	report := i.Instance.Stop(ctx)
	i.port.mu.Lock()
	i.port.reports = append(i.port.reports, report)
	i.port.mu.Unlock()
	return report
}

type inverterDongleSession struct {
	driver.ResourceIdentitySession
	port *inverterDonglePort
}

func (s inverterDongleSession) Publisher() driver.Publisher {
	return inverterDonglePublisher{s.ResourceIdentitySession.Publisher(), s.port}
}

type inverterDonglePublisher struct {
	driver.Publisher
	port *inverterDonglePort
}

// Begin holds one armed publication without regard to its context.
func (p inverterDonglePublisher) Begin(ctx context.Context) (driver.PublicationTransaction, error) {
	if p.port.hold.CompareAndSwap(true, false) {
		close(p.port.held)
		<-p.port.release
		if p.port.late != nil {
			// The stop cancelled ctx; only the host's fence may refuse.
			tx, err := p.Publisher.Begin(context.WithoutCancel(ctx))
			p.port.late <- err
			return tx, err
		}
	}
	return p.Publisher.Begin(ctx)
}

type inverterDongleHost struct {
	plantLoggerReads
	ctx context.Context
}

// inverterDongleFactory is a registered factory whose built instances are
// wrapped. Its stated startup requirement and everything it builds are unchanged.
type inverterDongleFactory struct {
	driver.Factory
	wrap func(driver.InstancePlan, driver.Instance) driver.Instance
}

func (f inverterDongleFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := f.Factory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	return f.wrap(plan, instance), nil
}

func (f inverterDongleFactory) StartupRequirement(config driver.Config, cleanup time.Duration) (time.Duration, error) {
	if source, ok := f.Factory.(startupRequirementSource); ok {
		return source.StartupRequirement(config, cleanup)
	}
	return 0, nil
}

func inverterDongleFactories(wrap func(driver.InstancePlan, driver.Instance) driver.Instance) []driver.Factory {
	factories := gatewayDriverFactories()
	for i := range factories {
		factories[i] = inverterDongleFactory{factories[i], wrap}
	}
	return factories
}

// inverterDongleUnconfirmed closes its driver and reports that close as
// unconfirmed: the synthetic failed close.
type inverterDongleUnconfirmed struct{ driver.Instance }

func (i inverterDongleUnconfirmed) Stop(ctx context.Context) driver.CloseReport {
	i.Instance.Stop(ctx)
	return driver.CloseReport{Err: errors.New("synthetic unconfirmed close")}
}

// open starts the configured instances through the gateway's host assembly and
// binds the served MCP and GraphQL surfaces. bound limits the whole use of the
// host.
func (scenario inverterDongleScenario) open(t *testing.T, addresses map[string]string, bound time.Duration, factories ...driver.Factory) inverterDongleHost {
	t.Helper()
	if len(factories) == 0 {
		factories = gatewayDriverFactories()
	}
	cfg := scenario.configuration(t, addresses)
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	t.Cleanup(cancel)
	sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), rctlGUID, nil)
	records := h08HostRecords(sidecars)
	if len(records) != len(addresses) {
		t.Fatalf("%d configured records for %d peers", len(records), len(addresses))
	}
	host, err := openGatewayHost(ctx, t.TempDir()+"/runtime_state.json", records, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, end := context.WithTimeout(context.Background(), rctlBound)
		defer end()
		// A host that holds an unconfirmed close may say so when it closes; any
		// other host closes cleanly.
		quarantined := false
		catalog, _ := host.site.WatchLifecycleCatalog()
		for _, status := range catalog.Drivers {
			quarantined = quarantined || status.SafetyQuarantined
		}
		err := host.Close(closeCtx)
		if err != nil && (!quarantined || !strings.Contains(err.Error(), "native close is unproven")) {
			t.Errorf("host close with quarantine %v: %v", quarantined, err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	bindings := &managedSidecarBindings{sidecars: sidecars, host: host}
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(bindings.host, nil)
	builder, broadcast := composedSurfaceHTTPParts()
	providers, err := newHTTPControlPlaneProviders(cfg, builder, broadcast, nil, nil, nil,
		gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, &gatewayRuntimeControl{hub: newTestSemanticHub(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(providers.mcpServer); err != nil {
		t.Fatal(err)
	}
	return inverterDongleHost{plantLoggerReads{scenario.plantLoggerScenario, bindings, providers.mcpServer.Handler(), providers.queryHandler}, ctx}
}

// await returns the status of an instance once it is in the wanted state.
func (h inverterDongleHost) await(t *testing.T, label string, want life.ObservedState) life.Status {
	t.Helper()
	declarations := h.bindings.declarations()
	ref := declarations.refs[h.scenario.InstanceIDs[label]]
	for {
		status, changed, err := h.bindings.host.site.Watch(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == want {
			return status
		}
		if want == life.ObservedRunning && (status.ObservedState == life.ObservedBackoff || status.ObservedState == life.ObservedFailed) {
			t.Fatalf("%s: the start did not complete: %s %s", label, status.ObservedState, status.Reason)
		}
		select {
		case <-changed:
		case <-h.ctx.Done():
			t.Fatalf("%s: waiting for %s, last state %s: %v", label, want, status.ObservedState, h.ctx.Err())
		}
	}
}

// A retry in STARTING has no schedule. A later BACKOFF with a higher retry
// ordinal proves an attempt in the same failure series completed.
func awaitInverterDongleRetry(ctx context.Context, first life.Status, watch func() (life.Status, <-chan struct{}, error)) (life.Status, error) {
	for {
		status, changed, err := watch()
		if err != nil {
			return status, err
		}
		if status.Epoch != first.Epoch {
			return status, errors.New("unreachable instance changed epoch")
		}
		switch status.ObservedState {
		case life.ObservedBackoff:
			if status.NextAttempt > first.NextAttempt && status.Revision > first.Revision {
				if err := ctx.Err(); err != nil {
					return status, err
				}
				return status, nil
			}
		case life.ObservedStarting:
		default:
			return status, fmt.Errorf("unreachable instance entered %s", status.ObservedState)
		}
		select {
		case <-ctx.Done():
			return status, ctx.Err()
		case <-changed:
		}
	}
}

func TestAwaitInverterDongleRetry(t *testing.T) {
	first := life.Status{ObservedState: life.ObservedBackoff, Epoch: "offline", Revision: 13, NextAttempt: 1}
	starting := life.Status{ObservedState: life.ObservedStarting, Epoch: first.Epoch, Revision: 37}
	retried := starting
	retried.ObservedState, retried.Revision, retried.NextAttempt = life.ObservedBackoff, 38, 2
	newEpoch := retried
	newEpoch.Epoch = "successor"
	running := starting
	running.ObservedState = life.ObservedRunning
	stopped := starting
	stopped.ObservedState = life.ObservedStopped
	staleRevision := retried
	staleRevision.Revision = first.Revision
	staleAttempt := retried
	staleAttempt.NextAttempt = first.NextAttempt

	for _, tt := range []struct {
		name      string
		snapshots []life.Status
		wantErr   string
	}{
		{"transient start", []life.Status{starting, retried}, ""},
		{"stalled start", []life.Status{starting}, context.Canceled.Error()},
		{"stopped retry", []life.Status{stopped, retried}, "unreachable instance entered STOPPED"},
		{"different epoch", []life.Status{newEpoch, retried}, "unreachable instance changed epoch"},
		{"spurious running", []life.Status{running, retried}, "unreachable instance entered RUNNING"},
		{"unchanged revision", []life.Status{staleRevision, retried}, ""},
		{"unchanged attempt", []life.Status{staleAttempt, retried}, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			changed := make(chan struct{})
			close(changed)
			snapshots := tt.snapshots
			got, err := awaitInverterDongleRetry(ctx, first, func() (life.Status, <-chan struct{}, error) {
				status := snapshots[0]
				snapshots = snapshots[1:]
				if len(snapshots) > 0 {
					return status, changed, nil
				}
				if tt.wantErr == context.Canceled.Error() {
					cancel()
				}
				return status, nil, nil
			})
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("retry witness = %+v, %v; want %q", got, err, tt.wantErr)
				}
				return
			}
			if err != nil || got != retried {
				t.Fatalf("retry witness = %+v, %v; want %+v", got, err, retried)
			}
		})
	}
}

// attributes reads attributes of one node of an instance through /mcp as
// "value unit qualifier", with the instance scope checked. It reads the named
// ones, or every one when no name is given. A node that the tree does not serve
// has none, and a member without a served value reads as its status.
func (h inverterDongleHost) attributes(t *testing.T, label, node string, names ...string) map[string]string {
	t.Helper()
	root := h.instanceNode(t, h.scenario.InstanceIDs[label])
	path, err := root.Child(driver.NodeID(node))
	if err != nil {
		t.Fatal(err)
	}
	var page struct {
		Members []struct {
			Kind string
			Key  *driver.MemberKey
		}
		Next string
	}
	result := h.mcpCall(t, "driver_members_list", map[string]any{
		"namespace": managedHostKind(), "instance": root.Instance, "node": path.NodeID(),
		"kind": "attribute", "page_size": 200,
	})
	if result.isError {
		return nil
	}
	plantLoggerDecode(t, result, &page)
	if page.Next != "" {
		t.Fatal("native fixture attributes exceed one page")
	}
	values := make(map[string]string, len(page.Members))
	for _, member := range page.Members {
		key := member.Key
		if key == nil || key.Namespace != driver.NamespaceID(managedHostKind()) || key.Instance != root.Instance ||
			string(key.Node) != string(path.NodeID()) {
			t.Fatalf("%s native member scope: %+v", label, key)
		}
		name := string(key.Local)
		// A unit attribute carries its profile name as a three part prefix.
		if parts := strings.SplitN(name, ".", 4); len(parts) == 4 {
			name = parts[3]
		}
		if len(names) != 0 && !slices.Contains(names, name) {
			continue
		}
		var answer struct {
			Descriptor struct{ Instance struct{ Instance string } }
			Value      struct {
				Status  string
				Encoded []byte
			}
		}
		plantLoggerDecode(t, h.mcpCall(t, "driver_member_get", map[string]any{"key": key}), &answer)
		if answer.Descriptor.Instance.Instance != string(root.Instance) {
			t.Fatalf("%s native member %s is described for another instance", label, key.Local)
		}
		if len(answer.Value.Encoded) == 0 {
			values[name] = answer.Value.Status
			continue
		}
		var point struct {
			Unit, Validity, Sign string
			Value                json.RawMessage
		}
		if err := json.Unmarshal(answer.Value.Encoded, &point); err != nil {
			t.Fatal(err)
		}
		value := ""
		var scaled struct {
			Coefficient string
			Exponent    int `json:"exponent10"`
		}
		if json.Unmarshal(point.Value, &value) != nil && json.Unmarshal(point.Value, &scaled) == nil && scaled.Coefficient != "" {
			value = fmt.Sprintf("%se%d", scaled.Coefficient, scaled.Exponent)
		}
		if _, repeated := values[name]; repeated {
			t.Fatalf("%s: duplicate native attribute %s", label, name)
		}
		values[name] = strings.Join(strings.Fields(value+" "+point.Unit+" "+point.Validity+" "+point.Sign), " ")
	}
	return values
}

// requireNative reads the named attributes of one node and compares them.
func (h inverterDongleHost) requireNative(t *testing.T, label, node string, want map[string]string) {
	t.Helper()
	got := h.attributes(t, label, node, slices.Collect(maps.Keys(want))...)
	if !maps.Equal(got, want) {
		t.Errorf("%s %s native attributes: %v, want %v", label, node, got, want)
	}
}

type inverterDongleKey struct{ fact, kind, slot string }

type inverterDongleQuantity struct {
	value, resource, source, epoch string
	generation                     uint64
	received                       time.Time
}

// semantic reads the snapshot of one instance. It repeats an /mcp read that
// timed out, which the surface marks as retriable: under the race detector one
// read of this composition comes close to the read deadline of the surface.
func (h inverterDongleHost) semantic(t *testing.T, label string, graph bool) plantLoggerSemantic {
	t.Helper()
	if graph {
		return h.plantLoggerReads.semantic(t, label, graph)
	}
	arguments := map[string]any{"asset_ids": []string{string(h.bindings.instanceAsset(h.scenario.InstanceIDs[label]))}}
	result := h.mcpCall(t, "semantic_v1_snapshot_get", arguments)
	for result.isError && result.code == "DEADLINE_EXCEEDED" && h.ctx.Err() == nil {
		result = h.mcpCall(t, "semantic_v1_snapshot_get", arguments)
	}
	var view plantLoggerSemantic
	plantLoggerDecode(t, result, &view)
	return view
}

// quantities returns every live numeric observation of the snapshot by fact and
// resource, after checking its source, quality and receipt.
func (h inverterDongleHost) quantities(t *testing.T, label string, graph bool) map[inverterDongleKey]inverterDongleQuantity {
	t.Helper()
	asset := h.semantic(t, label, graph).Assets[0]
	if asset.Snapshot == nil || asset.Reason != "" {
		t.Fatalf("%s has no live snapshot: %s", label, asset.Reason)
	}
	found := make(map[inverterDongleKey]inverterDongleQuantity)
	for _, fact := range asset.Snapshot.Facts {
		key := inverterDongleKey{fact: fact.Key.ID}
		resource := ""
		for _, dimension := range fact.Key.Dimensions {
			for _, node := range asset.Snapshot.Resources {
				if node.ID == dimension.Value.Text {
					key.kind, key.slot, resource = node.Kind, node.Anchor.Slot, node.ID
				}
			}
		}
		for _, candidate := range fact.Candidates {
			// A derived observation names no source of its own.
			if candidate.Value == nil || candidate.Value.Quantity == nil || candidate.Origin.Source == "" {
				continue
			}
			current := false
			for _, source := range asset.Snapshot.Sources {
				if source.ID == candidate.Origin.Source && source.Epoch == candidate.Origin.Epoch && source.State == "current" {
					current = source.Protocol == h.scenario.SourceProtocol && source.Profile == h.scenario.Family
				}
			}
			q := candidate.Value.Quantity
			value, ok := new(big.Rat).SetString(fmt.Sprintf("%se%d", q.Number.Coefficient, q.Number.Exponent))
			nanos, timeErr := strconv.ParseInt(candidate.Times.Received.Nanos, 10, 64)
			generation, genErr := strconv.ParseUint(candidate.Generation, 10, 64)
			if _, repeated := found[key]; repeated || !current || !ok || resource == "" || timeErr != nil || genErr != nil ||
				nanos <= 0 || generation == 0 || candidate.Quality.Validity != "good" || candidate.Quality.Availability != "available" {
				t.Fatalf("%s: unexpected live candidate for %+v: %+v", label, key, candidate)
			}
			found[key] = inverterDongleQuantity{value.RatString() + " " + q.Unit, resource,
				candidate.Origin.Source, candidate.Origin.Epoch, generation, time.Unix(0, nanos).UTC()}
		}
	}
	return found
}

// inverterDongleWant lists the plant, unit and meter observations of one
// complete acquisition of the replay.
func inverterDongleWant(plant, label string) map[inverterDongleKey]string {
	unit, inverter := label+"/1", label+"/1#1"
	want := map[inverterDongleKey]string{
		{"pv.system.active_power", "resource.pv_system", plant}:                    "6900 unit.watt",
		{"pv.ac.aggregate_active_power", "resource.inverter", inverter}:            "466 unit.watt",
		{"pv.dc.aggregate_power", "resource.inverter", inverter}:                   "486 unit.watt",
		{"pv.nameplate.production_nominal_maximum", "resource.inverter", inverter}: "8800 unit.watt",
		{"pv.energy.generated", "resource.pv_system", unit}:                        "54000000000 unit.joule",
		{"pv.energy.yield_day", "resource.pv_system", unit}:                        "1332000 unit.joule",
		{"infrastructure.energy.export", "resource.meter", unit}:                   "4444416000 unit.joule",
		{"infrastructure.energy.import", "resource.meter", unit}:                   "2355552000 unit.joule",
	}
	for phase, values := range map[string][3]string{
		"phase_a": {"2301/10", "128/25", "-1100"},
		"phase_b": {"1151/5", "513/100", "-1150"},
		"phase_c": {"2303/10", "257/50", "-1150"},
	} {
		want[inverterDongleKey{"infrastructure.ac.voltage", "resource.phase", phase}] = values[0] + " unit.volt"
		want[inverterDongleKey{"infrastructure.ac.current", "resource.phase", phase}] = values[1] + " unit.ampere"
		want[inverterDongleKey{"infrastructure.ac.active_power", "resource.phase", phase}] = values[2] + " unit.watt"
	}
	return want
}

// inverterDongleRequireServed checks the expected observations and that the
// plant and meter resources carry nothing else: the replay gives no plant energy
// and no total meter power on the semantic surface.
func inverterDongleRequireServed(t *testing.T, plant string, got map[inverterDongleKey]inverterDongleQuantity, want map[inverterDongleKey]string) {
	t.Helper()
	for key, value := range want {
		if served, ok := got[key]; !ok || served.value != value {
			t.Errorf("%+v: served %q (present %v), want %q", key, served.value, ok, value)
		}
	}
	for key := range got {
		if _, expected := want[key]; !expected && (key.slot == plant || key.kind == "resource.meter" || key.kind == "resource.phase") {
			t.Errorf("unexpected plant or meter observation: %+v %q", key, got[key].value)
		}
	}
}

// inverterDongleIdentification is the number of replay requests that precede the plant reads.
const inverterDongleIdentification = 10

func TestComposedInverterDongleReads(t *testing.T) {
	scenario := loadInverterDongleScenario(t)

	// An instance that states a requirement raises the startup budget, and no
	// other instance changes it.
	t.Run("configuration", func(t *testing.T) {
		cfg := scenario.configuration(t, map[string]string{"roof": h08OfflineAddress(t)})
		records := h08HostRecords(prepareManagedSidecars(t.Context(), cfg, newTestSemanticHub(t), rctlGUID, nil))
		if len(records) != 1 {
			t.Fatalf("%d configured records", len(records))
		}
		budget := func(change func(*gatewayHostInstance), initial time.Duration) time.Duration {
			record := records[0]
			change(&record)
			host := gatewayHostConfig(t.TempDir()+"/runtime_state.json", []gatewayHostInstance{record})
			host.StartupBudget = initial
			applyStartupRequirements(&host, gatewayDriverFactories())
			return host.StartupBudget
		}
		unchanged := func(*gatewayHostInstance) {}
		paced := budget(unchanged, 0)
		t.Logf("startup budget %s for a schedule of %s", paced, scenario.acquisition())
		if paced < scenario.acquisition()+life.DefaultOperationBudget {
			t.Fatalf("startup budget %s does not cover the %s schedule and publication", paced, scenario.acquisition())
		}
		if got := budget(unchanged, 2*paced); got != 2*paced {
			t.Fatalf("a longer startup budget was replaced by %s", got)
		}
		for name, change := range map[string]func(*gatewayHostInstance){
			"disabled":   func(r *gatewayHostInstance) { r.Enabled = false },
			"other kind": func(r *gatewayHostInstance) { r.Kind = "unregistered" },
			"rejected":   func(r *gatewayHostInstance) { r.Options = json.RawMessage(`{`) },
		} {
			if got := budget(change, 0); got != 0 {
				t.Errorf("%s instance raised the startup budget to %s", name, got)
			}
		}
	})

	t.Run("acquisition", func(t *testing.T) {
		const healthy, faulted, refused = "roof", "shed", "barn"
		degraded, conflict := scenario.Responses["degraded"], scenario.Responses["identity_conflict"]
		peers := map[string]*plantLoggerPeer{
			healthy: scenario.serve(t, "127.0.0.1:0", nil),
			faulted: scenario.serve(t, "127.0.0.1:0", func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
				if degraded.matches(frame) {
					return degraded.Reply
				}
				return reply
			}),
			refused: scenario.serve(t, "127.0.0.1:0", func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
				if conflict.matches(frame) {
					return conflict.Reply
				}
				return reply
			}),
		}
		// Without the gateway's own budget the host keeps its 30 second default,
		// so these paced starts complete only if the host opened by the gateway
		// received the requirement the driver states.
		budget := gatewayStartupBudget
		t.Cleanup(func() { gatewayStartupBudget = budget })
		gatewayStartupBudget = 0
		// The faulted device also leaves the very first request unanswered.
		silent := scenario.unanswered(t, "startup_retry")
		var dropped atomic.Bool
		link := serveInverterDongleLink(t, peers[faulted].listener.Addr().String(), func(key plantLoggerWireKey) bool {
			return key == silent && dropped.CompareAndSwap(false, true)
		})
		h := scenario.open(t, map[string]string{
			healthy: peers[healthy].listener.Addr().String(), faulted: link.address,
			refused: peers[refused].listener.Addr().String(),
		}, 2*scenario.acquisition())
		gatewayStartupBudget = budget
		h.await(t, healthy, life.ObservedRunning)
		h.await(t, faulted, life.ObservedRunning)
		h.await(t, refused, life.ObservedRunning)

		t.Run("identity_conflict", func(t *testing.T) {
			plantLoggerQuiet(t, peers[refused], func() {
				status := h.status(t, h.scenario.InstanceIDs[refused])
				if status.Qualified || status.Disposition != "INSUFFICIENT_EVIDENCE" || len(status.Children) != 0 {
					t.Fatalf("identity conflict was admitted: %+v", status)
				}
				root := h.instanceNode(t, h.scenario.InstanceIDs[refused])
				node, err := root.Child(driver.NodeID("read-cycle"))
				if err != nil {
					t.Fatal(err)
				}
				var answer struct{ Value struct{ Encoded []byte } }
				plantLoggerDecode(t, h.mcpCall(t, "driver_member_get", map[string]any{"key": driver.MemberKey{
					Namespace: driver.NamespaceID(managedHostKind()), Instance: root.Instance,
					Node: driver.NodeID(node.NodeID()), Local: "last-cycle",
				}}), &answer)
				var cycle struct {
					Outcome, Reason string
					Gateway         struct{ CardReason string }
				}
				if err := json.Unmarshal(answer.Value.Encoded, &cycle); err != nil {
					t.Fatal(err)
				}
				if cycle.Outcome != "INSUFFICIENT_EVIDENCE" || cycle.Reason != "gateway_identity_mismatch" ||
					cycle.Gateway.CardReason != "BASIC_IDENTITY_CONFLICT" {
					t.Fatalf("refusal is not explicit: %+v", cycle)
				}
				for _, node := range []string{string(h.scenario.InstanceIDs[refused]), refused + "/1", refused + "/1/meter"} {
					if values := h.attributes(t, refused, node); len(values) != 0 {
						t.Fatalf("the refused instance serves native values on %q: %v", node, values)
					}
				}
				for _, graph := range []bool{false, true} {
					asset := h.semantic(t, refused, graph).Assets[0]
					if asset.Snapshot != nil || asset.Reason != "semantic.read.reason.snapshot_unavailable" {
						t.Fatalf("the refused instance published: graph %v, reason %q", graph, asset.Reason)
					}
				}
			})
			// The refusal stops before any plant, unit or meter value read.
			_, frames := peers[refused].traffic()
			keys := make([]plantLoggerWireKey, 0, len(frames))
			for _, frame := range frames {
				keys = append(keys, frame.key)
			}
			if !slices.Equal(keys, scenario.schedule()[:inverterDongleIdentification]) {
				t.Fatalf("requests of the refused instance: %d, want the %d identification reads", len(keys), inverterDongleIdentification)
			}
		})

		t.Run("startup_retry", func(t *testing.T) {
			retry := scenario.requests("startup_retry")
			sent := link.traffic()
			connections, _ := peers[faulted].traffic()
			if !dropped.Load() || len(sent) < len(retry) || !slices.Equal(sent[:len(retry)], retry) || connections != 1 {
				t.Fatalf("the unanswered first request was not repeated on its connection: %d connections, %d requests", connections, len(sent))
			}
		})

		t.Run("normal", func(t *testing.T) {
			connections, frames := peers[healthy].traffic()
			keys := make([]plantLoggerWireKey, 0, len(frames))
			for i, frame := range frames {
				keys = append(keys, frame.key)
				if i > 0 && frame.at.Sub(frames[i-1].at) < scenario.gap()*9/10 {
					t.Errorf("request %d followed its predecessor after %s", i, frame.at.Sub(frames[i-1].at))
				}
			}
			// The schedule addresses the identity unit and the one configured unit.
			if connections != 1 || !slices.Equal(keys, scenario.schedule()) {
				t.Fatalf("acquisition: %d connections, %d requests, want the replay schedule of %d",
					connections, len(keys), len(scenario.schedule()))
			}
			status := h.status(t, h.scenario.InstanceIDs[healthy])
			if status.Family != scenario.Family || !status.Qualified || status.Disposition != "COMPLETE" || len(status.Children) != 1 {
				t.Fatalf("native identity: %+v", status)
			}
			child := status.child(t, 1)
			if child.Evidence != "CURRENT" || child.Reason != "read" || child.Resource == "" || child.IdentityLinkState != "qualified" {
				t.Fatalf("native unit: %+v", child)
			}
			plant := string(h.scenario.InstanceIDs[healthy])
			want := inverterDongleWant(plant, healthy)

			t.Run("native_mcp", func(t *testing.T) {
				plantLoggerQuiet(t, peers[healthy], func() {
					// Consumption and grid exchange are on the wire and are not served.
					served := h.attributes(t, healthy, plant)
					if !maps.Equal(served, map[string]string{
						"plant.plant_ac_power": "6.9 kW VALUE", "plant.plant_dc_input_power": "7.25 kW VALUE",
					}) {
						t.Errorf("plant attributes: %v", served)
					}
					h.requireNative(t, healthy, healthy+"/1", map[string]string{
						"active_power": "0.466 kW VALUE", "input_power": "0.486 kW VALUE",
						"rated_power": "8 kW VALUE", "active_limit": "8.8 kW VALUE",
						"energy_accumulated": "15000 kWh VALUE",
					})
					h.requireNative(t, healthy, healthy+"/1/meter", map[string]string{
						"active_power": "34e2 W positive_export", "export_active_energy": "123456e-2 kWh",
						"import_active_energy": "65432e-2 kWh", "phase_a_voltage": "2301e-1 V",
						"phase_a_current": "512e-2 A", "phase_a_active_power": "11e2 W positive_export",
					})
					root := h.instanceNode(t, h.scenario.InstanceIDs[healthy])
					node, err := root.Child(driver.NodeID(healthy + "/1"))
					if err != nil {
						t.Fatal(err)
					}
					wrong := driver.MemberKey{Namespace: driver.NamespaceID(managedHostKind()),
						Instance: driver.InstanceKey(h.scenario.InstanceIDs[faulted]), Node: driver.NodeID(node.NodeID()), Local: "last-cycle"}
					if result := h.mcpCall(t, "driver_member_get", map[string]any{"key": wrong}); !result.isError {
						t.Error("a native key with another instance was accepted")
					}
				})
			})
			var served map[inverterDongleKey]inverterDongleQuantity
			for _, surface := range []struct {
				name  string
				graph bool
			}{{"semantic_mcp", false}, {"graphql", true}} {
				t.Run(surface.name, func(t *testing.T) {
					plantLoggerQuiet(t, peers[healthy], func() {
						got := h.quantities(t, healthy, surface.graph)
						inverterDongleRequireServed(t, plant, got, want)
						for key := range want {
							if !got[key].received.Equal(status.CompletedAt) {
								t.Errorf("%+v observed at %s, acquisition completed at %s", key, got[key].received, status.CompletedAt)
							}
						}
						if id := got[inverterDongleKey{"pv.ac.aggregate_active_power", "resource.inverter", healthy + "/1#1"}].resource; id != child.Resource {
							t.Errorf("unit resource %q differs from the native resource %q", id, child.Resource)
						}
						if served != nil && !maps.Equal(served, got) {
							t.Error("the two semantic surfaces differ")
						}
						served = got
					})
				})
			}
		})

		t.Run("degraded", func(t *testing.T) {
			plantLoggerQuiet(t, peers[faulted], func() {
				child := h.status(t, h.scenario.InstanceIDs[faulted]).child(t, 1)
				if child.Evidence != "STALE" || child.Reason != "child_exception" {
					t.Fatalf("the refused read gave no explicit reason: %+v", child)
				}
				h.requireNative(t, faulted, faulted+"/1", map[string]string{
					"active_power": "kW UNKNOWN", "input_power": "kW UNKNOWN", "energy_accumulated": "15000 kWh VALUE",
				})
				plant := string(h.scenario.InstanceIDs[faulted])
				want := inverterDongleWant(plant, faulted)
				delete(want, inverterDongleKey{"pv.ac.aggregate_active_power", "resource.inverter", faulted + "/1#1"})
				delete(want, inverterDongleKey{"pv.dc.aggregate_power", "resource.inverter", faulted + "/1#1"})
				for _, graph := range []bool{false, true} {
					got := h.quantities(t, faulted, graph)
					inverterDongleRequireServed(t, plant, got, want)
					for key := range got {
						if key.fact == "pv.ac.aggregate_active_power" || key.fact == "pv.dc.aggregate_power" {
							t.Errorf("a value without evidence was served: %+v %q", key, got[key].value)
						}
					}
				}
			})
		})
	})
}

func TestComposedInverterDongleLifecycle(t *testing.T) {
	scenario := loadInverterDongleScenario(t)

	// A stop during the first acquisition ends it long before its budget.
	t.Run("stop_during_acquisition", func(t *testing.T) {
		const label = "barn"
		peer := scenario.serve(t, "127.0.0.1:0", nil)
		h := scenario.open(t, map[string]string{label: peer.listener.Addr().String()}, scenario.acquisition())
		m06Wait(t, func() bool { _, frames := peer.traffic(); return len(frames) >= 2 })
		plantLoggerDecision(t, h.plantLoggerReads, label, life.MethodStop, life.ObservedStopped)
		m06Wait(t, func() bool { return peer.joined(0) })
		plantLoggerQuiet(t, peer, func() {
			asset := h.semantic(t, label, true).Assets[0]
			if asset.Snapshot != nil || asset.Reason == "" {
				t.Fatal("a stopped start published")
			}
		})
		if connections, frames := peer.traffic(); connections != 1 || len(frames) >= inverterDongleIdentification {
			t.Fatalf("stopped start: %d connections, %d requests", connections, len(frames))
		}
	})

	// A stop in mid acquisition whose close the driver cannot confirm leaves the
	// instance quarantined, so the host admits no successor.
	t.Run("unconfirmed_close", func(t *testing.T) {
		const label = "barn"
		peer := scenario.serve(t, "127.0.0.1:0", nil)
		h := scenario.open(t, map[string]string{label: peer.listener.Addr().String()}, scenario.acquisition(),
			inverterDongleFactories(func(_ driver.InstancePlan, instance driver.Instance) driver.Instance {
				return inverterDongleUnconfirmed{instance}
			})...)
		m06Wait(t, func() bool { _, frames := peer.traffic(); return len(frames) >= 2 })
		plantLoggerDecision(t, h.plantLoggerReads, label, life.MethodStop, life.ObservedFailed)
		failed := h.await(t, label, life.ObservedFailed)
		if failed.Reason != life.ReasonCloseUnconfirmed || !failed.SafetyQuarantined || failed.Epoch == "" || failed.Generation != 1 {
			t.Fatalf("unconfirmed close: %+v", failed)
		}
		m06Wait(t, func() bool { return peer.joined(0) })
		declarations := h.bindings.declarations()
		ref := declarations.refs[h.scenario.InstanceIDs[label]]
		stopped, err := declarations.snapshot(ref)
		if err != nil {
			t.Fatal(err)
		}
		_, sent := peer.traffic()
		var refusal *life.Refusal
		for {
			_, err = declarations.setDesired(h.ctx, ref, life.MethodStart, stopped.DesiredRevision)
			// The stopped state may be served before its work slot is pruned.
			if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy || h.ctx.Err() != nil {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if !errors.As(err, &refusal) || refusal.Code != life.RefusalFailedPrecondition || refusal.Row != 7 {
			t.Fatalf("a restart after an unconfirmed close was not refused: %v", err)
		}
		plantLoggerQuiet(t, peer, func() {
			after, err := declarations.snapshot(ref)
			if err != nil || after.ObservedState != life.ObservedFailed || !after.SafetyQuarantined ||
				after.Epoch != failed.Epoch || after.Generation != failed.Generation {
				t.Fatalf("a successor generation followed an unconfirmed close: %+v after %+v, %v", after, failed, err)
			}
			for _, graph := range []bool{false, true} {
				asset := h.semantic(t, label, graph).Assets[0]
				if asset.Snapshot != nil || asset.Reason == "" {
					t.Fatal("a stopped start published after its unconfirmed close")
				}
			}
		})
		if connections, frames := peer.traffic(); connections != 1 || len(frames) != len(sent) || len(frames) >= inverterDongleIdentification {
			t.Fatalf("unconfirmed close: %d connections, %d requests after %d", connections, len(frames), len(sent))
		}
	})

	// One host runs every remaining case, and each instance keeps its own
	// schedule. The waits that the driver forces in sequence are the first
	// periodic read of the reset instance, the whole start of its successor and
	// the first periodic read of that successor. The other cases use their own
	// instances during the successor's start.
	//
	// A served read is shown to add no wire traffic only while its source is
	// silent. Each live source is therefore read while its periodic publication
	// is held: the driver sends nothing until that publication returns.
	const target, sibling, offline, silenced, departing = "recovery", "sibling", "offline", "attic", "yard"
	successor, retired := scenario.Responses["successor"], scenario.Responses["retired"]
	var arm atomic.Bool
	held := make(chan plantLoggerFrame, 1)
	releaseReply := make(chan struct{})
	// The write of the retired reply on the connection that asked for it.
	type peerWrite struct {
		sent, length int
		writeErr     error
		resetErr     error
	}
	released := make(chan peerWrite, 1)
	ports := map[string]*inverterDonglePort{
		target: newInverterDonglePort(), sibling: newInverterDonglePort(),
		silenced: newInverterDonglePort(), departing: newInverterDonglePort(),
	}
	// Every live source of these cases refuses the battery groups on every
	// connection. Its periodic read is then short, and the host retains less to
	// read for every surface: an /mcp snapshot has a read deadline.
	noBattery := func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
		if inverterDongleBattery(frame.key) {
			return slices.Clone(inverterDongleRefused)
		}
		return reply
	}
	healthy := scenario.serve(t, "127.0.0.1:0", noBattery)
	var successorReads atomic.Int32
	peer := scenario.serveReporting(t, func(frame plantLoggerFrame, reply []byte, done <-chan struct{}) []byte {
		// The start of the successor reads this request once, so its second read
		// belongs to the first periodic read, whose publication is then held.
		if frame.connection == 1 && retired.matches(frame) && successorReads.Add(1) == 2 {
			ports[target].hold.Store(true)
		}
		if frame.connection == 1 && successor.matches(frame) {
			return successor.Reply
		}
		if inverterDongleBattery(frame.key) {
			return slices.Clone(inverterDongleRefused)
		}
		if frame.connection != 0 || !retired.matches(frame) || !arm.Load() {
			return reply
		}
		select {
		case held <- frame:
		case <-done:
			return nil
		}
		select {
		case <-releaseReply:
			return retired.Reply
		case <-done:
			return nil
		}
	}, func(conn *net.TCPConn, connection int, frame []byte, sent int, err error) {
		if connection == 0 && len(frame) > 7 && bytes.Equal(frame[7:], retired.Reply) {
			ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
			defer cancel()
			released <- peerWrite{sent, len(frame), err, inverterDongleReplyReset(ctx, conn, err)}
		}
	})
	departed := scenario.serve(t, "127.0.0.1:0", noBattery)
	silent := scenario.unanswered(t, "child_timeout")
	// The replayed read repeats its unanswered request this many times. The
	// publication of the read that follows is held, so the status keeps
	// describing the timed out read.
	var attempts int32
	for _, key := range scenario.requests("child_timeout") {
		if key == silent {
			attempts++
		}
	}
	var withhold atomic.Bool
	var withheld atomic.Int32
	quiet := scenario.serve(t, "127.0.0.1:0", noBattery)
	link := serveInverterDongleLink(t, quiet.listener.Addr().String(), func(key plantLoggerWireKey) bool {
		if withheld.Load() == attempts {
			ports[silenced].hold.Store(true)
			withheld.Add(1)
			return false
		}
		if withhold.Load() && withheld.Load() < attempts && key == silent {
			withheld.Add(1)
			return true
		}
		return false
	})
	h := scenario.open(t, map[string]string{
		sibling: healthy.listener.Addr().String(), target: peer.listener.Addr().String(), offline: h08OfflineAddress(t),
		silenced: link.address, departing: departed.listener.Addr().String(),
	}, 5*scenario.acquisition(), inverterDongleFactories(func(plan driver.InstancePlan, instance driver.Instance) driver.Instance {
		for label, port := range ports {
			if string(plan.Instance) == string(scenario.InstanceIDs[label]) {
				return inverterDonglePortInstance{instance, port}
			}
		}
		return instance
	})...)
	// The held publications are released before the host closes.
	release := ports[silenced].unhold
	t.Cleanup(release)
	ports[departing].late = make(chan error, 1)
	for _, label := range []string{target, sibling, departing} {
		t.Cleanup(ports[label].unhold)
	}
	firstFailure := h.await(t, offline, life.ObservedBackoff)
	if firstFailure.Reason != life.ReasonRetryScheduled || firstFailure.NextAttempt < 1 {
		t.Fatalf("offline instance did not schedule a retry: %+v", firstFailure)
	}
	running := h.await(t, target, life.ObservedRunning)
	// The first periodic read of the reset instance is one cycle away. Its last
	// request gets no reply until the successor has published.
	_, startup := peer.traffic()
	arm.Store(true)
	h.await(t, sibling, life.ObservedRunning)
	ports[sibling].hold.Store(true)
	h.await(t, silenced, life.ObservedRunning)
	h.await(t, departing, life.ObservedRunning)
	// The next publication of this instance is that of its periodic read.
	ports[departing].hold.Store(true)
	// From here on one unit read of this instance gets no reply, beside the
	// cases of the other instances.
	withhold.Store(true)
	energy := func(label string) inverterDongleKey {
		return inverterDongleKey{"pv.energy.generated", "resource.pv_system", label + "/1"}
	}
	published := h.quantities(t, departing, true)[energy(departing)]
	if published.value != "54000000000 unit.joule" {
		t.Fatalf("observation of the instance to stop: %+v", published)
	}
	initial := h.quantities(t, target, true)[energy(target)]
	if initial.value != "54000000000 unit.joule" {
		t.Fatalf("initial observation: %+v", initial)
	}
	select {
	case <-held:
	case <-h.ctx.Done():
		t.Fatal("the periodic read did not reach the first connection")
	}
	connections, oldTraffic := peer.traffic()
	if connections != 1 || len(oldTraffic) <= len(startup) {
		t.Fatalf("held refresh: %d connections, %d requests after %d", connections, len(oldTraffic), len(startup))
	}

	// The periodic read repeats the replayed refresh up to the held request.
	if refresh := oldTraffic[len(startup):]; !slices.Equal(wireKeys(refresh), scenario.requests("guard_held")) {
		t.Fatalf("periodic read: %d requests, want the %d of the replayed refresh", len(refresh), len(scenario.requests("guard_held")))
	}
	// The publication port of this generation admits a publication now, so its
	// refusal after the successor starts comes from the fence alone.
	sessions, _ := ports[target].recorded()
	if len(sessions) != 1 {
		t.Fatalf("%d sessions of the first generation", len(sessions))
	}
	predecessor := sessions[0]
	open, err := predecessor.Publisher().Begin(h.ctx)
	if err != nil {
		t.Fatalf("the live generation was refused a publication: %v", err)
	}
	if err := open.Abort(h.ctx); err != nil {
		t.Fatal(err)
	}

	// The peer keeps the reply to the held request until the successor has
	// published, so the first generation is stopped with its read unanswered.
	// The successor then makes its whole start beside the next three cases.
	plantLoggerDecision(t, h.plantLoggerReads, target, life.MethodStop, life.ObservedStopped)
	plantLoggerDecision(t, h.plantLoggerReads, target, life.MethodStart, life.ObservedStarting)

	var before inverterDongleQuantity
	t.Run("partial_failure", func(t *testing.T) {
		port := ports[sibling]
		select {
		case <-port.held:
		case <-h.ctx.Done():
			t.Fatal("no periodic read of the healthy sibling reached its publication")
		}
		defer port.unhold()
		plantLoggerQuiet(t, healthy, func() {
			for _, graph := range []bool{false, true} {
				got := h.quantities(t, sibling, graph)
				inverterDongleRequireServed(t, string(h.scenario.InstanceIDs[sibling]), got,
					inverterDongleWant(string(h.scenario.InstanceIDs[sibling]), sibling))
				before = got[energy(sibling)]
				failed := h.semantic(t, offline, graph).Assets[0]
				if failed.Snapshot != nil || failed.Reason == "" {
					t.Fatal("the unreachable instance was served as live")
				}
			}
		})
		ref := h.bindings.declarations().refs[h.scenario.InstanceIDs[offline]]
		status, err := awaitInverterDongleRetry(h.ctx, firstFailure, func() (life.Status, <-chan struct{}, error) {
			return h.bindings.host.site.Watch(ref)
		})
		if err != nil {
			t.Fatalf("no further bounded start of the unreachable instance: %+v after %+v, %v", status, firstFailure, err)
		}
		// Each instance serves its own source and resources.
		for _, other := range []inverterDongleQuantity{initial, published} {
			if other.source == before.source || other.resource == before.resource {
				t.Fatalf("instances share an identity: %+v, sibling %+v", other, before)
			}
		}
	})

	var departedTraffic []plantLoggerFrame
	t.Run("cleanup", func(t *testing.T) {
		// The stop finds a periodic read of this instance on its way to
		// publication. The driver resumes it once the host has fenced the
		// generation.
		port := ports[departing]
		select {
		case <-port.held:
		case <-h.ctx.Done():
			t.Fatal("no periodic read of the instance to stop reached its publication")
		}
		// The stop has a live publication to retract.
		if live := h.quantities(t, departing, true)[energy(departing)]; live != published {
			t.Fatalf("the publication was not live before the stop: %+v, published %+v", live, published)
		}
		plantLoggerDecision(t, h.plantLoggerReads, departing, life.MethodStop, life.ObservedStopped)
		select {
		case err := <-port.late:
			if err == nil || !strings.Contains(err.Error(), "the generation is fenced") {
				t.Errorf("the publication that the stop overtook was not fenced: %v", err)
			}
		default:
			t.Fatal("the held publication did not resume")
		}
		m06Wait(t, func() bool { return departed.joined(0) })
		_, departedTraffic = departed.traffic()
		plantLoggerQuiet(t, departed, func() {
			for _, graph := range []bool{false, true} {
				stopped := h.semantic(t, departing, graph).Assets[0]
				if stopped.Snapshot != nil || stopped.Reason != "semantic.read.reason.source_unavailable" {
					t.Fatalf("stopped source remains live: %s", stopped.Reason)
				}
			}
			if served := h.attributes(t, departing, departing+"/1", "active_power", "energy_accumulated"); !maps.Equal(served, map[string]string{
				"active_power": "unavailable", "energy_accumulated": "unavailable",
			}) {
				t.Fatalf("stopped instance still serves native values: %v", served)
			}
		})
		plantLoggerRequireState(t, h.plantLoggerReads, sibling, life.ObservedRunning)
		after := h.quantities(t, sibling, true)[energy(sibling)]
		if after.value != before.value || after.source != before.source || after.epoch != before.epoch ||
			after.resource != before.resource || after.generation != before.generation {
			t.Fatalf("healthy sibling changed: %+v -> %+v", before, after)
		}
		if connections, _ := departed.traffic(); connections != 1 {
			t.Fatalf("cleanup reopened the stopped source: %d connections", connections)
		}
		if connections, _ := healthy.traffic(); connections != 1 {
			t.Fatalf("healthy sibling opened %d connections", connections)
		}
	})

	// A later read of one unit that gets no reply marks that unit, with a reason.
	t.Run("child_timeout", func(t *testing.T) {
		select {
		case <-ports[silenced].held:
		case <-h.ctx.Done():
			t.Fatalf("no read followed the unanswered one: %d requests withheld", withheld.Load())
		}
		child := h.status(t, h.scenario.InstanceIDs[silenced]).child(t, 1)
		if child.Evidence != "STALE" || child.Reason != "child_timeout" {
			t.Fatalf("unanswered read: %+v", child)
		}
		// The withholding may begin inside a running read, so the replayed read is
		// looked for as one unbroken run of requests.
		want := scenario.requests("child_timeout")
		sent := link.traffic()
		found := false
		for i := range len(sent) - len(want) + 1 {
			found = found || slices.Equal(sent[i:i+len(want)], want)
		}
		if !found {
			t.Fatalf("timed out read: %d requests, want the %d of the replay", len(sent), len(want))
		}
	})

	// The driver's own stop cannot join a read whose publication does not
	// return, so it reports the close as unconfirmed and no successor starts.
	t.Run("driver_unconfirmed_close", func(t *testing.T) {
		port := ports[silenced]
		running, err := h.bindings.declarations().snapshot(h.bindings.declarations().refs[h.scenario.InstanceIDs[silenced]])
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-port.held:
		default:
			t.Fatal("no periodic publication is held")
		}
		plantLoggerDecision(t, h.plantLoggerReads, silenced, life.MethodStop, life.ObservedFailed)
		failed := h.await(t, silenced, life.ObservedFailed)
		if failed.Reason != life.ReasonCloseUnconfirmed || !failed.SafetyQuarantined ||
			failed.Epoch != running.Epoch || failed.Generation != running.Generation {
			t.Fatalf("unconfirmed close: %+v after %+v", failed, running)
		}
		m06Wait(t, func() bool { _, reports := port.recorded(); return len(reports) != 0 })
		if _, reports := port.recorded(); reports[0].Confirmed || !errors.Is(reports[0].Err, context.DeadlineExceeded) {
			t.Fatalf("the driver did not report its unconfirmed close: %+v", reports[0])
		}
		declarations := h.bindings.declarations()
		ref := declarations.refs[h.scenario.InstanceIDs[silenced]]
		stopped, err := declarations.snapshot(ref)
		if err != nil {
			t.Fatal(err)
		}
		var refusal *life.Refusal
		for {
			_, err = declarations.setDesired(h.ctx, ref, life.MethodStart, stopped.DesiredRevision)
			if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy || h.ctx.Err() != nil {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if !errors.As(err, &refusal) || refusal.Code != life.RefusalFailedPrecondition || refusal.Row != 7 {
			t.Fatalf("a restart after an unconfirmed close was not refused: %v", err)
		}
		release()
		if sessions, _ := port.recorded(); len(sessions) != 1 {
			t.Fatalf("a successor was started: %d sessions", len(sessions))
		}
	})

	var fresh inverterDongleQuantity
	if !t.Run("reset", func(t *testing.T) {
		successorStatus := h.await(t, target, life.ObservedRunning)
		// A restart opens a new lifecycle epoch, whose generations count from one.
		if successorStatus.Epoch == running.Epoch || successorStatus.Epoch == "" || successorStatus.Generation != 1 ||
			successorStatus.Revision <= running.Revision {
			t.Fatalf("restart did not open a new lifecycle generation: %+v after %+v", successorStatus, running)
		}
		fresh = h.quantities(t, target, true)[energy(target)]
		// Source generations are local to their epoch.
		if fresh.value != "57600000000 unit.joule" || fresh.resource != initial.resource || fresh.source != initial.source ||
			fresh.epoch == initial.epoch || !fresh.received.After(initial.received) {
			t.Fatalf("restart did not establish fresh data in a successor scope: %+v -> %+v", initial, fresh)
		}
		// Meanwhile the sibling has published again, and the instance that was
		// stopped has stayed stopped.
		continued := h.quantities(t, sibling, true)[energy(sibling)]
		if continued.value != before.value || continued.source != before.source || continued.epoch != before.epoch ||
			continued.resource != before.resource || continued.generation != before.generation ||
			!continued.received.After(before.received) {
			t.Fatalf("healthy sibling did not continue: %+v -> %+v", before, continued)
		}
		plantLoggerRequireState(t, h.plantLoggerReads, departing, life.ObservedStopped)
		if connections, frames := departed.traffic(); connections != 1 || len(frames) != len(departedTraffic) {
			t.Fatalf("the stopped source was used again: %d connections, %d requests after %d",
				connections, len(frames), len(departedTraffic))
		}
	}) {
		return
	}
	t.Run("stale_generation", func(t *testing.T) {
		_, reports := ports[target].recorded()
		if len(reports) != 1 || !reports[0].Confirmed || reports[0].Err != nil {
			t.Fatalf("the retired driver did not confirm its stop: %+v", reports)
		}
		// The peer sees the end of requests while it still holds the reply.
		peer.mu.Lock()
		original := peer.conns[0]
		peer.mu.Unlock()
		if err := original.SetReadDeadline(time.Now().Add(rctlBound)); err != nil {
			t.Fatal(err)
		}
		var next [1]byte
		n, endErr := original.Read(next[:])
		if n != 0 || (!errors.Is(endErr, io.EOF) && !errors.Is(endErr, unix.ECONNRESET)) {
			t.Fatalf("expected FIN or reset on the retired path after successor publication: %d bytes, %v", n, endErr)
		}
		t.Logf("retired transport before release: %v", endErr)
		if err := original.SetReadDeadline(time.Time{}); err != nil {
			t.Fatal(err)
		}
		select {
		case write := <-released:
			t.Fatalf("the retired reply left the peer early: %+v", write)
		default:
		}
		// The client must reset the connection in response to the held reply.
		close(releaseReply)
		select {
		case write := <-released:
			if write.resetErr != nil {
				t.Fatalf("no client reset after the retired reply: wrote %d of %d bytes (%v), witness error %v",
					write.sent, write.length, write.writeErr, write.resetErr)
			}
			t.Logf("client reset after the retired reply on the original connection: wrote %d of %d bytes (%v)",
				write.sent, write.length, write.writeErr)
		case <-h.ctx.Done():
			t.Fatal("the peer did not send the retired reply")
		}
		m06Wait(t, func() bool { return peer.joined(0) })
		// A completion of the retired generation that reaches its publication
		// port after the successor published is refused there.
		late, err := predecessor.Publisher().Begin(h.ctx)
		if err == nil {
			_ = late.Abort(h.ctx)
			t.Fatal("the retired generation was admitted to publish after its successor")
		}
		if !strings.Contains(err.Error(), "the generation is fenced") {
			t.Fatalf("the retired publication was refused for another reason: %v", err)
		}
		select {
		case <-ports[target].held:
		case <-h.ctx.Done():
			t.Fatal("no periodic read of the successor reached its publication")
		}
		plantLoggerQuiet(t, peer, func() {
			for _, graph := range []bool{false, true} {
				got := h.quantities(t, target, graph)
				if got[energy(target)] != fresh {
					t.Fatalf("the retired reply changed the successor observation: %+v -> %+v", fresh, got[energy(target)])
				}
				for key, quantity := range got {
					if quantity.value == "61200000000 unit.joule" || quantity.epoch != fresh.epoch {
						t.Fatalf("a retired value was served: %+v %+v", key, quantity)
					}
				}
			}
			h.requireNative(t, target, target+"/1", map[string]string{
				"energy_accumulated": "16000 kWh VALUE",
			})
		})
		connections, frames := peer.traffic()
		old := 0
		for _, frame := range frames {
			if frame.connection == 0 {
				old++
			}
		}
		if connections != 2 || old != len(oldTraffic) {
			t.Fatalf("retired transport reopened or sent after the stop: %d connections, %d old requests", connections, old)
		}
	})
}

// inverterDongleRefused is exception 3 to a holding register read. The driver
// does not send a group again after it.
var inverterDongleRefused = []byte{0x83, 0x03}

// inverterDongleBattery reports a holding register read of a battery group.
func inverterDongleBattery(key plantLoggerWireKey) bool {
	if len(key.pdu) != 5 || key.pdu[0] != 0x03 {
		return false
	}
	offset := binary.BigEndian.Uint16([]byte(key.pdu[1:3]))
	return offset >= 37000 && offset < 37100 || offset >= 37700 && offset < 38500
}

func wireKeys(frames []plantLoggerFrame) []plantLoggerWireKey {
	keys := make([]plantLoggerWireKey, 0, len(frames))
	for _, frame := range frames {
		keys = append(keys, frame.key)
	}
	return keys
}
