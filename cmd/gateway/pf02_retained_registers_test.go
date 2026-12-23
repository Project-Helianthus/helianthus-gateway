package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/releasecheck"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestPF02HostedRetainedRegisterReceipt(t *testing.T) {
	const boilerPoint = "flame_sensing_asic_output"
	const controllerPoint = "zone_room_temperature"
	for _, scope := range []struct {
		name           string
		withController bool
		wantPoints     []string
	}{
		{"boiler-only", false, []string{boilerPoint}},
		{"controller-capable", true, []string{boilerPoint, controllerPoint}},
	} {
		t.Run(scope.name, func(t *testing.T) {
			flight := &pf02Flight{entered: make(chan struct{}), release: make(chan struct{})}
			wire := &pf02Wire{
				connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
				flight:               flight,
			}
			if !scope.withController {
				clear(wire.site.b524)
			}
			ctx, client, before := pf02StartGateway(t, wire, scope.withController)
			inventoryStarted := time.Now()
			// The driver also registers a device node for the function module of the
			// controller fixture, with the method and, as the module reports no
			// serial number, without retained replies.
			modules := 0
			if scope.withController {
				modules = 1
			}
			busNode, keys := pf02WaitForMethods(t, ctx, client, len(scope.wantPoints)+modules)
			keys = pf02WithoutModules(t, ctx, client, keys, modules)
			t.Logf("paginated method inventory took %s", time.Since(inventoryStarted))
			readsStarted := time.Now()

			expected := make(map[driver.MemberKey]pf02RetainedRow, len(keys))
			var lastErr error
			lastNames := make([][]string, len(keys))
			defer func() {
				if t.Failed() {
					t.Logf("last retained read error: %v; points per node: %v", lastErr, lastNames)
				}
			}()
			publications, cancelPublications := context.WithTimeout(ctx, pf02PhaseTimeout)
			defer cancelPublications()
			awaitConnectedCondition(t, publications, "retained publications", func() bool {
				clear(expected)
				seen := make(map[string]bool, len(keys))
				for i, key := range keys {
					rows, err := pf02CallRegisters(publications, client, key, nil)
					if err != nil {
						lastErr = err
						return false
					}
					lastNames[i] = lastNames[i][:0]
					for _, row := range rows {
						lastNames[i] = append(lastNames[i], row.Name)
						for _, name := range scope.wantPoints {
							if row.Name != name || row.Selector.Instance != 0 {
								continue
							}
							if other, ok := expected[key]; ok {
								t.Fatalf("scope %v returned both %q and %q", key, other.Name, row.Name)
							}
							if seen[name] {
								t.Fatalf("point %q was retained on two device nodes", name)
							}
							seen[name] = true
							expected[key] = row
						}
					}
				}
				return len(expected) == len(keys)
			})
			cancelPublications()

			if before.arbitrations == 0 || before.symbols == 0 {
				t.Fatalf("acquisition did not use the managed transport: %+v", before)
			}
			for _, key := range keys {
				want := expected[key]
				other := controllerPoint
				if want.Name == controllerPoint {
					other = boilerPoint
				}
				rows, err := pf02CallRegisters(ctx, client, key, nil)
				if err != nil {
					t.Fatal(err)
				}
				var selected []pf02RetainedRow
				for _, row := range rows {
					switch row.Name {
					case want.Name:
						if row.Selector.Instance == want.Selector.Instance {
							selected = append(selected, row)
						}
					case other:
						t.Errorf("scope %v exposed the other device's point %q", key, row.Name)
					}
				}
				if len(selected) != 1 || len(selected[0].Raw) == 0 || selected[0].ReceivedAt.IsZero() {
					t.Fatalf("scope %v did not retain one complete %q observation: %+v", key, want.Name, selected)
				}
				want = selected[0]
				if want.Name == controllerPoint {
					var native struct{ Native string }
					if err := json.Unmarshal(want.Native, &native); err != nil || native.Native != "20.5" {
						t.Fatalf("controller native value = %s, want 20.5: %v", want.Native, err)
					}
				} else if !bytes.Equal(want.Native, []byte("null")) {
					t.Fatalf("opaque boiler point has a decoded value: %s", want.Native)
				}
				rows, err = pf02CallRegisters(ctx, client, key, map[string]any{
					"name": want.Name, "group": want.Selector.Group, "instance": want.Selector.Instance,
				})
				if err != nil {
					t.Fatal(err)
				}
				pf02CheckRetained(t, rows, want)
				for _, filter := range []map[string]any{{"group": 255}, {"instance": 255}, {"name": other}} {
					if rows, err := pf02CallRegisters(ctx, client, key, filter); err != nil || len(rows) != 0 {
						t.Errorf("scope %v filter %v returned %d rows: %v", key, filter, len(rows), err)
					}
				}
			}
			key := keys[len(keys)-1]
			for _, bad := range []struct {
				field string
				key   driver.MemberKey
				code  string
			}{
				{"namespace", driver.MemberKey{Namespace: "fixture.other", Instance: key.Instance, Node: key.Node, Local: key.Local}, "dangling_reference"},
				{"instance", driver.MemberKey{Namespace: key.Namespace, Instance: "other", Node: key.Node, Local: key.Local}, "invalid_value"},
				{"node", driver.MemberKey{Namespace: key.Namespace, Instance: key.Instance, Node: busNode, Local: key.Local}, "dangling_reference"},
				{"local", driver.MemberKey{Namespace: key.Namespace, Instance: key.Instance, Node: key.Node, Local: "other"}, "dangling_reference"},
			} {
				_, err := pf02CallRegisters(ctx, client, bad.key, nil)
				var rejected *pf02ToolError
				if !errors.As(err, &rejected) || rejected.Code != bad.code {
					t.Errorf("altered %s: got %v, want %s", bad.field, err, bad.code)
				}
			}
			if after := wire.sent(); after != before {
				t.Fatalf("consumer wire activity changed from %+v to %+v", before, after)
			}
			t.Logf("%d device scopes, zero transport sends during %d consumer calls; retained reads took %s", len(keys), 5*len(keys)+4, time.Since(readsStarted))
		})
	}
}

func pf02WithdrawDuringSweep(ctx context.Context, wire *pf02Wire) (pf02WireActivity, error) {
	ctx, cancel := context.WithTimeout(ctx, pf02PhaseTimeout)
	defer cancel()
	release := sync.OnceFunc(func() { close(wire.flight.release) })
	stopRelease := context.AfterFunc(ctx, release)
	defer stopRelease()

	select {
	case <-wire.flight.entered:
	case <-ctx.Done():
		return pf02WireActivity{}, fmt.Errorf("waiting for the in-flight sweep read: %w", ctx.Err())
	}

	if err := heatingFactory().Withdraw(heatingInstanceKey); err != nil {
		return pf02WireActivity{}, err
	}
	withdrawn := wire.sent()
	release()
	// The adapter acknowledges completion of the very exchange suspended
	// at withdrawal, including its closing symbol.
	select {
	case <-wire.flight.drained:
	case <-ctx.Done():
		return pf02WireActivity{}, fmt.Errorf("joining the in-flight sweep read: %w", ctx.Err())
	}
	drained := wire.sent()
	if drained.symbols <= withdrawn.symbols || drained.arbitrations != withdrawn.arbitrations {
		return pf02WireActivity{}, fmt.Errorf("expected trailing symbols from the same arbitration: %+v -> %+v", withdrawn, drained)
	}
	return drained, nil
}

// pf02WithoutModules returns the keys of the other devices and requires the
// given number of function module keys, none of which yields a retained row.
func pf02WithoutModules(t *testing.T, ctx context.Context, client *http.Client, keys []driver.MemberKey, modules int) []driver.MemberKey {
	t.Helper()
	var others []driver.MemberKey
	for _, key := range keys {
		node := string(key.Node)
		name, err := base64.RawURLEncoding.DecodeString(node[strings.LastIndexByte(node, '/')+1:])
		if err != nil {
			t.Fatalf("device node %q: %v", node, err)
		}
		if !bytes.Contains(name, []byte("native.function_module_")) {
			others = append(others, key)
			continue
		}
		if rows, _ := pf02CallRegisters(ctx, client, key, nil); len(rows) != 0 {
			t.Fatalf("function module without a serial number returned %d retained rows", len(rows))
		}
	}
	if len(keys)-len(others) != modules {
		t.Fatalf("function module keys = %d, want %d: %v", len(keys)-len(others), modules, keys)
	}
	return others
}

func pf02WaitForMethods(t *testing.T, ctx context.Context, client *http.Client, want int) (driver.NodeID, []driver.MemberKey) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, pf02PhaseTimeout)
	defer cancel()
	var busNode driver.NodeID
	var keys []driver.MemberKey
	var lastErr error
	defer func() {
		if t.Failed() {
			t.Logf("last method inventory error: %v; discovered keys: %v", lastErr, keys)
		}
	}()
	awaitConnectedCondition(t, ctx, "hosted retained methods", func() bool {
		composed := gatewayComposedTree()
		if composed == nil {
			return false
		}
		bound, err := composed.Registry.Bind(heatingKind, heatingInstanceKey, 1)
		if err != nil {
			return false
		}
		root, err := tree.ParseNodePath("/" + string(bound.Root().ID))
		if err != nil {
			t.Fatal(err)
		}
		bus, err := root.Child("helianthus-ebusgo")
		if err != nil {
			t.Fatal(err)
		}
		busNode = driver.NodeID(bus.NodeID())
		children, err := pf02ListMembers(ctx, client, busNode, "node")
		lastErr = err
		if err != nil {
			return false
		}
		keys = keys[:0]
		for _, child := range children {
			if child.Descriptor.Contract == retainedPointContract {
				continue
			}
			methods, err := pf02ListMembers(ctx, client, child.Node, "method")
			lastErr = err
			if err != nil {
				return false
			}
			for _, method := range methods {
				if method.Key.Local == "retained_registers" {
					keys = append(keys, method.Key)
				}
			}
		}
		return len(keys) >= want
	})
	if len(keys) != want {
		t.Fatalf("retained methods: got %v, want %d", keys, want)
	}
	return busNode, keys
}

type pf02Member struct {
	Node       driver.NodeID    `json:"node"`
	Key        driver.MemberKey `json:"key"`
	Descriptor tree.Descriptor  `json:"descriptor"`
}

func pf02ListMembers(ctx context.Context, client *http.Client, node driver.NodeID, kind string) ([]pf02Member, error) {
	args := map[string]any{
		"namespace": heatingKind, "instance": heatingInstanceKey, "node": node, "kind": kind, "page_size": 100,
	}
	var members []pf02Member
	for {
		var page struct {
			Cut     tree.CutID   `json:"cut"`
			Members []pf02Member `json:"members"`
			Next    string       `json:"next"`
		}
		if err := pf02CallTool(ctx, client, "driver_members_list", args, &page); err != nil {
			return nil, err
		}
		members = append(members, page.Members...)
		if page.Next == "" {
			return members, nil
		}
		args["cut"], args["page_token"] = page.Cut, page.Next
	}
}

type pf02RetainedRow struct {
	Name       string
	Raw        []byte
	Native     json.RawMessage
	ReceivedAt time.Time
	Selector   struct {
		Group, Instance byte
	}
}

func pf02CheckRetained(t *testing.T, got []pf02RetainedRow, want pf02RetainedRow) {
	t.Helper()
	if len(got) != 1 || !reflect.DeepEqual(got[0], want) {
		t.Fatalf("retained document = %+v, want one unchanged observation %+v", got, want)
	}
}

func pf02CallRegisters(ctx context.Context, client *http.Client, key driver.MemberKey, filter map[string]any) ([]pf02RetainedRow, error) {
	if filter == nil {
		filter = map[string]any{}
	}
	input, err := json.Marshal(filter)
	if err != nil {
		return nil, err
	}
	var outcome struct {
		Native []byte `json:"native"`
		Error  string `json:"error"`
	}
	if err := pf02CallTool(ctx, client, "driver_method_call", map[string]any{"key": key, "input": input}, &outcome); err != nil {
		return nil, err
	}
	if outcome.Error != "" {
		return nil, errors.New(outcome.Error)
	}
	var rows []pf02RetainedRow
	if err := json.Unmarshal(outcome.Native, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

const (
	pf02PhaseTimeout  = 55 * time.Second
	pf02ReadPrimary   = 0xb5
	pf02ReadSecondary = 0x09
)

func rccOwnedConfig() gatewaycore.Config {
	cfg := gatewaycore.DefaultConfig()
	cfg.TransportConfig.Protocol = gatewaycore.TransportENH
	cfg.TransportConfig.Network = "tcp"
	return cfg
}

func pf02StartGateway(t *testing.T, wire *pf02Wire, withController bool) (context.Context, *http.Client, pf02WireActivity) {
	t.Helper()
	if withController {
		// Slots after the two fixture circuits report that they are absent.
		for instance := byte(2); instance <= 0x0A; instance++ {
			wire.site.local(0x02, instance, 0x0002, siteU16(0))
		}
	}

	listener := newM57Listener()
	listening := make(chan struct{})
	originalListen := listenHTTPControlPlane
	originalRelease := startGatewayReleaseChecker
	t.Cleanup(func() {
		listenHTTPControlPlane = originalListen
		startGatewayReleaseChecker = originalRelease
	})
	listenHTTPControlPlane = func(string, string) (net.Listener, error) {
		close(listening)
		return listener, nil
	}
	startGatewayReleaseChecker = func(*releasecheck.Checker, context.Context) {}

	wire.identities = map[byte]controllerlessDevice{
		connectedSiteAddresses.heatSource: {
			deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler")),
		},
	}
	targets := []byte{connectedSiteAddresses.heatSource}
	if withController {
		targets = append(targets, connectedSiteAddresses.controller)
		wire.identities[connectedSiteAddresses.controller] = controllerlessDevice{
			deviceID: "CTLV2", serialRaw: controllerlessSerialRaw("0000000001"),
		}
	}
	runCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	wire.flight.ctx = runCtx
	wire.flight.drained = make(chan struct{})
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = wire.listen(t)
	cfg.StartupProbeTargets = targets
	cfg.ScanOnStart = true
	cfg.ScanInterval = time.Hour
	cfg.ScanRequestTimeout = 100 * time.Millisecond
	cfg.StartupSource.Source = &connectedSiteAddresses.initiator
	cfg.EnableStaticSeedTable = false
	cfg.BroadcastListen = false
	cfg.ObserveFirstEnabled = false
	cfg.HTTPAddr = ":0"
	cfg.MDNSAdvertise = false
	cfg.PortalPath = ""
	cfg.PortalConfigRoot = t.TempDir()
	cfg.SemanticCachePath = filepath.Join(cfg.PortalConfigRoot, "semantic.json")
	cfg.BackgroundScanInterval = 0
	cfg.ScanSource = connectedSiteAddresses.initiator
	cfg.SemanticStateInterval = time.Hour
	cfg.SemanticConfigInterval = time.Hour
	cfg.SemanticDiscoveryInterval = time.Hour
	cfg.SemanticEnergyInterval = time.Hour
	cfg.SemanticRegulatorRecheckInterval = time.Hour
	cfg.SemanticRequestTimeout = 100 * time.Millisecond
	withRuntimeControlTestState(t, &cfg)
	client := &http.Client{
		Transport: &http.Transport{DialContext: listener.dial, DisableKeepAlives: true},
		Timeout:   pf02PhaseTimeout,
	}

	startupStarted := time.Now()
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = run(runCtx, cfg)
	}()
	t.Cleanup(func() {
		stop()
		<-done
		if runErr != nil {
			t.Errorf("managed gateway: %v", runErr)
		}
	})
	type withdrawalResult struct {
		activity pf02WireActivity
		err      error
	}
	withdrawn := make(chan withdrawalResult, 1)
	go func() {
		activity, err := pf02WithdrawDuringSweep(runCtx, wire)
		withdrawn <- withdrawalResult{activity, err}
	}()
	// Give control-plane startup its own bound so loading the standard MCP
	// catalog cannot consume the acquisition and consumer deadline.
	startup, cancelStartup := context.WithTimeout(runCtx, pf02PhaseTimeout)
	defer cancelStartup()
	select {
	case <-listening:
		t.Logf("control-plane startup took %s", time.Since(startupStarted))
	case <-done:
		t.Fatalf("managed gateway exited before HTTP startup: %v", runErr)
	case <-startup.Done():
		t.Fatalf("managed gateway did not start its HTTP listener: %v", startup.Err())
	}
	scan, cancelScan := context.WithTimeout(runCtx, pf02PhaseTimeout)
	defer cancelScan()
	factory := heatingFactory()
	var lastInventory string
	defer func() {
		if t.Failed() {
			t.Logf("last startup inventory: %s", lastInventory)
		}
	}()
	awaitConnectedCondition(t, scan, "startup inventory", func() bool {
		reg, err := factory.Registry(heatingInstanceKey)
		if err != nil {
			lastInventory = err.Error()
			return false
		}
		for _, target := range targets {
			entry, ok := reg.LookupEntrySnapshot(target)
			if !ok || entry.SerialNumber == "" {
				lastInventory = fmt.Sprintf("target %02x present=%t device=%s identity=%t", target, ok, entry.DeviceID, entry.SerialNumber != "")
				return false
			}
		}
		return true
	})
	select {
	case result := <-withdrawn:
		if result.err != nil {
			t.Fatal(result.err)
		}
		t.Logf("sweep drained through the owning transport: %+v", result.activity)
		return runCtx, client, result.activity
	case <-scan.Done():
		t.Fatal(scan.Err())
	}
	return nil, nil, pf02WireActivity{}
}

type pf02ToolError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (err *pf02ToolError) Error() string { return err.Message }

func pf02CallTool(ctx context.Context, client *http.Client, tool string, arguments any, data any) error {
	doc, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": tool, "arguments": arguments},
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://pf02.invalid/mcp", bytes.NewReader(doc))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("MCP HTTP status %s", resp.Status)
	}
	var rpc struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpc); err != nil {
		return err
	}
	if len(rpc.Result.Content) != 1 {
		return fmt.Errorf("MCP result has %d content items", len(rpc.Result.Content))
	}
	var envelope struct {
		Data  json.RawMessage `json:"data"`
		Error *pf02ToolError  `json:"error"`
	}
	if err := json.Unmarshal([]byte(rpc.Result.Content[0].Text), &envelope); err != nil {
		return err
	}
	if envelope.Error != nil {
		return envelope.Error
	}
	if rpc.Result.IsError {
		return errors.New(rpc.Result.Content[0].Text)
	}
	return json.Unmarshal(envelope.Data, data)
}

func TestPF02WireEscapedSymbols(t *testing.T) {
	wire := &pf02Wire{
		connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
	}
	const register = 0xaa00
	value := []byte{0xa9, 0xaa}
	wire.site.b509[register] = value
	ctx, cancel := context.WithTimeout(context.Background(), pf02PhaseTimeout)
	cfg := gatewaycore.DefaultConfig()
	wire.configure(&cfg)
	cfg.ScanSource = connectedSiteAddresses.initiator
	gateway, err := gatewaycore.New(ctx, cfg)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	gateway.Start(ctx)
	t.Cleanup(func() {
		cancel()
		<-gateway.Bus.Done()
		if err := gateway.Close(); err != nil {
			t.Error(err)
		}
	})
	request := (gatewaycore.PassiveClassifiedEvent{}).Request
	request.Source, request.Target = cfg.ScanSource, connectedSiteAddresses.heatSource
	request.Primary, request.Secondary = pf02ReadPrimary, pf02ReadSecondary
	request.Data = []byte{connectedSiteCommands.read, register >> 8, register & 0xff}
	reply, err := gateway.Bus.Send(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	want := append(bytes.Clone(request.Data), value...)
	if reply == nil || !bytes.Equal(reply.Data, want) {
		t.Fatalf("read returned %+v, want payload %x", reply, want)
	}
}

// Count at the transport edge while the existing publication wire supplies replies.
type pf02Wire struct {
	connectedBarrierWire
	arbitrations   atomic.Int64
	symbols        atomic.Int64
	barriers       atomic.Int64
	flight         *pf02Flight
	payloadEcho    atomic.Pointer[pf02PayloadEcho]
	session        atomic.Pointer[scriptedSession]
	accepted       atomic.Int64
	identities     map[byte]controllerlessDevice
	identityProbes atomic.Int64
	observeProbe   func(source, target byte)
}

type pf02PayloadEcho struct {
	idles int
	omit  bool
}

type pf02Flight struct {
	once             sync.Once
	drainOnce        sync.Once
	entered, release chan struct{}
	drained          chan struct{}
	ctx              context.Context
}

func (wire *pf02Wire) listen(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			session := &scriptedSession{conn: conn, index: int(wire.accepted.Add(1))}
			wire.session.Store(session)
			wire.serveAdapter(session)
			wire.session.CompareAndSwap(session, nil)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	return listener.Addr().String()
}

// Route the synthetic wire through the Gateway's existing adapter transport.
func (wire *pf02Wire) configure(cfg *gatewaycore.Config) {
	cfg.TransportConfig.Protocol = gatewaycore.TransportENH
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = "fixture.invalid:9999"
	cfg.TransportConfig.Dial = func(context.Context, string, string, time.Duration) (net.Conn, error) {
		client, peer := net.Pipe()
		go wire.serveAdapter(&scriptedSession{conn: peer})
		return client, nil
	}
}

func (*pf02Wire) ArbitrationSendsSource() bool { return true }

func (wire *pf02Wire) StartArbitration(source byte) error {
	if wire.flight != nil && source == retainedTestSource {
		wire.barriers.Add(1)
	} else {
		wire.arbitrations.Add(1)
	}
	wire.mu.Lock()
	defer wire.mu.Unlock()
	wire.pending = wire.pending[:0]
	wire.telegram = append(wire.telegram[:0], source)
	wire.escaped, wire.answered = false, false
	return nil
}

func (wire *pf02Wire) serveAdapter(session *scriptedSession) {
	const (
		requestSend  = 0x01
		requestStart = 0x02
		replyStarted = 0x02
	)
	defer func() { _ = session.conn.Close() }()
	var pair [2]byte
	for {
		if _, err := io.ReadFull(session.conn, pair[:]); err != nil {
			return
		}
		command, value, ok := scriptDecode(pair[0], pair[1])
		if !ok {
			return
		}
		var reply []byte
		switch command {
		case scriptRequestInit:
			reply = scriptReset(0x01)
		case scriptRequestInfo:
			size, content := scriptEncode(scriptReplyInfo, 1), scriptEncode(scriptReplyInfo, 1)
			reply = append(size[:], content[:]...)
		case requestStart:
			_ = wire.StartArbitration(value)
			frame := scriptEncode(replyStarted, value)
			reply = frame[:]
		case requestSend:
			reply = wire.adapterSend(value)
		default:
			frame := scriptEncode(scriptReplyFault, 0x01)
			reply = frame[:]
		}
		if err := session.writeRaw(reply); err != nil {
			return
		}
	}
}

func (wire *pf02Wire) adapterSend(value byte) []byte {
	const escapeSymbol = 0xa9
	wire.mu.Lock()
	terminator := wire.answered && value == scriptIdleSymbol
	finish := terminator && wire.flight != nil && wire.flight.drained != nil
	wire.mu.Unlock()
	symbols := []byte{value}
	switch {
	case value == escapeSymbol:
		symbols = []byte{escapeSymbol, 0x00}
	case value == scriptIdleSymbol && !terminator:
		symbols = []byte{escapeSymbol, 0x01}
	}
	_, _ = wire.Write(symbols)

	wire.mu.Lock()
	defer wire.mu.Unlock()
	reply := make([]byte, 0, len(wire.pending)*2)
	for _, symbol := range wire.pending {
		frame := scriptEncode(scriptReplyReceived, symbol)
		reply = append(reply, frame[:]...)
	}
	wire.pending = wire.pending[:0]
	if value == scriptIdleSymbol && !terminator {
		if script := wire.payloadEcho.Swap(nil); script != nil {
			idle := scriptEncode(scriptReplyReceived, scriptIdleSymbol)
			prefix := bytes.Repeat(idle[:], script.idles)
			if script.omit {
				return prefix
			}
			reply = append(prefix, reply...)
		}
	}
	if finish {
		select {
		case <-wire.flight.entered:
			wire.flight.drainOnce.Do(func() { close(wire.flight.drained) })
		default:
		}
	}
	return reply
}

func (wire *pf02Wire) Write(symbols []byte) (int, error) {
	const negativeAck = 0xff
	wire.mu.Lock()
	if wire.flight == nil || len(wire.telegram) == 0 || wire.telegram[0] != retainedTestSource {
		wire.symbols.Add(int64(len(symbols)))
	}
	for _, symbol := range symbols {
		wire.pending = append(wire.pending, symbol)
		pending, answered := len(wire.pending), wire.answered
		wire.feed(symbol)
		if !answered && wire.answered && len(wire.pending) == pending {
			// Reject unsupported probes and let the next request start with
			// its own source byte.
			if reply := wire.identify(); reply != nil {
				wire.pending = append(wire.pending, connectedResponseSymbols(reply)...)
			} else {
				wire.pending = append(wire.pending, negativeAck)
				wire.telegram, wire.answered = wire.telegram[:0], false
			}
		}
	}
	// The sweep reads flue_gas_valve_active after the retained points on both
	// sites. Pause after the request so its acknowledgement and end of
	// transaction still have to be sent when withdrawal returns.
	telegram := wire.telegram
	pause := wire.answered && len(telegram) == 9 &&
		telegram[1] == connectedSiteAddresses.heatSource && telegram[2] == pf02ReadPrimary && telegram[3] == pf02ReadSecondary &&
		bytes.Equal(telegram[5:8], []byte{connectedSiteCommands.read, 0x3c, 0x00})
	wire.mu.Unlock()
	select {
	case wire.notify <- struct{}{}:
	default:
	}
	if pause && wire.flight != nil {
		wire.flight.once.Do(func() {
			close(wire.flight.entered)
			select {
			case <-wire.flight.release:
			case <-wire.flight.ctx.Done():
			}
		})
	}
	return len(symbols), nil
}

func (wire *pf02Wire) identify() []byte {
	telegram := wire.telegram
	if len(telegram) < 6 {
		return nil
	}
	if wire.observeProbe != nil && telegram[2] == 0x07 && telegram[3] == 0x04 && telegram[4] == 0 {
		wire.observeProbe(telegram[0], telegram[1])
	}
	device, ok := wire.identities[telegram[1]]
	if !ok {
		return nil
	}
	switch {
	case telegram[2] == 0x07 && telegram[3] == 0x04 && telegram[4] == 0:
		wire.identityProbes.Add(1)
		return append(append([]byte{0xb5}, device.deviceID...), 1, 0, 1, 0)
	case telegram[2] == pf02ReadPrimary && telegram[3] == pf02ReadSecondary &&
		telegram[4] == 1 && telegram[5] >= 0x24 && telegram[5] <= 0x27:
		serial := fmt.Sprintf("%-32s", device.serialRaw)
		offset := int(telegram[5]-0x24) * 8
		return append([]byte{0}, serial[offset:offset+8]...)
	}
	return nil
}

// The actual method router uses the owned bus queue. Eight known fixture
// reads give any competing queued request its starvation-promotion turns.
func (wire *pf02Wire) drainAfterScrape(ctx context.Context) error {
	factory := heatingFactory()
	reg, err := factory.Registry(heatingInstanceKey)
	if err != nil {
		return err
	}
	entry, ok := reg.Lookup(connectedSiteAddresses.heatSource)
	if !ok {
		return errors.New("fixture heat source left the registry")
	}
	target, err := factory.Router(heatingInstanceKey)
	if err != nil {
		return err
	}
	for _, plane := range entry.Planes() {
		for _, method := range plane.Methods() {
			if method.Name() == "get_register" {
				return wire.drainWithReads(ctx, func(ctx context.Context, address uint16) error {
					return invokeFixtureBarrier(ctx, target.Invoke, plane, method.Name(), address)
				})
			}
		}
	}
	return errors.New("fixture heat source has no register reader")
}

func invokeFixtureBarrier[P any](ctx context.Context, invoke func(context.Context, P, string, map[string]any) (any, error), candidate any, method string, address uint16) error {
	plane, ok := candidate.(P)
	if !ok {
		return errors.New("fixture register plane cannot be routed")
	}
	_, err := invoke(ctx, plane, method, map[string]any{"source": retainedTestSource, "addr": address})
	return err
}

func (wire *pf02Wire) drainWithReads(ctx context.Context, read func(context.Context, uint16) error) error {
	const turns = 8
	before := wire.barriers.Load()
	for i := uint16(0); i < turns; i++ {
		if err := read(ctx, 0x70+i); err != nil {
			return err
		}
	}
	if got := wire.barriers.Load() - before; got != turns {
		return fmt.Errorf("draining the owned queue sent %d fixture reads, want %d", got, turns)
	}
	return nil
}

type pf02WireActivity struct {
	arbitrations, symbols int64
}

func (wire *pf02Wire) sent() pf02WireActivity {
	return pf02WireActivity{wire.arbitrations.Load(), wire.symbols.Load()}
}
