package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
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
			ctx, client, gateway := pf02StartGateway(t, wire, scope.withController)
			before := pf02WithdrawDuringSweep(t, ctx, wire, gateway)
			inventoryStarted := time.Now()
			busNode, keys := pf02WaitForMethods(t, ctx, client, len(scope.wantPoints))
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

func pf02WithdrawDuringSweep(t *testing.T, ctx context.Context, wire *pf02Wire, gateway *gatewaycore.Gateway) pf02WireActivity {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, pf02PhaseTimeout)
	defer cancel()
	release := sync.OnceFunc(func() { close(wire.flight.release) })
	stopRelease := context.AfterFunc(ctx, release)
	defer stopRelease()

	started := time.Now()
	select {
	case <-wire.flight.entered:
	case <-ctx.Done():
		t.Fatalf("waiting for the in-flight sweep read: %v", ctx.Err())
	}

	if err := heatingFactory().Withdraw(heatingInstanceKey); err != nil {
		t.Fatal(err)
	}
	withdrawn := wire.sent()
	release()
	// Each sweep read checks suspension before taking the next turn. The bus
	// serializes this operation behind the transaction that already entered.
	if err := pf02JoinTransaction(ctx, gateway.Bus.RawTransportOp); err != nil {
		t.Fatalf("joining the in-flight sweep read: %v", err)
	}
	drained := wire.sent()
	if drained.symbols <= withdrawn.symbols || drained.arbitrations != withdrawn.arbitrations {
		t.Fatalf("expected trailing symbols from the same arbitration: %+v -> %+v", withdrawn, drained)
	}
	t.Logf("waiting for and draining the in-flight sweep took %s", time.Since(started))
	return drained
}

func pf02JoinTransaction[T any](ctx context.Context, run func(context.Context, func(T) error) error) error {
	return run(ctx, func(T) error { return nil })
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

func pf02StartGateway(t *testing.T, wire *pf02Wire, withController bool) (context.Context, *http.Client, *gatewaycore.Gateway) {
	t.Helper()
	// This site has local zones and no timer programs or paired peripherals.
	// Their startup reads would age the boiler sample before the sweep pauses.
	clear(wire.site.configs)
	if withController {
		wire.site.remote(remoteThermostats.group, 0x01, device_slot_connected, []byte{0})
		wire.site.remote(remoteFunctionalModules.group, 0x00, device_slot_connected, []byte{0})
		// Slots after the two fixture circuits report that they are absent.
		for _, instance := range allCircuitRefreshInstances() {
			if instance > 1 {
				wire.site.local(localCircuits.group, instance, circuit_type, vpU16(0))
			}
		}
	}

	listener := newM57Listener()
	listening := make(chan struct{})
	originalListen := listenHTTPControlPlane
	originalScan, originalRelease := startDiscoveryScanLoopFn, startGatewayReleaseChecker
	t.Cleanup(func() {
		listenHTTPControlPlane = originalListen
		startDiscoveryScanLoopFn, startGatewayReleaseChecker = originalScan, originalRelease
	})
	listenHTTPControlPlane = func(string, string) (net.Listener, error) {
		close(listening)
		return listener, nil
	}
	startGatewayReleaseChecker = func(*releasecheck.Checker, context.Context) {}
	inventory := newControllerlessSite(t, controllerlessWireTiming)
	targets := []byte{connectedSiteAddresses.heatSource}
	inventory.addDevice(connectedSiteAddresses.heatSource, controllerlessDevice{
		deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler")),
	})
	if withController {
		targets = append(targets, connectedSiteAddresses.controller)
		inventory.addDevice(connectedSiteAddresses.controller, controllerlessDevice{
			deviceID: "CTLV2", serialRaw: controllerlessSerialRaw("0000000001"),
		})
	}
	discovered := make(chan *gatewaycore.Gateway, 1)
	scanErr := make(chan error, 1)
	startDiscoveryScanLoopFn = func(scanCtx context.Context, cfg gatewaycore.Config, gateway *gatewaycore.Gateway, _ *graphql.Builder, _ activeTxnClassifier) startupScanSignals {
		entries, err := registryScanDirectedFn(scanCtx, inventory, gateway.Registry, cfg.ScanSource, targets)
		if err != nil || len(entries) != len(targets) {
			scanErr <- fmt.Errorf("startup inventory contains %d of %d devices: %v", len(entries), len(targets), err)
		}
		if err == nil && len(entries) == len(targets) {
			for _, entry := range entries {
				if entry.SerialNumber() == "" {
					scanErr <- errors.New("startup inventory is missing a fixture identity")
					break
				}
			}
		}
		ready := make(chan struct{})
		close(ready)
		discovered <- gateway
		return startupScanSignals{firstPassDone: ready, activeProbePassed: ready, semanticBootstrapReady: ready, done: ready}
	}

	cfg := gatewaycore.DefaultConfig()
	wire.configure(&cfg)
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

	runCtx, stop := context.WithCancel(context.Background())
	wire.flight.ctx = runCtx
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
	select {
	case gateway := <-discovered:
		select {
		case err := <-scanErr:
			t.Fatal(err)
		default:
		}
		if gateway.Transport == nil || gateway.Transport == wire {
			t.Fatalf("gateway exposed the fixture directly (%T)", gateway.Transport)
		}
		return runCtx, client, gateway
	case <-done:
		t.Fatalf("managed gateway exited before startup scan: %v", runErr)
	case <-scan.Done():
		t.Fatalf("managed gateway did not start its startup scan: %v", scan.Err())
	}
	return nil, nil, nil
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
	request.Data = buildB509ReadSelector(register)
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
	arbitrations atomic.Int64
	symbols      atomic.Int64
	flight       *pf02Flight
}

type pf02Flight struct {
	once             sync.Once
	entered, release chan struct{}
	ctx              context.Context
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
	wire.arbitrations.Add(1)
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
	return reply
}

func (wire *pf02Wire) Write(symbols []byte) (int, error) {
	const negativeAck = 0xff
	wire.symbols.Add(int64(len(symbols)))
	wire.mu.Lock()
	for _, symbol := range symbols {
		wire.pending = append(wire.pending, symbol)
		pending, answered := len(wire.pending), wire.answered
		wire.feed(symbol)
		if !answered && wire.answered && len(wire.pending) == pending {
			// Reject unsupported probes and let the next request start with
			// its own source byte.
			wire.pending = append(wire.pending, negativeAck)
			wire.telegram, wire.answered = wire.telegram[:0], false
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
	if pause {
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

type pf02WireActivity struct {
	arbitrations, symbols int64
}

func (wire *pf02Wire) sent() pf02WireActivity {
	return pf02WireActivity{wire.arbitrations.Load(), wire.symbols.Load()}
}
