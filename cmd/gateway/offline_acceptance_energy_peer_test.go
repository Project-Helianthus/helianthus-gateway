package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/gorilla/websocket"
	"github.com/grandcat/zeroconf"
)

// The fixture describes the synthetic peer's messages and the independent
// profile and resource selectors expected on the served contract.
type energyPeerFixture struct {
	Subprotocol, Service, Domain                                   string
	Advertisement                                                  []string
	Protocol, Profile                                              string
	DeviceAddress, ResourceSlot, RawTarget                         string
	Hello, Handshake, Pin, Access, Close                           string
	Description, Measurement, Reply                                string
	DiscoveryAddress, DiscoveryEntity, DiscoveryFeature, Discovery string
	ManagementFunctions, MeasurementFunctions                      string
	UseCaseEntry, UseCases                                         string
	measurementNotifications                                       bool
}

type energyPeerWire struct {
	fixture            *energyPeerFixture
	name, ski          string
	listener           net.Listener
	initial, successor [2]int
	connections        atomic.Int32
	mu                 sync.Mutex
	links              []*energyPeerLink
}

type energyPeerLink struct {
	conn         *websocket.Conn
	closed       chan struct{}
	requests     atomic.Int32
	measurements [2]atomic.Int32
	identity     [32]byte
	hold         atomic.Bool
	retain       atomic.Bool // the peer's socket outlives the gateway's close
	held         chan string
	refresh      chan func() error
}

func startEnergyPeerWire(t *testing.T, fixture *energyPeerFixture, name string, initial, successor [2]int) *energyPeerWire {
	t.Helper()
	iface := energyPeerLoopback(t)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("synthetic peer listener: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	energyPeerRequire(t, err)
	public, err := key.PublicKey.ECDH()
	energyPeerRequire(t, err)
	identity := sha1.Sum(public.Bytes())
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), SubjectKeyId: identity[:],
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature,
	}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	energyPeerRequire(t, err)
	peer := &energyPeerWire{fixture: fixture, name: name, ski: hex.EncodeToString(identity[:]), listener: listener, initial: initial, successor: successor}
	server := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{{Certificate: [][]byte{cert}, PrivateKey: key}},
			ClientAuth:   tls.RequireAnyClientCert, MinVersion: tls.VersionTLS12,
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upgrader := websocket.Upgrader{Subprotocols: []string{fixture.Subprotocol}}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				t.Errorf("synthetic peer upgrade: %v", err)
				return
			}
			if r.TLS == nil || len(r.TLS.PeerCertificates) != 1 {
				_ = conn.Close()
				t.Error("the configured host presented no test identity")
				return
			}
			link := &energyPeerLink{conn: conn, closed: make(chan struct{}), held: make(chan string, 1),
				identity: sha256.Sum256(r.TLS.PeerCertificates[0].Raw)}
			if fixture.measurementNotifications {
				link.refresh = make(chan func() error, 1)
			}
			peer.mu.Lock()
			peer.links = append(peer.links, link)
			generation := peer.connections.Add(1)
			peer.mu.Unlock()
			defer close(link.closed)
			defer func() {
				if !link.retain.Load() {
					_ = conn.Close()
				}
			}()
			values := peer.initial
			if generation > 1 {
				values = peer.successor
			}
			link.exchange(fixture, peer.name, values)
		}),
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		_ = server.Close()
		if err := <-serveDone; !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			t.Errorf("synthetic peer listener: %v", err)
		}
		peer.mu.Lock()
		links := slices.Clone(peer.links)
		peer.mu.Unlock()
		for _, link := range links {
			_ = link.conn.Close()
			<-link.closed
		}
	})
	txt := append(slices.Clone(fixture.Advertisement), "id="+name, "ski="+peer.ski)
	advertisement, err := zeroconf.RegisterProxy(name+"-"+peer.ski[:12], fixture.Service, fixture.Domain,
		listener.Addr().(*net.TCPAddr).Port, name+"-"+peer.ski[:12], []string{"127.0.0.1"}, txt, []net.Interface{iface})
	energyPeerRequire(t, err)
	t.Cleanup(advertisement.Shutdown)
	return peer
}

func (peer *energyPeerWire) connectionCount() int32 {
	if peer == nil {
		return 0
	}
	return peer.connections.Load()
}

func (peer *energyPeerWire) link(index int) *energyPeerLink {
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if index >= len(peer.links) {
		return nil
	}
	return peer.links[index]
}

func (link *energyPeerLink) exchange(fixture *energyPeerFixture, name string, values [2]int) {
	var writer sync.Mutex
	send := func(kind byte, value string) bool {
		_ = link.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return link.conn.WriteMessage(websocket.BinaryMessage, append([]byte{kind}, value...)) == nil
	}
	var counter uint64
	var notifications [2]func(uint64) string
	respond := func(kind byte, value string) bool {
		writer.Lock()
		defer writer.Unlock()
		return send(kind, value)
	}
	for {
		_, payload, err := link.conn.ReadMessage()
		if err != nil || len(payload) == 0 {
			return
		}
		frame := string(payload[1:])
		switch {
		case string(payload) == "\x00\x00":
			if !respond(0, "\x00") || !respond(1, fixture.Hello) {
				return
			}
		case strings.Contains(frame, `"prolongationRequest":true`):
			if !respond(1, fixture.Hello) {
				return
			}
		case strings.Contains(frame, `"announceMax"`):
			if !respond(1, fixture.Handshake) {
				return
			}
		case strings.Contains(frame, `"connectionPinState"`):
			if !respond(1, fixture.Pin) {
				return
			}
		case strings.Contains(frame, `"accessMethodsRequest"`):
			if !respond(1, fmt.Sprintf(fixture.Access, name)) {
				return
			}
		case payload[0] == 3:
			respond(3, fixture.Close)
			if !link.retain.Load() {
				return
			}
		case payload[0] == 2:
			link.requests.Add(1)
			writer.Lock()
			counter++
			reply, entity, notify := fixture.replyWithNotification(name, []byte(frame), counter, values)
			if reply == "" {
				writer.Unlock()
				continue
			}
			if entity == 1 && link.hold.CompareAndSwap(true, false) {
				writer.Unlock()
				link.held <- reply
				continue
			}
			ok := send(2, reply)
			writer.Unlock()
			if !ok {
				return
			}
			if entity > 0 {
				if link.refresh != nil && notifications[entity-1] == nil {
					notifications[entity-1] = notify
					if notifications[0] != nil && notifications[1] != nil {
						// The measurement templates are immutable once both
						// initial reads have been answered on this connection.
						link.refresh <- func() error {
							writer.Lock()
							defer writer.Unlock()
							for index, notification := range notifications {
								counter++
								if !send(2, notification(counter)) {
									return fmt.Errorf("%s entity %d notification could not be written", name, index+1)
								}
							}
							return nil
						}
					}
				}
				link.measurements[entity-1].Add(1)
			}
		}
	}
}

// reply is the synthetic peer's reply script. The destination,
// source and reference are taken from the individual request on the wire.
func (fixture *energyPeerFixture) reply(name string, frame []byte, counter uint64, values [2]int) (string, int) {
	response, point, _ := fixture.replyWithNotification(name, frame, counter, values)
	return response, point
}

// replyWithNotification also supplies a follow-up for links that refresh measurements.
func (fixture *energyPeerFixture) replyWithNotification(name string, frame []byte, counter uint64, values [2]int) (string, int, func(uint64) string) {
	type fields = []map[string]json.RawMessage
	var message struct{ Data fields }
	if json.Unmarshal(frame, &message) != nil {
		return "", 0, nil
	}
	var packet struct{ Datagram fields }
	if json.Unmarshal(energyPeerField(message.Data, "payload"), &packet) != nil {
		return "", 0, nil
	}
	var header, payload fields
	if json.Unmarshal(energyPeerField(packet.Datagram, "header"), &header) != nil ||
		json.Unmarshal(energyPeerField(packet.Datagram, "payload"), &payload) != nil {
		return "", 0, nil
	}
	var commands []fields
	if json.Unmarshal(energyPeerField(payload, "cmd"), &commands) != nil || len(commands) != 1 {
		return "", 0, nil
	}
	classifier := string(energyPeerField(header, "cmdClassifier"))
	source, destination := energyPeerField(header, "addressDestination"), energyPeerField(header, "addressSource")
	reference := energyPeerField(header, "msgCounter")
	if len(source) == 0 || len(destination) == 0 || len(reference) == 0 {
		return "", 0, nil
	}

	var address fields
	_ = json.Unmarshal(source, &address)
	var entity []int
	_ = json.Unmarshal(energyPeerField(address, "entity"), &entity)
	device := fmt.Sprintf(fixture.DeviceAddress, name)
	var function, reply, responseClass string
	var measured int
	for _, member := range commands[0] {
		for key := range member {
			if key != "filter" && key != "function" {
				function = key
			}
		}
	}
	switch classifier {
	case `"call"`:
		function, reply, responseClass = "resultData", `[{"errorNumber":0}]`, "result"
	case `"read"`:
		responseClass = "reply"
		switch function {
		case "nodeManagementDetailedDiscoveryData":
			source = json.RawMessage(fmt.Sprintf(`[{"device":%q},{"entity":[0]},{"feature":0}]`, device))
			reply = fixture.discovery(device)
		case "nodeManagementUseCaseData":
			reply = fixture.useCases(device)
		case "measurementDescriptionListData":
			reply = fixture.Description
		case "measurementListData":
			if len(entity) != 1 || entity[0] < 1 || entity[0] > len(values) {
				return "", 0, nil
			}
			measured = entity[0]
			reply = fmt.Sprintf(fixture.Measurement, values[measured-1])
		default:
			function, reply, responseClass = "resultData", `[{"errorNumber":1}]`, "result"
		}
	default:
		return "", 0, nil
	}
	var notify func(uint64) string
	if measured != 0 && fixture.measurementNotifications {
		template := strings.Replace(fixture.Reply, `,{"msgCounterReference":%s}`, "", 1)
		notify = func(counter uint64) string {
			return fmt.Sprintf(template, source, destination, counter, "notify", function, reply)
		}
	}
	return fmt.Sprintf(fixture.Reply,
		source, destination, counter, reference, responseClass, function, reply), measured, notify
}

func energyPeerField(fields []map[string]json.RawMessage, name string) json.RawMessage {
	for _, field := range fields {
		if value, ok := field[name]; ok {
			return value
		}
	}
	return nil
}

func (fixture *energyPeerFixture) discovery(device string) string {
	address := func(entity int) string { return fmt.Sprintf(fixture.DiscoveryAddress, device, entity) }
	entity := func(index int, kind string) string {
		return fmt.Sprintf(fixture.DiscoveryEntity, address(index), kind)
	}
	feature := func(index, number int, kind, role, functions string) string {
		return fmt.Sprintf(fixture.DiscoveryFeature, address(index), number, kind, role, functions)
	}
	return fmt.Sprintf(fixture.Discovery,
		device, entity(0, "DeviceInformation"), entity(1, "EVSE"), entity(2, "EVSE"),
		feature(0, 0, "NodeManagement", "special", fixture.ManagementFunctions), feature(1, 1, "Measurement", "server", fixture.MeasurementFunctions), feature(2, 1, "Measurement", "server", fixture.MeasurementFunctions))
}

func (fixture *energyPeerFixture) useCases(device string) string {
	entry := func(index int) string {
		return fmt.Sprintf(fixture.UseCaseEntry, device, index)
	}
	return fmt.Sprintf(fixture.UseCases, entry(1), entry(2))
}

type composedEnergyPeer struct {
	t                 *testing.T
	ctx               context.Context
	wire              *energyPeerWire
	host              *gatewayHost
	sidecars          *managedSidecars
	surface, operator managedReplaySurface
	ref               life.Ref
	address           string
	sibling           *composedEnergyPeer
}

// The runtime and operator endpoint use Unix sockets underneath their state
// directories. The default macOS temporary root can exceed the socket path limit.
func energyPeerDir(t *testing.T) string {
	t.Helper()
	root, err := filepath.EvalSymlinks("/tmp")
	energyPeerRequire(t, err)
	dir, err := os.MkdirTemp(root, "energy-peer-")
	energyPeerRequire(t, err)
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	return dir
}

func energyPeerNeedsOperatorSocket(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("owner credential verification for the operator Unix socket requires Linux")
	}
}

// energyPeerLoopback keeps the synthetic peers, their advertisements and the
// configured host off external interfaces. Discovery needs multicast, which a
// stock Linux loopback does not carry; such a host cannot run these tests.
func energyPeerLoopback(t *testing.T) net.Interface {
	t.Helper()
	iface, err := net.InterfaceByName(peerLoopbackInterface(t))
	energyPeerRequire(t, err)
	if iface.Flags&net.FlagMulticast == 0 {
		t.Skipf("synthetic discovery requires multicast on the loopback interface %s", iface.Name)
	}
	return *iface
}

func energyPeerOptions(t *testing.T, wire *energyPeerWire) []string {
	t.Helper()
	return peerOnLoopback(t, energyPeerDir(t), "discovery-enabled=true", "remote-ski-allowlist="+wire.ski)
}

func energyPeerDeclaration(t *testing.T, options []string, ref life.Ref) string {
	t.Helper()
	flags := flag.NewFlagSet("synthetic-sibling", flag.ContinueOnError)
	bound := bindPeerDriver(flags)
	var args []string
	for _, option := range options {
		args = append(args, peerFlag(option))
	}
	energyPeerRequire(t, flags.Parse(args))
	_, config := bound.configured()
	encoded, err := json.Marshal(map[string]any{"kind": ref.Driver, "instance": ref.Instance, "transport": map[string]any{}, "options": config.Options})
	energyPeerRequire(t, err)
	return "-host-instances=[" + string(encoded) + "]"
}

func startComposedEnergyPeer(t *testing.T, scenario string) *composedEnergyPeer {
	t.Helper()
	return startComposedEnergyPeerFixture(t, scenario, nil)
}

func startComposedEnergyPeerFixture(t *testing.T, scenario string, clock *haClock) *composedEnergyPeer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	var fixture energyPeerFixture
	raw, err := os.ReadFile("testdata/offline_acceptance/energy_peer.json")
	energyPeerRequire(t, err)
	energyPeerRequire(t, json.Unmarshal(raw, &fixture))
	fixture.measurementNotifications = clock != nil
	wire := startEnergyPeerWire(t, &fixture, "synthetic-energy-peer", [2]int{3711, 4857}, [2]int{3923, 5147})
	options := energyPeerOptions(t, wire)
	var operatorDir string
	if scenario == "native_mcp" || scenario == "stale_generation" {
		operatorDir = energyPeerDir(t)
		options = append(options, "operator-socket-dir="+operatorDir)
	}
	usePeerFlags(t, options...)
	var args []string
	var extraWire *energyPeerWire
	var extraOptions []string
	extraRef := life.Ref{Driver: peerRef.Driver, Instance: "synthetic-sibling"}
	if fixture.measurementNotifications || scenario == "partial_failure" || scenario == "cleanup" || scenario == "identity_conflict" {
		extraWire = startEnergyPeerWire(t, &fixture, "synthetic-sibling", [2]int{6217, 7441}, [2]int{6841, 7559})
		extraOptions = energyPeerOptions(t, extraWire)
		if scenario == "identity_conflict" {
			extraRef = peerRef
		}
		args = append(args, energyPeerDeclaration(t, extraOptions, extraRef))
	}
	cfg, flags := parseGatewayFlagSet(t, args...)
	old := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = old })
	hub := newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(ctx, cfg, hub, rctlGUID, nil)
	statePath := filepath.Join(energyPeerDir(t), "runtime-state.json")
	factories := gatewayDriverFactories()
	var opened *gatewayHost
	if clock == nil {
		opened, err = openGatewayHost(ctx, statePath, sidecars.hostInstances, factories...)
		energyPeerRequire(t, err)
	} else {
		hostConfig := gatewayHostConfig(statePath, sidecars.hostInstances)
		hostConfig.Clock = clock
		applyStartupRequirements(&hostConfig, factories)
		energyPeerRequire(t, gatewayTrustedHostConfig(&hostConfig))
		site, err := host.Open(ctx, hostConfig, factories...)
		energyPeerRequire(t, err)
		opened = &gatewayHost{site: site, stateDir: hostConfig.StateDir,
			driverHomes: soleDriverHomes(sidecars.hostInstances, site.Runtime().Plan().Instances)}
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := opened.Close(closeCtx); err != nil {
			t.Errorf("close synthetic peer host (primary connections %d, sibling connections %d): %v",
				wire.connections.Load(), extraWire.connectionCount(), err)
		}
	})
	energyPeerRequire(t, opened.Start(ctx))
	energyPeerRequire(t, opened.site.WaitInitial(ctx))
	status, err := opened.site.Snapshot(peerRef)
	energyPeerRequire(t, err)
	if status.ObservedState != life.ObservedRunning {
		t.Fatalf("configured peer: %+v", status)
	}
	bindGatewayComposedSurfaces(opened, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	builder, broadcast := composedSurfaceHTTPParts()
	query, snapshot, subscription, mcpServer, err := newHTTPControlPlaneSemanticHandlers(builder, broadcast, newGatewaySemanticSnapshotProvider(&gatewayRuntimeControl{hub: hub}))
	energyPeerRequire(t, err)
	energyPeerRequire(t, attachGatewaySemanticGraph(mcpServer))
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), nil, query, snapshot, subscription, mcpServer)
	h := &composedEnergyPeer{t: t, ctx: ctx, wire: wire, host: opened, sidecars: sidecars, ref: peerRef,
		surface: managedReplaySurface{t: t, mux: mux}, address: peerAddress(t, options)}
	if scenario == "native_mcp" || scenario == "stale_generation" {
		serve := peerOperatorServer(sidecars.hostInstances)
		if serve == nil {
			t.Fatal("configured peer has no operator endpoint")
		}
		stop, err := serve(mcpServer.Handler())
		energyPeerRequire(t, err)
		t.Cleanup(func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := stop(closeCtx); err != nil {
				t.Error(err)
			}
		})
		proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "synthetic-operator"})
		transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "unix", filepath.Join(operatorDir, "operator-mcp.sock"))
		}}
		proxy.Transport = transport
		t.Cleanup(transport.CloseIdleConnections)
		h.operator = managedReplaySurface{t: t, mux: proxy}
	}
	pairPeerTestPartner(t, ctx, opened.site, wire.ski)
	if extraWire != nil {
		sibling := *h
		sibling.wire, sibling.ref = extraWire, extraRef
		sibling.address = peerAddress(t, extraOptions)
		h.sibling = &sibling
		if scenario != "identity_conflict" {
			sibling.pair()
		}
	}
	return h
}

func (h *composedEnergyPeer) pair() {
	h.t.Helper()
	type reply struct {
		Revision uint64 `json:"state_revision"`
		Data     json.RawMessage
		Error    *struct{ Code string }
	}
	type mutation struct {
		Revision  uint64 `json:"state_revision"`
		Selection string `json:"selection_id"`
	}
	// The method keys are stable during pairing of this running generation.
	// Resolve them once so discovery polling reads peer state directly.
	methods := map[string]managedReplayMemberKey{}
	call := func(name string, args any) ([]byte, string) {
		key, found := methods[name]
		if !found {
			key = h.nativeKey(name)
			methods[name] = key
		}
		return h.invokeNativeKey(h.surface, name, key, args)
	}
	view := func(name string) reply {
		h.t.Helper()
		var result reply
		raw, failure := call("partners", map[string]any{"view": name})
		if failure != "" || len(raw) == 0 {
			h.t.Fatalf("partners %s returned %q (%s)", name, raw, failure)
		}
		energyPeerRequire(h.t, json.Unmarshal(raw, &result))
		return result
	}
	sequence := 0
	act := func(method string, args map[string]any, revision uint64) (mutation, bool) {
		h.t.Helper()
		sequence++
		args["idempotency_key"] = fmt.Sprintf("pair-sibling-%d", sequence)
		args["expected_state_revision"] = revision
		raw, failure := call(method, args)
		if failure != "" {
			h.t.Logf("sibling %s at revision %d returned %s", method, revision, failure)
			return mutation{}, false
		}
		var result mutation
		energyPeerRequire(h.t, json.Unmarshal(raw, &result))
		h.t.Logf("sibling %s accepted at revision %d", method, result.Revision)
		return result, true
	}
	opened := false
	var seenRevision uint64
	peerInboundWait(h.t, 20*time.Second, "the sibling selects and connects to its synthetic peer", func() bool {
		discovered := view("discovered")
		if discovered.Error != nil {
			return false
		}
		if !opened {
			_, opened = act("open_pairing_window", map[string]any{"duration_ns": int64(2 * time.Minute)}, discovered.Revision)
			return false
		}
		var rows peerTestPartners
		energyPeerRequire(h.t, json.Unmarshal(discovered.Data, &rows))
		if h.wire.fixture.measurementNotifications && discovered.Revision != seenRevision {
			seenRevision = discovered.Revision
			siblingSeen := false
			for _, row := range rows.Partners {
				siblingSeen = siblingSeen || row.SKI == h.wire.ski
			}
			h.t.Logf("sibling discovery at revision %d: %d peers, matching peer %t, %d connections",
				seenRevision, len(rows.Partners), siblingSeen, h.wire.connections.Load())
		}
		for _, row := range rows.Partners {
			if row.SKI != h.wire.ski {
				continue
			}
			selected, ok := act("select", map[string]any{"ski": row.SKI, "observation_id": row.Observation}, discovered.Revision)
			if !ok {
				return false
			}
			if selected.Selection == "" {
				h.t.Fatal("sibling selection returned no selection ID")
			}
			_, ok = act("connect", map[string]any{"ski": row.SKI, "selection_id": selected.Selection}, selected.Revision)
			return ok
		}
		return false
	})
	peerInboundWait(h.t, 20*time.Second, "the sibling confirms its synthetic peer", func() bool {
		trusted := view("trusted")
		var rows peerTestPartners
		if trusted.Error == nil {
			energyPeerRequire(h.t, json.Unmarshal(trusted.Data, &rows))
			for _, row := range rows.Partners {
				if row.SKI == h.wire.ski {
					return true
				}
			}
		}
		candidate := view("candidate")
		if candidate.Error == nil {
			rows = peerTestPartners{}
			energyPeerRequire(h.t, json.Unmarshal(candidate.Data, &rows))
			for _, row := range rows.Partners {
				if row.SKI == h.wire.ski {
					act("confirm", map[string]any{"ski": row.SKI}, candidate.Revision)
					break
				}
			}
		}
		return false
	})
}

func energyPeerRequire(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (h *composedEnergyPeer) read(graph bool) semanticview.Asset {
	h.t.Helper()
	id := gatewayInstanceAsset(h.ref.Driver, h.ref.Instance)
	var view semanticview.View
	if graph {
		request, err := json.Marshal(map[string]string{"query": fmt.Sprintf(`{ semantic_snapshot(asset_ids:[%q])%s }`, id, m11Selection(reflect.TypeOf(view)))})
		energyPeerRequire(h.t, err)
		response := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(request))
		req.Header.Set("Content-Type", "application/json")
		h.surface.mux.ServeHTTP(response, req)
		var envelope struct {
			Data struct {
				Snapshot semanticview.View `json:"semantic_snapshot"`
			}
			Errors []json.RawMessage
		}
		energyPeerRequire(h.t, json.Unmarshal(response.Body.Bytes(), &envelope))
		if response.Code != http.StatusOK || len(envelope.Errors) != 0 {
			h.t.Fatalf("GraphQL: %d %s", response.Code, response.Body.Bytes())
		}
		view = envelope.Data.Snapshot
	} else {
		raw, failed := h.surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{id}})
		if failed {
			h.t.Fatalf("semantic MCP: %s", raw)
		}
		energyPeerRequire(h.t, json.Unmarshal(raw, &view))
	}
	if len(view.Assets) != 1 || view.Assets[0].AssetID != id {
		h.t.Fatalf("asset selection: %+v", view.Assets)
	}
	return view.Assets[0]
}

func (h *composedEnergyPeer) acquisition(graph bool, want [2]int, after time.Time) [2]semreg.ResourceID {
	h.t.Helper()
	var ids [2]semreg.ResourceID
	peerInboundWait(h.t, 20*time.Second, "the two exact scoped power observations", func() bool {
		asset := h.read(graph)
		ids = h.powerResources(asset.Snapshot, want, after, time.Now())
		return ids[0] != "" && ids[1] != "" && ids[0] != ids[1]
	})
	return ids
}

func (h *composedEnergyPeer) powerResources(snapshot *semreg.Snapshot, want [2]int, after, atTime time.Time) [2]semreg.ResourceID {
	h.t.Helper()
	var ids [2]semreg.ResourceID
	if snapshot == nil {
		return ids
	}
	sources := map[semreg.SourceID]bool{}
	for _, source := range snapshot.Sources {
		if string(source.ProfileID) == h.wire.fixture.Profile && string(source.ProtocolID) == h.wire.fixture.Protocol {
			sources[source.SourceID] = true
		}
	}
	for index, watts := range want {
		slot := fmt.Sprintf(h.wire.fixture.ResourceSlot, h.wire.name, index+1)
		for _, resource := range snapshot.Resources {
			if resource.Kind != "resource.evse" || resource.State != semreg.ResourceCurrent || resource.Anchor.Slot == nil || *resource.Anchor.Slot != slot {
				continue
			}
			for _, fact := range snapshot.Facts {
				if fact.Key.FactID != "evse.ac.total_active_power" ||
					len(fact.Key.Dimensions) != 1 || fact.Key.Dimensions[0].Value.Text == nil ||
					*fact.Key.Dimensions[0].Value.Text != string(resource.ResourceID) {
					continue
				}
				for _, candidate := range fact.Candidates {
					if candidate.Value == nil || candidate.Value.Quantity == nil {
						continue
					}
					quantity := candidate.Value.Quantity
					number, err := strconv.ParseFloat(fmt.Sprintf("%se%d", quantity.Number.Coefficient, quantity.Number.Exponent10), 64)
					if err != nil || number != float64(watts) || quantity.Unit != "unit.watt" {
						continue
					}
					at, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
					if err != nil || at < after.UnixNano() || at > atTime.UnixNano() {
						continue
					}
					if candidate.Origin.SourceID == nil || !sources[*candidate.Origin.SourceID] ||
						candidate.Origin.Kind != semreg.OriginNativeObservation || candidate.Quality.Validity != "good" ||
						candidate.Quality.Availability != "available" {
						continue
					}
					if ids[index] != "" {
						h.t.Fatalf("duplicate current value for entity %d", index+1)
					}
					ids[index] = resource.ResourceID
				}
			}
		}
	}
	return ids
}

func (h *composedEnergyPeer) requireWire(index int) *energyPeerLink {
	h.t.Helper()
	var link *energyPeerLink
	peerInboundWait(h.t, 20*time.Second, "incoming measurement replies for both entities", func() bool {
		link = h.wire.link(index)
		return link != nil && link.measurements[0].Load() > 0 && link.measurements[1].Load() > 0
	})
	return link
}

func (h *composedEnergyPeer) nativeCall(surface managedReplaySurface, name string, args any) []byte {
	h.t.Helper()
	raw, failure := h.invokeNative(surface, name, args)
	if failure != "" || len(raw) == 0 {
		h.t.Fatalf("%s returned %q (%s)", name, raw, failure)
	}
	return raw
}

func (h *composedEnergyPeer) invokeNative(surface managedReplaySurface, name string, args any) ([]byte, string) {
	h.t.Helper()
	return h.invokeNativeKey(surface, name, h.nativeKey(name), args)
}

func (h *composedEnergyPeer) nativeKey(name string) managedReplayMemberKey {
	h.t.Helper()
	key, found := h.surface.find(string(h.ref.Driver), string(h.ref.Instance), name, 0)
	if !found || key.Instance != string(h.ref.Instance) {
		h.t.Fatalf("no scoped method %s", name)
	}
	return key
}

func (h *composedEnergyPeer) invokeNativeKey(surface managedReplaySurface, name string, key managedReplayMemberKey, args any) ([]byte, string) {
	h.t.Helper()
	input, err := json.Marshal(args)
	energyPeerRequire(h.t, err)
	data, failed := surface.call("driver_method_call", map[string]any{"key": key, "input": input})
	var result struct {
		Native []byte
		Error  string
	}
	if err := json.Unmarshal(data, &result); err != nil {
		h.t.Fatalf("%s returned malformed MCP result %q: %v", name, data, err)
	}
	if failed && result.Error == "" {
		h.t.Fatalf("%s returned an MCP error: %s", name, data)
	}
	return result.Native, result.Error
}

func (h *composedEnergyPeer) readArgs(entity int, function string) map[string][]json.RawMessage {
	fixture := h.wire.fixture
	device := fmt.Sprintf(fixture.DeviceAddress, h.wire.name)
	target := fmt.Sprintf(fixture.RawTarget, h.wire.ski, h.wire.name, device, entity, function)
	return map[string][]json.RawMessage{"targets": {json.RawMessage(target)}}
}

func (h *composedEnergyPeer) rawMeasurement(entity int, function string) json.RawMessage {
	h.t.Helper()
	began := time.Now()
	raw := h.nativeCall(h.operator, "features_data_get", h.readArgs(entity, function))
	var result struct {
		Data struct {
			Complete bool
			Failures []json.RawMessage
			Results  []struct {
				Value      json.RawMessage
				Source     string
				ReceivedAt time.Time `json:"received_at"`
				Target     struct {
					Entity   []int `json:"entity_address"`
					Function string
				}
				RawRequest struct {
					Classifier  string
					Correlation uint64 `json:"correlation_key"`
				} `json:"raw_request"`
				RawResponse struct {
					Classifier  string
					Correlation uint64 `json:"correlation_key"`
				} `json:"raw_response"`
			}
		}
		Error json.RawMessage
	}
	energyPeerRequire(h.t, json.Unmarshal(raw, &result))
	if !result.Data.Complete || len(result.Data.Failures) != 0 || len(result.Data.Results) != 1 {
		h.t.Fatalf("native %s did not return one valid observation: %s", function, raw)
	}
	got := result.Data.Results[0]
	if got.Source != "live" || got.ReceivedAt.Before(began) || got.ReceivedAt.After(time.Now()) ||
		!slices.Equal(got.Target.Entity, []int{entity}) || got.Target.Function != function ||
		got.RawRequest.Classifier != "READ" || got.RawResponse.Classifier != "REPLY" ||
		got.RawResponse.Correlation == 0 || got.RawResponse.Correlation != got.RawRequest.Correlation {
		h.t.Fatalf("native %s read lost its scope, incoming evidence or time: %s", function, raw)
	}
	return got.Value
}

func (h *composedEnergyPeer) requireNative() {
	h.t.Helper()
	link := h.requireWire(0)
	for index, watts := range [2]int{3711, 4857} {
		before := link.measurements[index].Load()
		var metadata struct {
			Measurements []struct {
				ID   int `json:"measurementId"`
				Unit string
			} `json:"measurementDescriptionData"`
		}
		energyPeerRequire(h.t, json.Unmarshal(h.rawMeasurement(index+1, "measurementDescriptionListData"), &metadata))
		if len(metadata.Measurements) != 1 || metadata.Measurements[0].ID != 1 || metadata.Measurements[0].Unit != "W" {
			h.t.Fatalf("entity %d native metadata: %+v", index+1, metadata)
		}
		var response struct {
			Measurements []struct {
				ID       int    `json:"measurementId"`
				Validity string `json:"valueType"`
				Value    struct {
					Number *int
					Scale  int
				}
			} `json:"measurementData"`
		}
		energyPeerRequire(h.t, json.Unmarshal(h.rawMeasurement(index+1, "measurementListData"), &response))
		if len(response.Measurements) != 1 {
			h.t.Fatalf("entity %d native values: %+v", index+1, response)
		}
		got := response.Measurements[0]
		if got.ID != 1 || got.Validity != "value" || got.Value.Number == nil ||
			*got.Value.Number != watts || got.Value.Scale != 0 || link.measurements[index].Load() <= before {
			h.t.Fatalf("entity %d missing valid incoming %d W observation", index+1, watts)
		}
	}
	raw := h.nativeCall(h.surface, "sessions_list", map[string]any{})
	var result struct {
		Meta struct {
			Mask string `json:"mask_tier"`
		}
		Data struct {
			Sessions []struct {
				State  string
				Remote struct{ Masked string }
			}
		}
	}
	energyPeerRequire(h.t, json.Unmarshal(raw, &result))
	if result.Meta.Mask != "redacted" || strings.Contains(string(raw), h.wire.ski) ||
		len(result.Data.Sessions) != 1 || result.Data.Sessions[0].State != "connected" ||
		result.Data.Sessions[0].Remote.Masked != "[redacted]" {
		h.t.Fatalf("expected one redacted connected session: %s", raw)
	}
}

func TestComposedEnergyPeerReads(t *testing.T) {
	for _, name := range []string{"native_mcp", "semantic_mcp", "graphql"} {
		t.Run(name, func(t *testing.T) {
			if name == "native_mcp" {
				energyPeerNeedsOperatorSocket(t)
			}
			began := time.Now()
			h := startComposedEnergyPeer(t, name)
			link := h.requireWire(0)
			before := link.requests.Load()
			if name == "native_mcp" {
				h.requireNative()
			} else {
				h.acquisition(name == "graphql", [2]int{3711, 4857}, began)
				if after := link.requests.Load(); after != before {
					t.Fatalf("served read sent traffic after acquisition: %d -> %d", before, after)
				}
			}
			t.Logf("wire requests before and after served reads: %d -> %d; measurement replies by entity: %d, %d",
				before, link.requests.Load(), link.measurements[0].Load(), link.measurements[1].Load())
		})
	}
}

func (h *composedEnergyPeer) lifecycle(method life.Method) life.Status {
	h.t.Helper()
	prior, err := h.host.site.Snapshot(h.ref)
	energyPeerRequire(h.t, err)
	_, err = h.host.site.SetDesired(h.ctx, h.ref, method, prior.DesiredRevision)
	energyPeerRequire(h.t, err)
	return prior
}

func (h *composedEnergyPeer) waitState(want life.ObservedState) life.Status {
	h.t.Helper()
	var result life.Status
	peerInboundWait(h.t, 20*time.Second, "the configured instance is "+string(want), func() bool {
		state, err := h.host.site.Snapshot(h.ref)
		result = state
		return err == nil && state.ObservedState == want
	})
	return result
}

func (h *composedEnergyPeer) join(link *energyPeerLink) {
	h.t.Helper()
	select {
	case <-link.closed:
	case <-h.ctx.Done():
		h.t.Fatal("the stopped instance did not close the peer connection")
	}
	if peerListens(h.address) {
		h.t.Fatal("the stopped instance still accepts connections")
	}
}

func (h *composedEnergyPeer) hasLivePower() bool {
	h.t.Helper()
	asset := h.read(false)
	if asset.Snapshot != nil {
		for _, fact := range asset.Snapshot.Facts {
			if fact.Key.FactID != "evse.ac.total_active_power" {
				continue
			}
			for _, candidate := range fact.Candidates {
				if candidate.Value != nil && candidate.Quality.Availability == "available" {
					return true
				}
			}
		}
	}
	return false
}

func (h *composedEnergyPeer) disconnect(link *energyPeerLink) {
	h.t.Helper()
	// Close the synthetic listener before dropping the established link so
	// the configured instance cannot immediately reacquire a live sample.
	energyPeerRequire(h.t, h.wire.listener.Close())
	energyPeerRequire(h.t, link.conn.Close())
	peerInboundWait(h.t, 20*time.Second, "the disconnected instance reports its cause and retracts live power", func() bool {
		raw := h.nativeCall(h.surface, "runtime_status_get", map[string]string{})
		var result struct {
			Data struct {
				State       string
				Degradation *struct{ Reason string }
			}
			Error json.RawMessage
		}
		energyPeerRequire(h.t, json.Unmarshal(raw, &result))
		if len(result.Error) != 0 && string(result.Error) != "null" {
			h.t.Fatalf("runtime status could not observe the disconnected peer: %s", raw)
		}
		return result.Data.State == "degraded" && result.Data.Degradation != nil &&
			result.Data.Degradation.Reason == "remote-disconnect" && !h.hasLivePower()
	})
	if h.wire.connections.Load() != 1 {
		h.t.Fatal("the disconnected peer accepted another connection")
	}
}

func (h *composedEnergyPeer) holdReply(link *energyPeerLink) (string, <-chan struct{}) {
	h.t.Helper()
	key, found := h.surface.find(string(h.ref.Driver), string(h.ref.Instance), "features_data_get", 0)
	if !found || key.Instance != string(h.ref.Instance) {
		h.t.Fatal("the live peer has no scoped native read to delay")
	}
	input, err := json.Marshal(h.readArgs(1, "measurementListData"))
	energyPeerRequire(h.t, err)
	args, err := json.Marshal(map[string]any{"name": "driver_method_call", "arguments": map[string]any{"key": key, "input": input}})
	energyPeerRequire(h.t, err)
	request := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(rctlRPCBody("tools/call", string(args)))).WithContext(h.ctx)
	request.Header.Set("Content-Type", "application/json")
	done := make(chan struct{})
	link.retain.Store(true)
	link.hold.Store(true)
	go func() {
		defer close(done)
		h.operator.mux.ServeHTTP(httptest.NewRecorder(), request)
	}()
	select {
	case frame := <-link.held:
		return frame, done
	case <-done:
		h.t.Fatal("native request completed before it reached the predecessor wire")
	case <-h.ctx.Done():
		h.t.Fatal("the predecessor received no native read")
	}
	return "", done
}

// releaseHeld sends the held reply to the retired gateway end over the peer's
// still-open socket. Writes keep succeeding while the gateway retains that end;
// only its close resets them. The frame bypasses the WebSocket writer, which
// refuses to send after the close handshake.
func (link *energyPeerLink) releaseHeld(t *testing.T, reply string) {
	t.Helper()
	payload := append([]byte{2}, reply...)
	if len(payload) > 0xffff {
		t.Fatalf("held reply is too long: %d", len(payload))
	}
	frame := append(binary.BigEndian.AppendUint16([]byte{0x82, 126}, uint16(len(payload))), payload...)
	conn := link.conn.UnderlyingConn()
	deadline := time.Now().Add(5 * time.Second)
	energyPeerRequire(t, conn.SetWriteDeadline(deadline))
	for time.Now().Before(deadline) {
		if _, err := conn.Write(frame); err != nil {
			if !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("delayed reply was not reset by the retired gateway end: %v", err)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the retired gateway end still accepts the delayed reply after successor publication")
}

func TestComposedEnergyPeerLifecycle(t *testing.T) {
	for _, name := range []string{"normal", "degraded", "reset", "partial_failure", "stale_generation", "identity_conflict", "cleanup"} {
		t.Run(name, func(t *testing.T) {
			if name == "stale_generation" {
				energyPeerNeedsOperatorSocket(t)
			}
			began := time.Now()
			h := startComposedEnergyPeer(t, name)
			old := h.requireWire(0)
			ids := h.acquisition(false, [2]int{3711, 4857}, began)
			switch name {
			case "normal":
				return
			case "reset", "stale_generation":
				var held string
				var done <-chan struct{}
				if name == "stale_generation" {
					held, done = h.holdReply(old)
				}
				restart := time.Now()
				prior := h.lifecycle(life.MethodRestart)
				select {
				case <-old.closed:
				case <-h.ctx.Done():
					t.Fatal("predecessor connection did not close")
				}
				fresh := h.waitState(life.ObservedRunning)
				if fresh.Epoch == "" || fresh.Epoch == prior.Epoch || fresh.Generation == 0 || fresh.DesiredRevision <= prior.DesiredRevision {
					t.Fatalf("restart did not establish a new generation: %v -> %v", prior.Epoch, fresh.Epoch)
				}
				next := h.requireWire(1)
				if old.identity != next.identity || h.acquisition(false, [2]int{3923, 5147}, restart) != ids {
					t.Fatal("reset changed the installation or resource identities")
				}
				if name == "stale_generation" {
					old.releaseHeld(t, held)
					select {
					case <-done:
					case <-h.ctx.Done():
						t.Fatal("the retired handler did not join")
					}
					if h.wire.connections.Load() != 2 || h.acquisition(false, [2]int{3923, 5147}, restart) != ids {
						t.Fatal("late reply changed the successor or reopened a retired transport")
					}
					asset := h.read(false)
					for _, fact := range asset.Snapshot.Facts {
						if fact.Key.FactID != "evse.ac.total_active_power" {
							continue
						}
						for _, candidate := range fact.Candidates {
							if candidate.Value == nil {
								continue
							}
							at, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
							if err != nil || at < restart.UnixNano() {
								t.Fatal("late reply left a retired power value on the live surface")
							}
						}
					}
				}
			case "identity_conflict":
				id := declaredHostStatusID(peerRef)
				index := slices.IndexFunc(h.sidecars.entries, func(entry *managedSidecar) bool { return entry.descriptor.DriverID == id })
				if index < 0 {
					t.Fatal("the configured duplicate identity was not refused")
				}
				var refusal *managedSidecarStartError
				if !errors.As(h.sidecars.entries[index].withheld, &refusal) ||
					refusal.ReasonCode() != drivermanager.ReasonConfigInvalid ||
					refusal.cause != "the kind and instance pair is already configured" {
					t.Fatalf("duplicate admission did not provide the expected reason: %v", h.sidecars.entries[index].withheld)
				}
				if h.sibling.wire.connections.Load() != 0 || peerListens(h.sibling.address) {
					t.Fatal("a refused identity opened a transport")
				}
				asset := h.read(false)
				for _, resource := range asset.Snapshot.Resources {
					if resource.Anchor.Slot != nil && strings.Contains(*resource.Anchor.Slot, h.sibling.wire.name) {
						t.Fatal("the refused declaration supplied a resource")
					}
				}
			case "cleanup", "degraded", "partial_failure":
				var siblingLink *energyPeerLink
				var siblingBefore life.Status
				if h.sibling != nil {
					siblingLink = h.sibling.requireWire(0)
					siblingBefore = h.sibling.waitState(life.ObservedRunning)
					h.sibling.acquisition(false, [2]int{6217, 7441}, began)
				}
				if name == "cleanup" {
					h.lifecycle(life.MethodStop)
					h.waitState(life.ObservedStopped)
					h.join(old)
					if h.hasLivePower() {
						t.Fatal("stopped instance still publishes live power")
					}
				} else {
					h.disconnect(old)
				}
				if h.sibling != nil {
					siblingAfter := h.sibling.waitState(life.ObservedRunning)
					if siblingAfter.Epoch != siblingBefore.Epoch || siblingAfter.Generation != siblingBefore.Generation ||
						h.sibling.wire.connections.Load() != 1 || h.sibling.requireWire(0) != siblingLink {
						t.Fatal("the healthy sibling lost its transport or generation")
					}
					h.sibling.acquisition(true, [2]int{6217, 7441}, began)
				}
			}
		})
	}
}
