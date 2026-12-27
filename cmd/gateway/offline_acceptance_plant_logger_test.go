package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	plantLoggerGap    = 850 * time.Millisecond
	plantLoggerCycle  = time.Minute
	plantLoggerEnergy = "pv.energy.generated"
)

type plantLoggerWireKey struct {
	unit byte
	pdu  string
}

type plantLoggerFrame struct {
	connection int
	key        plantLoggerWireKey
	at         time.Time
}

type plantLoggerScenario struct {
	Replay         string
	Args           []string
	Document       json.RawMessage
	InstanceIDs    map[string]runtimecontrol.DriverID `json:"instance_ids"`
	Family         string
	SourceProtocol string `json:"source_protocol"`
	Responses      map[string]plantLoggerResponse
	ShortListing   []plantLoggerListing `json:"short_listing"`
}

// plantLoggerListing is one answer of the shortened synthetic device list: a
// literal reply, or the replayed reply of another request with bytes replaced.
type plantLoggerListing struct {
	Request, Reply, Source []byte
	Replace                []struct {
		Offset int
		Value  byte
	}
}

type plantLoggerResponse struct {
	Unit    byte
	Request []byte
	Reply   []byte
}

func (response plantLoggerResponse) matches(frame plantLoggerFrame) bool {
	return frame.key == (plantLoggerWireKey{response.Unit, string(response.Request)})
}

func loadPlantLoggerScenario(t *testing.T) plantLoggerScenario {
	t.Helper()
	raw, err := os.ReadFile("testdata/offline_acceptance/plant_logger.json")
	if err != nil {
		t.Fatal(err)
	}
	var scenario plantLoggerScenario
	if err := json.Unmarshal(raw, &scenario); err != nil {
		t.Fatal(err)
	}
	return scenario
}

// plantLoggerFixture maps exact fixture requests to response PDUs.
type plantLoggerFixture struct {
	replies map[plantLoggerWireKey][]byte
	routes  map[byte][]plantLoggerWireKey
}

func (scenario plantLoggerScenario) replay(t *testing.T) plantLoggerFixture {
	t.Helper()
	raw, err := os.ReadFile(scenario.Replay)
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cycles []struct {
			Name  string
			Steps []struct {
				Unit              byte
				Request, Response []byte
			}
		}
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	image := plantLoggerFixture{make(map[plantLoggerWireKey][]byte), make(map[byte][]plantLoggerWireKey)}
	for _, cycle := range fixture.Cycles {
		if cycle.Name != "start_identification" {
			continue
		}
		for _, step := range cycle.Steps {
			key := plantLoggerWireKey{step.Unit, string(step.Request)}
			if old, ok := image.replies[key]; ok && !slices.Equal(old, step.Response) {
				t.Fatalf("ambiguous response for unit %d request %x", key.unit, key.pdu)
			}
			image.replies[key] = step.Response
			image.routes[key.unit] = append(image.routes[key.unit], key)
			// The driver reads the admitted child's power ratings after its identity.
			if step.Unit != 0 && slices.Equal(step.Request, []byte{3, 117, 83, 0, 15}) {
				for _, rating := range []struct{ offset, watts uint16 }{{30075, 8800}, {30073, 8000}} {
					request := []byte{3, byte(rating.offset >> 8), byte(rating.offset), 0, 2}
					reply := []byte{3, 4, 0, 0, byte(rating.watts >> 8), byte(rating.watts)}
					key := plantLoggerWireKey{step.Unit, string(request)}
					image.replies[key] = reply
					image.routes[key.unit] = append(image.routes[key.unit], key)
				}
			}
		}
	}
	if len(image.replies) == 0 {
		t.Fatal("empty identification replay")
	}
	return image
}

// shortListing serves the device list of the two-child cases. A managed START
// reads the whole identification inside its 30 s operation budget, and at the
// configured 850 ms gap the replay's complete list with two children leaves too
// little of it for setup and publication under the race detector. The short list
// keeps the logger, both configured units and the unit outside that set.
func (scenario plantLoggerScenario) shortListing(t *testing.T, change plantLoggerReply) plantLoggerReply {
	t.Helper()
	replies := scenario.replay(t).replies
	short := make(map[plantLoggerWireKey][]byte)
	for _, entry := range scenario.ShortListing {
		reply := entry.Reply
		if entry.Source != nil {
			reply = slices.Clone(replies[plantLoggerWireKey{0, string(entry.Source)}])
		}
		for _, patch := range entry.Replace {
			if patch.Offset >= len(reply) {
				t.Fatalf("short listing offset %d outside a %d byte reply", patch.Offset, len(reply))
			}
			reply[patch.Offset] = patch.Value
		}
		key := plantLoggerWireKey{0, string(entry.Request)}
		if _, replayed := replies[key]; !replayed || len(reply) == 0 {
			t.Fatalf("short listing entry for request %x has no replayed counterpart", entry.Request)
		}
		short[key] = reply
	}
	if len(short) == 0 {
		t.Fatal("empty short listing")
	}
	return func(frame plantLoggerFrame, reply []byte, done <-chan struct{}) []byte {
		if listed, ok := short[frame.key]; ok {
			reply = slices.Clone(listed)
		}
		if change != nil {
			return change(frame, reply, done)
		}
		return reply
	}
}

type plantLoggerPeer struct {
	listener net.Listener
	done     chan struct{}
	wg       sync.WaitGroup

	mu     sync.Mutex
	conns  []net.Conn
	closed map[int]bool
	frames []plantLoggerFrame
	bad    []plantLoggerWireKey
}

type plantLoggerReply func(plantLoggerFrame, []byte, <-chan struct{}) []byte

func (scenario plantLoggerScenario) serve(t *testing.T, address string, change plantLoggerReply) *plantLoggerPeer {
	t.Helper()
	fixture := scenario.replay(t)
	listener, err := net.Listen("tcp4", address)
	if err != nil {
		t.Fatal(err)
	}
	p := &plantLoggerPeer{listener: listener, done: make(chan struct{}), closed: make(map[int]bool)}
	p.wg.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			number := len(p.conns)
			select {
			case <-p.done:
				p.mu.Unlock()
				_ = conn.Close()
				return
			default:
			}
			p.conns = append(p.conns, conn)
			p.mu.Unlock()
			p.wg.Go(func() { p.serve(conn, number, fixture.replies, change) })
		}
	})
	t.Cleanup(func() {
		close(p.done)
		_ = p.listener.Close()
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

func (p *plantLoggerPeer) serve(conn net.Conn, number int, replies map[plantLoggerWireKey][]byte, change plantLoggerReply) {
	defer func() {
		_ = conn.Close()
		p.mu.Lock()
		p.closed[number] = true
		p.mu.Unlock()
	}()
	for {
		var header [7]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		length := int(binary.BigEndian.Uint16(header[4:6]))
		if header[2] != 0 || header[3] != 0 || length < 2 || length > 254 {
			p.mu.Lock()
			p.bad = append(p.bad, plantLoggerWireKey{header[6], string(header[:])})
			p.mu.Unlock()
			return
		}
		request := make([]byte, length-1)
		if _, err := io.ReadFull(conn, request); err != nil {
			return
		}
		key := plantLoggerWireKey{header[6], string(request)}
		frame := plantLoggerFrame{number, key, time.Now()}
		reply, ok := replies[key]
		p.mu.Lock()
		p.frames = append(p.frames, frame)
		// The plant-level diagnostic reads are outside this child fixture.
		if !ok && (key.unit != 0 || request[0] != 3) {
			p.bad = append(p.bad, key)
		}
		p.mu.Unlock()
		if !ok {
			reply = []byte{request[0] | 0x80, 2}
		}
		if change != nil {
			reply = change(frame, slices.Clone(reply), p.done)
		}
		if reply == nil {
			return
		}
		binary.BigEndian.PutUint16(header[4:6], uint16(1+len(reply)))
		if _, err := conn.Write(append(header[:], reply...)); err != nil {
			return
		}
	}
}

func (p *plantLoggerPeer) traffic() (int, []plantLoggerFrame) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns), slices.Clone(p.frames)
}

func (p *plantLoggerPeer) joined(connection int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed[connection]
}

type plantLoggerReads struct {
	scenario plantLoggerScenario
	bindings *managedSidecarBindings
	mcp      http.Handler
	graphql  http.Handler
}

func (scenario plantLoggerScenario) configuration(t *testing.T, addresses map[string]string) ebusgateway.Config {
	t.Helper()
	var document struct {
		Contract  string                       `json:"contract"`
		Endpoints []map[string]json.RawMessage `json:"endpoints"`
	}
	if err := json.Unmarshal(scenario.Document, &document); err != nil {
		t.Fatal(err)
	}
	endpoints := document.Endpoints[:0]
	for _, endpoint := range document.Endpoints {
		var label, address string
		if err := json.Unmarshal(endpoint["label"], &label); err != nil {
			t.Fatal(err)
		}
		listener, ok := addresses[label]
		if !ok {
			continue
		}
		if err := json.Unmarshal(endpoint["endpoint"], &address); err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse(address)
		if err != nil {
			t.Fatal(err)
		}
		uri.Host = listener
		endpoint["endpoint"] = h08Encode(t, uri.String())
		endpoints = append(endpoints, endpoint)
	}
	if len(endpoints) != len(addresses) {
		t.Fatal("configured endpoints do not match test peers")
	}
	document.Endpoints = endpoints
	path := h08WriteDocument(t, h08Encode(t, document), 0o600)
	args := append(slices.Clone(scenario.Args), path)
	// Resolution uses the configuration bound by flag parsing.
	cfg, inputs := h08ParseFlags(t, args...)
	if err := h08Resolve(cfg, inputs); err != nil {
		t.Fatal(err)
	}
	applyTransportSourcePolicy(cfg)
	return *cfg
}

func (scenario plantLoggerScenario) open(t *testing.T, addresses map[string]string) plantLoggerReads {
	t.Helper()
	cfg := scenario.configuration(t, addresses)
	bindings, _ := h08OpenBindings(t, cfg, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(bindings.host, nil)
	builder, broadcast := composedSurfaceHTTPParts()
	providers, err := newHTTPControlPlaneProviders(cfg, builder, broadcast, nil, nil, nil, nil, nil,
		gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, &gatewayRuntimeControl{hub: newTestSemanticHub(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(providers.mcpServer); err != nil {
		t.Fatal(err)
	}
	return plantLoggerReads{scenario, bindings, providers.mcpServer.Handler(), providers.queryHandler}
}

func (r plantLoggerReads) mcpCall(t *testing.T, name string, args any) rctlToolResult {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(rctlRPCBody("tools/call", rctlCallParams(name, string(raw)))))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	r.mcp.ServeHTTP(response, request)
	result, rpcErr := rctlDecodeRPC(t, response.Body.Bytes())
	if response.Code != http.StatusOK || rpcErr != nil {
		t.Fatalf("%s HTTP %d: %+v", name, response.Code, rpcErr)
	}
	return rctlDecodeTool(t, result)
}

func plantLoggerDecode(t *testing.T, result rctlToolResult, into any) {
	t.Helper()
	if result.isError {
		t.Fatalf("MCP: %s %s", result.code, result.message)
	}
	if err := json.Unmarshal(result.data, into); err != nil {
		t.Fatal(err)
	}
}

func (r plantLoggerReads) instanceNode(t *testing.T, id runtimecontrol.DriverID) tree.NodePath {
	t.Helper()
	var roster struct{ Root string }
	plantLoggerDecode(t, r.mcpCall(t, "driver_namespaces_list", struct{}{}), &roster)
	root, err := tree.ParseNodePath("/" + roster.Root)
	if err != nil {
		t.Fatal(err)
	}
	root.Driver, root.Instance = driver.DriverKind(managedHostKind()), driver.InstanceKey(id)
	return root
}

type plantLoggerChild struct {
	Unit                       byte
	Evidence, Reason, Resource string
	IdentityLinkState          string `json:"identity_link_state"`
}

type plantLoggerStatus struct {
	Family, Disposition string
	Qualified           bool
	CompletedAt         time.Time `json:"completed_at"`
	Children            []plantLoggerChild
}

func (r plantLoggerReads) status(t *testing.T, id runtimecontrol.DriverID) plantLoggerStatus {
	t.Helper()
	root := r.instanceNode(t, id)
	key := driver.MemberKey{Namespace: driver.NamespaceID(managedHostKind()), Instance: root.Instance, Node: driver.NodeID(root.NodeID()), Local: "read-instance-status"}
	var outcome struct {
		Native []byte
		Error  string
	}
	plantLoggerDecode(t, r.mcpCall(t, "driver_method_call", map[string]any{"key": key, "input": []byte("{}")}), &outcome)
	var status plantLoggerStatus
	if err := json.Unmarshal(outcome.Native, &status); outcome.Error != "" || err != nil {
		t.Fatalf("instance status: %q, decode: %v", outcome.Error, err)
	}
	return status
}

func (s plantLoggerStatus) child(t *testing.T, unit byte) plantLoggerChild {
	t.Helper()
	index := slices.IndexFunc(s.Children, func(child plantLoggerChild) bool { return child.Unit == unit })
	if index < 0 {
		t.Fatalf("unit %d missing from status %+v", unit, s)
	}
	return s.Children[index]
}

func (r plantLoggerReads) nativeEnergy(t *testing.T, label string, unit byte, want string) {
	t.Helper()
	root := r.instanceNode(t, r.scenario.InstanceIDs[label])
	node, err := root.Child(driver.NodeID(fmt.Sprintf("%s/%d", label, unit)))
	if err != nil {
		t.Fatal(err)
	}
	var page struct {
		Members []struct{ Key *driver.MemberKey }
		Next    string
	}
	plantLoggerDecode(t, r.mcpCall(t, "driver_members_list", map[string]any{
		"namespace": managedHostKind(), "instance": root.Instance, "node": node.NodeID(),
		"kind": "attribute", "page_size": 100,
	}), &page)
	if page.Next != "" {
		t.Fatal("native fixture attributes exceed one page")
	}
	var key *driver.MemberKey
	for _, member := range page.Members {
		if member.Key == nil || !strings.HasSuffix(string(member.Key.Local), ".energy_accumulated") {
			continue
		}
		if key != nil {
			t.Fatal("duplicate native energy member")
		}
		key = member.Key
	}
	if key == nil || key.Namespace != driver.NamespaceID(managedHostKind()) ||
		key.Instance != root.Instance || string(key.Node) != string(node.NodeID()) {
		t.Fatalf("native energy member scope: %+v", key)
	}
	var answer struct {
		Descriptor tree.Descriptor
		Value      tree.Value
	}
	plantLoggerDecode(t, r.mcpCall(t, "driver_member_get", map[string]any{"key": key}), &answer)
	var point struct{ Name, Unit, Value, Validity string }
	if err := json.Unmarshal(answer.Value.Encoded, &point); err != nil {
		t.Fatal(err)
	}
	if answer.Descriptor.Instance.Instance != root.Instance || answer.Value.Ref != answer.Descriptor.Ref ||
		point.Name != string(key.Local) || point.Value != want || point.Unit != "kWh" || point.Validity != "VALUE" {
		t.Fatalf("unit %d native value: %+v", unit, point)
	}
	wrongInstance := *key
	wrongInstance.Instance = driver.InstanceKey(r.scenario.InstanceIDs["sibling"])
	if result := r.mcpCall(t, "driver_member_get", map[string]any{"key": wrongInstance}); !result.isError {
		t.Fatal("a native key with a conflicting instance and node was accepted")
	}
}

type plantLoggerSemantic struct {
	scenario plantLoggerScenario
	Assets   []struct {
		ID       string `json:"asset_id"`
		Reason   string `json:"unavailable_reason"`
		Snapshot *struct {
			Sources []struct {
				ID       string `json:"source_id"`
				Epoch    string `json:"source_epoch_id"`
				Protocol string `json:"protocol_id"`
				Profile  string `json:"profile_id"`
				State    string
			}
			Resources []struct {
				ID     string `json:"resource_id"`
				Kind   string
				Anchor struct{ Slot string }
			}
			Facts []struct {
				Key struct {
					ID         string `json:"fact_id"`
					Dimensions []struct {
						ID    string
						Value struct{ Text string }
					}
				}
				Candidates []struct {
					Generation string `json:"driver_generation"`
					Origin     struct {
						Source string `json:"source_id"`
						Epoch  string `json:"source_epoch_id"`
					}
					Quality struct{ Validity, Availability, Freshness string }
					Times   struct {
						Received struct {
							Nanos string `json:"unix_nanoseconds"`
						} `json:"received_at"`
					}
					Value *struct {
						Quantity *struct {
							Number struct {
								Coefficient string
								Exponent    int `json:"exponent10"`
							}
							Unit string
						}
					}
				}
			}
		}
	}
}

func (r plantLoggerReads) semantic(t *testing.T, label string, graph bool) plantLoggerSemantic {
	t.Helper()
	id := string(r.bindings.instanceAsset(r.scenario.InstanceIDs[label]))
	var view plantLoggerSemantic
	if !graph {
		plantLoggerDecode(t, r.mcpCall(t, "semantic_v1_snapshot_get", map[string]any{"asset_ids": []string{id}}), &view)
	} else {
		query := fmt.Sprintf(`{ semantic_snapshot(asset_ids:[%q]) { assets {
   asset_id unavailable_reason snapshot {
    sources { source_id source_epoch_id protocol_id profile_id state }
    resources { resource_id kind anchor { slot } }
    facts { key { fact_id dimensions { id value { text } } } candidates {
     driver_generation origin { source_id source_epoch_id } quality { validity availability freshness }
     times { received_at { unix_nanoseconds } }
     value { quantity { number { coefficient exponent10 } unit } }
    } }
   }
  } } }`, id)
		result := m11GraphQL(t, r.graphql, query)
		if result["errors"] != nil {
			t.Fatalf("semantic_snapshot: %v", result["errors"])
		}
		raw, err := json.Marshal(result["data"])
		if err != nil {
			t.Fatal(err)
		}
		var data struct {
			View plantLoggerSemantic `json:"semantic_snapshot"`
		}
		if err := json.Unmarshal(raw, &data); err != nil {
			t.Fatal(err)
		}
		view = data.View
	}
	view.scenario = r.scenario
	if len(view.Assets) != 1 || view.Assets[0].ID != id {
		t.Fatalf("response asset scope does not match %s", id)
	}
	return view
}

type plantLoggerObservation struct {
	resource, source, epoch string
	generation              uint64
	received                time.Time
}

func (view plantLoggerSemantic) energy(t *testing.T, label string, unit byte, wantJoules string) plantLoggerObservation {
	t.Helper()
	asset := view.Assets[0]
	if asset.Snapshot == nil || asset.Reason != "" {
		t.Fatalf("no live snapshot: %s", asset.Reason)
	}
	snapshot := asset.Snapshot
	slot := fmt.Sprintf("%s/%d", label, unit)
	var resource string
	for _, node := range snapshot.Resources {
		if node.Kind == "resource.pv_system" && node.Anchor.Slot == slot {
			if resource != "" {
				t.Fatalf("duplicate child system slot %q", slot)
			}
			resource = node.ID
		}
	}
	var found plantLoggerObservation
	for _, fact := range snapshot.Facts {
		if fact.Key.ID != plantLoggerEnergy || !slices.ContainsFunc(fact.Key.Dimensions, func(d struct {
			ID    string
			Value struct{ Text string }
		}) bool {
			return d.ID == "pv.dimension.system" && d.Value.Text == resource
		}) {
			continue
		}
		for _, candidate := range fact.Candidates {
			if candidate.Value == nil {
				continue
			}
			source := slices.IndexFunc(snapshot.Sources, func(s struct {
				ID       string `json:"source_id"`
				Epoch    string `json:"source_epoch_id"`
				Protocol string `json:"protocol_id"`
				Profile  string `json:"profile_id"`
				State    string
			}) bool {
				return s.ID == candidate.Origin.Source && s.Epoch == candidate.Origin.Epoch && s.State == "current"
			})
			if source < 0 {
				continue
			}
			q := candidate.Value.Quantity
			if found.resource != "" || wantJoules == "" || resource == "" || q == nil ||
				snapshot.Sources[source].Protocol != view.scenario.SourceProtocol || snapshot.Sources[source].Profile != view.scenario.Family ||
				candidate.Quality.Validity != "good" || candidate.Quality.Availability != "available" {
				t.Fatalf("unexpected live energy candidate for %s: %+v", slot, candidate)
			}
			got, ok := new(big.Rat).SetString(fmt.Sprintf("%se%d", q.Number.Coefficient, q.Number.Exponent))
			if !ok || q.Unit != "unit.joule" || got.RatString() != wantJoules {
				t.Fatalf("%s energy: %v %s, want %s J", slot, got, q.Unit, wantJoules)
			}
			nanos, timeErr := strconv.ParseInt(candidate.Times.Received.Nanos, 10, 64)
			generation, genErr := strconv.ParseUint(candidate.Generation, 10, 64)
			if timeErr != nil || genErr != nil || generation == 0 || nanos <= 0 ||
				candidate.Origin.Source == "" || candidate.Origin.Epoch == "" {
				t.Fatalf("%s missing receipt or source: %+v", slot, candidate)
			}
			found = plantLoggerObservation{resource, candidate.Origin.Source, candidate.Origin.Epoch, generation, time.Unix(0, nanos).UTC()}
		}
	}
	if wantJoules != "" && found.resource == "" {
		t.Fatalf("no live energy for child %s", slot)
	}
	return found
}

func plantLoggerQuiet(t *testing.T, peer *plantLoggerPeer, read func()) {
	t.Helper()
	connections, frames := peer.traffic()
	read()
	afterConnections, after := peer.traffic()
	if afterConnections != connections || len(after) != len(frames) {
		t.Fatalf("served read added wire traffic: connections %d to %d, requests %d to %d", connections, afterConnections, len(frames), len(after))
	}
}

func plantLoggerDecision(t *testing.T, r plantLoggerReads, label string, method life.Method, state life.ObservedState) time.Time {
	t.Helper()
	d := r.bindings.declarations()
	ref := d.refs[r.scenario.InstanceIDs[label]]
	status, err := d.snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*rctlBound)
	defer cancel()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	var requestedAt time.Time
	for {
		requestedAt = time.Now()
		_, err := d.setDesired(ctx, ref, method, status.DesiredRevision)
		if err == nil {
			break
		}
		// The observed terminal state may precede pruning its work slot.
		var refusal *life.Refusal
		if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy ||
			refusal.Row != 8 || refusal.Reason != "terminal work slot is being pruned" {
			t.Fatalf("%s %s: %v", label, method, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s %s: %v (last refusal: %v)", label, method, ctx.Err(), err)
		case <-ticker.C:
		}
	}
	for {
		status, err := d.snapshot(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == state {
			return requestedAt
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s %s: waiting for %s, last state %s: %v", label, method, state, status.ObservedState, ctx.Err())
		case <-ticker.C:
		}
	}
}

func plantLoggerRequireState(t *testing.T, r plantLoggerReads, label string, want life.ObservedState) life.Status {
	t.Helper()
	d := r.bindings.declarations()
	state, err := d.snapshot(d.refs[r.scenario.InstanceIDs[label]])
	if err != nil || state.ObservedState != want {
		t.Fatalf("%s lifecycle: %+v, %v; want %s", label, state, err, want)
	}
	return state
}

func TestComposedPlantLoggerReads(t *testing.T) {
	scenario := loadPlantLoggerScenario(t)
	const label = "array"
	t.Run("configuration", func(t *testing.T) {
		cfg := scenario.configuration(t, map[string]string{label: "127.0.0.1:1502", "sibling": "127.0.0.1:1503"})
		sidecars := prepareManagedSidecars(t.Context(), cfg, newTestSemanticHub(t), rctlGUID, nil, nil)
		records := h08HostRecords(sidecars)
		if len(records) != 2 || !records[0].Enabled || !records[1].Enabled ||
			records[0].statusID != scenario.InstanceIDs["sibling"] || records[1].statusID != scenario.InstanceIDs[label] {
			t.Fatalf("unexpected configured instance order or admission: %+v", records)
		}
	})
	t.Run("normal", func(t *testing.T) {
		peer := scenario.serve(t, "127.0.0.1:0", scenario.shortListing(t, nil))
		r := scenario.open(t, map[string]string{label: peer.listener.Addr().String()})
		plantLoggerRequireState(t, r, label, life.ObservedRunning)
		status := r.status(t, r.scenario.InstanceIDs[label])
		if status.Family != scenario.Family || !status.Qualified || status.Disposition != "COMPLETE" ||
			status.child(t, 1).IdentityLinkState != "qualified" || status.child(t, 2).IdentityLinkState != "qualified" ||
			status.child(t, 1).Resource == "" || status.child(t, 2).Resource == "" ||
			status.child(t, 1).Resource == status.child(t, 2).Resource {
			t.Fatalf("incomplete or mis-scoped qualification: %+v", status)
		}
		if child := status.child(t, 3); child.Evidence != "WITHHELD" || child.Reason != "not_allowlisted" || child.Resource != "" {
			t.Fatalf("unit outside the configured set: %+v", child)
		}
		connections, frames := peer.traffic()
		if connections != 1 || len(frames) == 0 || frames[0].key.unit != 0 {
			t.Fatalf("gateway identification used %d connections and %d requests", connections, len(frames))
		}
		fixture := scenario.replay(t)
		for _, unit := range []byte{1, 2} {
			var got []plantLoggerWireKey
			for _, frame := range frames {
				if frame.key.unit == unit {
					got = append(got, frame.key)
				}
			}
			if !slices.Equal(got, fixture.routes[unit]) {
				t.Fatalf("native requests were not routed to unit %d in fixture order", unit)
			}
		}
		for i, frame := range frames {
			if frame.key.unit > 2 {
				t.Fatalf("read at unadmitted unit %d", frame.key.unit)
			}
			// Compare observed arrivals with enough margin for delivery to the peer,
			// while still distinguishing the configured gap from the native floor.
			if i > 0 && frame.at.Sub(frames[i-1].at) < plantLoggerGap-30*time.Millisecond {
				t.Fatalf("request %d arrived before the configured gap: %s", i, frame.at.Sub(frames[i-1].at))
			}
		}
		t.Run("native_mcp", func(t *testing.T) {
			plantLoggerQuiet(t, peer, func() {
				r.nativeEnergy(t, label, 1, "42000")
				r.nativeEnergy(t, label, 2, "43500")
			})
		})
		for _, surface := range []struct {
			name  string
			graph bool
		}{{"semantic_mcp", false}, {"graphql", true}} {
			t.Run(surface.name, func(t *testing.T) {
				plantLoggerQuiet(t, peer, func() {
					view := r.semantic(t, label, surface.graph)
					first := view.energy(t, label, 1, "151200000000")
					second := view.energy(t, label, 2, "156600000000")
					view.energy(t, label, 3, "")
					if first.resource == second.resource || first.source != second.source ||
						first.epoch != second.epoch || first.generation != second.generation ||
						!first.received.Equal(status.CompletedAt) || !second.received.Equal(status.CompletedAt) {
						t.Fatalf("child observations disagree with their qualified cycle: %+v, %+v", first, second)
					}
				})
			})
		}
	})

	t.Run("degraded", func(t *testing.T) {
		fault := scenario.Responses["degraded"]
		peer := scenario.serve(t, "127.0.0.1:0", scenario.shortListing(t, func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
			if fault.matches(frame) {
				return fault.Reply
			}
			return reply
		}))
		r := scenario.open(t, map[string]string{label: peer.listener.Addr().String()})
		plantLoggerQuiet(t, peer, func() {
			status := r.status(t, r.scenario.InstanceIDs[label])
			if child := status.child(t, 2); !status.Qualified || child.Evidence != "STALE" || child.Reason != "child_exception" {
				t.Fatalf("failed child group did not report the exception: %+v", child)
			}
			view := r.semantic(t, label, true)
			view.energy(t, label, 1, "151200000000")
			view.energy(t, label, 2, "")
		})
	})

	t.Run("identity_conflict", func(t *testing.T) {
		conflict := scenario.Responses["identity_conflict"]
		peer := scenario.serve(t, "127.0.0.1:0", scenario.shortListing(t, func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
			if conflict.matches(frame) {
				return conflict.Reply
			}
			return reply
		}))
		r := scenario.open(t, map[string]string{label: peer.listener.Addr().String()})
		plantLoggerQuiet(t, peer, func() {
			status := r.status(t, r.scenario.InstanceIDs[label])
			if child := status.child(t, 2); !status.Qualified || child.Evidence != "WITHHELD" ||
				child.Reason != "identity_mismatch" || child.Resource != "" || child.IdentityLinkState != "" {
				t.Fatalf("identity conflict was not explicitly withheld: %+v", child)
			}
			view := r.semantic(t, label, true)
			view.energy(t, label, 1, "151200000000")
			view.energy(t, label, 2, "")
			for _, node := range view.Assets[0].Snapshot.Resources {
				if node.Anchor.Slot == label+"/2" || node.Anchor.Slot == label+"/2#1" {
					t.Fatalf("the conflicting child published resource %s", node.ID)
				}
			}
		})
		_, frames := peer.traffic()
		var attempts int
		for _, frame := range frames {
			if frame.key.unit == 2 {
				attempts++
			}
		}
		if attempts != 1 {
			t.Fatalf("conflicting unit got %d requests after identity refusal", attempts)
		}
	})
}

func TestComposedPlantLoggerLifecycle(t *testing.T) {
	scenario := loadPlantLoggerScenario(t)
	// Both lifecycle instances admit one unit and serve the unmodified replay.
	const target = "recovery"
	const sibling = "sibling"
	healthy := scenario.serve(t, "127.0.0.1:0", nil)
	offline := h08OfflineAddress(t)
	r := scenario.open(t, map[string]string{sibling: healthy.listener.Addr().String(), target: offline})
	plantLoggerRequireState(t, r, sibling, life.ObservedRunning)
	waiting := plantLoggerRequireState(t, r, target, life.ObservedBackoff)
	if waiting.Reason != life.ReasonRetryScheduled {
		t.Fatalf("offline instance did not schedule recovery: %+v", waiting)
	}
	var before plantLoggerObservation
	t.Run("partial_failure", func(t *testing.T) {
		plantLoggerQuiet(t, healthy, func() {
			before = r.semantic(t, sibling, true).energy(t, sibling, 1, "151200000000")
			failed := r.semantic(t, target, true).Assets[0]
			if failed.Snapshot != nil || failed.Reason == "" {
				t.Fatal("failed instance was served as live")
			}
		})
	})

	successor := scenario.Responses["successor"]
	retired := scenario.Responses["retired"]
	held := make(chan plantLoggerFrame, 1)
	release := make(chan struct{})
	arm := make(chan struct{})
	plantLoggerDecision(t, r, target, life.MethodStop, life.ObservedStopped)
	peer := scenario.serve(t, offline, func(frame plantLoggerFrame, reply []byte, done <-chan struct{}) []byte {
		if frame.connection == 1 && successor.matches(frame) {
			return successor.Reply
		}
		if frame.connection != 0 || !retired.matches(frame) {
			return reply
		}
		select {
		case <-arm:
		default:
			return reply
		}
		select {
		case held <- frame:
		case <-done:
			return nil
		}
		select {
		case <-release:
			return retired.Reply
		case <-done:
			return nil
		}
	})
	startRequestedAt := plantLoggerDecision(t, r, target, life.MethodStart, life.ObservedRunning)
	initial := r.semantic(t, target, true).energy(t, target, 1, "151200000000")
	startupConnections, startupTraffic := peer.traffic()
	if startupConnections != 1 || len(startupTraffic) == 0 {
		t.Fatalf("initial acquisition used %d connections and %d requests", startupConnections, len(startupTraffic))
	}
	if initial.source == before.source || initial.resource == before.resource {
		t.Fatal("separate configured instances share the same source or resource")
	}
	close(arm)
	var oldFrame plantLoggerFrame
	select {
	case oldFrame = <-held:
	case <-time.After(plantLoggerCycle + 30*time.Second):
		t.Fatal("the periodic read did not reach the old connection")
	}
	connections, oldTraffic := peer.traffic()
	if connections != 1 || oldFrame.connection != 0 {
		t.Fatalf("periodic refresh used connection %d with %d accepted connections", oldFrame.connection, connections)
	}
	if len(oldTraffic) <= len(startupTraffic) || oldTraffic[len(oldTraffic)-1] != oldFrame {
		t.Fatalf("expected the held refresh request after startup: %d startup requests, %d total", len(startupTraffic), len(oldTraffic))
	}
	// The driver's cycle starts before the first wire request. The accepted START
	// submission bounds that instant from below.
	if elapsed := oldTraffic[len(startupTraffic)].at.Sub(startRequestedAt); elapsed < plantLoggerCycle {
		t.Fatalf("first refresh request arrived %s after START, before the configured %s cycle", elapsed, plantLoggerCycle)
	}

	var fresh plantLoggerObservation
	if !t.Run("reset", func(t *testing.T) {
		plantLoggerDecision(t, r, target, life.MethodStop, life.ObservedStopped)
		plantLoggerDecision(t, r, target, life.MethodStart, life.ObservedRunning)
		fresh = r.semantic(t, target, true).energy(t, target, 1, "154800000000")
		// energy requires a positive generation. Generations are local to an epoch.
		if fresh.resource != initial.resource || fresh.source != initial.source || fresh.epoch == initial.epoch ||
			!fresh.received.After(initial.received) {
			t.Fatalf("restart did not establish fresh data in a successor scope: %+v -> %+v", initial, fresh)
		}
	}) {
		return
	}
	t.Run("stale_generation", func(t *testing.T) {
		close(release)
		m06Wait(t, func() bool { return peer.joined(0) })
		plantLoggerQuiet(t, peer, func() {
			view := r.semantic(t, target, true)
			if after := view.energy(t, target, 1, "154800000000"); after != fresh {
				t.Fatalf("the retired reply changed the successor observation: %+v -> %+v", fresh, after)
			}
			for _, fact := range view.Assets[0].Snapshot.Facts {
				if fact.Key.ID != plantLoggerEnergy {
					continue
				}
				for _, candidate := range fact.Candidates {
					if candidate.Value == nil || candidate.Value.Quantity == nil {
						continue
					}
					q := candidate.Value.Quantity
					value, ok := new(big.Rat).SetString(fmt.Sprintf("%se%d", q.Number.Coefficient, q.Number.Exponent))
					if ok && value.RatString() == "158400000000" {
						t.Fatalf("retired reply appeared in served energy: %+v", candidate)
					}
				}
			}
		})
		connections, frames := peer.traffic()
		var oldRequests int
		for _, frame := range frames {
			if frame.connection == 0 {
				oldRequests++
			}
		}
		if connections != 2 || oldRequests != len(oldTraffic) {
			t.Fatalf("retired transport reopened or sent after the barrier: %d connections, %d old requests", connections, oldRequests)
		}
	})
	t.Run("cleanup", func(t *testing.T) {
		plantLoggerDecision(t, r, target, life.MethodStop, life.ObservedStopped)
		m06Wait(t, func() bool { return peer.joined(1) })
		plantLoggerQuiet(t, peer, func() {
			stopped := r.semantic(t, target, true).Assets[0]
			if stopped.Snapshot != nil || stopped.Reason != "semantic.read.reason.source_unavailable" {
				t.Fatalf("stopped source remains live: %s", stopped.Reason)
			}
		})
		plantLoggerRequireState(t, r, sibling, life.ObservedRunning)
		after := r.semantic(t, sibling, true).energy(t, sibling, 1, "151200000000")
		if after.source != before.source || after.epoch != before.epoch || after.resource != before.resource ||
			after.generation != before.generation {
			t.Fatalf("healthy sibling changed generation or identity: %+v -> %+v", before, after)
		}
		if connections, _ := peer.traffic(); connections != 2 {
			t.Fatalf("cleanup reopened the stopped source: %d connections", connections)
		}
		if connections, _ := healthy.traffic(); connections != 1 {
			t.Fatalf("healthy sibling opened %d connections", connections)
		}
	})
}
