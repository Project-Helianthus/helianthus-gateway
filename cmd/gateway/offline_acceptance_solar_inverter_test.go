package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"io"
	"math/big"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

type inverterRegisterBlock struct {
	Offset int `json:"offset"`
	Count  int `json:"count"`
}

type inverterEndpointDocument struct {
	Contract  string                       `json:"contract"`
	Endpoints []map[string]json.RawMessage `json:"endpoints"`
}

type inverterFixture struct {
	Args                 []string                   `json:"args"`
	EndpointPlaceholders [2]string                  `json:"endpoint_placeholders"`
	Namespace            string                     `json:"namespace"`
	Instances            [2]string                  `json:"instances"`
	Segment              string                     `json:"segment"`
	PowerKey             string                     `json:"power_key"`
	FrequencyKey         string                     `json:"frequency_key"`
	MissingKey           string                     `json:"missing_key"`
	ScanBlocks           []inverterRegisterBlock    `json:"scan_blocks"`
	MeasurementBlock     inverterRegisterBlock      `json:"measurement_block"`
	Configurations       map[string]json.RawMessage `json:"configurations"`
	IdentityConflictHost json.RawMessage            `json:"identity_conflict_host"`
	Images               map[string]struct {
		Measurements  map[int]float32 `json:"measurements"`
		WordOverrides map[int]uint16  `json:"word_overrides"`
	} `json:"images"`
}

func loadInverterFixture(t *testing.T) inverterFixture {
	t.Helper()
	data, err := os.ReadFile("testdata/offline_acceptance/solar_inverter.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture inverterFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func (fixture inverterFixture) image(t *testing.T, name string) []uint16 {
	t.Helper()
	profile, ok := fixture.Images[name]
	if !ok {
		t.Fatalf("no fixture image %q", name)
	}
	image := h08Words(profile.Measurements)
	for index, word := range profile.WordOverrides {
		image[index] = word
	}
	return image
}

func (fixture inverterFixture) configured(t *testing.T, name string, first, sibling string) ebusgateway.Config {
	t.Helper()
	var document inverterEndpointDocument
	if err := json.Unmarshal(fixture.Configurations[name], &document); err != nil {
		t.Fatalf("endpoint document for %s: %v", name, err)
	}
	addresses := map[string]string{fixture.EndpointPlaceholders[0]: first, fixture.EndpointPlaceholders[1]: sibling}
	for _, entry := range document.Endpoints {
		var placeholder string
		if err := json.Unmarshal(entry["endpoint"], &placeholder); err != nil {
			t.Fatal(err)
		}
		address := addresses[placeholder]
		if address == "" {
			t.Fatalf("no peer address for %q", placeholder)
		}
		entry["endpoint"] = h08Encode(t, address)
	}
	path := h08WriteDocument(t, h08Encode(t, document), 0o600)
	cfg, inputs := h08ParseFlags(t, append(slices.Clone(fixture.Args), path)...)
	if err := h08Resolve(cfg, inputs); err != nil {
		t.Fatal(err)
	}
	return *cfg
}

// declaredCycle is the poll cycle that the named endpoint document declares for
// its first endpoint.
func (fixture inverterFixture) declaredCycle(t *testing.T, name string) time.Duration {
	t.Helper()
	var document inverterEndpointDocument
	if err := json.Unmarshal(fixture.Configurations[name], &document); err != nil {
		t.Fatalf("endpoint document for %s: %v", name, err)
	}
	if len(document.Endpoints) == 0 {
		t.Fatalf("endpoint document for %s declares no endpoint", name)
	}
	var pacing struct {
		CycleSeconds int `json:"cycle_s"`
	}
	if err := json.Unmarshal(document.Endpoints[0]["pacing"], &pacing); err != nil {
		t.Fatalf("pacing for %s: %v", name, err)
	}
	if pacing.CycleSeconds <= 0 {
		t.Fatalf("pacing for %s declares no positive cycle_s", name)
	}
	return time.Duration(pacing.CycleSeconds) * time.Second
}

// inverterReadWire counts requests between the configured endpoint and its peer.
// Each endpoint has its own history, including during MCP reads.
type inverterReadWire struct {
	endpoint string
	mu       sync.Mutex
	requests [][6]byte
	backend  *h08Peer
	accepted int
	closed   chan int
	joined   chan int
	hold     *inverterHeldReply
}

type inverterHeldReply struct {
	ready   chan struct{}
	release chan struct{}
	sent    chan struct{}
}

func observeInverterWire(t *testing.T, peer *h08Peer, measurement inverterRegisterBlock) *inverterReadWire {
	t.Helper()
	return observeInverterWireReplies(t, peer, measurement, nil)
}

type inverterRelayRead struct {
	frame [12]byte
	hold  *inverterHeldReply
}

func observeInverterWireReplies(t *testing.T, peer *h08Peer, measurement inverterRegisterBlock, reply func([12]byte, []byte) func()) *inverterReadWire {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wire := &inverterReadWire{
		endpoint: "tcp://" + listener.Addr().String(), backend: peer,
		closed: make(chan int, 4), joined: make(chan int, 4),
	}
	var workers sync.WaitGroup
	workers.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			wire.mu.Lock()
			wire.accepted++
			index, backend := wire.accepted, wire.backend
			wire.mu.Unlock()
			workers.Go(func() {
				defer func() {
					_ = client.Close()
					select {
					case wire.joined <- index:
					case <-t.Context().Done():
					}
				}()
				upstream, err := (&net.Dialer{}).DialContext(t.Context(), "tcp4", backend.address)
				if err != nil {
					return
				}
				stop := context.AfterFunc(t.Context(), func() {
					_ = client.Close()
					_ = upstream.Close()
				})
				defer stop()
				done := make(chan struct{})
				requests := make(chan inverterRelayRead, 1)
				go func() {
					defer close(done)
					defer func() { _ = client.Close() }()
					for request := range requests {
						hold := request.hold
						var header [6]byte
						if _, err := io.ReadFull(upstream, header[:]); err != nil {
							return
						}
						response := append(header[:], make([]byte, binary.BigEndian.Uint16(header[4:]))...)
						if _, err := io.ReadFull(upstream, response[len(header):]); err != nil {
							return
						}
						if hold != nil {
							close(hold.ready)
							select {
							case <-hold.release:
							case <-t.Context().Done():
								return
							}
						}
						var sent func()
						if reply != nil {
							sent = reply(request.frame, response)
						}
						n, err := client.Write(response)
						if err == nil && n == len(response) && sent != nil {
							sent()
						}
						if hold != nil {
							close(hold.sent)
						}
						if err != nil {
							return
						}
					}
				}()
				defer func() {
					close(requests)
					_ = upstream.Close()
					<-done
				}()
				for {
					var request [12]byte
					if _, err := io.ReadFull(client, request[:]); err != nil {
						if err == io.EOF {
							select {
							case wire.closed <- index:
							case <-t.Context().Done():
							}
						}
						return
					}
					wire.mu.Lock()
					wire.requests = append(wire.requests, [6]byte(request[6:]))
					var hold *inverterHeldReply
					offset := int(binary.BigEndian.Uint16(request[8:10]))
					count := int(binary.BigEndian.Uint16(request[10:12]))
					if index == 1 && offset <= measurement.Offset && offset+count >= measurement.Offset+2 {
						hold, wire.hold = wire.hold, nil
					}
					wire.mu.Unlock()
					if _, err := upstream.Write(request[:]); err != nil {
						return
					}
					select {
					case requests <- inverterRelayRead{frame: request, hold: hold}:
					case <-done:
						return
					}
				}
			})
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		workers.Wait()
	})
	return wire
}

func (wire *inverterReadWire) snapshot() [][6]byte {
	wire.mu.Lock()
	defer wire.mu.Unlock()
	return slices.Clone(wire.requests)
}

func (fixture inverterFixture) assertAcquired(t *testing.T, requests [][6]byte) {
	t.Helper()
	// Signature, model header, and the two independently asserted payload points.
	for _, block := range append(slices.Clone(fixture.ScanBlocks), fixture.MeasurementBlock) {
		for word := block.Offset; word < block.Offset+block.Count; word++ {
			if !slices.ContainsFunc(requests, func(request [6]byte) bool {
				start := int(binary.BigEndian.Uint16(request[2:4]))
				count := int(binary.BigEndian.Uint16(request[4:6]))
				return (request[1] == 3 || request[1] == 4) && start <= word && word < start+count
			}) {
				t.Fatalf("acquisition did not read word %d", word)
			}
		}
	}
}

type inverterMCPPoint struct {
	Model    uint16 `json:"model"`
	Ordinal  uint32 `json:"ordinal"`
	Name     string `json:"name"`
	Unit     string `json:"unit"`
	Validity string `json:"validity"`
	Value    string `json:"value"`
}

type inverterMCPRead struct {
	Descriptor tree.Descriptor `json:"descriptor"`
	Value      tree.Value      `json:"value"`
}

func requireInverterMCPPoint(t *testing.T, surface managedReplaySurface, key managedReplayMemberKey, want inverterMCPPoint) {
	t.Helper()
	data, failed := surface.call("driver_member_get", map[string]any{"key": key})
	var reply inverterMCPRead
	var got inverterMCPPoint
	if failed || json.Unmarshal(data, &reply) != nil || json.Unmarshal(reply.Value.Encoded, &got) != nil || got != want {
		t.Fatalf("%s/%s = %s, want %+v", key.Instance, key.Local, data, want)
	}
	node, err := tree.ParseNodePath("/" + key.Node)
	if err != nil {
		t.Fatal(err)
	}
	segment, err := tree.NativeSegment(driver.NamespaceID(key.Namespace), driver.MemberID(key.Local))
	if err != nil {
		t.Fatal(err)
	}
	ref := tree.Ref(tree.Key{Node: node, Facet: tree.KeywordAttributes, Domain: tree.KeywordNative, Segment: segment}.String())
	if string(reply.Descriptor.Namespace) != key.Namespace || string(reply.Descriptor.Instance.Instance) != key.Instance ||
		reply.Descriptor.Instance.Driver != node.Driver || reply.Descriptor.Local != key.Local ||
		reply.Descriptor.Ref != ref || reply.Value.Ref != ref {
		t.Fatalf("member identity for %+v = %+v", key, reply.Descriptor)
	}
}

type inverterNamespace struct {
	Namespace string   `json:"namespace"`
	Instances []string `json:"instances"`
}

type inverterNamespaceRoster struct {
	Root       string              `json:"root"`
	Namespaces []inverterNamespace `json:"namespaces"`
}

func inverterMCPRoster(t *testing.T, surface managedReplaySurface) inverterNamespaceRoster {
	t.Helper()
	data, failed := surface.call("driver_namespaces_list", map[string]any{})
	var roster inverterNamespaceRoster
	if failed || json.Unmarshal(data, &roster) != nil || roster.Root == "" {
		t.Fatalf("namespace roster = %s", data)
	}
	return roster
}

func (fixture inverterFixture) mcpKeys(t *testing.T, surface managedReplaySurface, instance string, locals ...string) map[string]managedReplayMemberKey {
	t.Helper()
	roster := inverterMCPRoster(t, surface)
	if !slices.ContainsFunc(roster.Namespaces, func(ns inverterNamespace) bool {
		return ns.Namespace == fixture.Namespace && slices.Contains(ns.Instances, instance)
	}) {
		t.Fatalf("%s is absent from the %s namespace", instance, fixture.Namespace)
	}
	root, err := tree.ParseNodePath("/" + roster.Root)
	if err != nil {
		t.Fatal(err)
	}
	members, ok := surface.list(fixture.Namespace, instance, roster.Root)
	if !ok {
		t.Fatalf("cannot list installation members for %s", instance)
	}
	var instanceNode tree.NodePath
	for _, member := range members {
		if member.Kind != string(tree.EntryNode) {
			continue
		}
		node, err := tree.ParseNodePath("/" + member.Node)
		if err != nil {
			t.Fatal(err)
		}
		if node.Installation == root.Installation && string(node.Driver) == managedHostKind() && string(node.Instance) == instance && node.Transport == "" {
			instanceNode = node
		}
	}
	if instanceNode.Instance == "" {
		t.Fatalf("no native instance node for %s", instance)
	}
	segment, err := instanceNode.Child(driver.NodeID(fixture.Segment))
	if err != nil {
		t.Fatal(err)
	}
	children, ok := surface.list(fixture.Namespace, instance, string(instanceNode.NodeID()))
	if !ok || !slices.ContainsFunc(children, func(member managedReplayMember) bool {
		return member.Kind == string(tree.EntryNode) && member.Node == string(segment.NodeID())
	}) {
		t.Fatalf("no native segment %s for %s", fixture.Segment, instance)
	}
	points, ok := surface.list(fixture.Namespace, instance, string(segment.NodeID()))
	if !ok {
		t.Fatalf("cannot list native points on %s for %s", fixture.Segment, instance)
	}
	keys := make(map[string]managedReplayMemberKey, len(locals))
	for _, point := range points {
		if point.Kind != string(tree.EntryAttribute) || point.Key == nil || !slices.Contains(locals, point.Key.Local) {
			continue
		}
		key := *point.Key
		if _, duplicate := keys[key.Local]; duplicate || key.Instance != instance || key.Node != string(segment.NodeID()) || key.Namespace != fixture.Namespace {
			t.Fatalf("unexpected member key for %s: %+v", instance, key)
		}
		keys[key.Local] = key
	}
	for _, local := range locals {
		if _, ok := keys[local]; !ok {
			t.Fatalf("%s/%s has no native attribute %s", instance, fixture.Segment, local)
		}
	}
	return keys
}

func TestComposedSunSpecInverterReads(t *testing.T) {
	fixture := loadInverterFixture(t)
	t.Run("native_mcp", func(t *testing.T) {
		first, second := h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0")
		setInverterImage(first, recordedPVImage())
		setInverterImage(second, fixture.image(t, "sibling"))
		wires := [2]*inverterReadWire{
			observeInverterWire(t, first, fixture.MeasurementBlock),
			observeInverterWire(t, second, fixture.MeasurementBlock),
		}
		cfg := fixture.configured(t, "native_mcp", wires[0].endpoint, wires[1].endpoint)
		bindings, _ := h08OpenBindings(t, cfg, nil)
		surface := newManagedReplaySurface(t, bindings.host)
		before := [2][][6]byte{wires[0].snapshot(), wires[1].snapshot()}
		var powerKeys [2]managedReplayMemberKey
		for i, want := range []struct{ instance, power, frequency string }{
			{fixture.Instances[0], "4321.5", "50"},
			{fixture.Instances[1], "812.25", "59.5"},
		} {
			fixture.assertAcquired(t, before[i])
			keys := fixture.mcpKeys(t, surface, want.instance, fixture.PowerKey, fixture.FrequencyKey)
			powerKeys[i] = keys[fixture.PowerKey]
			for local, point := range map[string]inverterMCPPoint{
				fixture.PowerKey:     {113, 2, "W", "W", "valid", want.power},
				fixture.FrequencyKey: {113, 2, "Hz", "Hz", "valid", want.frequency},
			} {
				requireInverterMCPPoint(t, surface, keys[local], point)
			}
		}
		firstKey, siblingKey := powerKeys[0], powerKeys[1]
		for _, bad := range []struct {
			field string
			key   managedReplayMemberKey
		}{
			{"namespace", managedReplayMemberKey{"unknown", firstKey.Instance, firstKey.Node, firstKey.Local}},
			{"instance", managedReplayMemberKey{firstKey.Namespace, siblingKey.Instance, firstKey.Node, firstKey.Local}},
			{"node", managedReplayMemberKey{firstKey.Namespace, firstKey.Instance, siblingKey.Node, firstKey.Local}},
			{"local", managedReplayMemberKey{firstKey.Namespace, firstKey.Instance, firstKey.Node, fixture.MissingKey}},
		} {
			if data, failed := surface.call("driver_member_get", map[string]any{"key": bad.key}); !failed {
				t.Errorf("changed %s returned a value: %s", bad.field, data)
			}
		}
		for i, wire := range wires {
			if after := wire.snapshot(); !slices.Equal(before[i], after) {
				t.Fatalf("endpoint %d wire traffic during retained reads: %d -> %d requests", i, len(before[i]), len(after))
			}
		}
	})
}

func setInverterImage(peer *h08Peer, image []uint16) {
	peer.mu.Lock()
	defer peer.mu.Unlock()
	peer.image = image
}

func waitInverterConnection(t *testing.T, ctx context.Context, event <-chan int, want int) {
	t.Helper()
	select {
	case got := <-event:
		if got != want {
			t.Fatalf("connection event for %d, want %d", got, want)
		}
	case <-ctx.Done():
		t.Fatalf("no event for connection %d: %v", want, ctx.Err())
	}
}

func TestComposedSunSpecInverterLifecycle(t *testing.T) {
	fixture := loadInverterFixture(t)
	firstID, siblingID := runtimecontrol.DriverID(fixture.Instances[0]), runtimecontrol.DriverID(fixture.Instances[1])

	t.Run("degraded", func(t *testing.T) {
		peer := h08ServePeer(t, "127.0.0.1:0")
		setInverterImage(peer, fixture.image(t, "degraded"))
		wire := observeInverterWire(t, peer, fixture.MeasurementBlock)
		cfg := fixture.configured(t, "degraded", wire.endpoint, "")
		bindings, _ := h08OpenBindings(t, cfg, nil)
		surface := newManagedReplaySurface(t, bindings.host)
		before := wire.snapshot()
		fixture.assertAcquired(t, before)
		keys := fixture.mcpKeys(t, surface, string(firstID), fixture.PowerKey, fixture.FrequencyKey)
		requireInverterMCPPoint(t, surface, keys[fixture.PowerKey], inverterMCPPoint{113, 2, "W", "W", "valid", "4321.5"})
		requireInverterMCPPoint(t, surface, keys[fixture.FrequencyKey], inverterMCPPoint{113, 2, "Hz", "Hz", "invalid_encoding", ""})
		if after := wire.snapshot(); !slices.Equal(before, after) {
			t.Fatalf("wire traffic during degraded reads: %d -> %d requests", len(before), len(after))
		}
	})

	t.Run("identity_conflict", func(t *testing.T) {
		t.Run("matching_unit", func(t *testing.T) {
			testSunSpecReturnedUnitAdmission(t, fixture, 1, "")
		})
		t.Run("different_returned_unit", func(t *testing.T) {
			testSunSpecReturnedUnitAdmission(t, fixture, 2, "unit_conflict")
		})
	})

	t.Run("reset_stale_generation_and_cleanup", func(t *testing.T) {
		first, next, sibling := h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0")
		setInverterImage(first, recordedPVImage())
		setInverterImage(next, fixture.image(t, "successor"))
		setInverterImage(sibling, fixture.image(t, "sibling"))
		wire := observeInverterWire(t, first, fixture.MeasurementBlock)
		siblingWire := observeInverterWire(t, sibling, fixture.MeasurementBlock)
		cfg := fixture.configured(t, "recovery", wire.endpoint, siblingWire.endpoint)
		bindings, _ := h08OpenBindings(t, cfg, nil)
		host := bindings.host
		surface := newManagedReplaySurface(t, host)
		ref := host.declarations.refs[firstID]
		siblingRef := host.declarations.refs[siblingID]
		startCtx, cancelStart := context.WithTimeout(t.Context(), rctlBound)
		defer cancelStart()
		firstState := waitForGatewayHostState(t, startCtx, host, ref, life.ObservedRunning)
		siblingState := waitForGatewayHostState(t, startCtx, host, siblingRef, life.ObservedRunning)
		firstKey := fixture.mcpKeys(t, surface, string(ref.Instance), fixture.PowerKey)[fixture.PowerKey]
		siblingKey := fixture.mcpKeys(t, surface, string(siblingRef.Instance), fixture.PowerKey)[fixture.PowerKey]
		requireInverterMCPPoint(t, surface, firstKey, inverterMCPPoint{113, 2, "W", "W", "valid", "4321.5"})
		requireInverterMCPPoint(t, surface, siblingKey, inverterMCPPoint{113, 2, "W", "W", "valid", "812.25"})
		held := &inverterHeldReply{ready: make(chan struct{}), release: make(chan struct{}), sent: make(chan struct{})}
		// The recovery cycle leaves room to finish the checks below before the
		// successor's next scheduled poll adds wire requests of its own.
		holdCtx, cancelHold := context.WithTimeout(t.Context(), fixture.declaredCycle(t, "recovery")+rctlBound)
		defer cancelHold()
		wire.mu.Lock()
		wire.hold, wire.backend = held, next
		wire.mu.Unlock()
		select {
		case <-held.ready:
		case <-holdCtx.Done():
			t.Fatalf("old generation did not fetch its held power reply: %v", holdCtx.Err())
		}
		requireInverterLivePower(t, bindings, managedInstanceAsset(firstID), "4321.5")
		start := len(wire.snapshot())
		// A restart ends in a composed start, which has the bound of the first one.
		restartCtx, cancelRestart := context.WithTimeout(t.Context(), 6*rctlBound)
		defer cancelRestart()
		requireRecoveryFixtureDecision(t, restartCtx, host.site, ref, life.MethodRestart, firstState.DesiredRevision)
		waitInverterConnection(t, restartCtx, wire.closed, 1)
		secondState := waitInverterSuccessor(t, restartCtx, host, ref, firstState)
		fixture.assertAcquired(t, wire.snapshot()[start:])
		// The replacement must serve fresh data at the same scoped member key.
		requireInverterMCPPoint(t, surface, firstKey, inverterMCPPoint{113, 2, "W", "W", "valid", "765.25"})

		requireInverterLivePower(t, bindings, managedInstanceAsset(firstID), "765.25")
		beforeReads, beforeSiblingReads := wire.snapshot(), siblingWire.snapshot()
		releaseCtx, cancelRelease := context.WithTimeout(t.Context(), rctlBound)
		defer cancelRelease()
		close(held.release)
		select {
		case <-held.sent:
		case <-releaseCtx.Done():
			t.Fatalf("late reply was not released: %v", releaseCtx.Err())
		}
		waitInverterConnection(t, releaseCtx, wire.joined, 1)
		requireInverterLivePower(t, bindings, managedInstanceAsset(firstID), "765.25")
		requireInverterMCPPoint(t, surface, firstKey, inverterMCPPoint{113, 2, "W", "W", "valid", "765.25"})
		wire.mu.Lock()
		connections := wire.accepted
		wire.mu.Unlock()
		if connections != 2 || first.accepted.Load() != 1 || next.accepted.Load() != 1 {
			t.Fatalf("retired transport reopened: connections=%d old=%d next=%d", connections, first.accepted.Load(), next.accepted.Load())
		}

		stopCtx, cancelStop := context.WithTimeout(t.Context(), rctlBound)
		defer cancelStop()
		requireRecoveryFixtureDecision(t, stopCtx, host.site, ref, life.MethodStop, secondState.DesiredRevision)
		waitForGatewayHostState(t, stopCtx, host, ref, life.ObservedStopped)
		waitInverterConnection(t, stopCtx, wire.closed, 2)
		waitInverterConnection(t, stopCtx, wire.joined, 2)
		data, failed := surface.call("driver_member_get", map[string]any{"key": firstKey})
		var withdrawn inverterMCPRead
		if failed || json.Unmarshal(data, &withdrawn) != nil || withdrawn.Value.Status != tree.StatusUnavailable ||
			len(withdrawn.Value.Encoded) != 0 || !withdrawn.Descriptor.Withdrawn {
			t.Fatalf("stopped instance did not withdraw its native point: %s", data)
		}
		requireInverterLivePower(t, bindings, managedInstanceAsset(firstID), "")
		requireInverterLivePower(t, bindings, managedInstanceAsset(siblingID), "812.25")
		finalSibling, err := host.site.Snapshot(siblingRef)
		if err != nil || finalSibling.ObservedState != life.ObservedRunning || finalSibling.Generation != siblingState.Generation || finalSibling.Epoch != siblingState.Epoch || sibling.accepted.Load() != 1 {
			t.Fatalf("sibling changed on restart or stop: %+v -> %+v (%v)", siblingState, finalSibling, err)
		}
		requireInverterMCPPoint(t, surface, siblingKey, inverterMCPPoint{113, 2, "W", "W", "valid", "812.25"})
		if !slices.Equal(beforeReads, wire.snapshot()) || !slices.Equal(beforeSiblingReads, siblingWire.snapshot()) {
			t.Fatal("late reply, reads or stop created unexpected wire requests")
		}
	})
}

func testSunSpecReturnedUnitAdmission(t *testing.T, fixture inverterFixture, returnedUnit byte, failure string) {
	t.Helper()
	const instance = "solar-shared"
	var declared []struct {
		Options struct {
			Family string `json:"family"`
		} `json:"options"`
	}
	if err := json.Unmarshal(fixture.IdentityConflictHost, &declared); err != nil {
		t.Fatalf("decode fixture host declaration: %v", err)
	}
	if len(declared) != 1 || declared[0].Options.Family == "" {
		t.Fatal("fixture must declare one host instance with a family")
	}
	wantFamily := declared[0].Options.Family

	peer := h08ServePeer(t, "127.0.0.1:0")
	setInverterImage(peer, recordedPVImage())
	siblingImage := fixture.image(t, "sibling")
	type exchange struct {
		request            [12]byte
		original, returned []byte
	}
	sent := make(chan exchange, 1)
	var capture sync.Once
	wire := observeInverterWireReplies(t, peer, fixture.MeasurementBlock, func(request [12]byte, response []byte) func() {
		offset := int(binary.BigEndian.Uint16(request[8:10]))
		count := int(binary.BigEndian.Uint16(request[10:12]))
		if len(response) != 9+2*count || response[7] != request[7] {
			return nil
		}
		if request[6] == 3 {
			start := offset - 40000
			for index, word := range siblingImage[start : start+count] {
				binary.BigEndian.PutUint16(response[9+2*index:], word)
			}
			return nil
		}
		powerOffset := fixture.MeasurementBlock.Offset
		if request[6] != 1 || offset > powerOffset || offset+count < powerOffset+2 {
			return nil
		}
		original := slices.Clone(response)
		response[6] = returnedUnit
		reply := exchange{request, original, slices.Clone(response)}
		return func() { capture.Do(func() { sent <- reply }) }
	})

	// The host declaration carries the unit list through the registered factory.
	input := bytes.ReplaceAll(fixture.IdentityConflictHost, []byte(fixture.EndpointPlaceholders[0]), []byte(wire.endpoint))
	cfg, flags := parseGatewayFlagSet(t, "-host-instances="+string(input))
	previous := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = previous })
	bindings, _ := h08OpenBindings(t, cfg, nil)
	host := bindings.host
	ctx, cancel := context.WithTimeout(t.Context(), rctlBound)
	defer cancel()
	ref := life.Ref{Driver: driver.DriverKind(managedHostKind()), Instance: instance}
	waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)

	var reply exchange
	select {
	case reply = <-sent:
	case <-ctx.Done():
		t.Fatal("no complete power reply was sent for unit 1")
	}
	offset := int(binary.BigEndian.Uint16(reply.request[8:10]))
	power := 9 + 2*(fixture.MeasurementBlock.Offset-offset)
	if reply.request[6] != 1 || reply.original[6] != 1 || reply.returned[6] != returnedUnit ||
		reply.request[7] != 3 || !bytes.Equal(reply.request[:4], reply.returned[:4]) ||
		!bytes.Equal(reply.original[:6], reply.returned[:6]) || !bytes.Equal(reply.original[7:], reply.returned[7:]) ||
		binary.BigEndian.Uint32(reply.returned[power:power+4]) != 0x45870c00 {
		t.Fatalf("unexpected power exchange: request=%x original=%x returned=%x", reply.request, reply.original, reply.returned)
	}
	before := wire.snapshot()
	for _, unit := range []byte{1, 3} {
		requests := slices.DeleteFunc(slices.Clone(before), func(request [6]byte) bool { return request[0] != unit })
		fixture.assertAcquired(t, requests)
	}

	surface := newManagedReplaySurface(t, host)
	statusKey, found := surface.find(managedHostKind(), instance, "read-instance-status", 0)
	if !found {
		t.Fatal("no native unit status for the shared endpoint")
	}
	type unitStatus struct {
		Unit    byte   `json:"unit"`
		Failure string `json:"failure"`
	}
	var status struct {
		Family string       `json:"family"`
		Units  []unitStatus `json:"units"`
	}
	raw := surface.callNative("driver_method_call", statusKey)
	if err := json.Unmarshal(raw, &status); err != nil || status.Family != wantFamily ||
		!slices.Equal(status.Units, []unitStatus{{1, failure}, {3, ""}}) {
		t.Fatalf("unit status = %s, want family %q, unit 1 failure %q and unit 3 healthy", raw, wantFamily, failure)
	}

	sibling := fixture
	sibling.Segment = "unit-3.segment-1"
	keys := sibling.mcpKeys(t, surface, instance, sibling.PowerKey, sibling.FrequencyKey)
	requireInverterMCPPoint(t, surface, keys[sibling.PowerKey], inverterMCPPoint{113, 2, "W", "W", "valid", "812.25"})
	requireInverterMCPPoint(t, surface, keys[sibling.FrequencyKey], inverterMCPPoint{113, 2, "Hz", "Hz", "valid", "59.5"})
	asset := managedInstanceAsset(instance)
	if failure == "" {
		keys := fixture.mcpKeys(t, surface, instance, fixture.PowerKey, fixture.FrequencyKey)
		requireInverterMCPPoint(t, surface, keys[fixture.PowerKey], inverterMCPPoint{113, 2, "W", "W", "valid", "4321.5"})
		requireInverterMCPPoint(t, surface, keys[fixture.FrequencyKey], inverterMCPPoint{113, 2, "Hz", "Hz", "valid", "50"})
		requireInverterLivePowers(t, bindings, asset, "4321.5", "812.25")
	} else {
		root, err := tree.ParseNodePath("/" + statusKey.Node)
		if err != nil {
			t.Fatal(err)
		}
		members, ok := surface.list(fixture.Namespace, instance, statusKey.Node)
		if !ok {
			t.Fatal("cannot list native members for the shared endpoint")
		}
		for _, segment := range []driver.NodeID{"unit-1.segment-1", "unit-2.segment-1"} {
			node, err := root.Child(segment)
			if err != nil {
				t.Fatal(err)
			}
			if slices.ContainsFunc(members, func(member managedReplayMember) bool {
				return member.Kind == string(tree.EntryNode) && member.Node == string(node.NodeID())
			}) {
				t.Errorf("refused segment %s was published", segment)
			}
			for _, local := range []string{fixture.PowerKey, fixture.FrequencyKey} {
				key := managedReplayMemberKey{fixture.Namespace, instance, string(node.NodeID()), local}
				data, failed := surface.call("driver_member_get", map[string]any{"key": key})
				if !failed || (len(data) != 0 && !bytes.Equal(data, []byte("null"))) {
					t.Errorf("refused segment %s returned %s for %s (failed=%v)", segment, data, local, failed)
				}
			}
		}
		requireInverterLivePowers(t, bindings, asset, "812.25")
	}
	if after := wire.snapshot(); !slices.Equal(before, after) {
		t.Fatal("retained MCP reads changed acquisition traffic")
	}
	wire.mu.Lock()
	connections := wire.accepted
	wire.mu.Unlock()
	if connections != 1 || peer.accepted.Load() != 1 || peer.writes.Load() != 0 {
		t.Fatalf("expected one read-only connection for both units: relay=%d peer=%d writes=%d",
			connections, peer.accepted.Load(), peer.writes.Load())
	}
}

func waitInverterSuccessor(t *testing.T, ctx context.Context, host *gatewayHost, ref life.Ref, retired life.Status) life.Status {
	t.Helper()
	for {
		status, changed, err := host.site.Watch(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == life.ObservedRunning && status.DesiredRevision > retired.DesiredRevision &&
			status.Generation != 0 && (status.Epoch != retired.Epoch || status.Generation > retired.Generation) {
			return status
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("replacement of %s/%d did not run: %+v (%v)", retired.Epoch, retired.Generation, status, ctx.Err())
		}
	}
}

// Check the current host cut for exactly the expected live candidate. A
// retained historical record is not a live publication.
func requireInverterLivePower(t *testing.T, bindings *managedSidecarBindings, asset semreg.AssetID, want string) {
	t.Helper()
	if want == "" {
		requireInverterLivePowers(t, bindings, asset)
		return
	}
	requireInverterLivePowers(t, bindings, asset, want)
}

func requireInverterLivePowers(t *testing.T, bindings *managedSidecarBindings, asset semreg.AssetID, want ...string) {
	t.Helper()
	currents, err := hostSemanticCurrents(t.Context(), bindings.hostTree(), hostPVPack, time.Now, asset)
	if err != nil {
		t.Fatal(err)
	}
	var values []string
	for _, current := range currents {
		for _, fact := range current.Snapshot.Facts {
			if fact.Key.FactID != "pv.ac.aggregate_active_power" {
				continue
			}
			for _, candidate := range fact.Candidates {
				if candidate.Quality.Availability != semreg.AvailabilityAvailable {
					continue
				}
				if candidate.Value == nil || candidate.Value.Quantity == nil || candidate.Value.Quantity.Unit != "unit.watt" {
					t.Fatalf("%s has no live power in watts: %+v", asset, candidate)
				}
				number := candidate.Value.Quantity.Number
				value, ok := new(big.Rat).SetString(string(number.Coefficient) + "e" + strconv.Itoa(int(number.Exponent10)))
				if !ok {
					t.Fatalf("%s has invalid live power: %+v", asset, number)
				}
				values = append(values, value.RatString())
			}
		}
	}
	expected := make([]string, 0, len(want))
	for _, power := range want {
		number, ok := new(big.Rat).SetString(power)
		if !ok {
			t.Fatalf("invalid expected power %q", power)
		}
		expected = append(expected, number.RatString())
	}
	slices.Sort(expected)
	slices.Sort(values)
	if !slices.Equal(values, expected) {
		t.Fatalf("%s live power = %v, want %v W", asset, values, want)
	}
}
