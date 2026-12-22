package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/modbusadapter"
	sunspectest "github.com/Project-Helianthus/helianthus-gateway/internal/modbusadapter/testfixture"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	modbus "github.com/Project-Helianthus/helianthus-modbus"
	modbusreg "github.com/Project-Helianthus/helianthus-modbusreg"
	"github.com/Project-Helianthus/helianthus-modbusreg/fronius"
	"github.com/Project-Helianthus/helianthus-modbusreg/sunspec"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// h08Peer is a loopback Modbus TCP endpoint that serves the synthetic
// register chain to every connection.
type h08Peer struct {
	address  string
	image    []uint16
	accepted atomic.Int32
	writes   atomic.Int32
	mu       sync.Mutex
	last     [6]byte // unit, function, offset and count of the last request
	conns    []net.Conn
	listener net.Listener
}

func h08ServePeer(t *testing.T, address string) *h08Peer {
	t.Helper()
	listener, err := net.Listen("tcp4", address)
	if err != nil {
		t.Fatal(err)
	}
	peer := &h08Peer{address: listener.Addr().String(), image: h08Image(), listener: listener}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			peer.accepted.Add(1)
			peer.mu.Lock()
			peer.conns = append(peer.conns, conn)
			peer.mu.Unlock()
			go peer.serve(conn)
		}
	}()
	t.Cleanup(peer.close)
	return peer
}

// h08Image is the synthetic chain with a different value in every measurement
// that the earlier publication mapped.
func h08Image() []uint16 {
	words := sunspectest.ObservedFroniusFloatControlsWords()
	for offset, value := range map[int]float32{2: 1.5, 4: 2.5, 6: 3.5, 14: 230.5, 16: 231.5, 18: 232.5, 20: 1_234.5, 22: 50, 30: 98_765, 38: 41.5} {
		sunspectest.SetFloat(words, offset, value)
	}
	return words
}

func (p *h08Peer) endpoint() string { return "tcp://" + p.address }

func (p *h08Peer) close() {
	_ = p.listener.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		_ = conn.Close()
	}
}

func (p *h08Peer) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	request := make([]byte, 12)
	for {
		if _, err := io.ReadFull(conn, request); err != nil {
			return
		}
		if request[7] != 3 && request[7] != 4 {
			p.writes.Add(1)
			return
		}
		p.mu.Lock()
		copy(p.last[:], request[6:])
		p.mu.Unlock()
		offset, count := int(binary.BigEndian.Uint16(request[8:10]))-40000, int(binary.BigEndian.Uint16(request[10:12]))
		if offset < 0 || count == 0 || offset+count > len(p.image) {
			// The standard exception answer for an address outside the map.
			if _, err := conn.Write([]byte{request[0], request[1], 0, 0, 0, 3, request[6], request[7] | 0x80, 2}); err != nil {
				return
			}
			continue
		}
		response := make([]byte, 9+2*count)
		copy(response[:8], request[:8])
		binary.BigEndian.PutUint16(response[4:6], uint16(3+2*count))
		response[8] = byte(2 * count)
		for index, word := range p.image[offset : offset+count] {
			binary.BigEndian.PutUint16(response[9+2*index:], word)
		}
		if _, err := conn.Write(response); err != nil {
			return
		}
	}
}

// h08OfflineAddress is a loopback address nothing listens on.
func h08OfflineAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

// h08OpenPV opens the host over one loopback endpoint that configures the
// connection alone, and returns the asset that the driver published.
func h08OpenPV(t *testing.T) (*managedSidecarBindings, *gatewayPortalCatalogContributions, ebusgateway.Config, string) {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: h08ServePeer(t, "127.0.0.1:0").endpoint(), DialTimeout: time.Second}
	bindings, contributions := h08OpenBindings(t, cfg, nil)
	var asset string
	m06Wait(t, func() bool {
		currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now())
		if err != nil || len(currents) != 1 || len(currents[0].Snapshot.Facts) == 0 {
			return false
		}
		asset = string(currents[0].Snapshot.AssetID)
		return true
	})
	return bindings, contributions, cfg, asset
}

// h08Reads opens the host over one peer and returns the served provider.
func h08Reads(t *testing.T) (*h08Peer, hostModbusMCPProvider, string) {
	t.Helper()
	peer := h08ServePeer(t, "127.0.0.1:0")
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: peer.endpoint(), DialTimeout: time.Second}
	bindings, _ := h08OpenBindings(t, cfg, nil)
	provider := newHostModbusMCPProvider(bindings, cfg.ModbusTCPConfig).(hostModbusTCPMCPProvider)
	return peer, provider.hostModbusMCPProvider, peer.endpoint()
}

// h08Quota outlasts the driver's one-second register read quota.
const h08Quota = 1100 * time.Millisecond

// TestRawReadReachesTheInstanceConnection varies every operand of a register
// read. The peer records the request it received; the answer holds the words
// of that range, names no address, and no write is sent.
func TestRawReadReachesTheInstanceConnection(t *testing.T) {
	peer, provider, endpoint := h08Reads(t)
	base := mcp.ModbusRawReadRequest{UnitID: 1, Function: 3, Offset: 40000, Quantity: 2}
	for _, change := range []func(*mcp.ModbusRawReadRequest){
		func(*mcp.ModbusRawReadRequest) {},
		func(r *mcp.ModbusRawReadRequest) { r.UnitID = 2 },
		func(r *mcp.ModbusRawReadRequest) { r.Function = 4 },
		func(r *mcp.ModbusRawReadRequest) { r.Offset = 40004 },
		func(r *mcp.ModbusRawReadRequest) { r.Quantity = 5 },
	} {
		request := base
		change(&request)
		result, err := provider.RawRead(context.Background(), request)
		if errors.Is(err, mcp.ErrModbusV1ResourceExhausted) {
			time.Sleep(h08Quota)
			result, err = provider.RawRead(context.Background(), request)
		}
		if err != nil {
			t.Fatalf("%+v: %v", request, err)
		}
		var sent [6]byte
		sent[0], sent[1] = request.UnitID, request.Function
		binary.BigEndian.PutUint16(sent[2:], request.Offset)
		binary.BigEndian.PutUint16(sent[4:], request.Quantity)
		peer.mu.Lock()
		last := peer.last
		peer.mu.Unlock()
		start := int(request.Offset) - 40000
		if last != sent || !slices.Equal(result.Words, peer.image[start:start+int(request.Quantity)]) {
			t.Fatalf("%+v: the peer received %v, the words are %v", request, last, result.Words)
		}
		encoded, err := json.Marshal(result)
		if err != nil || strings.Contains(string(encoded), strings.TrimPrefix(endpoint, "tcp://")) {
			t.Fatalf("result %s, %v", encoded, err)
		}
	}
	if peer.writes.Load() != 0 {
		t.Fatal("a register read sent a write")
	}
}

// TestRawReadReportsTheDriverQuota: the driver's quota keeps the resource code
// of the tool.
func TestRawReadReportsTheDriverQuota(t *testing.T) {
	_, provider, _ := h08Reads(t)
	refusals := make(chan error, 12)
	for range cap(refusals) {
		go func() {
			_, err := provider.RawRead(context.Background(), mcp.ModbusRawReadRequest{UnitID: 1, Function: 3, Offset: 40000, Quantity: 1})
			refusals <- err
		}()
	}
	exhausted := 0
	for range cap(refusals) {
		if err := <-refusals; errors.Is(err, mcp.ErrModbusV1ResourceExhausted) {
			exhausted++
		}
	}
	if exhausted == 0 || exhausted == cap(refusals) {
		t.Fatalf("%d of %d concurrent reads met the quota", exhausted, cap(refusals))
	}
}

// TestObservationReadsNameTheHeldSample: the observation tool and the
// photovoltaic tool serve the sample the instance holds, and only for the
// profile and the sample that name it.
func TestObservationReadsNameTheHeldSample(t *testing.T) {
	bindings, _, cfg, asset := h08OpenPV(t)
	provider := newHostModbusMCPProvider(bindings, cfg.ModbusTCPConfig).(hostModbusTCPMCPProvider)
	var held mcp.ModbusProfileObservationResult
	if err := bindings.nativeRead(context.Background(), managedSunSpecID, "read-profile-observation", struct{}{}, &held); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, profile, sample string
		known                 bool
	}{
		{"held", held.ProfileID, held.SampleID, true}, {"other profile", held.ProfileID + ".other", held.SampleID, false}, {"other sample", held.ProfileID, held.SampleID + "0", false},
	} {
		observation, err := provider.ProfileObservation(context.Background(), tc.profile, tc.sample)
		if (err == nil) != tc.known || tc.known && (observation.ProfileID != tc.profile || observation.SampleID != tc.sample || observation.ObservationJSONB64 == "") {
			t.Errorf("%s: observation = %+v, %v", tc.name, observation, err)
		}
		current, err := provider.SemanticPVCurrent(context.Background(), tc.profile, tc.sample)
		if (err == nil) != tc.known {
			t.Errorf("%s: photovoltaic read = %v", tc.name, err)
		} else if tc.known && (string(current.Data.(hostSemanticCurrent).Snapshot.AssetID) != asset || current.Evaluated == "") {
			t.Errorf("%s: photovoltaic read = %+v", tc.name, current)
		}
	}
}

// h08IdleEndpoint accepts a connection and sends nothing.
type h08IdleEndpoint struct{ modbusadapter.Endpoint }

func (h08IdleEndpoint) OpenConnection(conn net.Conn) (modbus.TCPConnectionHandle, error) {
	return modbus.TCPConnectionHandle{}, conn.Close()
}
func (h08IdleEndpoint) Close() error { return nil }

// h08EarlierPublication publishes words the way the gateway did before the
// driver owned the endpoint.
func h08EarlierPublication(t *testing.T, words []uint16) semreg.Snapshot {
	t.Helper()
	const revision = sunspec.ModelsRevisionV1
	registry, err := sunspec.NewStandardSunSpecDecoderRegistry(revision)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := sunspec.NewChainPlan(sunspec.ChainPlanSpec{SchemaRevision: revision, BaseCandidates: []uint16{40000}, Limits: sunspec.ChainLimits{MaxTotalWords: 4096, MaxOccurrences: 32}, DecoderKeys: registry.DecoderKeys()})
	if err != nil {
		t.Fatal(err)
	}
	chain := sunspec.NewChain(plan)
	var snapshot sunspec.ChainSnapshot
	for id := uint64(1); len(snapshot.RawWords()) == 0; id++ {
		requests := chain.NextRequests()
		if len(requests) != 1 {
			t.Fatal("the synthetic chain ended early")
		}
		request := requests[0]
		start, count := int(request.Address())-40000, request.WordCount()
		view, err := modbusreg.NewLogicalViewSnapshot(modbusreg.LogicalViewRecord{LogicalViewID: id, WireResponseID: id + 100, PhysicalRequestID: id + 200, Endpoint: "fixture", ConnectionID: 4, Transport: modbusreg.TransportTCP,
			TransportGeneration: 5, UnitID: 1, RequestedFunction: modbusreg.FunctionReadHoldingRegisters, ReceivedFunction: modbusreg.FunctionReadHoldingRegisters, Table: modbusreg.HoldingRegisters, PhysicalOffset: request.Address(), PhysicalWordCount: count,
			AuthorizationScope: "fixture:comparison", PollGeneration: 1, DeadlineIdentity: 2, LogicalOffset: request.Address(), LogicalWordCount: count, SliceWordCount: count, Words: slices.Clone(words[start : start+int(count)]), WireResponseBytes: []byte{byte(id)}})
		if err != nil {
			t.Fatal(err)
		}
		if snapshot, err = chain.AdmitReplay(request, view); err != nil {
			t.Fatal(err)
		}
	}
	observation, err := fronius.NewSunSpecQualificationObservation(registry, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	class, err := modbusadapter.NewSemanticPVClass(newTestSemanticHub(t), true)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := modbusadapter.Start(context.Background(), modbusadapter.Config{Enabled: true, Endpoint: modbus.TCPEndpointConfig{Endpoint: "tcp://fixture.example.invalid:502"}, DialTimeout: time.Second, SemanticPV: class},
		func(context.Context, string, string) (net.Conn, error) {
			conn, peer := net.Pipe()
			return conn, peer.Close()
		}, func(modbus.TCPEndpointConfig) (modbusadapter.Endpoint, error) { return h08IdleEndpoint{}, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = adapter.Close() })
	if err := adapter.RecordSunSpecQualificationObservation(observation); err != nil {
		t.Fatal(err)
	}
	current, ok := adapter.SemanticPVCurrentSingle()
	if !ok {
		t.Fatal("the earlier publication is unavailable")
	}
	return current.Snapshot
}

// h08Published lists the values of a snapshot by fact and part of the inverter. Each entry
// holds everything a consumer of the value reads: number, unit or symbol,
// quality and freshness policy.
func h08Published(t *testing.T, snapshot semreg.Snapshot) map[string]string {
	t.Helper()
	parts := map[string]string{}
	for _, resource := range snapshot.Resources {
		if resource.Anchor.Class == semreg.AnchorComponent && resource.Anchor.Slot != nil {
			parts[string(resource.ResourceID)] = *resource.Anchor.Slot
		}
	}
	values := map[string]string{}
	for _, envelope := range snapshot.Facts {
		key := string(envelope.Key.FactID)
		for _, dimension := range envelope.Key.Dimensions {
			key += " " + string(dimension.ID)
			if text := dimension.Value.Text; text != nil {
				if part, ok := parts[*text]; ok {
					key += "=" + part
				} else if phase, ok := strings.CutPrefix(*text, "phase:"); ok {
					key += "=" + phase
				}
			}
		}
		if len(envelope.Candidates) != 1 || envelope.Candidates[0].Value == nil {
			t.Fatalf("%s has %d candidates", key, len(envelope.Candidates))
		}
		candidate := envelope.Candidates[0]
		value := candidate.Value
		text := ""
		if value.Quantity != nil {
			number, ok := new(big.Rat).SetString(string(value.Quantity.Number.Coefficient) + "e" + strconv.Itoa(int(value.Quantity.Number.Exponent10)))
			if !ok {
				t.Fatalf("%s has no number", key)
			}
			text = number.RatString() + " " + string(value.Quantity.Unit)
		} else {
			encoded, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			text = string(encoded)
		}
		quality, err := json.Marshal([]any{candidate.Quality, candidate.FreshnessPolicy})
		if err != nil {
			t.Fatal(err)
		}
		if _, twice := values[key]; twice {
			t.Fatalf("%s is published twice", key)
		}
		values[key] = text + " " + string(quality)
	}
	return values
}

// TestHostKeepsThePublishedPhotovoltaicValues: every value the gateway
// published from the same words is published by the host with the same number,
// unit, quality and freshness policy. The driver may publish more.
func TestHostKeepsThePublishedPhotovoltaicValues(t *testing.T) {
	bindings, _, _, _ := h08OpenPV(t)
	currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now())
	if err != nil || len(currents) != 1 {
		t.Fatalf("%d host publications: %v", len(currents), err)
	}
	earlier, served := h08Published(t, h08EarlierPublication(t, h08Image())), h08Published(t, currents[0].Snapshot)
	numbers := map[string]bool{}
	for key := range earlier {
		if served[key] != earlier[key] {
			t.Errorf("%s:\n  host    %s\n  earlier %s", key, served[key], earlier[key])
		}
		numbers[earlier[key]] = true
	}
	if len(earlier) != 11 || len(numbers) != len(earlier) {
		t.Fatalf("%d earlier values, %d different", len(earlier), len(numbers))
	}
}
