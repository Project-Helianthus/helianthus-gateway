package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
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
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	modbus "github.com/Project-Helianthus/helianthus-modbus"
	modbusreg "github.com/Project-Helianthus/helianthus-modbusreg"
	"github.com/Project-Helianthus/helianthus-modbusreg/fronius"
	"github.com/Project-Helianthus/helianthus-modbusreg/sunspec"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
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
	return h08Words(map[int]float32{2: 1.5, 4: 2.5, 6: 3.5, 14: 230.5, 16: 231.5, 18: 232.5, 20: 1_234.5, 22: 50, 30: 98_765, 38: 41.5})
}

// recordedPVImage holds the registers behind the recorded photovoltaic outputs.
func recordedPVImage() []uint16 { return h08Words(map[int]float32{20: 4_321.5, 22: 50}) }

// h08Words is the synthetic chain with the given measurements.
func h08Words(values map[int]float32) []uint16 {
	words := sunspectest.ObservedFroniusFloatControlsWords()
	for offset, value := range values {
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
		currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now)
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

// h08Parts names the component resources of a snapshot by their slot. A charger
// has one EVSE and one connector, whose names are identities.
func h08Parts(snapshot semreg.Snapshot) map[string]string {
	parts := map[string]string{}
	for _, resource := range snapshot.Resources {
		if resource.Anchor.Class == semreg.AnchorComponent && resource.Anchor.Slot != nil && resource.Kind != "resource.evse" && resource.Kind != "resource.connector" {
			parts[string(resource.ResourceID)] = *resource.Anchor.Slot
		}
	}
	return parts
}

// h08FactName names a fact by its definition and the part it belongs to. Every
// other resource identifier is left out, because the host allocates it.
func h08FactName(parts map[string]string, key semreg.FactKey) string {
	name := string(key.FactID)
	for _, dimension := range key.Dimensions {
		name += " " + string(dimension.ID)
		if text := dimension.Value.Text; text != nil {
			if part, ok := parts[*text]; ok {
				name += "=" + part
			} else if phase, ok := strings.CutPrefix(*text, "phase:"); ok {
				name += "=" + phase
			}
		}
	}
	return name
}

// h08Published lists the values of a snapshot by fact and part of the inverter. Each entry
// holds everything a consumer of the value reads: number, unit or symbol,
// quality and freshness policy.
func h08Published(t *testing.T, snapshot semreg.Snapshot) map[string]string {
	t.Helper()
	parts, values := h08Parts(snapshot), map[string]string{}
	for _, envelope := range snapshot.Facts {
		key := h08FactName(parts, envelope.Key)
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
	currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now)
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

// TestHostPhotovoltaicFactsAgeByTheirPolicy: a value the driver just acquired
// is fresh and available on every read surface, and leaves that state when its
// own policy says so.
func TestHostPhotovoltaicFactsAgeByTheirPolicy(t *testing.T) {
	bindings, _, _, asset := h08OpenPV(t)
	currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now)
	if err != nil || len(currents) != 1 {
		t.Fatalf("%d host publications: %v", len(currents), err)
	}
	shared := newSharedInstanceReads(t, bindings).read(t, false)[semreg.AssetID(asset)]
	if shared.Evaluation == nil {
		t.Fatalf("shared read = %+v", shared)
	}
	for surface, facts := range map[string][]semreg.EvaluatedFact{"typed": currents[0].Evaluation.Facts, "shared": shared.Evaluation.Facts} {
		if len(facts) < 11 {
			t.Fatalf("the %s read evaluates %d facts", surface, len(facts))
		}
		for _, fact := range facts {
			if fact.Freshness != semreg.FreshnessFresh || fact.EffectiveAvailability != semreg.AvailabilityAvailable {
				t.Errorf("%s read: %s is %s and %s", surface, fact.CandidateID, fact.Freshness, fact.EffectiveAvailability)
			}
		}
	}

	snapshot := currents[0].Snapshot
	candidates := map[semreg.DefinitionID]semreg.FactCandidate{}
	for _, envelope := range snapshot.Facts {
		candidates[envelope.Key.FactID] = envelope.Candidates[0]
	}
	nanoseconds := func(text string) time.Duration {
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return time.Duration(value)
	}
	for _, id := range []semreg.DefinitionID{"pv.ac.aggregate_active_power", "pv.energy.generated", "pv.status.operating"} {
		candidate, ok := candidates[id]
		if !ok {
			t.Fatalf("%s is not published", id)
		}
		received := time.Unix(0, int64(nanoseconds(string(candidate.Times.ReceivedAt.UnixNanoseconds))))
		fresh, retain := nanoseconds(string(candidate.FreshnessPolicy.FreshForNS)), nanoseconds(string(candidate.FreshnessPolicy.RetainForNS))
		for _, tc := range []struct {
			age          time.Duration
			freshness    semreg.Freshness
			availability semreg.Availability
		}{
			{fresh - time.Nanosecond, semreg.FreshnessFresh, semreg.AvailabilityAvailable},
			{fresh, semreg.FreshnessStale, semreg.AvailabilityDegraded},
			{retain - time.Nanosecond, semreg.FreshnessStale, semreg.AvailabilityDegraded},
			{retain, semreg.FreshnessExpired, semreg.AvailabilityUnavailable},
		} {
			evaluationContext, err := hostEvaluationContext(snapshot, received.Add(tc.age))
			if err != nil {
				t.Fatal(err)
			}
			evaluation, err := semreg.EvaluateSnapshot(snapshot, evaluationContext)
			if err != nil {
				t.Fatal(err)
			}
			for _, fact := range evaluation.Facts {
				if fact.CandidateID == candidate.CandidateID && (fact.Freshness != tc.freshness || fact.EffectiveAvailability != tc.availability) {
					t.Errorf("%s at %s is %s and %s; want %s and %s", id, tc.age, fact.Freshness, fact.EffectiveAvailability, tc.freshness, tc.availability)
				}
			}
		}
	}
	if _, err := hostEvaluationContext(snapshot, time.Unix(0, 0)); semreg.ErrorIdentifier(err) != semreg.InvalidTime {
		t.Fatalf("a read before the receipt = %v", err)
	}
}

// h08Series returns the samples of one metric by their labels without the
// resource and connector identifiers, which the host allocates. Resources of one kind share
// an entry.
func h08Series(text, metric string) map[string][]string {
	series := map[string][]string{}
	for line := range strings.Lines(text) {
		rest, _ := strings.CutPrefix(strings.TrimSpace(line), metric+"{")
		labels, value, ok := strings.Cut(rest, "} ")
		if !ok || !strings.HasPrefix(line, metric+"{") {
			continue
		}
		key := strings.Join(slices.DeleteFunc(strings.Split(labels, ","), func(label string) bool {
			return strings.HasPrefix(label, "resource=") || strings.HasPrefix(label, "connector=")
		}), ",")
		series[key] = append(series[key], value)
	}
	return series
}

// TestScrapeKeepsTheRecordedPhotovoltaicSeries: the scrape still has every
// photovoltaic item, loss and fact state of the recorded scrape, with the value
// of each register, and drops no input.
func TestScrapeKeepsTheRecordedPhotovoltaicSeries(t *testing.T) {
	recorded, err := os.ReadFile("testdata/characterization/consumers/prometheus_semantic.txt")
	if err != nil {
		t.Fatal(err)
	}
	bindings, _, _, _ := h08OpenPV(t)
	rendered := ebusgateway.RenderSemanticPrometheus(hostSemanticDomains(context.Background(), bindings.hostTree(), []contributionv1.PackRef{hostPVPack}, time.Now), time.Now())
	compared := 0
	for _, metric := range []string{"helianthus_semantic_projection_available", "helianthus_semantic_projection_item", "helianthus_semantic_projection_loss", "helianthus_semantic_fact_state"} {
		served := h08Series(rendered, metric)
		for labels, value := range h08Series(string(recorded), metric) {
			if !strings.Contains(labels, `domain="pv"`) && !strings.Contains(labels, `pack="helianthus.pack.pv"`) {
				continue
			}
			compared++
			if !slices.Equal(served[labels], value) {
				t.Errorf("%s{%s} = %q; recorded %q", metric, labels, served[labels], value)
			}
		}
	}
	if compared != 32 {
		t.Fatalf("%d recorded photovoltaic samples", compared)
	}
	values := h08Series(rendered, "helianthus_semantic_fact_value")
	for _, want := range []struct {
		fact, dimension, kind, unit string
		value                       float64
	}{
		{"pv.ac.current", "phase_l1", "phase", "ampere", 1.5}, {"pv.ac.current", "phase_l2", "phase", "ampere", 2.5}, {"pv.ac.current", "phase_l3", "phase", "ampere", 3.5},
		{"pv.ac.voltage", "phase_l1", "phase", "volt", 230.5}, {"pv.ac.voltage", "phase_l2", "phase", "volt", 231.5}, {"pv.ac.voltage", "phase_l3", "phase", "volt", 232.5},
		{"pv.ac.aggregate_active_power", "inverter", "inverter", "watt", 1_234.5}, {"pv.ac.frequency", "inverter", "inverter", "hertz", 50},
		{"pv.energy.generated", "system", "pv_system", "joule", 98_765 * 3_600}, {"pv.temperature.inverter", "inverter", "inverter", "kelvin", 41.5 + 273.15},
	} {
		labels := `dimension="` + want.dimension + `",fact="` + want.fact + `",pack="helianthus.pack.pv",resource_kind="resource.` + want.kind + `",unit="unit.` + want.unit + `"`
		got := values[labels]
		if len(got) != 1 || got[0] != strconv.FormatFloat(want.value, 'f', -1, 64) {
			t.Errorf("fact_value{%s} = %q; want %v", labels, got, want.value)
		}
	}
	if strings.Contains(rendered, "\nhelianthus_semantic_render_overflow ") {
		t.Fatalf("the scrape dropped input:\n%s", rendered)
	}
}

// TestPhotovoltaicProjectionWithholdsWhatTheTargetCannotName: a state other
// than generating and an absent fact are withheld with their reason, so the
// scrape does not count them as invalid input.
func TestPhotovoltaicProjectionWithholdsWhatTheTargetCannotName(t *testing.T) {
	key := semreg.FactKey{PackID: "helianthus.pack.pv", PackVersion: "1.0.0", FactID: "pv.status.operating", Dimensions: []semreg.Dimension{}}
	state := func(token string) semreg.FactEnvelope {
		return semreg.FactEnvelope{Key: key, Candidates: []semreg.FactCandidate{{Value: &semreg.Value{
			Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: "pv.status.operating", Token: token, Known: true}}}}}
	}
	for _, tc := range []struct {
		facts   []semreg.FactEnvelope
		outcome projection.ProjectionOutcome
		reason  semreg.DefinitionID
	}{
		{[]semreg.FactEnvelope{state("generating")}, projection.ProjectionTransformed, ""},
		{[]semreg.FactEnvelope{state("idle")}, projection.ProjectionWithheld, "mapping.symbol_unavailable"},
		{nil, projection.ProjectionWithheld, "mapping.native_fact_missing"},
	} {
		dispositions := hostPVDispositions(semreg.Snapshot{Facts: tc.facts})
		index := slices.IndexFunc(dispositions, func(item projection.ProjectionDisposition) bool {
			return item.ItemID == "projection.gateway.pv.inverter.operating_state"
		})
		if len(dispositions) != 14 || index < 0 {
			t.Fatalf("dispositions = %+v", dispositions)
		}
		got, reason := dispositions[index], semreg.DefinitionID("")
		if got.Reason != nil {
			reason = *got.Reason
		}
		if got.Validate() != nil || got.Outcome != tc.outcome || reason != tc.reason || (len(got.SourceKeys) == 1) != (tc.outcome == projection.ProjectionTransformed) {
			t.Errorf("operating state = %+v (%s), %v", got, reason, got.Validate())
		}
	}
}

// TestReceiptCoordinateIsTheNewestDriverEpoch: the newest receipt names the
// epoch and the latest point of that epoch is the base. Receipts that wall time
// can age leave the coordinate of the publication in place.
func TestReceiptCoordinateIsTheNewestDriverEpoch(t *testing.T) {
	fact := func(clock semreg.DefinitionID, wall semreg.Int64, epoch semreg.ClockEpochID, tick semreg.Uint64) semreg.FactEnvelope {
		return semreg.FactEnvelope{Candidates: []semreg.FactCandidate{{Times: semreg.Times{
			ReceivedAt:       semreg.TimePoint{UnixNanoseconds: wall, ClockID: clock, UncertaintyNS: "0"},
			ReceiptMonotonic: semreg.MonotonicPoint{ClockEpochID: epoch, Nanoseconds: tick}}}}}
	}
	snapshot := semreg.Snapshot{EvaluatedAt: semreg.TimePoint{UnixNanoseconds: "1000", ClockID: "clock.utc"},
		EvaluateMonotonic: semreg.MonotonicPoint{ClockEpochID: "epoch:host", Nanoseconds: "50"}}
	comparable := []semreg.FactEnvelope{fact("clock.utc", "990", "epoch:other", "7"), fact("wall.utc", "990", "epoch:host", "40")}
	for name, tc := range map[string]struct {
		facts []semreg.FactEnvelope
		want  semreg.MonotonicPoint
	}{
		"no driver epoch": {comparable, semreg.MonotonicPoint{ClockEpochID: "epoch:host", Nanoseconds: "150"}},
		"driver epochs": {append(comparable, fact("wall.utc", "800", "epoch:old", "900"), fact("wall.utc", "900", "epoch:new", "99"), fact("wall.utc", "999", "epoch:new", "100")),
			semreg.MonotonicPoint{ClockEpochID: "epoch:new", Nanoseconds: "201"}},
	} {
		snapshot.Facts = tc.facts
		got, err := hostEvaluationContext(snapshot, time.Unix(0, 1100))
		if err != nil || got.EvaluateMonotonic != tc.want || got.EvaluatedAt.UnixNanoseconds != "1100" {
			t.Errorf("%s: context = %+v, %v; want %+v", name, got, err, tc.want)
		}
	}
}
