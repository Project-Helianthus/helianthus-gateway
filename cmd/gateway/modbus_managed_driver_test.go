package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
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
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

// h08Peer is a loopback Modbus TCP endpoint that serves the synthetic
// register chain to every connection.
type h08Peer struct {
	address  string
	image    []uint16
	units    map[byte][]uint16 // when set, the chain of each unit instead of image; under mu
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
	common, inverter, mppt := make([]uint16, 65), make([]uint16, 60), make([]uint16, 88)
	for offset, text := range map[int]string{0: "Fronius", 16: "Symo GEN24 10.0", 40: "1.41.11-1", 48: "synthetic"} {
		for index := range len(text) {
			common[offset+index/2] |= uint16(text[index]) << (8 * (1 - index%2))
		}
	}
	inverter[46], mppt[6] = 4, 4
	for offset, value := range values {
		bits := math.Float32bits(value)
		inverter[offset], inverter[offset+1] = uint16(bits>>16), uint16(bits)
	}
	words := []uint16{0x5375, 0x6e53}
	for _, model := range []struct {
		id      uint16
		payload []uint16
	}{{1, common}, {113, inverter}, {120, make([]uint16, 26)}, {121, make([]uint16, 30)}, {122, make([]uint16, 44)}, {123, make([]uint16, 24)}, {160, mppt}, {124, make([]uint16, 24)}} {
		words = append(append(words, model.id, uint16(len(model.payload))), model.payload...)
	}
	return append(words, 0xffff, 0)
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
		image := p.image
		if p.units != nil {
			image = p.units[request[6]]
		}
		p.mu.Unlock()
		offset, count := int(binary.BigEndian.Uint16(request[8:10]))-40000, int(binary.BigEndian.Uint16(request[10:12]))
		if offset < 0 || count == 0 || offset+count > len(image) {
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
		for index, word := range image[offset : offset+count] {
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
// published from these words before the driver owned the endpoint is published
// by the host with the same number, unit, quality and freshness policy. The
// driver may publish more.
func TestHostKeepsThePublishedPhotovoltaicValues(t *testing.T) {
	const (
		quality = `{"assertion":"observed","qualification":"qualified","promotion":"promoted","validity":"good","availability":"available","freshness":"fresh","reasons":[]}`
		fast    = ` [` + quality + `,{"policy_id":"pv.telemetry.fast.v1","version":"1.0.0","fresh_for_ns":"30000000000","retain_for_ns":"300000000000","max_wall_uncertainty_ns":"0"}]`
		status  = ` [` + quality + `,{"policy_id":"pv.status.v1","version":"1.0.0","fresh_for_ns":"60000000000","retain_for_ns":"600000000000","max_wall_uncertainty_ns":"0"}]`
		energy  = ` [` + quality + `,{"policy_id":"pv.accumulator.v1","version":"1.0.0","fresh_for_ns":"900000000000","retain_for_ns":"86400000000000","max_wall_uncertainty_ns":"0"}]`
	)
	bindings, _, _, _ := h08OpenPV(t)
	currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now)
	if err != nil || len(currents) != 1 {
		t.Fatalf("%d host publications: %v", len(currents), err)
	}
	served := h08Published(t, currents[0].Snapshot)
	for key, want := range map[string]string{
		"pv.ac.current pv.dimension.phase=L1":                "3/2 unit.ampere" + fast,
		"pv.ac.current pv.dimension.phase=L2":                "5/2 unit.ampere" + fast,
		"pv.ac.current pv.dimension.phase=L3":                "7/2 unit.ampere" + fast,
		"pv.ac.voltage pv.dimension.phase=L1":                "461/2 unit.volt" + fast,
		"pv.ac.voltage pv.dimension.phase=L2":                "463/2 unit.volt" + fast,
		"pv.ac.voltage pv.dimension.phase=L3":                "465/2 unit.volt" + fast,
		"pv.ac.aggregate_active_power pv.dimension.inverter": "2469/2 unit.watt" + fast,
		"pv.ac.frequency pv.dimension.inverter":              "50 unit.hertz" + fast,
		"pv.energy.generated pv.dimension.system":            "355554000 unit.joule" + energy,
		"pv.temperature.inverter pv.dimension.inverter":      "6293/20 unit.kelvin" + fast,
		"pv.status.operating pv.dimension.inverter":          `{"kind":"symbol","symbol":{"namespace":"pv.status.operating","token":"generating","known":true}}` + status,
	} {
		if served[key] != want {
			t.Errorf("%s:\n  host    %s\n  earlier %s", key, served[key], want)
		}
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
