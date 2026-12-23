package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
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
	common, inverter, mppt := make([]uint16, 65), make([]uint16, 60), make([]uint16, 88)
	for offset, text := range map[int]string{0: "Fronius", 16: "Symo GEN24 10.0", 40: "1.41.11-1", 48: "synthetic"} {
		for index := range len(text) {
			common[offset+index/2] |= uint16(text[index]) << (8 * (1 - index%2))
		}
	}
	inverter[46], mppt[6] = 4, 4
	for offset, value := range map[int]float32{2: 1.5, 4: 2.5, 6: 3.5, 14: 230.5, 16: 231.5, 18: 232.5, 20: 1_234.5, 22: 50, 30: 98_765, 38: 41.5} {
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
	currents, err := hostSemanticCurrents(context.Background(), bindings.hostTree(), hostPVPack, time.Now())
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
