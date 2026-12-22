package main

// Offline acceptance of the site profile in which the bus carries a heat source
// but no system controller, and the synthetic site that the connected tests of
// this package share.
//
// The fixture is synthetic. Device classes, target addresses and the frame
// shapes it answers come from the public protocol documentation in
// helianthus-docs-ebus: protocols/ebus-services/ebus-service-07h.md (07 04
// identification), protocols/vaillant/ebus-vaillant-b509.md (B509 register
// reads and the 24..27 serial windows) and protocols/vaillant/ebus-vaillant.md
// (device-class table). Serial numbers are synthetic: zero date, plant and
// sequence fields around a public product-catalog part number that the test
// selects by catalog role at run time. No identifier of a real installation is
// used.
//
// The driver module owns the startup scan, the poll schedule and the absence
// states, and tests them. The scenarios below run the owning instance over a
// scripted adapter and assert what the gateway serves from its documents: the
// planes, the regulator capability and the startup block in GraphQL and MCP.

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-ebusreg/vaillant/productids"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	graphqlgo "github.com/graphql-go/graphql"
)

const (
	controllerlessSource     = byte(0xF0)
	controllerlessHeatSource = byte(0x08)
	controllerlessRegulator  = byte(0x15)
	controllerlessModuleSlot = byte(0x26)
)

// controllerlessDevice is the identity one address answers to an
// identification request.
type controllerlessDevice struct {
	deviceID  string // five ASCII characters returned by 07 04
	serialRaw string // 28 characters for the 24..27 windows; empty leaves them unanswered
}

// controllerlessCatalogPart selects a ten-digit part number that the public
// product catalog classifies with role and as a non-controller.
func controllerlessCatalogPart(t *testing.T, role string) string {
	t.Helper()
	return controllerlessCatalogPartWith(t, role, productids.ControllerNone)
}

// controllerlessCatalogPartWith selects a ten-digit part number that the
// public product catalog classifies with role and capability.
func controllerlessCatalogPartWith(t *testing.T, role string, capability productids.ControllerCapability) string {
	t.Helper()
	catalog, err := productids.LoadCatalog()
	if err != nil {
		t.Fatalf("LoadCatalog() error = %v", err)
	}
	for _, record := range catalog.All {
		part := strings.TrimSpace(record.PartNumber)
		if !strings.EqualFold(strings.TrimSpace(record.Role), role) || len(part) != 10 || strings.Trim(part, "0123456789") != "" {
			continue
		}
		if catalog.ControllerCapability(part) == capability {
			return part
		}
	}
	t.Fatalf("product catalog has no %q part number with capability %v", role, capability)
	return ""
}

// controllerlessSerialRaw builds the synthetic 28-character serial the 24..27
// windows return: zero date, plant and sequence fields around part.
func controllerlessSerialRaw(part string) string {
	return "000000" + part + "0000000000" + "N0"
}

// controllerlessSerial is the registry form of controllerlessSerialRaw.
func controllerlessSerial(part string) string {
	return "00-00-00-" + part + "-0000-000000-N0"
}

// connectedSiteAddresses are the addresses of the synthetic site.
var connectedSiteAddresses = struct {
	initiator, heatSource, controller byte
}{controllerlessSource, controllerlessHeatSource, controllerlessRegulator}

// connectedSiteCommands are the heat source register operations.
var connectedSiteCommands = struct {
	read, write byte
}{0x0D, 0x0E}

type connectedSiteSelector struct {
	opcode   byte
	group    byte
	instance byte
	addr     uint16
}

// connectedSite is a synthetic installation: a controller that answers grouped
// register reads and a heat source that answers its own registers. Writes
// change the stored values, so later reads see them.
type connectedSite struct {
	mu   sync.Mutex
	b524 map[connectedSiteSelector][]byte
	b509 map[uint16][]byte
	// silent lists the devices that answer nothing.
	silent map[byte]bool
}

func siteF32(v float64) []byte {
	return binary.LittleEndian.AppendUint32(nil, math.Float32bits(float32(v)))
}

func siteU16(v uint16) []byte { return binary.LittleEndian.AppendUint16(nil, v) }

func siteU32(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }

func siteText(s string) []byte { return append([]byte(s), 0x00) }

func newConnectedSite() *connectedSite {
	site := &connectedSite{
		b524:   make(map[connectedSiteSelector][]byte),
		b509:   make(map[uint16][]byte),
		silent: make(map[byte]bool),
	}
	site.addRegulatorRegisters()
	site.addZoneRegisters()
	site.addCircuitRegisters()
	site.addModuleRegisters()
	site.addSlotRegisters()
	site.addBoilerRegisters()
	return site
}

func (s *connectedSite) local(group, instance byte, addr uint16, value []byte) {
	s.b524[connectedSiteSelector{0x02, group, instance, addr}] = value
}

func (s *connectedSite) addRegulatorRegisters() {
	s.local(0x00, 0x00, 0x0007, []byte{0x00})       // off
	s.local(0x00, 0x00, 0x0039, siteF32(1.625))     // water pressure
	s.local(0x00, 0x00, 0x004B, siteF32(42.5))      // flow temperature
	s.local(0x00, 0x00, 0x0073, siteF32(7.25))      // outdoor temperature
	s.local(0x00, 0x00, 0x0095, siteF32(6.5))       // outdoor temperature avg 24h
	s.local(0x00, 0x00, 0x0096, []byte{0x00})       // maintenance due
	s.local(0x00, 0x00, 0x009D, siteF32(55.5))      // hwc cylinder temperature top
	s.local(0x00, 0x00, 0x009E, siteF32(35.25))     // hwc cylinder temperature bottom
	s.local(0x00, 0x00, 0x0014, []byte{0x01})       // adaptive heating curve
	s.local(0x00, 0x00, 0x0022, siteF32(-5))        // alternative point
	s.local(0x00, 0x00, 0x0023, siteF32(-3))        // heating circuit bivalence point
	s.local(0x00, 0x00, 0x0001, siteF32(-2))        // dhw bivalence point
	s.local(0x00, 0x00, 0x0026, siteF32(45))        // hc emergency temperature
	s.local(0x00, 0x00, 0x0046, siteF32(70))        // hwc max flow temp desired
	s.local(0x00, 0x00, 0x000E, siteU16(60))        // max room humidity
	s.local(0x00, 0x00, 0x002C, []byte{1, 6, 27})   // maintenance date
	s.local(0x00, 0x00, 0x006C, siteText("Synthe")) // installer name 1
	s.local(0x00, 0x00, 0x006D, siteText("tic"))    // installer name 2
	s.local(0x00, 0x00, 0x006F, siteText("000000")) // installer phone 1
	s.local(0x00, 0x00, 0x0070, siteText("00"))     // installer phone 2
	s.local(0x00, 0x00, 0x0076, siteU16(17))        // installer menu code
	s.local(0x00, 0x00, 0x0036, siteU16(1))         // scheme
	s.local(0x00, 0x00, 0x002F, siteU16(1))         // module configuration vr71
	// Energy totals: this month, last month, then the sums since installation.
	for idx, addr := 0, uint16(0x004E); addr <= 0x0059; idx, addr = idx+1, addr+1 {
		s.local(0x00, 0x00, addr, siteU32(uint32(100*(idx+1)+idx)))
	}

	s.local(0x01, 0x00, 0x0005, siteF32(48.5))     // current temp
	s.local(0x01, 0x00, 0x0004, siteF32(50))       // target temp
	s.local(0x01, 0x00, 0x0003, siteU16(1))        // operation mode
	s.local(0x01, 0x00, 0x000D, siteU16(0))        // special function
	s.local(0x01, 0x00, 0x0009, []byte{10, 2, 26}) // holiday start date
	s.local(0x01, 0x00, 0x000A, []byte{17, 2, 26}) // holiday end date
}

func (s *connectedSite) addZoneRegisters() {
	g := byte(0x03)
	for instance := byte(0x00); instance <= 0x08; instance++ {
		if instance > 0x01 {
			s.local(g, instance, 0x001C, []byte{0xFF}) // index
			continue
		}
		f := float64(instance)
		s.local(g, instance, 0x001C, []byte{instance})                             // index
		s.local(g, instance, 0x000F, siteF32(20.5+f))                              // current temp
		s.local(g, instance, 0x0022, siteF32(21+f))                                // target temp
		s.local(g, instance, 0x0014, siteF32(19.5))                                // fallback manual temp
		s.local(g, instance, 0x0028, siteF32(45+f))                                // current humidity
		s.local(g, instance, 0x0008, siteF32(22))                                  // quick veto temp
		s.local(g, instance, 0x0026, siteF32(3))                                   // quick veto duration
		s.local(g, instance, 0x0005, siteF32(12))                                  // holiday setpoint
		s.local(g, instance, 0x000E, siteU16(0))                                   // special function
		s.local(g, instance, 0x0012, siteU16(uint16(instance)+1))                  // valve status
		s.local(g, instance, 0x0006, siteU16(1))                                   // heating op mode
		s.local(g, instance, 0x0013, siteU16(uint16(1-instance)))                  // room temperature zone mapping raw
		s.local(g, instance, 0x001E, []byte{6, 30})                                // quick veto end time
		s.local(g, instance, 0x0024, []byte{6, 1, 26})                             // quick veto end date
		s.local(g, instance, 0x0003, []byte{10, 2, 26})                            // holiday start date
		s.local(g, instance, 0x0004, []byte{17, 2, 26})                            // holiday end date
		s.local(g, instance, 0x0021, []byte{8, 0})                                 // holiday start time
		s.local(g, instance, 0x0020, []byte{18, 0})                                // holiday end time
		s.local(g, instance, 0x0016, siteText(fmt.Sprintf("Zone %d", instance+1))) // name
		s.local(g, instance, 0x0017, siteText(""))                                 // name prefix
		s.local(g, instance, 0x0018, siteText(""))                                 // name suffix
	}
}

func (s *connectedSite) addCircuitRegisters() {
	g := byte(0x02)
	for instance := byte(0x00); instance <= 0x01; instance++ {
		f := float64(instance)
		s.local(g, instance, 0x0002, siteU16(uint16(instance)+1))    // type
		s.local(g, instance, 0x0006, []byte{0x00})                   // cooling enabled
		s.local(g, instance, 0x000F, siteF32(1.2+f/10))              // heating curve
		s.local(g, instance, 0x0010, siteF32(75))                    // flow temp max
		s.local(g, instance, 0x0012, siteF32(25))                    // flow temp min
		s.local(g, instance, 0x0014, siteF32(21))                    // summer limit
		s.local(g, instance, 0x0015, siteU16(1))                     // room temp control
		s.local(g, instance, 0x001D, []byte{0x00})                   // special function mode
		s.local(g, instance, 0x0007, siteF32(40+f))                  // flow setpoint
		s.local(g, instance, 0x0008, siteF32(38.5+f))                // flow temp
		s.local(g, instance, 0x001B, siteU16(1))                     // pump status
		s.local(g, instance, 0x001E, siteU16(1))                     // circuit state
		s.local(g, instance, 0x0020, siteF32(39))                    // calc flow temp
		s.local(g, instance, 0x0021, siteF32(50))                    // mixer position
		s.local(g, instance, 0x0022, siteF32(44))                    // humidity
		s.local(g, instance, 0x0023, siteF32(9.5))                   // dew point
		s.local(g, instance, 0x0024, siteU32(1200+uint32(instance))) // pump hours
		s.local(g, instance, 0x0025, siteU32(340+uint32(instance)))  // pump starts
	}
}

func (s *connectedSite) addModuleRegisters() {
	s.local(0x04, 0x00, 0x0001, []byte{0x01})   // enabled
	s.local(0x04, 0x00, 0x0002, []byte{0x01})   // function mode
	s.local(0x04, 0x00, 0x0003, siteF32(55.5))  // collector temp
	s.local(0x04, 0x00, 0x0007, siteF32(30.25)) // return temp
	s.local(0x04, 0x00, 0x0008, []byte{0x01})   // pump active
	s.local(0x04, 0x00, 0x0009, siteF32(1.5))   // current yield
	s.local(0x04, 0x00, 0x000B, siteU32(1234))  // pump hours
	cg := byte(0x05)
	for instance := byte(0x00); instance <= 0x01; instance++ {
		f := float64(instance)
		s.local(cg, instance, 0x0001, siteF32(60-5*f))    // max setpoint
		s.local(cg, instance, 0x0002, siteF32(5))         // charge hysteresis
		s.local(cg, instance, 0x0003, siteF32(2))         // charge offset
		s.local(cg, instance, 0x0004, siteF32(52.5-12*f)) // temperature
	}
}

func (s *connectedSite) slot(group, instance byte, addr uint16, value []byte) {
	s.b524[connectedSiteSelector{0x06, group, instance, addr}] = value
}

// addSlotRegisters connects one functional module and one thermostat; every
// other device slot answers as not connected.
func (s *connectedSite) addSlotRegisters() {
	const thermostats, modules = byte(0x0A), byte(0x0C)
	for _, g := range []byte{0x09, thermostats, modules} {
		for instance := byte(0x00); instance <= 0x0A; instance++ {
			s.slot(g, instance, 0x0001, []byte{0x00})             // connected
			s.slot(g, instance, 0x0002, []byte{0xFF})             // class address
			s.slot(g, instance, 0x0004, []byte{0xFF, 0xFF, 0xFF}) // firmware
			s.slot(g, instance, 0x0023, []byte{0xFF, 0xFF})       // hardware identifier
		}
	}
	s.slot(modules, 0x00, 0x0001, []byte{0x01})
	s.slot(modules, 0x00, 0x0002, []byte{controllerlessModuleSlot})
	s.slot(modules, 0x00, 0x0004, []byte{2, 1, 0})
	s.slot(modules, 0x00, 0x0023, siteU16(0x0201))

	s.slot(thermostats, 0x01, 0x0001, []byte{0x01})
	s.slot(thermostats, 0x01, 0x0002, []byte{0x3A})
	s.slot(thermostats, 0x01, 0x0004, []byte{1, 2, 3})
	s.slot(thermostats, 0x01, 0x0023, siteU16(0x0102))
	s.slot(thermostats, 0x01, 0x000F, siteF32(20.75)) // room temperature
	s.slot(thermostats, 0x01, 0x0007, siteF32(48))    // room humidity
	s.slot(thermostats, 0x01, 0x001E, []byte{0x01})   // paired
	s.slot(thermostats, 0x01, 0x001F, []byte{0x07})   // reception strength
	s.slot(thermostats, 0x01, 0x0019, []byte{0x01})   // remote control address
	s.slot(thermostats, 0x01, 0x0025, []byte{0x00})   // zone assignment
}

func (s *connectedSite) addBoilerRegisters() {
	s.b509[0x0200] = []byte{0x80, 0x01} // water pressure 1.5 bar
	s.b509[0x0500] = []byte{0x0F}       // flame on
	s.b509[0x0E04] = []byte{0xB0, 0x04} // heating flow limit 75 °C
	s.b509[0x0F04] = []byte{0x80, 0x03} // hot water flow limit 56 °C
	s.b509[0xEA03] = []byte{0x20, 0x03} // hot water setpoint 50 °C
	s.b509[0x1800] = []byte{0x80, 0x02} // flow temperature 40 °C
	s.b509[0x8104] = []byte{0xFF}       // service phone: no digit
}

func (s *connectedSite) respond(frame protocol.Frame) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if frame.Primary != 0xB5 || s.silent[frame.Target] {
		return nil, false
	}
	switch {
	case frame.Secondary == 0x24 && frame.Target == connectedSiteAddresses.controller:
		return s.respondGrouped(frame.Data), true
	case frame.Secondary == 0x09 && frame.Target == connectedSiteAddresses.heatSource:
		return s.respondHeatSource(frame.Data)
	case frame.Secondary == 0x55 && frame.Target == connectedSiteAddresses.controller:
		// The site has no timer program.
		return []byte{0x03, 0, 0, 0, 0, 0, 0, 0, 0}, true
	}
	return nil, false
}

// respondGrouped answers a read with the stored value, or with the single 0x00
// byte of an unknown register, and stores the value of a write.
func (s *connectedSite) respondGrouped(data []byte) []byte {
	if len(data) < 6 {
		return []byte{0x00}
	}
	selector := connectedSiteSelector{data[0], data[2], data[3], binary.LittleEndian.Uint16(data[4:6])}
	if data[1] == 0x01 {
		s.b524[selector] = slices.Clone(data[6:])
		return []byte{0x01}
	}
	value, ok := s.b524[selector]
	if !ok {
		return []byte{0x00}
	}
	return append([]byte{0x01, selector.instance, selector.group, data[4], data[5]}, value...)
}

// respondHeatSource answers a read with the stored value or two zero bytes, and
// stores the value of a write.
func (s *connectedSite) respondHeatSource(data []byte) ([]byte, bool) {
	if len(data) < 3 {
		return nil, false
	}
	addr := binary.BigEndian.Uint16(data[1:3])
	switch data[0] {
	case connectedSiteCommands.write:
		s.b509[addr] = slices.Clone(data[3:])
		return []byte{0x01}, true
	case connectedSiteCommands.read:
		value, ok := s.b509[addr]
		if !ok {
			value = []byte{0x00, 0x00}
		}
		return append(slices.Clone(data[:3]), value...), true
	}
	return nil, false
}

// connectedSiteWire is the raw transport of the synthetic site. It echoes every
// written symbol and, after a complete initiator telegram, queues the target's
// ACK, NN, data and CRC.
type connectedSiteWire struct {
	site   *connectedSite
	notify chan struct{}

	mu       sync.Mutex
	pending  []byte
	telegram []byte
	escaped  bool
	answered bool
}

func newConnectedSiteWire(site *connectedSite) *connectedSiteWire {
	return &connectedSiteWire{site: site, notify: make(chan struct{}, 1)}
}

func (w *connectedSiteWire) take() (byte, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.pending) == 0 {
		return 0, false
	}
	b := w.pending[0]
	w.pending = w.pending[1:]
	return b, true
}

// ReadByte returns the next echoed or answered symbol. An idle wire reports
// a timeout after a short wait so the bus loop does not spin.
func (w *connectedSiteWire) ReadByte() (byte, error) {
	if b, ok := w.take(); ok {
		return b, nil
	}
	select {
	case <-w.notify:
	case <-time.After(5 * time.Millisecond):
	}
	if b, ok := w.take(); ok {
		return b, nil
	}
	return 0, ebuserrors.ErrTimeout
}

func (w *connectedSiteWire) Write(payload []byte) (int, error) {
	w.mu.Lock()
	for _, b := range payload {
		w.pending = append(w.pending, b)
		w.feed(b)
	}
	w.mu.Unlock()
	select {
	case w.notify <- struct{}{}:
	default:
	}
	return len(payload), nil
}

func (w *connectedSiteWire) Close() error { return nil }

// feed parses the initiator telegram QQ ZZ PB SB NN DATA CRC; a SYN ends the
// exchange. Callers hold w.mu.
func (w *connectedSiteWire) feed(b byte) {
	if b == protocol.SymbolSyn {
		w.telegram, w.escaped, w.answered = w.telegram[:0], false, false
		return
	}
	if w.answered {
		return
	}
	if w.escaped {
		w.escaped = false
		b = map[bool]byte{true: protocol.SymbolEscape, false: protocol.SymbolSyn}[b == 0x00]
	} else if b == protocol.SymbolEscape {
		w.escaped = true
		return
	}
	w.telegram = append(w.telegram, b)
	if len(w.telegram) < 5 || len(w.telegram) != 5+int(w.telegram[4])+1 {
		return
	}
	w.answered = true
	t := w.telegram
	frame := protocol.Frame{Source: t[0], Target: t[1], Primary: t[2], Secondary: t[3], Data: slices.Clone(t[5 : len(t)-1])}
	reply, ok := w.site.respond(frame)
	if !ok {
		return
	}
	segment := append([]byte{byte(len(reply))}, reply...)
	w.pending = append(w.pending, protocol.SymbolAck)
	for _, symbol := range append(segment, protocol.CRC(segment)) {
		switch symbol {
		case protocol.SymbolEscape:
			w.pending = append(w.pending, protocol.SymbolEscape, 0x00)
		case protocol.SymbolSyn:
			w.pending = append(w.pending, protocol.SymbolEscape, 0x01)
		default:
			w.pending = append(w.pending, symbol)
		}
	}
}

// controllerlessIdentity is the registry identity of a device. An empty part
// leaves it unclassified.
func controllerlessIdentity(address byte, deviceID, part string) registry.DeviceInfo {
	info := registry.DeviceInfo{Address: address, Manufacturer: "Vaillant", DeviceID: deviceID}
	if part != "" {
		info.SerialNumber = controllerlessSerial(part)
	}
	return info
}

// registerConnectedDevices registers the site's inventory: a controller, a heat
// source and a functional module.
func registerConnectedDevices(t *testing.T, reg *registry.DeviceRegistry) {
	t.Helper()
	regulatorPart := controllerlessCatalogPartWith(t, "Regulator", productids.ControllerPresent)
	reg.Register(registry.DeviceInfo{Address: controllerlessRegulator, Manufacturer: "Vaillant", DeviceID: "CTLV2", SerialNumber: controllerlessSerial(regulatorPart)})
	reg.Register(registry.DeviceInfo{Address: controllerlessHeatSource, Manufacturer: "Vaillant", DeviceID: "BAI00"})
	reg.Register(registry.DeviceInfo{Address: controllerlessModuleSlot, Manufacturer: "Vaillant", DeviceID: "FM500"})
}

// controllerlessOwner runs the owning instance over site without a schedule of
// its own. The caller registers the identities and runs the refresh steps.
type controllerlessOwner struct {
	provider *graphql.LiveSemanticProvider
	devices  *registry.DeviceRegistry
	refresh  connectedRefresh

	mu     sync.Mutex
	frames []protocol.Frame
}

func startControllerlessOwner(t *testing.T, ctx context.Context, site *connectedSite) *controllerlessOwner {
	t.Helper()
	owner := &controllerlessOwner{provider: graphql.NewLiveSemanticProvider()}
	wire := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: connectedCountingWire{newConnectedSiteWire(site)}}}
	endpoint := newScriptedEndpoint(t, false)
	endpoint.mu.Lock()
	endpoint.busReply = func(session *scriptedSession) func(byte, byte) error {
		return connectedAdapterReplies(wire, session, func(frame protocol.Frame) {
			owner.mu.Lock()
			owner.frames = append(owner.frames, frame)
			owner.mu.Unlock()
		})
	}
	endpoint.mu.Unlock()
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.SemanticCachePath = ""
	cfg.BroadcastListen = false
	cfg.ScanOnStart = false
	cfg.ScanRequestTimeout = 100 * time.Millisecond
	cfg.SemanticRequestTimeout = 100 * time.Millisecond
	sink := &heatingDocumentSink{provider: owner.provider, hub: graphql.NewBroadcastHub(nil)}
	_, owner.refresh = startConnectedOwner(t, ctx, cfg, sink, time.Now)
	devices, err := heatingFactory().Registry(heatingInstanceKey)
	if err != nil {
		t.Fatal(err)
	}
	owner.devices = devices
	return owner
}

func (owner *controllerlessOwner) admit(t *testing.T) {
	t.Helper()
	if err := heatingFactory().Admit(heatingInstanceKey, controllerlessSource, 0); err != nil {
		t.Fatal(err)
	}
}

func (owner *controllerlessOwner) run(t *testing.T, ctx context.Context, steps ...string) {
	t.Helper()
	for _, step := range steps {
		if err := owner.refresh.RunRefreshStep(ctx, step); err != nil {
			t.Fatalf("refresh step %s: %v", step, err)
		}
	}
}

// requireReadOnly fails for a register write and for a heat source register
// read to an address other than target. It returns the number of heat source
// register reads.
func (owner *controllerlessOwner) requireReadOnly(t *testing.T, target byte) int {
	t.Helper()
	owner.mu.Lock()
	defer owner.mu.Unlock()
	reads := 0
	for _, frame := range owner.frames {
		if frame.Primary != 0xB5 || len(frame.Data) == 0 {
			continue
		}
		switch {
		case frame.Secondary == 0x24 && len(frame.Data) > 1 && frame.Data[0] == 0x02 && frame.Data[1] == 0x01,
			frame.Secondary == 0x09 && frame.Data[0] == connectedSiteCommands.write:
			t.Errorf("write frame to 0x%02X: % X", frame.Target, frame.Data)
		case frame.Secondary == 0x09 && frame.Data[0] == connectedSiteCommands.read:
			if frame.Target != target {
				t.Errorf("heat source read to 0x%02X; want only 0x%02X", frame.Target, target)
			}
			reads++
		}
	}
	return reads
}

// Without a controller the site serves its heat source alone. Each case varies
// the class of the heat source; the second varies the identity at the
// controller address.
func TestControllerlessSiteStartupWithoutController(t *testing.T) {
	boilerPart := controllerlessCatalogPart(t, "Boiler")
	heatPumpPart := controllerlessCatalogPart(t, "Heat Pump")
	unknownClassPart := controllerlessCatalogPart(t, "Module")
	for _, tc := range []struct {
		name           string
		heatSource     registry.DeviceInfo
		atController   []registry.DeviceInfo
		boilerClass    bool
		wantCapability graphql.VaillantRegulatorCapability
		wantReason     string
	}{
		{
			name: "boiler-class heat source", heatSource: controllerlessIdentity(controllerlessHeatSource, "BAI00", boilerPart),
			boilerClass: true, wantCapability: graphql.VaillantRegulatorCapabilityNone,
		},
		{
			// An identity without a cataloged serial is unclassified, so the
			// capability cannot be excluded.
			name: "unclassified identity at the controller address", heatSource: controllerlessIdentity(controllerlessHeatSource, "BAI00", boilerPart),
			atController: []registry.DeviceInfo{controllerlessIdentity(controllerlessRegulator, "CTL00", "")},
			boilerClass:  true, wantCapability: graphql.VaillantRegulatorCapabilityUnknown,
		},
		{
			name: "heat-pump-class heat source", heatSource: controllerlessIdentity(controllerlessHeatSource, "EHP00", heatPumpPart),
			wantCapability: graphql.VaillantRegulatorCapabilityNone, wantReason: graphql.SemanticStartupReasonNoSupportedHeatSourcePath,
		},
		{
			// A heat source of unknown class is not treated as heat-pump class.
			name: "heat source of unknown class", heatSource: controllerlessIdentity(controllerlessHeatSource, "XYZ00", unknownClassPart),
			wantCapability: graphql.VaillantRegulatorCapabilityNone,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			t.Cleanup(cancel)
			site := newConnectedSite()
			site.silent[controllerlessRegulator] = true
			owner := startControllerlessOwner(t, ctx, site)
			owner.devices.Register(tc.heatSource)
			for _, identity := range tc.atController {
				owner.devices.Register(identity)
			}
			owner.admit(t)
			owner.run(t, ctx, controllerlessSteps...)

			view := controllerlessGraphQL(t, owner.provider)
			for _, plane := range []string{"zones", "circuits", "radio_devices", "schedules", "cylinders"} {
				if rows, isList := view[plane].([]any); view[plane] != nil && (!isList || len(rows) != 0) {
					t.Errorf("GraphQL %s = %#v; want no row", plane, view[plane])
				}
			}
			for _, plane := range []string{"dhw", "system", "energy_totals"} {
				if view[plane] != nil {
					t.Errorf("GraphQL %s = %#v; want null", plane, view[plane])
				}
			}
			solar, _ := view["solar"].(map[string]any)
			for field, value := range solar {
				if value != nil {
					t.Errorf("GraphQL solar.%s = %#v; want null", field, value)
				}
			}
			if data, present := controllerlessMCPEnergy(t, owner.provider); !present || data != nil {
				t.Errorf("MCP energy totals data = %#v (present %v); want null", data, present)
			}
			if got := view["vaillant_regulator_capability"]; got != string(tc.wantCapability) {
				t.Errorf("GraphQL regulator capability = %v; want %s", got, tc.wantCapability)
			}
			if got := controllerlessMCPCapability(t, owner.provider); got != string(tc.wantCapability) {
				t.Errorf("MCP regulator capability = %v; want %s", got, tc.wantCapability)
			}
			graphQLStartup, mcpStartup := controllerlessStartupBlocks(t, owner.provider)
			var wantGraphQLReason any
			if tc.wantReason != "" {
				wantGraphQLReason = tc.wantReason
			}
			if graphQLStartup["reason"] != wantGraphQLReason || mcpStartup["reason"] != wantGraphQLReason {
				t.Errorf("startup reason GraphQL %#v, MCP %#v; want %#v", graphQLStartup["reason"], mcpStartup["reason"], wantGraphQLReason)
			}
			reads := owner.requireReadOnly(t, controllerlessHeatSource)
			if !tc.boilerClass {
				if view["boiler_status"] != nil || reads != 0 {
					t.Errorf("boiler_status = %#v after %d register reads; want null and none", view["boiler_status"], reads)
				}
				return
			}
			if reads == 0 {
				t.Error("no heat source register was read")
			}
			for path, want := range map[string]float64{
				"state.water_pressure":                             1.5,
				"state.dhw_temperature_setpoint":                   50,
				"config.maximum_heating_flow_temperature_setpoint": 75,
			} {
				section, field, _ := strings.Cut(path, ".")
				if got := controllerlessPath(view, "boiler_status", section, field); got != want {
					t.Errorf("boiler_status.%s = %#v; want %v", path, got, want)
				}
			}
		})
	}
}

var controllerlessSteps = []string{
	"regulator_capability", "discovery", "state", "config", "circuits", "system", "energy", "schedules",
	"boiler_fast", "boiler_medium", "boiler_slow", "radio_devices", "function_module", "drain_tasks",
}

// A controller that starts to answer after the site was found without one is
// adopted by the next discovery step.
func TestControllerlessSiteControllerAppearsAfterAbsent(t *testing.T) {
	regulatorPart := controllerlessCatalogPartWith(t, "Regulator", productids.ControllerPresent)
	for _, tc := range []struct {
		name       string
		heatSource registry.DeviceInfo
		wantReason string
	}{
		{"boiler", controllerlessIdentity(controllerlessHeatSource, "BAI00", controllerlessCatalogPart(t, "Boiler")), ""},
		{"heat pump", controllerlessIdentity(controllerlessHeatSource, "EHP00", controllerlessCatalogPart(t, "Heat Pump")), graphql.SemanticStartupReasonNoSupportedHeatSourcePath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			t.Cleanup(cancel)
			site := newConnectedSite()
			site.silent[controllerlessRegulator] = true
			owner := startControllerlessOwner(t, ctx, site)
			owner.devices.Register(tc.heatSource)
			owner.admit(t)
			owner.run(t, ctx, "regulator_capability", "discovery", "state")
			if got := owner.provider.VaillantRegulatorCapability(); got != graphql.VaillantRegulatorCapabilityNone {
				t.Fatalf("capability without a controller = %s; want NONE", got)
			}
			if got := string(owner.provider.StartupReason()); got != tc.wantReason {
				t.Fatalf("startup reason without a controller = %q; want %q", got, tc.wantReason)
			}

			site.mu.Lock()
			delete(site.silent, controllerlessRegulator)
			site.mu.Unlock()
			owner.devices.Register(controllerlessIdentity(controllerlessRegulator, "CTLV2", regulatorPart))
			owner.run(t, ctx, "regulator_capability", "discovery", "state", "system")
			view := controllerlessGraphQL(t, owner.provider)
			if got := view["vaillant_regulator_capability"]; got != string(graphql.VaillantRegulatorCapabilityPresent) {
				t.Errorf("capability with a controller = %v; want PRESENT", got)
			}
			if zones, _ := view["zones"].([]any); len(zones) != 2 {
				t.Errorf("zones = %#v; want the two zones of the controller", view["zones"])
			}
			if view["system"] == nil {
				t.Error("system stays null with a controller")
			}
			graphQLStartup, mcpStartup := controllerlessStartupBlocks(t, owner.provider)
			if _, present := mcpStartup["reason"]; graphQLStartup["reason"] != nil || present {
				t.Errorf("startup reason with a controller: GraphQL %#v, MCP %#v; want none", graphQLStartup["reason"], mcpStartup["reason"])
			}
		})
	}
}

func controllerlessGraphQL(t *testing.T, provider *graphql.LiveSemanticProvider) map[string]any {
	t.Helper()
	builder := graphql.NewBuilder(nil, nil)
	builder.SetSemanticProvider(provider)
	schema, err := graphql.NewQuerySchema(builder)
	if err != nil {
		t.Fatalf("NewQuerySchema() error = %v", err)
	}
	result := graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: `{
		vaillant_regulator_capability
		zones { __typename }
		dhw { __typename }
		circuits { __typename }
		radio_devices { __typename }
		system { __typename }
		schedules { __typename }
		cylinders { __typename }
		fm5_semantic_mode
		solar { collector_temperature_c return_temperature_c pump_active current_yield pump_hours solar_enabled function_mode }
		energy_totals { gas { dhw { today today_meta { provenance } } } }
		boiler_status {
			state { water_pressure flame_active flow_temperature dhw_temperature_c dhw_target_temperature_c dhw_temperature_setpoint }
			config { maximum_heating_flow_temperature_setpoint dhw_operating_mode }
		}
	}`})
	if len(result.Errors) != 0 {
		t.Fatalf("GraphQL errors = %v", result.Errors)
	}
	return result.Data.(map[string]any)
}

func controllerlessMCPCapability(t *testing.T, provider *graphql.LiveSemanticProvider) any {
	t.Helper()
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error = %v", err)
	}
	server.SetStatusProvider(newMCPRuntimeStatusProvider(provider, nil))
	return mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_runtime_status_get", `{}`)["data"].(map[string]any)["vaillant_regulator_capability"]
}

// controllerlessMCPEnergy returns the energy totals plane of the MCP semantic
// snapshot, served through the gateway's semantic adapter.
func controllerlessMCPEnergy(t *testing.T, provider *graphql.LiveSemanticProvider) (any, bool) {
	t.Helper()
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error = %v", err)
	}
	server.SetSemanticProvider(newMCPSemanticProvider(provider))
	data := mcpCallToolEnvelope(t, server.Handler(), "ebus_v1_semantic_snapshot_get", `{"planes":["energy_totals"]}`)["data"].(map[string]any)
	energy, present := data["planes"].(map[string]any)["energy_totals"]
	return energy, present
}

// controllerlessStartupBlocks returns the bus observability startup block as
// GraphQL bus_summary and the MCP bus summary tool serve it, both fed by the
// gateway's startup surface of provider.
func controllerlessStartupBlocks(t *testing.T, provider *graphql.LiveSemanticProvider) (map[string]any, map[string]any) {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	cfg.BroadcastListen = true
	store := ebusgateway.NewBusObservabilityStore(cfg)
	if store == nil {
		t.Fatal("NewBusObservabilityStore() = nil")
	}
	store.SetStartupSurfaceProvider(func() *ebusgateway.BusObservabilityStartup { return semanticStartupSurface(provider) })

	builder := graphql.NewBuilder(nil, nil)
	builder.SetBusObservabilityProvider(newGraphQLBusObservabilityProvider(store))
	schema, err := graphql.NewQuerySchema(builder)
	if err != nil {
		t.Fatalf("NewQuerySchema() error = %v", err)
	}
	result := graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: `{ bus_summary { status { startup { phase cache_epoch live_epoch reason } } } }`})
	if len(result.Errors) != 0 {
		t.Fatalf("GraphQL errors = %v", result.Errors)
	}
	graphQLStartup, _ := controllerlessPath(result.Data.(map[string]any), "bus_summary", "status", "startup").(map[string]any)

	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer() error = %v", err)
	}
	server.SetBusObservabilityProvider(newMCPBusObservabilityProvider(store))
	envelope := mcpCallToolEnvelope(t, server.Handler(), mcpToolBusSummaryGet, `{}`)
	mcpStartup, _ := controllerlessPath(envelope, "data", "status", "startup").(map[string]any)
	return graphQLStartup, mcpStartup
}

func controllerlessPath(data map[string]any, path ...string) any {
	var current any = data
	for _, key := range path {
		object, ok := current.(map[string]any)
		if !ok {
			return fmt.Sprintf("<no object at %q>", key)
		}
		current = object[key]
	}
	return current
}
