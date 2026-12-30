package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/gorilla/websocket"
	"github.com/grandcat/zeroconf"
)

const hostedOutputSourceKind driver.DriverKind = "family.hosted-output"

// hostedOutputPoints are the powers of the partner's charging points in watts.
var hostedOutputPoints = [2]int{3711, 4857}

type hostedOutputAddress struct {
	Device  string
	Entity  []int
	Feature int
}

func (address hostedOutputAddress) wire() string {
	entity := strings.Join(strings.Fields(fmt.Sprint(address.Entity)), ",")
	return fmt.Sprintf(`[{"device":%q},{"entity":%s},{"feature":%d}]`, address.Device, entity, address.Feature)
}

// hostedOutputPartner is a synthetic partner of the hosted peer. It has two
// charging points and keeps notifying the power of each, and it reads what the peer
// serves the way a partner does: first the discovery, then the functions that
// the discovery declares readable.
type hostedOutputPartner struct {
	fixture *energyPeerFixture
	name    string
	ski     string

	mu      sync.Mutex // guards the fields below and the writes to conn
	conn    *websocket.Conn
	closed  chan struct{}
	device  string // address of the hosted peer, from its first request
	counter uint64
	replies map[uint64]chan json.RawMessage
	readers [2]hostedOutputAddress // who read the power of each charging point
	ended   bool                   // the charging points have no power to report
}

func openHostedOutputPartner(t *testing.T, iface net.Interface, address netip.Addr) *hostedOutputPartner {
	t.Helper()
	partner := &hostedOutputPartner{
		fixture: new(energyPeerFixture), name: "synthetic-reader",
		closed: make(chan struct{}), replies: map[uint64]chan json.RawMessage{},
	}
	raw, err := os.ReadFile("testdata/offline_acceptance/energy_peer.json")
	energyPeerRequire(t, err)
	energyPeerRequire(t, json.Unmarshal(raw, partner.fixture))

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	energyPeerRequire(t, err)
	public, err := key.PublicKey.ECDH()
	energyPeerRequire(t, err)
	identity := sha1.Sum(public.Bytes()) // The SKI is this digest of the public key.
	partner.ski = hex.EncodeToString(identity[:])
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), SubjectKeyId: identity[:], KeyUsage: x509.KeyUsageDigitalSignature,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
	}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	energyPeerRequire(t, err)
	listener, err := net.Listen("tcp4", netip.AddrPortFrom(address, 0).String())
	energyPeerRequire(t, err)
	server := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{{Certificate: [][]byte{certificate}, PrivateKey: key}},
			ClientAuth:   tls.RequireAnyClientCert, MinVersion: tls.VersionTLS12,
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upgrader := websocket.Upgrader{Subprotocols: []string{partner.fixture.Subprotocol}}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			partner.mu.Lock()
			first := partner.conn == nil
			if first {
				partner.conn = conn
			}
			partner.mu.Unlock()
			if first {
				defer close(partner.closed)
				go partner.notify()
				partner.exchange()
			}
		}),
	}
	served := make(chan error, 1)
	go func() { served <- server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		_ = server.Close()
		if err := <-served; !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			t.Errorf("synthetic partner: %v", err)
		}
		partner.mu.Lock()
		conn := partner.conn
		partner.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
			<-partner.closed
		}
	})
	label := partner.name + "-" + partner.ski[:12]
	text := append(slices.Clone(partner.fixture.Advertisement), "id="+partner.name, "ski="+partner.ski)
	advertisement, err := zeroconf.RegisterProxy(label, partner.fixture.Service, partner.fixture.Domain,
		listener.Addr().(*net.TCPAddr).Port, label, []string{address.String()}, text, []net.Interface{iface})
	energyPeerRequire(t, err)
	t.Cleanup(advertisement.Shutdown)
	return partner
}

// exchange answers the hosted peer until the connection ends.
func (partner *hostedOutputPartner) exchange() {
	send := func(kind byte, body string) {
		partner.mu.Lock()
		defer partner.mu.Unlock()
		_ = partner.sendLocked(kind, body)
	}
	for {
		_, payload, err := partner.conn.ReadMessage()
		if err != nil || len(payload) == 0 {
			return
		}
		frame := string(payload[1:])
		switch {
		case string(payload) == "\x00\x00":
			send(0, "\x00")
			send(1, partner.fixture.Hello)
		case strings.Contains(frame, `"prolongationRequest":true`):
			send(1, partner.fixture.Hello)
		case strings.Contains(frame, `"announceMax"`):
			send(1, partner.fixture.Handshake)
		case strings.Contains(frame, `"connectionPinState"`):
			send(1, partner.fixture.Pin)
		case strings.Contains(frame, `"accessMethodsRequest"`):
			send(1, fmt.Sprintf(partner.fixture.Access, partner.name))
		case payload[0] == 3:
			send(3, partner.fixture.Close)
			return
		case payload[0] == 2:
			partner.receive([]byte(frame))
		}
	}
}

func (partner *hostedOutputPartner) sendLocked(kind byte, body string) error {
	_ = partner.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return partner.conn.WriteMessage(websocket.BinaryMessage, append([]byte{kind}, body...))
}

func (partner *hostedOutputPartner) receive(frame []byte) {
	var message struct {
		Data struct {
			Payload struct {
				Datagram struct {
					Header struct {
						Source     hostedOutputAddress `json:"addressSource"`
						Reference  uint64              `json:"msgCounterReference"`
						Classifier string              `json:"cmdClassifier"`
					}
					Payload json.RawMessage
				}
			}
		}
	}
	if json.Unmarshal(hostedOutputMerged(frame), &message) != nil {
		return
	}
	header := message.Data.Payload.Datagram.Header
	partner.mu.Lock()
	defer partner.mu.Unlock()
	partner.device = cmp.Or(partner.device, header.Source.Device)
	if header.Classifier == "reply" || header.Classifier == "result" {
		if waiting, ok := partner.replies[header.Reference]; ok {
			delete(partner.replies, header.Reference)
			waiting <- message.Data.Payload.Datagram.Payload
		}
		return
	}
	partner.counter++
	reply, point := partner.fixture.reply(partner.name, frame, partner.counter, hostedOutputPoints)
	if reply != "" {
		_ = partner.sendLocked(2, reply)
	}
	if point > 0 {
		partner.readers[point-1] = header.Source
	}
}

// notify repeats the power of both charging points, because a power reading
// that is not renewed expires within seconds.
func (partner *hostedOutputPartner) notify() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-partner.closed:
			return
		case <-ticker.C:
		}
		partner.mu.Lock()
		if !partner.ended {
			partner.notifyLocked()
		}
		partner.mu.Unlock()
	}
}

func (partner *hostedOutputPartner) notifyLocked() {
	for index, reader := range partner.readers {
		if reader.Device == "" {
			continue
		}
		data := fmt.Sprintf(partner.fixture.Measurement, hostedOutputPoints[index])
		if partner.ended {
			data = `[{"measurementData":[[{"measurementId":1},{"valueType":"value"},{"valueState":"error"}]]}]`
		}
		_ = partner.commandLocked(partner.address(index+1, 1), reader, "notify", "measurementListData", data)
	}
}

// endReadings reports both powers as unavailable and ends the notifications.
func (partner *hostedOutputPartner) endReadings() {
	partner.mu.Lock()
	defer partner.mu.Unlock()
	partner.ended = true
	partner.notifyLocked()
}

func (partner *hostedOutputPartner) address(entity, feature int) hostedOutputAddress {
	return hostedOutputAddress{fmt.Sprintf(partner.fixture.DeviceAddress, partner.name), []int{entity}, feature}
}

func (partner *hostedOutputPartner) commandLocked(from, to hostedOutputAddress, classifier, function, data string) error {
	partner.counter++
	return partner.sendLocked(2, fmt.Sprintf(`{"data":[{"header":[{"protocolId":"ee1.0"}]},{"payload":{"datagram":[{"header":[`+
		`{"specificationVersion":"1.3.0"},{"addressSource":%s},{"addressDestination":%s},{"msgCounter":%d},{"cmdClassifier":%q}]},`+
		`{"payload":[{"cmd":[[{%q:%s}]]}]}]}}]}`, from.wire(), to.wire(), partner.counter, classifier, function, data))
}

// hostedOutputMerged turns the wire form of a structure, a list with one object
// for each member, into one object. Lists of structures stay lists.
func hostedOutputMerged(raw []byte) []byte {
	var merge func(any) any
	merge = func(value any) any {
		switch value := value.(type) {
		case map[string]any:
			for name, member := range value {
				value[name] = merge(member)
			}
		case []any:
			merged := map[string]any{}
			structure := len(value) != 0
			for index, item := range value {
				value[index] = merge(item)
				object, ok := item.(map[string]any)
				structure = structure && ok
				maps.Copy(merged, object)
			}
			if structure {
				return merged
			}
		}
		return value
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if decoder.Decode(&value) != nil {
		return nil
	}
	merged, err := json.Marshal(merge(value))
	if err != nil {
		return nil
	}
	return merged
}

// read asks the hosted peer for one function of a feature.
func (partner *hostedOutputPartner) read(ctx context.Context, entity []int, feature int, function string, data any) error {
	answer := make(chan json.RawMessage, 1)
	partner.mu.Lock()
	if partner.device == "" {
		partner.mu.Unlock()
		return errors.New("the hosted peer has not asked its partner anything yet")
	}
	partner.replies[partner.counter+1] = answer
	err := partner.commandLocked(partner.address(0, 0), hostedOutputAddress{partner.device, entity, feature}, "read", function, "[]")
	partner.mu.Unlock()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	select {
	case raw := <-answer:
		var payload struct {
			Cmd []map[string]json.RawMessage
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return fmt.Errorf("%s: %w: %s", function, err, raw)
		}
		if len(payload.Cmd) != 1 || payload.Cmd[0][function] == nil {
			return fmt.Errorf("%s of entity %v was answered with %s", function, entity, raw)
		}
		// An empty structure and an empty list look the same on the wire.
		if string(payload.Cmd[0][function]) == "[]" {
			return nil
		}
		return json.Unmarshal(payload.Cmd[0][function], data)
	case <-partner.closed:
		return errors.New("the connection ended")
	case <-ctx.Done():
		return fmt.Errorf("%s of entity %v was not answered", function, entity)
	}
}

// hostedOutputRead reads one function of a feature of the hosted peer into data.
type hostedOutputRead func(entity []int, feature int, function string, data any) error

// hostedOutputServed returns one line for each entity address with a measured
// value: its type and the values of all its measurement features. A value that
// no description covers is still served, so it is returned as undescribed. It
// reads only functions that the discovery declares readable.
func hostedOutputServed(read hostedOutputRead) ([]string, error) {
	const descriptionList, valueList = "measurementDescriptionListData", "measurementListData"
	var discovery struct {
		Entities []struct {
			Description struct {
				Address hostedOutputAddress `json:"entityAddress"`
				Type    string              `json:"entityType"`
			}
		} `json:"entityInformation"`
		Features []struct {
			Description struct {
				Address   hostedOutputAddress `json:"featureAddress"`
				Type      string              `json:"featureType"`
				Role      string
				Functions []struct {
					Function   string
					Operations json.RawMessage `json:"possibleOperations"`
				} `json:"supportedFunction"`
			}
		} `json:"featureInformation"`
	}
	if err := read([]int{0}, 0, "nodeManagementDetailedDiscoveryData", &discovery); err != nil {
		return nil, err
	}
	kinds := map[string]string{}
	for _, entity := range discovery.Entities {
		kinds[fmt.Sprint(entity.Description.Address.Entity)] = entity.Description.Type
	}
	readings := map[string][]string{} // by entity address
	for _, feature := range discovery.Features {
		server := feature.Description
		if server.Type != "Measurement" || server.Role != "server" {
			continue
		}
		readable := map[string]bool{}
		for _, function := range server.Functions {
			readable[function.Function] = strings.Contains(string(function.Operations), `"read":`)
		}
		if !readable[valueList] {
			continue
		}
		var descriptions struct {
			Rows []struct {
				ID    int    `json:"measurementId"`
				Scope string `json:"scopeType"`
				Type  string `json:"measurementType"`
				Unit  string
			} `json:"measurementDescriptionData"`
		}
		var values struct {
			Rows []struct {
				ID    int `json:"measurementId"`
				Value *struct{ Number, Scale int }
			} `json:"measurementData"`
		}
		if readable[descriptionList] {
			if err := read(server.Address.Entity, server.Address.Feature, descriptionList, &descriptions); err != nil {
				return nil, err
			}
		}
		if err := read(server.Address.Entity, server.Address.Feature, valueList, &values); err != nil {
			return nil, err
		}
		entity := fmt.Sprint(server.Address.Entity)
		for _, row := range values.Rows {
			if row.Value == nil {
				continue
			}
			value, err := strconv.ParseFloat(fmt.Sprintf("%de%d", row.Value.Number, row.Value.Scale), 64)
			if err != nil {
				return nil, err
			}
			described := false
			for _, description := range descriptions.Rows {
				if row.ID == description.ID {
					described = true
					readings[entity] = append(readings[entity], fmt.Sprintf("%s %v %s", cmp.Or(description.Scope, description.Type), value, description.Unit))
				}
			}
			if !described {
				readings[entity] = append(readings[entity], fmt.Sprintf("undescribed %v", value))
			}
		}
	}
	var lines []string
	for entity, values := range readings {
		slices.Sort(values)
		lines = append(lines, kinds[entity]+": "+strings.Join(values, ", "))
	}
	slices.Sort(lines)
	return lines, nil
}

func (partner *hostedOutputPartner) await(t *testing.T, ctx context.Context, step string, want ...string) {
	t.Helper()
	slices.Sort(want)
	read := func(entity []int, feature int, function string, data any) error {
		return partner.read(ctx, entity, feature, function, data)
	}
	var got []string
	var err error
	deadline := time.Now().Add(time.Minute)
	for {
		if got, err = hostedOutputServed(read); err == nil && slices.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: the partner reads (%v)\n%s\nwant\n%s", step, err, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// hostedOutputResource is one resource of the synthetic source. A component
// names its parent and the relation that links it.
type hostedOutputResource struct {
	slot, parent string
	kind         semreg.DefinitionID
	relation     semreg.DefinitionID
	basis        semreg.RelationBasis
}

var (
	hostedOutputPV      = semreg.PackRef{ID: "helianthus.pack.pv", Version: "1.0.0"}
	hostedOutputEVSE    = semreg.PackRef{ID: "helianthus.pack.evse", Version: "1.0.0"}
	hostedOutputThermal = semreg.PackRef{ID: "helianthus.pack.thermal", Version: "1.0.0"}
	hostedOutputStorage = semreg.PackRef{ID: "helianthus.pack.storage", Version: "1.1.0"}
)

func hostedOutputResources() []hostedOutputResource {
	return []hostedOutputResource{
		{slot: "plant", kind: "resource.pv_system"},
		{slot: "inverter", kind: "resource.inverter", parent: "plant", relation: "pv.relation.system_inverter", basis: semreg.RelationGateRule},
		{slot: "string", kind: "resource.pv_string", parent: "inverter", relation: "pv.relation.inverter_string", basis: semreg.RelationGateRule},
		{slot: "station", kind: "resource.charging_station"},
		{slot: "unit", kind: "resource.terminal_unit"},
		{slot: "generator", kind: "resource.heat_generator"},
		{slot: "pack", kind: "resource.battery_pack"},
	}
}

func hostedOutputQuantity(slot string, id semreg.DefinitionID, coefficient string, exponent int32, unit semreg.DefinitionID) peerInboundFact {
	return peerInboundFact{slot, id, semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{
		Number: semreg.Decimal{Coefficient: coefficient, Exponent10: exponent}, Unit: unit,
	}}}
}

// publishHostedOutput commits the resources of the synthetic source with facts
// that were observed at the given time.
func publishHostedOutput(node *peerInboundTestNode, at time.Time, facts map[semreg.PackRef][]peerInboundFact) {
	node.t.Helper()
	catalog, err := graph.Embedded()
	energyPeerRequire(node.t, err)
	proof := []semreg.EvidenceRef{surfaceEvidence("hosted-output")}
	now := surfaceTime(at)
	resourceID := func(slot string) semreg.ResourceID { return semreg.ResourceID("resource:hosted:" + slot) }
	node.commit(func(batch *semreg.PublicationBatch) {
		source, epoch, generation := batch.SourceID, batch.SourceEpochID, batch.DriverGeneration
		origin := func(slot string) (semreg.OriginRef, semreg.NativeBindingID) {
			binding := semreg.NativeBindingID("binding:" + slot)
			return semreg.OriginRef{Kind: semreg.OriginNativeObservation, OriginID: semreg.OriginID("origin:" + slot),
				SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: proof}, binding
		}
		batch.SourceUpserts = []semreg.SourceDescriptor{{
			SourceID: source, SourceEpochID: epoch, ProtocolID: "protocol.test", ProfileID: "profile.test",
			ProfileVersion: "1", RegistryEvidence: proof[0], StartedAt: now, State: semreg.SourceCurrent, Revision: "1",
		}}
		for _, resource := range hostedOutputResources() {
			class, ok := catalog.ResourceKindClass(resource.kind)
			if !ok {
				node.t.Fatalf("%s is not in the element catalog", resource.kind)
			}
			id := resourceID(resource.slot)
			from, binding := origin(resource.slot)
			anchor := semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorNativeSlot, Slot: &resource.slot, Evidence: proof}
			if resource.parent != "" {
				parent := resourceID(resource.parent)
				if class == semreg.AnchorComponent {
					anchor.Parent = &parent
				}
				batch.RelationUpserts = append(batch.RelationUpserts, semreg.RelationInstance{
					Definition: semreg.PackElement(semreg.DefinitionRef{Pack: hostedOutputPV, ID: resource.relation, Version: hostedOutputPV.Version}),
					From:       parent, To: id, State: semreg.LinkQualified, BasisClass: resource.basis, Basis: proof, Origin: from, Revision: "1",
				})
			}
			batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{
				ResourceID: id, Kind: resource.kind, State: semreg.ResourceCurrent, Revision: "1", Anchor: anchor, Origin: from,
			})
			batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{
				BindingID: binding, AssetID: batch.AssetID, SourceID: source, SourceEpochID: epoch,
				DriverGeneration: generation, NativeResource: proof[0], State: semreg.BindingCurrent, Revision: "1",
			})
			batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{
				AssetID: batch.AssetID, BindingID: binding, Resource: &id, State: semreg.LinkQualified, Basis: proof, Revision: "1",
			})
		}
		for pack, readings := range facts {
			for _, fact := range readings {
				subject, ok := catalog.FactSubject(pack, fact.id)
				if !ok {
					node.t.Fatalf("%s is not in the element catalog", fact.id)
				}
				id, value := string(resourceID(fact.slot)), fact.value
				from, binding := origin(fact.slot)
				monotonic := semreg.MonotonicPoint{ClockEpochID: "epoch.observation", Nanoseconds: "1"}
				batch.FactUpserts = append(batch.FactUpserts, semreg.FactCandidate{
					CandidateID: fact.candidate(), Value: &value, Revision: "1", Evidence: proof, Origin: from,
					Key: semreg.FactKey{PackID: pack.ID, PackVersion: pack.Version, FactID: fact.id, Dimensions: []semreg.Dimension{{
						ID: semreg.DefinitionID(subject.Dimension), Value: semreg.Value{Kind: semreg.ValueText, Text: &id},
					}}},
					Quality: semreg.Quality{
						Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted,
						Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh,
						Reasons: []semreg.DefinitionID{"declared_by_specification"},
					},
					Times:           semreg.Times{PhenomenonAt: &now, SourceAt: &now, ReceivedAt: now, ReceiptMonotonic: monotonic, EvaluatedAt: now, EvaluateMonotonic: monotonic},
					FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy.test", Version: "1.0.0", FreshForNS: "600000000000", RetainForNS: "1200000000000", MaxWallUncertaintyNS: "0"},
					BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
				})
			}
		}
		slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return cmp.Compare(a.ResourceID, b.ResourceID) })
		slices.SortFunc(batch.BindingUpserts, func(a, b semreg.NativeBinding) int { return cmp.Compare(a.BindingID, b.BindingID) })
		slices.SortFunc(batch.IdentityLinkUpserts, func(a, b semreg.IdentityLink) int { return cmp.Compare(a.BindingID, b.BindingID) })
		slices.SortFunc(batch.FactUpserts, func(a, b semreg.FactCandidate) int { return cmp.Compare(a.CandidateID, b.CandidateID) })
		slices.SortFunc(batch.RelationUpserts, func(a, b semreg.RelationInstance) int { return cmp.Compare(a.Definition.ID, b.Definition.ID) })
	})
}

// TestHostedOutputServedSeparatesEntities checks that the reader tells readings
// on entities of their own from the same readings on one shared entity.
func TestHostedOutputServedSeparatesEntities(t *testing.T) {
	scopes := []string{"acEnergyConsumed", "acPowerTotal", "acPowerTotal"}
	for _, test := range []struct {
		name     string
		entities [3]string
		want     []string
	}{
		{"own entities", [3]string{"[1]", "[1,1]", "[1,2]"}, []string{"EVSE: acEnergyConsumed 1 W", "EVSE: acPowerTotal 2 W", "EVSE: acPowerTotal 3 W"}},
		{"one shared entity", [3]string{"[1]", "[1]", "[1]"}, []string{"EVSE: acEnergyConsumed 1 W, acPowerTotal 2 W, acPowerTotal 3 W"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var entities, features []string
			for index, entity := range test.entities {
				entities = append(entities, fmt.Sprintf(`{"description":{"entityAddress":{"entity":%s},"entityType":"EVSE"}}`, entity))
				features = append(features, fmt.Sprintf(`{"description":{"featureAddress":{"entity":%s,"feature":%d},`+
					`"featureType":"Measurement","role":"server","supportedFunction":[`+
					`{"function":"measurementDescriptionListData","possibleOperations":{"read":{}}},`+
					`{"function":"measurementListData","possibleOperations":{"read":{}}}]}}`, entity, index+1))
			}
			got, err := hostedOutputServed(func(_ []int, feature int, function string, data any) error {
				var answer string
				switch function {
				case "nodeManagementDetailedDiscoveryData":
					answer = fmt.Sprintf(`{"entityInformation":[%s],"featureInformation":[%s]}`, strings.Join(entities, ","), strings.Join(features, ","))
				case "measurementDescriptionListData":
					answer = fmt.Sprintf(`{"measurementDescriptionData":[{"measurementId":1,"scopeType":%q,"unit":"W"}]}`, scopes[feature-1])
				case "measurementListData":
					answer = fmt.Sprintf(`{"measurementData":[{"measurementId":1,"value":{"number":%d,"scale":0}}]}`, feature)
				default:
					return fmt.Errorf("unexpected read of %s", function)
				}
				return json.Unmarshal([]byte(answer), data)
			})
			energyPeerRequire(t, err)
			if !slices.Equal(got, test.want) {
				t.Fatalf("the reader returns %q; want %q", got, test.want)
			}
		})
	}
}

// TestHostedOutputServedKeepsUndescribedValues checks that the reader returns a
// value that is still served after its description has left, so that such a value
// cannot pass for a withdrawn one.
func TestHostedOutputServedKeepsUndescribedValues(t *testing.T) {
	const (
		described = `{"function":"measurementDescriptionListData","possibleOperations":{"read":{}}},`
		frequency = `{"measurementId":1,"scopeType":"acFrequency","unit":"Hz"}`
		value     = `{"measurementId":1,"value":{"number":50,"scale":0}}`
		stale     = `,{"measurementId":2,"value":{"number":415,"scale":-1}}`
	)
	for _, test := range []struct {
		name, function, descriptions, values string
		want                                 []string
	}{
		{"value withdrawn", described, frequency, value, []string{"Inverter: acFrequency 50 Hz"}},
		{"value without a number", described, frequency, value + `,{"measurementId":2}`, []string{"Inverter: acFrequency 50 Hz"}},
		{"only the description withdrawn", described, frequency, value + stale, []string{"Inverter: acFrequency 50 Hz, undescribed 41.5"}},
		{"every description withdrawn", described, "", value, []string{"Inverter: undescribed 50"}},
		{"description function withdrawn", "", "", value, []string{"Inverter: undescribed 50"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := hostedOutputServed(func(_ []int, _ int, function string, data any) error {
				var answer string
				switch {
				case function == "nodeManagementDetailedDiscoveryData":
					answer = fmt.Sprintf(`{"entityInformation":[{"description":{"entityAddress":{"entity":[1]},"entityType":"Inverter"}}],`+
						`"featureInformation":[{"description":{"featureAddress":{"entity":[1],"feature":1},"featureType":"Measurement","role":"server",`+
						`"supportedFunction":[%s{"function":"measurementListData","possibleOperations":{"read":{}}}]}}]}`, test.function)
				case function == "measurementDescriptionListData" && test.function != "":
					answer = fmt.Sprintf(`{"measurementDescriptionData":[%s]}`, test.descriptions)
				case function == "measurementListData":
					answer = fmt.Sprintf(`{"measurementData":[%s]}`, test.values)
				default:
					return fmt.Errorf("unexpected read of %s", function)
				}
				return json.Unmarshal([]byte(answer), data)
			})
			energyPeerRequire(t, err)
			if !slices.Equal(got, test.want) {
				t.Fatalf("the reader returns %q; want %q", got, test.want)
			}
		})
	}
}

// TestHostedOutputContract runs the registered peer factory in the gateway host
// beside a synthetic source and reads its output over the connection of a
// paired partner. The output holds the readings of the source and, on entities
// of their own, those of the partner's two charging points. A reading that the
// source withdraws leaves the output alone, and a stop ends the connection and
// the listener without touching the source.
func TestHostedOutputContract(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	iface, address := peerTestNetwork(t)
	partner := openHostedOutputPartner(t, iface, address)
	options := peerOnLoopback(t, peerDir(t), "discovery-enabled=true", "remote-ski-allowlist="+partner.ski,
		"interfaces="+iface.Name, "subnets="+netip.PrefixFrom(address, 32).String())
	usePeerFlags(t, options...)
	_, port, err := net.SplitHostPort(peerAddress(t, options))
	energyPeerRequire(t, err)
	listener := net.JoinHostPort(address.String(), port)

	source := peerInboundPeer{gatewayHostTestFactory{hostedOutputSourceKind}, make(chan driver.Session, 1)}
	sourceRef := life.Ref{Driver: hostedOutputSourceKind, Instance: "source"}
	factories := append(gatewayDriverFactories(), source)
	config := gatewayHostConfig(filepath.Join(t.TempDir(), "state.json"), []gatewayHostInstance{
		activePeer.hostInstance(true),
		{Kind: string(sourceRef.Driver), Instance: string(sourceRef.Instance), Enabled: true},
	})
	// A reading of the partner is fresh for one second. The host clock stands
	// still, so that a slow run cannot expire a reading between two reads.
	clock := &surfaceRetentionClock{start: time.Now()}
	config.Clock = clock
	applyStartupRequirements(&config, factories)
	energyPeerRequire(t, gatewayTrustedHostConfig(&config))
	site, err := host.Open(ctx, config, factories...)
	energyPeerRequire(t, err)
	opened := &gatewayHost{site: site, stateDir: config.StateDir}
	t.Cleanup(func() {
		if err := opened.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	energyPeerRequire(t, opened.Start(ctx))
	node := &peerInboundTestNode{t: t, ctx: ctx, opened: opened, peer: source, revisions: map[semreg.CandidateID]int{}}
	node.accept()
	if !peerListens(listener) {
		t.Fatal("the hosted peer does not listen")
	}
	pairPeerTestPartner(t, ctx, opened.site, partner.ski)

	inverterTemperature := hostedOutputQuantity("inverter", "pv.temperature.inverter", "31465", -2, "unit.kelvin")
	stringTemperature := hostedOutputQuantity("string", "pv.string.temperature", "30865", -2, "unit.kelvin")
	charged := hostedOutputQuantity("station", "evse.energy.station_lifetime_charged", "72", 5, "unit.joule")
	unitAir := hostedOutputQuantity("unit", "thermal.measurement.terminal_unit_air_temperature", "29465", -2, "unit.kelvin")
	generatorFlow := hostedOutputQuantity("generator", "thermal.measurement.heat_generator_flow_temperature", "31115", -2, "unit.kelvin")
	packPower := hostedOutputQuantity("pack", "storage.pack.power", "364", 0, "unit.watt")
	publishHostedOutput(node, clock.Now(), map[semreg.PackRef][]peerInboundFact{
		hostedOutputPV: {
			inverterTemperature, stringTemperature,
			hostedOutputQuantity("inverter", "pv.ac.frequency", "5", 1, "unit.hertz"),
			hostedOutputQuantity("string", "pv.string.current", "15", -1, "unit.ampere"),
			hostedOutputQuantity("string", "pv.string.power", "576", 0, "unit.watt"),
			hostedOutputQuantity("string", "pv.string.voltage", "384", 0, "unit.volt"),
		},
		hostedOutputEVSE: {
			charged,
			hostedOutputQuantity("station", "evse.energy.station_lifetime_discharged", "36", 5, "unit.joule"),
		},
		hostedOutputThermal: {unitAir, generatorFlow},
		hostedOutputStorage: {
			packPower,
			hostedOutputQuantity("pack", "storage.pack.current", "7", 0, "unit.ampere"),
			hostedOutputQuantity("pack", "storage.pack.voltage", "52", 0, "unit.volt"),
		},
	})

	served := map[string]string{
		"pack":      "Battery: dcCurrent 7 A, dcPower 364 W, dcVoltage 52 V",
		"station":   "EVSE: acEnergyConsumed 2000 Wh, acEnergyProduced -1000 Wh",
		"point 1":   fmt.Sprintf("EVSE: acPowerTotal %d W", hostedOutputPoints[0]),
		"point 2":   fmt.Sprintf("EVSE: acPowerTotal %d W", hostedOutputPoints[1]),
		"inverter":  "Inverter: acFrequency 50 Hz, componentTemperature 41.5 degC",
		"string":    "PVString: componentTemperature 35.5 degC, dcCurrent -1.5 A, dcPower -576 W, dcVoltage 384 V",
		"unit":      "TemperatureSensor: temperature 21.5 degC",
		"generator": "TemperatureSensor: flowTemperature 38 degC",
	}
	partner.await(t, ctx, "every reading is served", slices.Collect(maps.Values(served))...)
	partner.endReadings()
	delete(served, "point 1")
	delete(served, "point 2")
	partner.await(t, ctx, "the powers of the charging points end", slices.Collect(maps.Values(served))...)
	for _, step := range []struct {
		slot string
		fact peerInboundFact
		left string
	}{
		{"inverter", inverterTemperature, "Inverter: acFrequency 50 Hz"},
		{"pack", packPower, "Battery: dcCurrent 7 A, dcVoltage 52 V"},
		{"station", charged, "EVSE: acEnergyProduced -1000 Wh"},
		{"string", stringTemperature, "PVString: dcCurrent -1.5 A, dcPower -576 W, dcVoltage 384 V"},
		{"unit", unitAir, ""},
		{"generator", generatorFlow, ""},
	} {
		node.withdraw(step.fact)
		if served[step.slot] = step.left; step.left == "" {
			delete(served, step.slot)
		}
		partner.await(t, ctx, string(step.fact.id)+" is withdrawn", slices.Collect(maps.Values(served))...)
	}

	node.desire(life.MethodStop, life.ObservedStopped)
	select {
	case <-partner.closed:
	case <-ctx.Done():
		t.Fatal("the stopped peer kept the connection of its partner")
	}
	if peerListens(listener) {
		t.Fatal("the stopped peer still listens")
	}
	if status, err := opened.site.Snapshot(sourceRef); err != nil || status.ObservedState != life.ObservedRunning {
		t.Fatalf("the source is %+v (%v) after the peer stopped; want running", status, err)
	}
}
