package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/gorilla/websocket"
)

const namespacePeerKind driver.DriverKind = "peerfixture"

// namespacePeer is the second hosted driver: one member, one method, one stream
// and one view, all of its own.
type namespacePeer struct{ ticks chan string }

func (namespacePeer) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{namespacePeerKind}}
}

func (namespacePeer) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	if !config.Enabled {
		return nil, nil
	}
	return []driver.InstancePlan{{Driver: namespacePeerKind, Instance: driver.InstanceKey(config.Instance)}}, nil
}

func (p namespacePeer) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return p, nil
}

func (p namespacePeer) Start(_ context.Context, session driver.Session) error {
	native := session.Native()
	registry := native.(interface {
		Root() driver.NodeRef
		Stream(driver.NodeRef, driver.MethodSpec, driver.NativeStream) error
		View(driver.ViewSpec) error
	})
	root := registry.Root()
	if err := native.ReadMember(root, hookMemberSpec("level", "unit.count"), func(context.Context) ([]byte, error) { return []byte(`7`), nil }); err != nil {
		return err
	}
	if err := native.Method(root, hookMethodSpec("echo"), func(_ context.Context, input []byte) ([]byte, error) {
		return append([]byte("peer:"), input...), nil
	}); err != nil {
		return err
	}
	if err := registry.Stream(root, hookMethodSpec("ticks"), func(ctx context.Context, _ []byte, emit func([]byte)) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			case tick := <-p.ticks:
				emit([]byte(tick))
			}
		}
	}); err != nil {
		return err
	}
	level := hookMemberKey(string(namespacePeerKind), "peer.one", root, "level")
	return registry.View(driver.ViewSpec{Root: "peer_reading", Records: []driver.ViewRecord{{
		Name: "peer_reading", Fields: []driver.ViewField{{Name: "level", Type: driver.ViewType{Name: "Int"}, Member: level}},
	}}})
}

func (namespacePeer) FenceWithdrawal() {}

func (namespacePeer) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

// namespaceSite reads and sets the stored values of the synthetic installation.
type namespaceSite struct {
	snapshot           func() []any
	restore            func([]any)
	setZoneTemperature func(float64)
}

func newNamespaceSite(wire namespaceWire) namespaceSite {
	site, programs := wire.site, wire.programs
	return namespaceSite{
		snapshot: func() []any {
			site.mu.Lock()
			defer site.mu.Unlock()
			return []any{copiedValues(site.b524), copiedValues(site.b509), copiedValues(programs.counts), copiedValues(programs.slots)}
		},
		restore: func(values []any) {
			site.mu.Lock()
			defer site.mu.Unlock()
			restoreValues(site.b524, values[0])
			restoreValues(site.b509, values[1])
			restoreValues(programs.counts, values[2])
			restoreValues(programs.slots, values[3])
		},
		setZoneTemperature: func(value float64) {
			site.mu.Lock()
			defer site.mu.Unlock()
			site.local(0x03, 0, 0x000F, siteF32(value))
		},
	}
}

func copiedValues[K comparable](values map[K][]byte) map[K][]byte {
	copied := make(map[K][]byte, len(values))
	for key, value := range values {
		copied[key] = slices.Clone(value)
	}
	return copied
}

func restoreValues[K comparable](values map[K][]byte, held any) {
	clear(values)
	maps.Copy(values, copiedValues(held.(map[K][]byte)))
}

// namespacePrograms holds the time programs that the synthetic installation does
// not have: two zones and the hot water. A program is named by its zone and kind.
// The mutex of the installation guards the values.
type namespacePrograms struct {
	counts map[[2]byte][]byte // slots of each weekday
	slots  map[[4]byte][]byte // by program, weekday and slot
}

func newNamespacePrograms() *namespacePrograms {
	programs := &namespacePrograms{counts: map[[2]byte][]byte{}, slots: map[[4]byte][]byte{}}
	for _, program := range [][2]byte{{0, 0}, {1, 0}, {0xFF, 2}} {
		programs.counts[program] = []byte{1, 1, 1, 1, 1, 1, 1, 0}
		temperature := siteU16(200)
		if program[1] != 0 {
			temperature = []byte{0xFF, 0xFF}
		}
		for weekday := range byte(7) {
			programs.slots[[4]byte{program[0], program[1], weekday, 0}] = append([]byte{6, 0, 22, 0}, temperature...)
		}
	}
	return programs
}

// respond answers a read with the stored program and stores the slot of a write.
func (programs *namespacePrograms) respond(data []byte) []byte {
	unavailable := []byte{0x03, 0, 0, 0, 0, 0, 0, 0, 0}
	if len(data) < 3 {
		return unavailable
	}
	program := [2]byte{data[1], data[2]}
	counts, known := programs.counts[program]
	if !known {
		return unavailable
	}
	switch {
	case data[0] == 0xA3: // limits: slots, resolution, duration, temperatures
		if program[1] != 0 {
			return []byte{0, 3, 10, 10, 0, 0, 5, 30, 0}
		}
		return []byte{0, 3, 10, 10, 1, 1, 5, 30, 0}
	case data[0] == 0xA4:
		return append([]byte{0}, counts...)
	case data[0] == 0xA5 && len(data) >= 5:
		if slot, ok := programs.slots[[4]byte{program[0], program[1], data[3], data[4]}]; ok {
			return append([]byte{0}, slot...)
		}
	case data[0] == 0xA6 && len(data) >= 12 && int(data[3]) < len(counts):
		programs.slots[[4]byte{program[0], program[1], data[3], data[4]}] = slices.Clone(data[6:12])
		counts[data[3]] = data[5]
		return []byte{0}
	}
	return unavailable
}

// namespaceWire answers a register read with the reply kind, group and register
// in front of the value. The router's decoder accepts only this header; the
// synthetic installation puts the instance before the group. It also answers the
// time programs.
type namespaceWire struct {
	connectedCountingWire
	programs *namespacePrograms
}

func (wire namespaceWire) Write(payload []byte) (int, error) {
	wire.mu.Lock()
	for _, symbol := range payload {
		wire.pending = append(wire.pending, symbol)
		echoed := len(wire.pending)
		wire.feed(symbol)
		telegram := wire.telegram
		if len(wire.pending) == echoed || telegram[2] != 0xB5 {
			continue
		}
		selector := telegram[5 : len(telegram)-1]
		if telegram[3] == 0x55 {
			wire.site.mu.Lock()
			reply := wire.programs.respond(selector)
			wire.site.mu.Unlock()
			wire.pending = append(wire.pending[:echoed], connectedResponseSymbols(reply)...)
			continue
		}
		if telegram[3] != 0x24 || telegram[6] != 0 {
			continue
		}
		wire.site.mu.Lock()
		reply := wire.site.respondGrouped(selector)
		wire.site.mu.Unlock()
		if len(reply) > 5 {
			reply = append([]byte{reply[0], selector[2], selector[4], selector[5]}, reply[5:]...)
			wire.pending = append(wire.pending[:echoed], connectedResponseSymbols(reply)...)
		}
	}
	wire.mu.Unlock()
	select {
	case wire.notify <- struct{}{}:
	default:
	}
	return len(payload), nil
}

// serve connects the wire to the active connection of an adapter endpoint. The
// adapter sends the source itself once it wins arbitration.
func (wire namespaceWire) serve(session *scriptedSession) func(byte, byte) error {
	const escapeSymbol = 0xa9
	send := func(symbols ...byte) []byte {
		_, _ = wire.Write(symbols)
		wire.mu.Lock()
		defer wire.mu.Unlock()
		var reply []byte
		for _, symbol := range wire.pending {
			frame := scriptEncode(scriptReplyReceived, symbol)
			reply = append(reply, frame[:]...)
		}
		wire.pending = wire.pending[:0]
		return reply
	}
	return func(command, value byte) error {
		if command == scriptRequestStart {
			if err := wire.StartArbitration(value); err != nil {
				return err
			}
			send(value)
			return session.write(scriptEncode(scriptReplyStarted, value))
		}
		wire.mu.Lock()
		answered := wire.answered
		wire.mu.Unlock()
		switch {
		case value == escapeSymbol:
			return session.writeRaw(send(escapeSymbol, 0))
		case value == scriptIdleSymbol && !answered:
			return session.writeRaw(send(escapeSymbol, 1))
		default:
			return session.writeRaw(send(value))
		}
	}
}

// namespaceHost is the composed gateway host over the synthetic installation,
// with the handlers that the HTTP control plane mounts.
type namespaceHost struct {
	ctx          context.Context
	host         *gatewayHost
	site         namespaceSite
	companion    byte
	stepped      chan connectedRefresh
	refresh      connectedRefresh
	admission    instanceAdmissionState
	peer         namespacePeer
	query        http.Handler
	subscription http.Handler
}

func newNamespaceHost(t *testing.T) *namespaceHost {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	wire := namespaceWire{newConnectedPublicationWire(), newNamespacePrograms()}
	endpoint := newScriptedEndpoint(t, false)
	endpoint.mu.Lock()
	endpoint.busReply = wire.serve
	endpoint.mu.Unlock()
	cfg := rccOwnedConfig()
	cfg.TransportConfig.Address = endpoint.bound()
	cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
	cfg.ScanSource = connectedSiteAddresses.initiator
	cfg.ScanSourceAuto = false
	cfg.ScanOnStart = false
	cfg.BroadcastListen = false
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previous })
	factory := heatingFactory()
	h := &namespaceHost{
		ctx: ctx, site: newNamespaceSite(wire), companion: cfg.StartupCompanionTarget,
		stepped: make(chan connectedRefresh, 1), peer: namespacePeer{ticks: make(chan string)},
	}
	// Each read of the driver's clock is a second later, so that a step reads the
	// installation again.
	var ticks atomic.Int64
	started := time.Now()
	now := func() time.Time { return started.Add(time.Duration(ticks.Add(1)) * time.Second) }
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{
		heatingHostInstance(cfg, true), {Kind: string(namespacePeerKind), Instance: "peer.one", Enabled: true},
	}, connectedSteppedFactory{Factory: factory, ready: h.stepped, now: now, awaitAdmission: factory.AwaitAdmission}, h.peer)
	if err != nil {
		t.Fatal(err)
	}
	h.host = host
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	// The handlers read the registry and router of the admitted generation.
	readers := heatingReaders(&adapterInstanceStatus{
		key: heatingInstanceKey, factory: heatingStatusFactory{factory}, hostState: host.heatingObservedState, readAdmission: h.admission.current.Load,
	})
	builder := graphql.NewBuilder(readerSnapshots(readers.registry, mcp.Registry.IterateSnapshots), nil)
	hub := graphql.NewBroadcastHub(nil)
	semantic := graphql.WireSemantic(builder, nil, hub)
	if err := factory.AttachDocumentSink(heatingInstanceKey, &heatingDocumentSink{provider: semantic.Provider(), hub: hub}); err != nil {
		t.Fatal(err)
	}
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	h.admit(t)
	waitForGatewayHostState(t, ctx, host, life.Ref{Driver: namespacePeerKind, Instance: "peer.one"}, life.ObservedRunning)

	// The old mutations use the writers of the retained composition.
	admitted := func() (byte, bool) { return connectedSiteAddresses.initiator, true }
	writer := newHeatingWriter(ebusregScheduleRoutes)
	old := admittedGraphQLSemanticWriter{boiler: writer, system: writer, schedule: writer, admitted: admitted}
	builder.SetAdmittedMutationSourceProvider(admitted)
	builder.SetBoilerConfigWriter(old)
	builder.SetSystemConfigWriter(old)
	builder.SetScheduleWriter(old)
	if err := builder.Start(ctx); err != nil {
		t.Fatal(err)
	}
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	h.query, _, h.subscription, err = newHTTPControlPlaneGraphQLHandlers(builder, hub, readers)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// admit waits for the current generation, registers the synthetic devices on it
// and admits its source.
func (h *namespaceHost) admit(t *testing.T) {
	t.Helper()
	waitForGatewayHostState(t, h.ctx, h.host, heatingRef, life.ObservedRunning)
	admitConnectedSite(t, connectedSiteAddresses.initiator, h.companion)
	h.admission.transition("active", connectedSiteAddresses.initiator, h.companion, "")
	select {
	case h.refresh = <-h.stepped:
	case <-h.ctx.Done():
		t.Fatal("the driver was not constructed")
	}
}

// step runs refreshes that a poll would run. A state refresh publishes the zones.
func (h *namespaceHost) step(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := h.refresh.RunRefreshStep(h.ctx, name); err != nil {
			t.Fatal(err)
		}
	}
}

func (h *namespaceHost) graph(t *testing.T, query string, variables map[string]any, out any) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body)).WithContext(h.ctx)
	request.Header.Set("Content-Type", "application/json")
	reply := httptest.NewRecorder()
	h.query.ServeHTTP(reply, request)
	var result struct {
		Data   json.RawMessage
		Errors []json.RawMessage
	}
	if err := json.Unmarshal(reply.Body.Bytes(), &result); err != nil || len(result.Errors) != 0 {
		t.Fatalf("%s: status %d, response %s, error %v", query, reply.Code, reply.Body, err)
	}
	if err := json.Unmarshal(result.Data, out); err != nil {
		t.Fatal(err)
	}
}

type namespaceMember struct{ Namespace, Instance, Node, Local string }

// members starts at tree_list without arguments, opens each driver instance it
// lists and returns the keys of their native members by namespace, kind and
// local name.
func (h *namespaceHost) members(t *testing.T) map[string]namespaceMember {
	t.Helper()
	const member = `descriptor { ref namespace key { namespace instance node local } }`
	type held struct {
		Descriptor struct {
			Ref, Namespace string
			Key            *namespaceMember
		}
	}
	found := map[string]namespaceMember{}
	pages := []string{""}
	for at := 0; at < len(pages); at++ {
		var page struct {
			List struct {
				Next    *string
				Entries []map[string]*held
			} `json:"tree_list"`
		}
		h.graph(t, `{ tree_list`+pages[at]+` { next entries { node{`+member+`} attribute{`+member+`} method{`+member+`} stream{`+member+`} } } }`, nil, &page)
		if page.List.Next != nil {
			t.Fatalf("tree_list%s left a page", pages[at])
		}
		for _, entry := range page.List.Entries {
			for kind, value := range entry {
				switch {
				case value == nil:
				case kind == "node":
					if at == 0 {
						pages = append(pages, fmt.Sprintf("(node:%q)", value.Descriptor.Ref))
					}
				case value.Descriptor.Key != nil:
					key := *value.Descriptor.Key
					found[key.Namespace+" "+kind+" "+key.Local] = key
				}
			}
		}
	}
	return found
}

func namespaceVariables(key namespaceMember, input []byte) map[string]any {
	variables := map[string]any{"key": map[string]any{"namespace": key.Namespace, "instance": key.Instance, "node": key.Node, "local": key.Local}}
	if input != nil {
		variables["input"] = base64.StdEncoding.EncodeToString(input)
	}
	return variables
}

func (h *namespaceHost) call(t *testing.T, key namespaceMember, input []byte) []byte {
	t.Helper()
	// The field name comes from the key, as in a client that knows no driver.
	field := key.Namespace + "_call"
	var result map[string]struct {
		Native []byte
		Error  *string
	}
	h.graph(t, `mutation($key:member_key_input!,$input:String) { `+field+`(key:$key,input:$input) { native error } }`, namespaceVariables(key, input), &result)
	if result[field].Error != nil {
		t.Fatalf("%s %s: %s", field, key.Local, *result[field].Error)
	}
	return result[field].Native
}

// Every write gives the same result, and leaves the same values in the
// installation, through the old mutation and through the driver's namespace.
func TestNamespaceGraphQLWritesEqualTheOldMutations(t *testing.T) {
	h := newNamespaceHost(t)
	h.step(t, "discovery", "state") // the writers find the controller in the retained documents
	members := h.members(t)
	address := int(connectedSiteAddresses.controller)
	const slots = `[{"start_hour":5,"start_minute":30,"end_hour":21,"end_minute":0,"temperature_c":21.5}]`
	const waterSlots = `[{"start_hour":4,"start_minute":0,"end_hour":20,"end_minute":30}]`
	register := map[string]any{"opcode": 2, "group": 2, "instance": 1, "addr": 0x0f, "data": []any{0, 0, 160, 63}}
	for _, tc := range []struct {
		name, method, declared, fields string
		arguments                      map[string]any
		changes                        bool
	}{
		{"circuit", "set_circuit_config", "index:Int!,field:String!,value:String!", "success error", map[string]any{"index": 1, "field": "circuit_heating_curve_factor", "value": "0.9"}, true},
		{"circuit refused", "set_circuit_config", "index:Int!,field:String!,value:String!", "success error", map[string]any{"index": 1, "field": "circuit_heating_curve_factor", "value": "steep"}, false},
		{"system", "set_system_config", "field:String!,value:String!", "success error", map[string]any{"field": "room_humidity_limit_maximum", "value": "55"}, true},
		{"system refused", "set_system_config", "field:String!,value:String!", "success error", map[string]any{"field": "no_such_field", "value": "55"}, false},
		{"boiler", "set_boiler_config", "field:String!,value:String!", "success error", map[string]any{"field": "maximum_heating_flow_temperature_setpoint", "value": "65"}, true},
		{"boiler refused", "set_boiler_config", "field:String!,value:String!", "success error", map[string]any{"field": "maximum_heating_flow_temperature_setpoint", "value": "650"}, false},
		{"zone program", "set_zone_time_program", "zone:Int!,weekday:Int!,slots:String!", "success slot_results { slot_index accepted error_code error_description } error", map[string]any{"zone": 1, "weekday": 2, "slots": slots}, true},
		{"zone program refused", "set_zone_time_program", "zone:Int!,weekday:Int!,slots:String!", "success slot_results { slot_index accepted error_code error_description } error", map[string]any{"zone": 1, "weekday": 2, "slots": waterSlots}, false},
		{"water program", "set_dhw_time_program", "weekday:Int!,slots:String!", "success slot_results { slot_index accepted error_code error_description } error", map[string]any{"weekday": 3, "slots": waterSlots}, true},
		{"water program refused", "set_dhw_time_program", "weekday:Int!,slots:String!", "success slot_results { slot_index accepted error_code error_description } error", map[string]any{"weekday": 3, "slots": `[{"start_hour":4}]`}, false},
		{"invoke", "invoke", "address:Int!,plane:String!,method:String!,params:json", "ok error { message code category } result", map[string]any{"address": address, "plane": "system", "method": "set_ext_register", "params": register}, true},
		{"invoke refused", "invoke", "address:Int!,plane:String!,method:String!,params:json", "ok error { message code category } result", map[string]any{"address": address, "plane": "system", "method": "no_such_method", "params": register}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, found := members[string(heatingRef.Driver)+" method "+tc.method]
			if !found {
				t.Fatalf("%s is not listed in %v", tc.method, members)
			}
			before := h.site.snapshot()
			var declared, passed []string
			for _, argument := range strings.Split(tc.declared, ",") {
				name, _, _ := strings.Cut(argument, ":")
				declared, passed = append(declared, "$"+argument), append(passed, name+":$"+name)
			}
			var old map[string]map[string]any
			h.graph(t, "mutation("+strings.Join(declared, ",")+") { "+tc.method+"("+strings.Join(passed, ",")+") { "+tc.fields+" } }", tc.arguments, &old)
			oldState := h.site.snapshot()
			h.site.restore(before)

			input, err := json.Marshal(tc.arguments)
			if err != nil {
				t.Fatal(err)
			}
			var native map[string]any
			if err := json.Unmarshal(h.call(t, key, input), &native); err != nil {
				t.Fatal(err)
			}
			// GraphQL answers every selected field; an absent member is null there.
			got, want := namespaceWithoutNulls(native), namespaceWithoutNulls(old[tc.method])
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("namespace result %v, old result %v", got, want)
			}
			if state := h.site.snapshot(); !reflect.DeepEqual(state, oldState) {
				t.Fatal("the two writes left different values in the installation")
			}
			if changed := !reflect.DeepEqual(before, oldState); changed != tc.changes {
				t.Fatalf("the write changed the installation: %t, want %t (result %v)", changed, tc.changes, want)
			}
			if result := old[tc.method]; (result["success"] == true || result["ok"] == true) != tc.changes {
				t.Fatalf("the write reports %v, want success %t", want, tc.changes)
			}
			t.Logf("%s = %v", tc.method, want)
		})
	}
}

// timeProgramMethods returns the time program methods of every node. Each level
// of the tree is one request, because each request composes its own schema.
func (h *namespaceHost) timeProgramMethods(t *testing.T) []namespaceMember {
	t.Helper()
	const member = `descriptor { ref key { namespace instance node local } }`
	type held struct {
		Descriptor struct {
			Ref string
			Key *namespaceMember
		}
	}
	var found []namespaceMember
	seen := map[string]bool{}
	for arguments := []string{""}; len(arguments) != 0; {
		var query strings.Builder
		for at, argument := range arguments {
			fmt.Fprintf(&query, " n%d:tree_list%s { entries { node{%s} method{%s} } }", at, argument, member, member)
		}
		var pages map[string]struct{ Entries []map[string]*held }
		h.graph(t, "{"+query.String()+" }", nil, &pages)
		arguments = nil
		for _, page := range pages {
			for _, entry := range page.Entries {
				if node := entry["node"]; node != nil && !seen[node.Descriptor.Ref] {
					seen[node.Descriptor.Ref] = true
					arguments = append(arguments, fmt.Sprintf("(node:%q)", node.Descriptor.Ref))
				}
				if method := entry["method"]; method != nil && method.Descriptor.Key != nil && strings.HasSuffix(method.Descriptor.Key.Local, "_time_program") {
					found = append(found, *method.Descriptor.Key)
				}
			}
		}
	}
	return found
}

// No time program method of any node may write a slot that omits a time: the
// omitted time would be stored as zero.
func TestNamespaceGraphQLRefusesTimeProgramsWithoutTimes(t *testing.T) {
	h := newNamespaceHost(t)
	h.step(t, "discovery", "state")
	methods := h.timeProgramMethods(t)
	nodes := map[string]bool{}
	for _, key := range methods {
		nodes[key.Node] = true
	}
	if len(nodes) < 2 {
		t.Fatalf("time program methods %v, want those of the instance and of the controller", methods)
	}
	// written reports whether the call changed the installation, and puts the
	// former values back.
	written := func(t *testing.T, key namespaceMember, text bool, omitted string) bool {
		t.Helper()
		slot := map[string]any{"start_hour": 5, "start_minute": 30, "end_hour": 21, "end_minute": 10, "temperature_c": 21.5}
		delete(slot, omitted)
		var slots any = []any{slot}
		if text {
			encoded, err := json.Marshal(slots)
			if err != nil {
				t.Fatal(err)
			}
			slots = string(encoded)
		}
		arguments := map[string]any{"weekday": 2, "slots": slots}
		if strings.Contains(key.Local, "_zone_") {
			arguments["zone"] = 1
		}
		input, err := json.Marshal(arguments)
		if err != nil {
			t.Fatal(err)
		}
		before := h.site.snapshot()
		defer h.site.restore(before)
		// A refusal is an error of the call or a member of the native result.
		var result json.RawMessage
		h.graph(t, `mutation($key:member_key_input!,$input:String) { `+key.Namespace+`_call(key:$key,input:$input) { native error } }`, namespaceVariables(key, input), &result)
		return !reflect.DeepEqual(before, h.site.snapshot())
	}
	for _, key := range methods {
		t.Run(key.Local, func(t *testing.T) {
			// A method takes its slots either as JSON or as JSON text.
			text := written(t, key, true, "")
			if !text && !written(t, key, false, "") {
				t.Fatal("the complete program was not written")
			}
			for _, omitted := range []string{"start_hour", "start_minute", "end_hour", "end_minute"} {
				if written(t, key, text, omitted) {
					t.Errorf("a slot without %s was written", omitted)
				}
			}
		})
	}
}

// The Portal finds a method by its local name, so the driver must list every name
// that the page calls.
func TestNamespaceGraphQLListsTheMethodsOfThePortal(t *testing.T) {
	page, err := os.ReadFile(filepath.Join("..", "..", "portal", "web", "src", "app.js"))
	if err != nil {
		t.Fatal(err)
	}
	called := map[string]bool{}
	for _, match := range regexp.MustCompile(`_callNativeMethod\(\s*"([^"]+)"`).FindAllSubmatch(page, -1) {
		called[string(match[1])] = true
	}
	if len(called) != 6 {
		t.Fatalf("the page calls %v, want 6 methods", called)
	}
	members := newNamespaceHost(t).members(t)
	for local := range called {
		if _, found := members[string(heatingRef.Driver)+" method "+local]; !found {
			t.Errorf("the driver does not list %s", local)
		}
	}
}

func namespaceWithoutNulls(value any) any {
	switch value := value.(type) {
	case map[string]any:
		kept := map[string]any{}
		for name, member := range value {
			if member != nil {
				kept[name] = namespaceWithoutNulls(member)
			}
		}
		return kept
	case []any:
		kept := make([]any, len(value))
		for i, member := range value {
			kept[i] = namespaceWithoutNulls(member)
		}
		return kept
	}
	return value
}

// The query view of the driver serves the device inventory of the old field.
func TestNamespaceGraphQLServesTheDevicesRoot(t *testing.T) {
	h := newNamespaceHost(t)
	const fields = `{ address manufacturer device_id software_version hardware_version planes { name methods { name } } }`
	view := string(heatingRef.Driver) + "_view_" + string(heatingRef.Driver) + "_query"
	var result map[string]json.RawMessage
	h.graph(t, `{ devices `+fields+` `+view+`(instance:"`+string(heatingRef.Instance)+`") { devices `+fields+` } }`, nil, &result)
	var old []any
	var served struct{ Devices []any }
	if err := json.Unmarshal(result["devices"], &old); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(result[view], &served); err != nil {
		t.Fatal(err)
	}
	if len(old) == 0 || !reflect.DeepEqual(old, served.Devices) {
		t.Fatalf("old devices %v, view devices %v", old, served.Devices)
	}
}

// The second driver is served by the same handlers under its own names.
func TestNamespaceGraphQLServesASecondDriver(t *testing.T) {
	h := newNamespaceHost(t)
	members := h.members(t)
	prefix := string(namespacePeerKind)
	if got := h.call(t, members[prefix+" method echo"], []byte("hello")); string(got) != "peer:hello" {
		t.Fatalf("echo = %q", got)
	}
	var result map[string]any
	h.graph(t, `query($key:member_key_input!) {
		`+prefix+`_read(key:$key) { value { encoded } }
		`+prefix+`_view_peer_reading(instance:"peer.one") { level }
	}`, namespaceVariables(members[prefix+" attribute level"], nil), &result)
	if want := (map[string]any{
		prefix + "_read":              map[string]any{"value": map[string]any{"encoded": "Nw=="}},
		prefix + "_view_peer_reading": map[string]any{"level": 7.0},
	}); !reflect.DeepEqual(result, want) {
		t.Fatalf("read and view = %v, want %v", result, want)
	}
	for _, transport := range namespaceTransports {
		t.Run(transport, func(t *testing.T) {
			next := h.subscribe(t, transport, members[prefix+" stream ticks"])
			select {
			case h.peer.ticks <- "tick":
			case <-h.ctx.Done():
				t.Fatal("the stream did not open")
			}
			if got := next(); string(got) != "tick" {
				t.Fatalf("event = %q", got)
			}
		})
	}
}

// A client that holds the key of zone_update receives the zone documents, and
// keeps receiving them when the driver's generation is replaced.
func TestNamespaceGraphQLSubscriptionOutlivesTheGeneration(t *testing.T) {
	h := newNamespaceHost(t)
	key := h.members(t)[string(heatingRef.Driver)+" stream zone_update"]
	h.step(t, "discovery")
	clients := map[string]func() []byte{}
	for _, transport := range namespaceTransports {
		clients[transport] = h.subscribe(t, transport, key)
	}
	// events changes the zone until every client has received a temperature that
	// was set after the call: a driver opens its source some time after the
	// subscription is accepted.
	temperature := 23.25
	events := func() {
		t.Helper()
		first := temperature + 0.5
		var waiting sync.WaitGroup
		for transport, next := range clients {
			waiting.Add(1)
			go func() {
				defer waiting.Done()
				for {
					var zone struct {
						State struct {
							Temperature float64 `json:"zone_room_temperature"`
						} `json:"state"`
					}
					raw := next()
					if raw == nil {
						return // next reported the failure
					}
					if err := json.Unmarshal(raw, &zone); err != nil {
						t.Errorf("%s event %s: %v", transport, raw, err)
						return
					}
					if zone.State.Temperature >= first {
						return
					}
				}
			}()
		}
		arrived := make(chan struct{})
		go func() { waiting.Wait(); close(arrived) }()
		for {
			temperature += 0.5
			h.site.setZoneTemperature(temperature)
			h.step(t, "state")
			select {
			case <-arrived:
				return
			case <-h.ctx.Done():
				t.Fatal("no zone event arrived")
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	events()
	running, err := h.host.site.Snapshot(heatingRef)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, h.ctx, h.host.site, heatingRef, life.MethodStop, running.DesiredRevision)
	stopped := waitForGatewayHostState(t, h.ctx, h.host, heatingRef, life.ObservedStopped)
	requireRecoveryFixtureDecision(t, h.ctx, h.host.site, heatingRef, life.MethodStart, stopped.DesiredRevision)
	h.admit(t)
	if replaced, err := h.host.site.Snapshot(heatingRef); err != nil || replaced.Epoch == running.Epoch {
		t.Fatalf("the generation was not replaced: %+v (%v)", replaced, err)
	}
	h.step(t, "discovery")
	events()
}

var namespaceTransports = []string{"websocket", "sse"}

// subscribe opens the subscribe field of the key's namespace. The result returns
// the next native event, or nil after it has reported a failure.
func (h *namespaceHost) subscribe(t *testing.T, transport string, key namespaceMember) func() []byte {
	t.Helper()
	if key.Local == "" {
		t.Fatal("the stream is not listed")
	}
	server := httptest.NewServer(h.subscription)
	t.Cleanup(server.Close)
	field := key.Namespace + "_subscribe"
	payload, err := json.Marshal(map[string]any{
		"query": `subscription($key:member_key_input!) { ` + field + `(key:$key) { native } }`, "variables": namespaceVariables(key, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	native := func(raw []byte) []byte {
		var result struct {
			Data   map[string]struct{ Native []byte }
			Errors []json.RawMessage
		}
		if err := json.Unmarshal(raw, &result); err != nil || len(result.Errors) != 0 {
			t.Errorf("%s event %s: %v", transport, raw, err)
			return nil
		}
		return result.Data[field].Native
	}
	if transport == "websocket" {
		dialer := websocket.Dialer{Subprotocols: []string{"graphql-transport-ws"}}
		conn, response, err := dialer.DialContext(h.ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		t.Cleanup(func() { _ = conn.Close() })
		type message struct {
			ID      string          `json:"id,omitempty"`
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload,omitempty"`
		}
		for _, sent := range []message{{Type: "connection_init"}, {ID: "one", Type: "subscribe", Payload: payload}} {
			if err := conn.WriteJSON(sent); err != nil {
				t.Fatal(err)
			}
		}
		return func() []byte {
			for {
				var received message
				if err := conn.ReadJSON(&received); err != nil {
					t.Errorf("websocket: %v", err)
					return nil
				}
				switch received.Type {
				case "next":
					return native(received.Payload)
				case "error", "complete":
					t.Errorf("the subscription ended: %+v", received)
					return nil
				}
			}
		}
	}
	ctx, cancel := context.WithCancel(h.ctx)
	t.Cleanup(cancel)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "text/event-stream")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	lines := bufio.NewScanner(response.Body)
	lines.Buffer(nil, 1<<20)
	return func() []byte {
		for lines.Scan() {
			if data, ok := strings.CutPrefix(lines.Text(), "data:"); ok && strings.Contains(data, field) {
				return native([]byte(data))
			}
		}
		t.Errorf("the event stream ended: %v", lines.Err())
		return nil
	}
}
