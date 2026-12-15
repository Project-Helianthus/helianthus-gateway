package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"testing"
)

type managedReplayMethod struct {
	Tool   string `json:"tool"`
	Method string `json:"method"`
}

func managedReplayMethodFromRequest(t *testing.T, body []byte) managedReplayMethod {
	t.Helper()
	var request struct {
		Params struct {
			Name      string `json:"name"`
			Arguments struct {
				Key struct {
					Local string `json:"local"`
				} `json:"key"`
			} `json:"arguments"`
		} `json:"params"`
	}
	if err := json.Unmarshal(body, &request); err != nil {
		t.Fatal(err)
	}
	return managedReplayMethod{Tool: request.Params.Name, Method: request.Params.Arguments.Key.Local}
}

func (m managedReplayMethod) sourceTool() string {
	return m.Tool + ":" + m.Method
}

func (s managedReplaySurface) callNative(tool string, key managedReplayMemberKey) json.RawMessage {
	s.t.Helper()
	data, failed := s.call(tool, map[string]any{"key": key, "input": []byte("{}")})
	var outcome struct {
		Native []byte `json:"native"`
		Error  string `json:"error"`
	}
	if err := json.Unmarshal(data, &outcome); err != nil {
		s.t.Fatalf("method outcome: %v %s", err, data)
	}
	if failed || outcome.Error != "" || len(outcome.Native) == 0 {
		s.t.Fatalf("the method call returned no observation: error=%q native=%d bytes", outcome.Error, len(outcome.Native))
	}
	return outcome.Native
}

type managedReplayTraffic struct {
	request  []byte
	reply    []byte
	round    int
	optional bool
}

type managedReplayObservedExchange struct {
	Observation  int      `json:"observation,omitempty"`
	Window       string   `json:"window"`
	Unit         *byte    `json:"unit,omitempty"`
	Function     *byte    `json:"function,omitempty"`
	Offset       *uint16  `json:"offset,omitempty"`
	Count        *uint16  `json:"count,omitempty"`
	ReplyWords   []uint16 `json:"reply_words"`
	Write        bool     `json:"write"`
	RequestFrame string   `json:"request_frame"`
	ReplyFrame   string   `json:"reply_frame,omitempty"`
}

func managedReplayIsWrite(frame []byte) bool {
	if len(frame) < 2 {
		return false
	}
	switch frame[1] {
	case 0x05, 0x06, 0x0F, 0x10, 0x16, 0x17, 0x2B, 0x08, 0x11:
		return true
	default:
		return false
	}
}

func (traffic managedReplayTraffic) observed() managedReplayObservedExchange {
	frame, reply := traffic.request, traffic.reply
	exchange := managedReplayObservedExchange{
		Observation: traffic.round, Window: "unclassified", Write: managedReplayIsWrite(frame),
		RequestFrame: hex.EncodeToString(frame), ReplyFrame: hex.EncodeToString(reply),
	}
	if len(frame) > 0 {
		exchange.Unit = &frame[0]
	}
	if len(frame) > 1 {
		exchange.Function = &frame[1]
	}
	if len(frame) == 8 && frame[1] == 0x03 {
		offset, count := binary.BigEndian.Uint16(frame[2:4]), binary.BigEndian.Uint16(frame[4:6])
		exchange.Offset, exchange.Count = &offset, &count
	}
	if traffic.round != 0 {
		exchange.Window = "base"
		if traffic.optional {
			exchange.Window = "optional_diagnostic"
		}
	}
	if len(reply) >= 5 && reply[1] == 0x03 && len(reply) == 5+int(reply[2]) && reply[2]%2 == 0 {
		exchange.ReplyWords = make([]uint16, 0, int(reply[2])/2)
		for i := 3; i < len(reply)-2; i += 2 {
			exchange.ReplyWords = append(exchange.ReplyWords, binary.BigEndian.Uint16(reply[i:i+2]))
		}
	}
	return exchange
}

// The JSON form of REPLAY_FIELD_PATH contains the submitted MCP tool and local
// method, ordered peer exchanges, and the complete native response object.
// Observation numbers are one-based (startup, then MCP). The window labels
// describe where a matched request ran in the synthetic session. The hex frames
// contain the bytes read and the bytes written by the peer. Unclassified traffic
// retains those bytes even if no complete read or reply can be decoded.
// native_response keeps the original JSON paths, arrays, numbers and nulls.
// If the session stops before the native call or response, its value is null.
// MANIFEST_INPUT and the existing per-field comparison records remain separate.
type managedReplayEvidence struct {
	Request        *managedReplayMethod            `json:"request"`
	Exchanges      []managedReplayObservedExchange `json:"exchanges"`
	NativeResponse json.RawMessage                 `json:"native_response"`
}

func managedReplayEvidenceJSON(t *testing.T, method managedReplayMethod, wire *managedReplayWire, native json.RawMessage) []byte {
	t.Helper()
	wire.mu.Lock()
	traffic := slices.Clone(wire.traffic)
	wire.mu.Unlock()
	record := managedReplayEvidence{
		NativeResponse: native, Exchanges: make([]managedReplayObservedExchange, 0, len(traffic)),
	}
	if method.Tool != "" {
		record.Request = &method
	}
	for _, exchange := range traffic {
		record.Exchanges = append(record.Exchanges, exchange.observed())
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestManagedSessionReplayEvidenceCapturesTraffic(t *testing.T) {
	fixture := loadManagedReplayFixture(t)
	script := fixture.script(2)
	// Change what the peer receives and sends while keeping the donor intact.
	script[7].request = managedRTURequest(8, managedReplayRead{Offset: 2, Count: 2})
	script[7].reply = managedRTUReply(8, []uint16{0, 76})
	link := &managedReplayQueue{}
	for _, step := range script {
		link.push(step.request)
	}
	write := managedRTUSeal([]byte{7, 0x06, 0, 0x70, 0, 1})
	link.push(write)
	link.close()
	wire := newManagedReplayWire()
	serveManagedReplay(link, script, wire, make(chan struct{}))
	raw := managedReplayEvidenceJSON(t, managedReplayMethod{}, wire, nil)
	var record managedReplayEvidence
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatal(err)
	}
	if record.Request != nil || string(record.NativeResponse) != "null" {
		t.Fatalf("a peer-only run reported an MCP call or response: %s", raw)
	}
	if len(record.Exchanges) != 15 {
		t.Fatalf("observed %d exchanges, want 14 reads and a write", len(record.Exchanges))
	}
	checkRead := func(i, round int, window string, unit byte, offset, count uint16, words []uint16) {
		t.Helper()
		function := byte(0x03)
		want := managedReplayObservedExchange{
			Observation: round, Window: window, Unit: &unit, Function: &function, Offset: &offset, Count: &count,
			ReplyWords: words, RequestFrame: hex.EncodeToString(script[i].request), ReplyFrame: hex.EncodeToString(script[i].reply),
		}
		if got := record.Exchanges[i]; !reflect.DeepEqual(got, want) {
			t.Fatalf("exchange %d = %+v, want %+v", i, got, want)
		}
	}
	checkRead(0, 1, "base", 7, 1, 7, fixture.baseReads()[0].Words)
	checkRead(7, 2, "base", 8, 2, 2, []uint16{0, 76})
	checkRead(4, 1, "optional_diagnostic", 7, fixture.OptionalDiagnosticReads[0].Offset,
		fixture.OptionalDiagnosticReads[0].Count, fixture.OptionalDiagnosticReads[0].Words)
	if start, call := record.Exchanges[1].ReplyWords[8], record.Exchanges[8].ReplyWords[8]; start != 60 || call != 75 {
		t.Fatalf("startup and MCP reply words = %d and %d, want 60 and 75", start, call)
	}
	unit, function := byte(7), byte(0x06)
	wantWrite := managedReplayObservedExchange{
		Window: "unclassified", Unit: &unit, Function: &function, Write: true, RequestFrame: hex.EncodeToString(write),
	}
	if got := record.Exchanges[14]; !reflect.DeepEqual(got, wantWrite) || wire.writeFunctions() != 1 {
		t.Fatalf("late write = %+v, count %d", got, wire.writeFunctions())
	}
}

func TestManagedSessionReplayEvidenceCapturesMethodAndNativeJSON(t *testing.T) {
	const base = `{"Status":{"StatusWords":{"Conditions":[{"Set":false,"Bit":0},null]}}}`
	const extended = `{"Status":{"StatusWords":{"Conditions":[{"Set":false,"Bit":0,"New":23},null]}}}`
	const presentNull = `{"Status":{"StatusWords":{"Conditions":[{"Set":false,"Bit":0,"New":null},null]}}}`
	for _, test := range []struct {
		name   string
		tool   string
		method string
		native string
	}{
		{"baseline with absent member", "driver_method_call", "observe-storage", base},
		{"changed tool and added value", "synthetic_other_tool", "observe-storage", extended},
		{"changed method and present null", "driver_method_call", "observe-other", presentNull},
	} {
		t.Run(test.name, func(t *testing.T) {
			var method managedReplayMethod
			surface := managedReplaySurface{t: t, observed: &method, mux: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				envelope, err := json.Marshal(map[string]any{"data": map[string]any{"native": []byte(test.native)}})
				if err != nil {
					t.Fatal(err)
				}
				if err := json.NewEncoder(w).Encode(map[string]any{
					"result": map[string]any{"content": []map[string]string{{"text": string(envelope)}}},
				}); err != nil {
					t.Fatal(err)
				}
			})}
			native := surface.callNative(test.tool, managedReplayMemberKey{
				Namespace: "synthetic-namespace", Instance: "synthetic-instance", Node: "synthetic-node", Local: test.method,
			})
			got := managedReplayEvidenceJSON(t, method, newManagedReplayWire(), native)
			want := `{"request":{"tool":"` + test.tool + `","method":"` + test.method +
				`"},"exchanges":[],"native_response":` + test.native + `}`
			if !bytes.Equal(got, []byte(want)) {
				t.Fatalf("evidence = %s, want %s", got, want)
			}
		})
	}
}

// managedReplayHarnessFields are the manifest fields the replay observes
// outside the response: the reads and the unit seen on the wire, and the write
// count. The root status of the operand is the exit code of the execution, so
// it is reported at the harness boundary and no field here stands for it. It is
// not the "status" object of mcp.data, which the comparison covers.
func managedReplayHarnessFields(fixture *managedReplayFixture, frames [][]byte, calls [][2]uint16, writes int, method managedReplayMethod) []managedReplayField {
	var units []byte
	for _, frame := range frames {
		if len(frame) != 0 && !slices.Contains(units, frame[0]) {
			units = append(units, frame[0])
		}
	}
	unit := managedReplayField{Path: "native.unit", Expected: fixture.Donor.SourceKey.Unit, Present: len(units) != 0}
	switch len(units) {
	case 0:
	case 1:
		unit.Observed = units[0]
		unit.Equal = units[0] == fixture.Donor.SourceKey.Unit
	default:
		unit.Observed = units
	}
	return []managedReplayField{
		{Path: "native.calls", Expected: fixture.Donor.SourceKey.Calls, Observed: calls, Present: true, Equal: slices.Equal(calls, fixture.Donor.SourceKey.Calls)},
		unit,
		{Path: "native.read_count", Expected: len(fixture.Donor.SourceKey.Calls), Observed: len(calls), Present: true, Equal: len(calls) == len(fixture.Donor.SourceKey.Calls)},
		{Path: "native.write_count", Expected: 0, Observed: writes, Present: true, Equal: writes == 0},
		{Path: "source_key.tool", Expected: fixture.Donor.SourceKey.Tool, Observed: method.sourceTool(), Present: method.Tool != "", Equal: method.sourceTool() == fixture.Donor.SourceKey.Tool},
	}
}

// The unit of the manifest line comes from the requests the peer received, and
// the operand's root status is not a response field.
func TestManagedSessionReplayHarnessFieldsReadTheWire(t *testing.T) {
	fixture := loadManagedReplayFixture(t)
	calls := fixture.Donor.SourceKey.Calls
	find := func(fields []managedReplayField, path string) (managedReplayField, bool) {
		for _, field := range fields {
			if field.Path == path {
				return field, true
			}
		}
		return managedReplayField{}, false
	}
	requests := func(units ...byte) [][]byte {
		var frames [][]byte
		for _, unit := range units {
			frames = append(frames, managedRTURequest(unit, fixture.baseReads()[0]))
		}
		return frames
	}
	fields := managedReplayHarnessFields(fixture, requests(7, 7, 7), calls, 0, managedReplayMethod{})
	if unit, _ := find(fields, "native.unit"); !unit.Present || !unit.Equal || unit.Observed != byte(7) {
		t.Fatalf("unit 7 on the wire reported %+v", unit)
	}
	if _, found := find(fields, "native.status"); found {
		t.Fatal("the harness fields carry a native.status, which no response member or wire frame measures")
	}
	for name, frames := range map[string][][]byte{"other unit": requests(7, 8), "single other unit": requests(8)} {
		fields := managedReplayHarnessFields(fixture, frames, calls, 0, managedReplayMethod{})
		if unit, _ := find(fields, "native.unit"); !unit.Present || unit.Equal {
			t.Fatalf("%s reported %+v", name, unit)
		}
	}
	if unit, _ := find(managedReplayHarnessFields(fixture, nil, calls, 0, managedReplayMethod{}), "native.unit"); unit.Present || unit.Equal || unit.Observed != nil {
		t.Fatalf("no request reported %+v", unit)
	}
	if write, _ := find(managedReplayHarnessFields(fixture, requests(7), calls, 1, managedReplayMethod{}), "native.write_count"); write.Equal {
		t.Fatalf("a write was reported equal: %+v", write)
	}
}
