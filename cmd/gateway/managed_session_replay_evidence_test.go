package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
)

// Session events share the wire lock so peer activity and sampled lifecycle
// checkpoints can be correlated in order without timestamps or raw errors.
func (w *managedReplayWire) note(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.session = append(w.session, fmt.Sprintf(format, args...))
}

func (w *managedReplayWire) sessionJSON(t *testing.T) []byte {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	raw, err := json.Marshal(w.session)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func managedReplayErrorKind(err error) string {
	switch {
	case err == nil:
		return "none"
	case errors.Is(err, syscall.EIO):
		return "EIO"
	case errors.Is(err, io.EOF):
		return "EOF"
	case errors.Is(err, os.ErrClosed), errors.Is(err, io.ErrClosedPipe):
		return "closed"
	case errors.Is(err, errManagedReplayStopped):
		return "stopped"
	case managedReplayTimeout(err):
		return "timeout"
	default:
		return "other"
	}
}

// Use the driver's published failure detail where it distinguishes a reply
// failure from rejection of an observation. Keep unrecognized text out.
func managedReplayFailureKind(cause string) string {
	if strings.HasPrefix(cause, "the answer of the device is not a valid ") && strings.HasSuffix(cause, " reply") {
		return "invalid_reply"
	}
	switch cause {
	case "":
		return "none"
	case "the device did not answer in time":
		return "no_answer"
	case "the answer is not that of the expected device":
		return "unexpected_device"
	case "the device closed the connection", "the serial connection was closed or lost":
		return "transport_closed"
	case "the request could not be sent to the device":
		return "send_failed"
	default:
		return "other"
	}
}

func TestManagedSessionReplayEvidenceClassifiesFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause string
		kind  string
	}{
		{"invalid reply", "the answer of the device is not a valid synthetic reply", "invalid_reply"},
		{"missing prefix", "unrecognized synthetic reply", "other"},
		{"missing suffix", "the answer of the device is not a valid synthetic observation", "other"},
		{"rejected observation", "the answer is not that of the expected device", "unexpected_device"},
		{"closed transport", "the serial connection was closed or lost", "transport_closed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := managedReplayFailureKind(tc.cause); got != tc.kind {
				t.Errorf("failure kind = %q, want %q", got, tc.kind)
			}
		})
	}
}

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

type managedReplayInterruptedPeer struct {
	managedReplayQueue
	err error
}

func (p *managedReplayInterruptedPeer) Read(buffer []byte) (int, error) {
	n, err := p.managedReplayQueue.Read(buffer)
	if errors.Is(err, io.EOF) {
		return n, p.err
	}
	return n, err
}

func TestManagedSessionReplayEvidenceReportsInterruptedRequest(t *testing.T) {
	script := loadManagedReplayFixture(t).script(2)
	for _, tc := range []struct {
		name    string
		partial int
		later   int
		err     error
		kind    string
	}{
		{"between exchanges", 0, 0, syscall.EIO, "EIO"},
		{"inside request", 3, 1, io.EOF, "EOF"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := &managedReplayInterruptedPeer{err: &os.PathError{Op: "read", Path: "synthetic-peer", Err: tc.err}}
			peer.push(script[0].request)
			peer.push(script[1].request[:tc.partial])
			peer.close()
			wire := newManagedReplayWire()
			serveManagedReplay(peer, script, wire, make(chan struct{}))
			select {
			case <-wire.served:
				t.Fatal("an interrupted exchange completed the script")
			default:
			}
			_, violations := wire.snapshot()
			if len(violations) != 1 || !strings.Contains(violations[0], "no complete request") {
				t.Fatalf("interrupted request violations = %v", violations)
			}
			peer.push(script[tc.later].request)
			drainManagedReplay(peer, wire)
			frames, violations := wire.snapshot()
			last := 1
			if tc.partial > 0 {
				if len(frames) < 2 || !bytes.Equal(frames[1], script[1].request[:tc.partial]) {
					t.Fatalf("partial request missing from traffic: %x", frames)
				}
				last++
			}
			if len(violations) != 2 || len(frames) != last+1 || !bytes.Equal(frames[last], script[tc.later].request) {
				t.Fatalf("drained traffic = %x, violations = %v", frames, violations)
			}
			want := []string{
				"request exchange=0 observation=1 bytes=8 matched=true",
				fmt.Sprintf("reply exchange=0 observation=1 bytes=%d error=none", len(script[0].reply)),
				fmt.Sprintf("request_error exchange=1 observation=1 bytes=%d error=%s", tc.partial, tc.kind),
				fmt.Sprintf("drain_request traffic_index=%d bytes=8", last),
				"drain_end error=" + tc.kind,
			}
			raw := wire.sessionJSON(t)
			var events []string
			if err := json.Unmarshal(raw, &events); err != nil || !slices.Equal(events, want) {
				t.Fatalf("session events = %s, want %v (decode error: %v)", raw, want, err)
			}
		})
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
