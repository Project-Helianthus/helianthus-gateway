package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	rootpkg "github.com/Project-Helianthus/helianthus-gateway"
)

// The replay compares what the registered managed factory answers through the
// gateway's own MCP request with the published operand of one case. The operand
// is copied verbatim into the fixture. The expected side is never derived from
// a run, and nothing missing from the real response is filled in.

type managedReplayRead struct {
	Offset uint16   `json:"offset"`
	Count  uint16   `json:"count"`
	Words  []uint16 `json:"words,omitempty"`
}

type managedReplayFixture struct {
	Case      string `json:"case"`
	Row       string `json:"row"`
	Assertion string `json:"assertion"`
	Operand   struct {
		Repository string `json:"repository"`
		Path       string `json:"path"`
		Note       string `json:"note"`
	} `json:"operand"`
	ComparisonInput struct {
		Repository string `json:"repository"`
		Path       string `json:"path"`
	} `json:"comparison_input"`
	DeclaredInstance struct {
		Kind      string         `json:"kind"`
		Instance  string         `json:"instance"`
		Transport map[string]any `json:"transport"`
		Options   map[string]any `json:"options"`
	} `json:"declared_instance"`
	Method                  string              `json:"method"`
	OptionalDiagnosticReads []managedReplayRead `json:"optional_diagnostic_reads"`
	Donor                   struct {
		SourceKey struct {
			Calls      [][2]uint16         `json:"calls"`
			ReplyWords map[string][]uint16 `json:"reply_words"`
			Tool       string              `json:"tool"`
			Unit       byte                `json:"unit"`
		} `json:"source_key"`
		Fields map[string]json.RawMessage `json:"fields"`
		Status int                        `json:"status"`
	} `json:"donor"`
	FieldMap       map[string]string `json:"field_map"`
	DeclaredAbsent []struct {
		Expected string   `json:"expected"`
		Probes   []string `json:"probes"`
	} `json:"declared_absent"`
	ApprovedAdditionPrefixes   []string `json:"approved_addition_prefixes"`
	UnrecordedAdditionPrefixes []string `json:"unrecorded_addition_prefixes"`
	ComparatorSample           struct {
		Note  string          `json:"note"`
		Value json.RawMessage `json:"value"`
	} `json:"comparator_sample"`
}

func loadManagedReplayFixture(t testing.TB) *managedReplayFixture {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "managed_session_replay.json"))
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var fixture managedReplayFixture
	if err := decoder.Decode(&fixture); err != nil {
		t.Fatal(err)
	}
	return &fixture
}

func (f *managedReplayFixture) expected(t testing.TB) any {
	t.Helper()
	raw, ok := f.Donor.Fields["mcp.data"]
	if !ok {
		t.Fatal("the operand has no mcp.data field")
	}
	return decodeManagedJSON(t, raw)
}

func decodeManagedJSON(t testing.TB, raw []byte) any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

// baseReads are the four fixed reads of the operand, in order.
func (f *managedReplayFixture) baseReads() []managedReplayRead {
	reads := make([]managedReplayRead, 0, len(f.Donor.SourceKey.Calls))
	for _, call := range f.Donor.SourceKey.Calls {
		reads = append(reads, managedReplayRead{Offset: call[0], Count: call[1], Words: f.Donor.SourceKey.ReplyWords[strconv.Itoa(int(call[0]))]})
	}
	return reads
}

// Frame construction. The CRC is pinned against two published frames in the
// consistency test, so the peer and the driver do not share one derivation.

func managedRTUCRC(frame []byte) uint16 {
	crc := uint16(0xFFFF)
	for _, b := range frame {
		crc ^= uint16(b)
		for i := 0; i < 8; i++ {
			if crc&1 != 0 {
				crc = crc>>1 ^ 0xA001
			} else {
				crc >>= 1
			}
		}
	}
	return crc
}

func managedRTUSeal(frame []byte) []byte {
	return binary.LittleEndian.AppendUint16(frame, managedRTUCRC(frame))
}

func managedRTURequest(unit byte, read managedReplayRead) []byte {
	frame := []byte{unit, 0x03}
	frame = binary.BigEndian.AppendUint16(frame, read.Offset)
	frame = binary.BigEndian.AppendUint16(frame, read.Count)
	return managedRTUSeal(frame)
}

func managedRTUReply(unit byte, words []uint16) []byte {
	frame := []byte{unit, 0x03, byte(len(words) * 2)}
	for _, word := range words {
		frame = binary.BigEndian.AppendUint16(frame, word)
	}
	return managedRTUSeal(frame)
}

// The peer. It answers one scripted request at a time, compares the received
// frame byte for byte, and counts every function code it sees.

type managedReplayExchange struct {
	label    string
	optional bool
	request  []byte
	reply    []byte
}

type managedReplayWire struct {
	mu         sync.Mutex
	frames     [][]byte
	violations []string
	served     chan struct{}
}

func newManagedReplayWire() *managedReplayWire {
	return &managedReplayWire{served: make(chan struct{})}
}

func (w *managedReplayWire) violate(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.violations = append(w.violations, fmt.Sprintf(format, args...))
}

func (w *managedReplayWire) record(frame []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.frames = append(w.frames, bytes.Clone(frame))
}

func (w *managedReplayWire) snapshot() ([][]byte, []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.frames), slices.Clone(w.violations)
}

// writeFunctions counts requests whose function is one that changes a device.
func (w *managedReplayWire) writeFunctions() int {
	frames, _ := w.snapshot()
	count := 0
	for _, frame := range frames {
		if len(frame) > 1 {
			switch frame[1] {
			case 0x05, 0x06, 0x0F, 0x10, 0x16, 0x17, 0x2B, 0x08, 0x11:
				count++
			}
		}
	}
	return count
}

type managedReplayPeer interface {
	io.Reader
	io.Writer
	SetReadDeadline(time.Time) error
}

func managedReplayTimeout(err error) bool {
	var network net.Error
	return errors.Is(err, syscall.EAGAIN) || errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &network) && network.Timeout())
}

var errManagedReplayStopped = errors.New("the replay peer was stopped")

func readManagedReplayFrame(peer managedReplayPeer, size int, stop <-chan struct{}, wait time.Duration) ([]byte, error) {
	frame := make([]byte, 0, size)
	buffer := make([]byte, size)
	limit := time.Now().Add(wait)
	for len(frame) < size {
		select {
		case <-stop:
			return frame, errManagedReplayStopped
		default:
		}
		if time.Now().After(limit) {
			return frame, os.ErrDeadlineExceeded
		}
		_ = peer.SetReadDeadline(time.Now().Add(25 * time.Millisecond))
		n, err := peer.Read(buffer[:size-len(frame)])
		frame = append(frame, buffer[:n]...)
		if err != nil && !managedReplayTimeout(err) {
			return frame, err
		}
	}
	return frame, nil
}

func serveManagedReplay(peer managedReplayPeer, script []managedReplayExchange, wire *managedReplayWire, stop <-chan struct{}) {
	for i, exchange := range script {
		frame, err := readManagedReplayFrame(peer, len(exchange.request), stop, 90*time.Second)
		if len(frame) != 0 {
			wire.record(frame)
		}
		if err != nil {
			if !errors.Is(err, errManagedReplayStopped) {
				wire.violate("exchange %d (%s): no complete request: %v (received %x)", i, exchange.label, err, frame)
			}
			return
		}
		if !bytes.Equal(frame, exchange.request) {
			wire.violate("exchange %d (%s): received %x, want %x", i, exchange.label, frame, exchange.request)
			return
		}
		if _, err := peer.Write(exchange.reply); err != nil {
			wire.violate("exchange %d (%s): reply failed: %v", i, exchange.label, err)
			return
		}
	}
	close(wire.served)
	buffer := make([]byte, 256)
	for {
		select {
		case <-stop:
			return
		default:
		}
		_ = peer.SetReadDeadline(time.Now().Add(25 * time.Millisecond))
		n, err := peer.Read(buffer)
		wire.lateTraffic(buffer[:n])
		if err != nil && !managedReplayTimeout(err) {
			return
		}
	}
}

// lateTraffic records bytes that arrive after the script as one chunk, so that
// the function code of a queued request is counted, and flags them.
func (w *managedReplayWire) lateTraffic(chunk []byte) {
	if len(chunk) == 0 {
		return
	}
	w.record(chunk)
	w.violate("traffic after the script: %x", chunk)
}

// settleManagedReplay waits for the peer to read to the end of the stream. A
// closed link reports its end only after every byte the instance queued, so a
// request queued after the last scripted reply is read before the peer stops.
func settleManagedReplay(finished <-chan struct{}, wait time.Duration) bool {
	select {
	case <-finished:
		return true
	case <-time.After(wait):
		return false
	}
}

// drainManagedReplay reads what is still queued for the peer after it stopped
// and records it as late traffic.
func drainManagedReplay(peer managedReplayPeer, wire *managedReplayWire) {
	buffer := make([]byte, 256)
	for {
		_ = peer.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		n, err := peer.Read(buffer)
		wire.lateTraffic(buffer[:n])
		if err != nil {
			return
		}
	}
}

// managedReplayStartupSOCWord is the state-of-charge word the peer serves in
// every observation but the last. The instance's start performs the first
// observation and the MCP request the last one, so a response that returned the
// start's observation instead of reading again would carry this word and not
// the operand's.
const (
	managedReplayStartupSOCRead = 13
	managedReplayStartupSOCWord = 8
	managedReplayStartupSOCSeen = 60
)

// startupBaseReads are the base reads of an observation that is not the last.
// They equal the operand's reads except for one state-of-charge word.
func (f *managedReplayFixture) startupBaseReads() []managedReplayRead {
	reads := f.baseReads()
	for i := range reads {
		if reads[i].Offset == managedReplayStartupSOCRead && len(reads[i].Words) > managedReplayStartupSOCWord {
			reads[i].Words = slices.Clone(reads[i].Words)
			reads[i].Words[managedReplayStartupSOCWord] = managedReplayStartupSOCSeen
		}
	}
	return reads
}

// managedReplayScript is the sequence the real instance performs for each
// observation: the four base reads, then the three optional diagnostic reads.
// The last observation serves the operand's words; the earlier ones serve a
// different state-of-charge word.
func (f *managedReplayFixture) script(observations int) []managedReplayExchange {
	unit := f.Donor.SourceKey.Unit
	var script []managedReplayExchange
	for n := 0; n < observations; n++ {
		reads := f.baseReads()
		if n != observations-1 {
			reads = f.startupBaseReads()
		}
		for _, read := range reads {
			script = append(script, managedReplayExchange{
				label:   fmt.Sprintf("observation %d base %d/%d", n+1, read.Offset, read.Count),
				request: managedRTURequest(unit, read), reply: managedRTUReply(unit, read.Words),
			})
		}
		for _, read := range f.OptionalDiagnosticReads {
			script = append(script, managedReplayExchange{
				label:    fmt.Sprintf("observation %d optional diagnostic %d/%d", n+1, read.Offset, read.Count),
				optional: true,
				request:  managedRTURequest(unit, read), reply: managedRTUReply(unit, read.Words),
			})
		}
	}
	return script
}

// Comparison. Paths read "A.B[2].C". Arrays of objects are expanded by index;
// arrays of scalars stay whole.

type managedLeaf struct {
	path  string
	value any
}

func flattenManaged(prefix string, value any, out *[]managedLeaf) {
	switch v := value.(type) {
	case map[string]any:
		if len(v) != 0 {
			keys := make([]string, 0, len(v))
			for key := range v {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				path := key
				if prefix != "" {
					path = prefix + "." + key
				}
				flattenManaged(path, v[key], out)
			}
			return
		}
	case []any:
		objects := len(v) != 0
		for _, element := range v {
			if _, ok := element.(map[string]any); !ok {
				objects = false
			}
		}
		if objects {
			for i, element := range v {
				flattenManaged(prefix+"["+strconv.Itoa(i)+"]", element, out)
			}
			return
		}
	}
	*out = append(*out, managedLeaf{path: prefix, value: value})
}

func managedValuesEqual(a, b any) bool {
	switch x := a.(type) {
	case json.Number:
		y, ok := b.(json.Number)
		if !ok {
			return false
		}
		if x == y {
			return true
		}
		fx, errX := strconv.ParseFloat(string(x), 64)
		fy, errY := strconv.ParseFloat(string(y), 64)
		return errX == nil && errY == nil && fx == fy
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !managedValuesEqual(x[i], y[i]) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(a, b)
}

func managedHasPrefix(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+".") || strings.HasPrefix(path, prefix+"[")
}

type managedReplayField struct {
	Path         string
	ObservedPath string
	Expected     any
	Observed     any
	Present      bool
	Equal        bool
}

type managedReplayReport struct {
	Fields              []managedReplayField
	Mismatched          []string
	UndeclaredAbsent    []string
	ClosedGaps          []string
	DeclaredAbsent      []string
	ApprovedAdditions   map[string]int
	UnrecordedAdditions map[string]int
	UnexpectedAdditions []string
}

// failures lists everything that must stop the replay. Declared absences and
// recorded addition classes are reported, not failures.
func (r managedReplayReport) failures() []string {
	var out []string
	for _, group := range []struct {
		name  string
		paths []string
	}{
		{"value differs from the operand", r.Mismatched},
		{"operand field missing from the real response", r.UndeclaredAbsent},
		{"declared absence now has a counterpart in the real response", r.ClosedGaps},
		{"response member with no record", r.UnexpectedAdditions},
	} {
		for _, path := range group.paths {
			out = append(out, group.name+": "+path)
		}
	}
	return out
}

func compareManagedReplay(fixture *managedReplayFixture, expected, actual any) (managedReplayReport, error) {
	var expectedLeaves, actualLeaves []managedLeaf
	flattenManaged("", expected, &expectedLeaves)
	flattenManaged("", actual, &actualLeaves)
	observed := make(map[string]any, len(actualLeaves))
	for _, leaf := range actualLeaves {
		observed[leaf.path] = leaf.value
	}
	known := make(map[string]bool, len(expectedLeaves))
	for _, leaf := range expectedLeaves {
		known[leaf.path] = true
	}
	for path := range fixture.FieldMap {
		if !known[path] {
			return managedReplayReport{}, fmt.Errorf("the field map names %q, which the operand does not carry", path)
		}
	}
	absent := make(map[string][]string, len(fixture.DeclaredAbsent))
	for _, entry := range fixture.DeclaredAbsent {
		if !known[entry.Expected] {
			return managedReplayReport{}, fmt.Errorf("the declared absence names %q, which the operand does not carry", entry.Expected)
		}
		if _, mapped := fixture.FieldMap[entry.Expected]; mapped {
			return managedReplayReport{}, fmt.Errorf("%q is both mapped and declared absent", entry.Expected)
		}
		absent[entry.Expected] = entry.Probes
	}
	report := managedReplayReport{ApprovedAdditions: map[string]int{}, UnrecordedAdditions: map[string]int{}}
	consumed := map[string]bool{}
	for _, leaf := range expectedLeaves {
		field := managedReplayField{Path: leaf.path, Expected: leaf.value}
		if target, mapped := fixture.FieldMap[leaf.path]; mapped {
			field.ObservedPath = target
			value, present := observed[target]
			field.Observed, field.Present = value, present
			if !present {
				report.UndeclaredAbsent = append(report.UndeclaredAbsent, leaf.path)
			} else {
				consumed[target] = true
				field.Equal = managedValuesEqual(leaf.value, value)
				if !field.Equal {
					report.Mismatched = append(report.Mismatched, leaf.path)
				}
			}
		} else if probes, declared := absent[leaf.path]; declared {
			closed := false
			for _, probe := range probes {
				for _, candidate := range actualLeaves {
					closed = closed || managedHasPrefix(candidate.path, probe)
				}
			}
			if closed {
				report.ClosedGaps = append(report.ClosedGaps, leaf.path)
			} else {
				report.DeclaredAbsent = append(report.DeclaredAbsent, leaf.path)
			}
		} else {
			return managedReplayReport{}, fmt.Errorf("the operand field %q is neither mapped nor declared absent", leaf.path)
		}
		report.Fields = append(report.Fields, field)
	}
	for _, leaf := range actualLeaves {
		if consumed[leaf.path] {
			continue
		}
		recorded := false
		for _, group := range []struct {
			prefixes []string
			counts   map[string]int
		}{{fixture.ApprovedAdditionPrefixes, report.ApprovedAdditions}, {fixture.UnrecordedAdditionPrefixes, report.UnrecordedAdditions}} {
			for _, prefix := range group.prefixes {
				if managedHasPrefix(leaf.path, prefix) {
					group.counts[prefix]++
					recorded = true
				}
			}
		}
		if !recorded {
			report.UnexpectedAdditions = append(report.UnexpectedAdditions, leaf.path)
		}
	}
	return report, nil
}

// managedReplayHarnessFields are the manifest fields the replay observes
// outside the response: the reads and the unit seen on the wire, and the write
// count. The root status of the operand is the exit code of the execution, so
// it is reported at the harness boundary and no field here stands for it. It is
// not the "status" object of mcp.data, which the comparison covers.
func managedReplayHarnessFields(fixture *managedReplayFixture, frames [][]byte, calls [][2]uint16, writes int) []managedReplayField {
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
		{Path: "source_key.tool", Expected: fixture.Donor.SourceKey.Tool, Observed: "driver_method_call:" + fixture.Method, Present: true, Equal: false},
	}
}

// The consistency test needs no device. It checks the fixture against itself
// and against two published frames.
func TestManagedSessionReplayFixtureIsConsistent(t *testing.T) {
	fixture := loadManagedReplayFixture(t)
	if fixture.Case != "bb04-"+fixture.Row || fixture.Donor.Status != 0 {
		t.Fatalf("unexpected case %q status %d", fixture.Case, fixture.Donor.Status)
	}
	if fixture.Donor.SourceKey.Unit != 7 {
		t.Fatalf("unit = %d, want 7", fixture.Donor.SourceKey.Unit)
	}
	wantCalls := [][2]uint16{{1, 7}, {13, 29}, {256, 12}, {269, 2}}
	if !slices.Equal(fixture.Donor.SourceKey.Calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", fixture.Donor.SourceKey.Calls, wantCalls)
	}
	for _, read := range fixture.baseReads() {
		if len(read.Words) != int(read.Count) {
			t.Fatalf("read %d/%d has %d reply words", read.Offset, read.Count, len(read.Words))
		}
	}
	for _, read := range fixture.OptionalDiagnosticReads {
		if len(read.Words) != int(read.Count) {
			t.Fatalf("diagnostic read %d/%d has %d reply words", read.Offset, read.Count, len(read.Words))
		}
	}
	// Published frames: the first base request and the last base reply.
	if got := managedRTURequest(7, managedReplayRead{Offset: 1, Count: 7}); !bytes.Equal(got, []byte{0x07, 0x03, 0x00, 0x01, 0x00, 0x07, 0x55, 0xae}) {
		t.Fatalf("request frame = % x", got)
	}
	if got := managedRTUReply(7, fixture.baseReads()[3].Words); !bytes.Equal(got, []byte{0x07, 0x03, 0x04, 0x00, 0x00, 0x00, 0x00, 0x9c, 0x33}) {
		t.Fatalf("reply frame = % x", got)
	}
	// Every operand field is mapped or declared absent.
	expected := fixture.expected(t)
	if _, err := compareManagedReplay(fixture, expected, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	// The operand's own native observation carries the words the peer serves.
	var leaves []managedLeaf
	flattenManaged("", expected, &leaves)
	words := map[string]any{}
	for _, leaf := range leaves {
		words[leaf.path] = leaf.value
	}
	for i, read := range fixture.baseReads() {
		got, ok := words[fmt.Sprintf("native_observation.slices[%d].words", i)].([]any)
		if !ok || len(got) != len(read.Words) {
			t.Fatalf("operand slice %d does not carry the served words", i)
		}
		for j, word := range read.Words {
			if !managedValuesEqual(got[j], json.Number(strconv.Itoa(int(word)))) {
				t.Fatalf("operand slice %d word %d differs from the served word", i, j)
			}
		}
	}
	// The donor wrapper required its two revision tuples to agree.
	for _, member := range []string{"cumulative_revision", "family", "file_revision", "header_version"} {
		top, nested := words["revision."+member], words["native_observation.revision."+member]
		if top == nil || !managedValuesEqual(top, nested) {
			t.Fatalf("the operand's revision tuples disagree on %s: %v and %v", member, top, nested)
		}
	}
	if number, ok := words["native_observation.unit_id"].(json.Number); !ok || number != "7" {
		t.Fatalf("operand unit = %v", words["native_observation.unit_id"])
	}
}

// sample returns a fresh copy of the recorded driver-shaped status. It feeds the
// comparison self-checks only.
func (f *managedReplayFixture) sample(t testing.TB) any {
	t.Helper()
	return decodeManagedJSON(t, f.ComparatorSample.Value)
}

// This test shows that the comparison finds the differences the replay must
// not hide. Its actual side is the recorded driver-shaped status of the
// fixture, not the gateway response, so it establishes no parity.
func TestManagedSessionReplayDetectsDifferences(t *testing.T) {
	fixture := loadManagedReplayFixture(t)
	expected := fixture.expected(t)
	actual := fixture.sample(t)
	baseline, err := compareManagedReplay(fixture, expected, actual)
	if err != nil {
		t.Fatal(err)
	}
	if failures := baseline.failures(); len(failures) != 0 {
		t.Fatalf("baseline differs: %v", failures)
	}
	if len(baseline.DeclaredAbsent) != 3 || len(baseline.Fields) != 39 || len(baseline.UnexpectedAdditions) != 0 {
		t.Fatalf("baseline: %d fields, absent %v, unexpected %v", len(baseline.Fields), baseline.DeclaredAbsent, baseline.UnexpectedAdditions)
	}
	for _, prefix := range fixture.ApprovedAdditionPrefixes {
		if baseline.ApprovedAdditions[prefix] == 0 && !strings.HasSuffix(prefix, "RawBits") {
			t.Fatalf("no leaf of the recorded class %s", prefix)
		}
	}

	t.Run("changed reply word", func(t *testing.T) {
		changed := fixture.sample(t)
		root := changed.(map[string]any)
		root["Slices"].([]any)[1].(map[string]any)["Words"].([]any)[8] = json.Number("76")
		root["Status"].(map[string]any)["SOCPercent"] = json.Number("76")
		report, err := compareManagedReplay(fixture, expected, changed)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"native_observation.slices[1].words", "status.soc_percent"}
		if !slices.Equal(report.Mismatched, want) || len(report.failures()) != 2 {
			t.Fatalf("a changed reply word was not detected exactly: %v", report.Mismatched)
		}
	})
	t.Run("changed expected word", func(t *testing.T) {
		raw, err := json.Marshal(expected)
		if err != nil {
			t.Fatal(err)
		}
		altered := decodeManagedJSON(t, raw)
		altered.(map[string]any)["telemetry"].(map[string]any)["pack_voltage_volts"] = json.Number("53")
		report, err := compareManagedReplay(fixture, altered, actual)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Mismatched, []string{"telemetry.pack_voltage_volts"}) {
			t.Fatalf("mismatches = %v", report.Mismatched)
		}
	})
	t.Run("revision tuples are both compared with the response", func(t *testing.T) {
		revision := func(t *testing.T, edit func(root map[string]any)) managedReplayReport {
			t.Helper()
			raw, err := json.Marshal(expected)
			if err != nil {
				t.Fatal(err)
			}
			altered := decodeManagedJSON(t, raw)
			edit(altered.(map[string]any))
			report, err := compareManagedReplay(fixture, altered, actual)
			if err != nil {
				t.Fatal(err)
			}
			return report
		}
		// The literal shape difference stays visible: the two operand tuples
		// map onto the one response tuple.
		for _, path := range []string{"revision.family", "native_observation.revision.family"} {
			if fixture.FieldMap[path] != "Status.Revision.Family" {
				t.Fatalf("%s maps to %q", path, fixture.FieldMap[path])
			}
		}
		absent := slices.Clone(baseline.DeclaredAbsent)
		slices.Sort(absent)
		if got := absent; !slices.Equal(got, []string{"native_observation.unit_id", "profile", "qualified"}) {
			t.Fatalf("declared absences = %v", got)
		}
		equal := 0
		for _, field := range baseline.Fields {
			if strings.HasSuffix(field.Path, "revision.family") && field.Present && field.Equal {
				equal++
			}
		}
		if equal != 2 {
			t.Fatalf("%d revision family leaves compared equal, want 2", equal)
		}
		if report := revision(t, func(root map[string]any) {
			root["native_observation"].(map[string]any)["revision"].(map[string]any)["family"] = "altered"
		}); !slices.Equal(report.Mismatched, []string{"native_observation.revision.family"}) {
			t.Fatalf("a changed nested tuple was not detected exactly: %v", report.Mismatched)
		}
		if report := revision(t, func(root map[string]any) {
			root["revision"].(map[string]any)["file_revision"] = "altered"
		}); !slices.Equal(report.Mismatched, []string{"revision.file_revision"}) {
			t.Fatalf("a changed top-level tuple was not detected exactly: %v", report.Mismatched)
		}
		// A response without its tuple is not filled from the optional
		// diagnostic tuple: both operand tuples are reported absent.
		damaged := fixture.sample(t)
		root := damaged.(map[string]any)
		delete(root["Status"].(map[string]any), "Revision")
		if _, ok := root["Diagnostic"].(map[string]any)["Typed"].(map[string]any)["Revision"]; !ok {
			t.Fatal("the sample carries no diagnostic revision tuple to test against")
		}
		report, err := compareManagedReplay(fixture, expected, damaged)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{
			"native_observation.revision.cumulative_revision", "native_observation.revision.family",
			"native_observation.revision.file_revision", "native_observation.revision.header_version",
			"revision.cumulative_revision", "revision.family", "revision.file_revision", "revision.header_version",
		}
		got := slices.Clone(report.UndeclaredAbsent)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("a missing response tuple reported absent %v", got)
		}
		// A changed response member differs from both operand tuples.
		changed := fixture.sample(t)
		changed.(map[string]any)["Status"].(map[string]any)["Revision"].(map[string]any)["Family"] = "altered"
		report, err = compareManagedReplay(fixture, expected, changed)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Mismatched, []string{"native_observation.revision.family", "revision.family"}) {
			t.Fatalf("a changed response member differs from %v", report.Mismatched)
		}
	})
	t.Run("missing output field", func(t *testing.T) {
		damaged := fixture.sample(t)
		delete(damaged.(map[string]any)["Status"].(map[string]any), "SOCPercent")
		report, err := compareManagedReplay(fixture, expected, damaged)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.UndeclaredAbsent, []string{"status.soc_percent"}) || len(report.failures()) != 1 {
			t.Fatalf("absent = %v, failures = %v", report.UndeclaredAbsent, report.failures())
		}
	})
	t.Run("missing slice", func(t *testing.T) {
		damaged := fixture.sample(t)
		root := damaged.(map[string]any)
		root["Slices"] = root["Slices"].([]any)[:3]
		report, err := compareManagedReplay(fixture, expected, damaged)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.UndeclaredAbsent, []string{"native_observation.slices[3].offset", "native_observation.slices[3].words"}) {
			t.Fatalf("absent = %v", report.UndeclaredAbsent)
		}
	})
	t.Run("declared absence gains a counterpart", func(t *testing.T) {
		grown := fixture.sample(t)
		grown.(map[string]any)["Profile"] = "synthetic"
		report, err := compareManagedReplay(fixture, expected, grown)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.ClosedGaps, []string{"profile"}) {
			t.Fatalf("closed gaps = %v", report.ClosedGaps)
		}
	})
	t.Run("diagnostic member with no record", func(t *testing.T) {
		for name, edit := range map[string]func(root map[string]any){
			"Diagnostic.Outbound": func(root map[string]any) { root["Diagnostic"].(map[string]any)["Outbound"] = true },
			"Diagnostic.Typed.Outbound": func(root map[string]any) {
				root["Diagnostic"].(map[string]any)["Typed"].(map[string]any)["Outbound"] = true
			},
			"Diagnostic.Windows[0].Outbound": func(root map[string]any) {
				root["Diagnostic"].(map[string]any)["Windows"].([]any)[0].(map[string]any)["Outbound"] = true
			},
			"Diagnostic.Typed.Revision.Outbound": func(root map[string]any) {
				root["Diagnostic"].(map[string]any)["Typed"].(map[string]any)["Revision"].(map[string]any)["Outbound"] = true
			},
		} {
			grown := fixture.sample(t)
			edit(grown.(map[string]any))
			report, err := compareManagedReplay(fixture, expected, grown)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(report.UnexpectedAdditions, []string{name}) || len(report.failures()) != 1 {
				t.Errorf("%s: unexpected = %v, failures = %v", name, report.UnexpectedAdditions, report.failures())
			}
		}
	})
	t.Run("member with no record", func(t *testing.T) {
		grown := fixture.sample(t)
		grown.(map[string]any)["Status"].(map[string]any)["Outbound"] = true
		report, err := compareManagedReplay(fixture, expected, grown)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.UnexpectedAdditions, []string{"Status.Outbound"}) {
			t.Fatalf("unexpected = %v", report.UnexpectedAdditions)
		}
	})
}

// The start's observation must differ from the request's observation in one
// word, and the request's observation must carry the operand's words exactly.
func TestManagedSessionReplayStartupObservationDiffers(t *testing.T) {
	fixture := loadManagedReplayFixture(t)
	script := fixture.script(2)
	per := len(fixture.baseReads()) + len(fixture.OptionalDiagnosticReads)
	if len(script) != 2*per {
		t.Fatalf("script has %d exchanges, want %d", len(script), 2*per)
	}
	start, request := script[:per], script[per:]
	differing := 0
	for i := range start {
		if !bytes.Equal(start[i].request, request[i].request) {
			t.Fatalf("exchange %d requests differ between the observations", i)
		}
		if !bytes.Equal(start[i].reply, request[i].reply) {
			differing++
		}
	}
	if differing != 1 {
		t.Fatalf("%d replies differ between the start and the request, want exactly 1", differing)
	}
	want := fixture.baseReads()
	for i, read := range want {
		if !bytes.Equal(request[i].reply, managedRTUReply(fixture.Donor.SourceKey.Unit, read.Words)) {
			t.Fatalf("the request's base reply %d is not the operand's", i)
		}
	}
	// The one differing word is the one the operand reports as the state of charge.
	expected := fixture.expected(t)
	var leaves []managedLeaf
	flattenManaged("", expected, &leaves)
	for _, leaf := range leaves {
		if leaf.path == "native_observation.slices[1].words" {
			words := leaf.value.([]any)
			if !managedValuesEqual(words[managedReplayStartupSOCWord], json.Number(strconv.Itoa(int(want[1].Words[managedReplayStartupSOCWord])))) ||
				managedValuesEqual(words[managedReplayStartupSOCWord], json.Number(strconv.Itoa(managedReplayStartupSOCSeen))) {
				t.Fatalf("the replaced word is not a different state-of-charge word")
			}
		}
	}
	// A response that returned the start's observation is a mismatch.
	cached := fixture.sample(t)
	root := cached.(map[string]any)
	root["Slices"].([]any)[1].(map[string]any)["Words"].([]any)[managedReplayStartupSOCWord] = json.Number(strconv.Itoa(managedReplayStartupSOCSeen))
	root["Status"].(map[string]any)["SOCPercent"] = json.Number(strconv.Itoa(managedReplayStartupSOCSeen))
	report, err := compareManagedReplay(fixture, expected, cached)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(report.Mismatched, []string{"native_observation.slices[1].words", "status.soc_percent"}) {
		t.Fatalf("the start's observation was not detected: %v", report.Mismatched)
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
	fields := managedReplayHarnessFields(fixture, requests(7, 7, 7), calls, 0)
	if unit, _ := find(fields, "native.unit"); !unit.Present || !unit.Equal || unit.Observed != byte(7) {
		t.Fatalf("unit 7 on the wire reported %+v", unit)
	}
	if _, found := find(fields, "native.status"); found {
		t.Fatal("the harness fields carry a native.status, which no response member or wire frame measures")
	}
	for name, frames := range map[string][][]byte{"other unit": requests(7, 8), "single other unit": requests(8)} {
		fields := managedReplayHarnessFields(fixture, frames, calls, 0)
		if unit, _ := find(fields, "native.unit"); !unit.Present || unit.Equal {
			t.Fatalf("%s reported %+v", name, unit)
		}
	}
	if unit, _ := find(managedReplayHarnessFields(fixture, nil, calls, 0), "native.unit"); unit.Present || unit.Equal || unit.Observed != nil {
		t.Fatalf("no request reported %+v", unit)
	}
	if write, _ := find(managedReplayHarnessFields(fixture, requests(7), calls, 1), "native.write_count"); write.Equal {
		t.Fatalf("a write was reported equal: %+v", write)
	}
}

// A request that the instance queued after the last scripted reply must be
// read, recorded and counted before the replay ends.
func TestManagedSessionReplayLateRequestIsRecorded(t *testing.T) {
	fixture := loadManagedReplayFixture(t)
	script := fixture.script(1)[:1]
	write := managedRTUSeal([]byte{7, 0x06, 0x00, 0x70, 0x00, 0x01})
	run := func(t *testing.T, endOfStream bool) *managedReplayWire {
		t.Helper()
		link := &managedReplayQueue{}
		wire := newManagedReplayWire()
		stop := make(chan struct{})
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			serveManagedReplay(link, script, wire, stop)
		}()
		link.push(script[0].request)
		select {
		case <-wire.served:
		case <-time.After(5 * time.Second):
			t.Fatal("the peer did not finish the script")
		}
		if endOfStream {
			// The write is queued after the last reply and the link is closed at once.
			link.push(write)
			link.close()
			if !settleManagedReplay(finished, 5*time.Second) {
				t.Fatal("the peer did not read to the end of the stream")
			}
			return wire
		}
		// The peer stopped before the write was queued: the drain finds it.
		if settleManagedReplay(finished, 300*time.Millisecond) {
			t.Fatal("the peer ended without an end of stream")
		}
		close(stop)
		<-finished
		link.push(write)
		drainManagedReplay(link, wire)
		return wire
	}
	for name, endOfStream := range map[string]bool{"closed link": true, "open link": false} {
		t.Run(name, func(t *testing.T) {
			wire := run(t, endOfStream)
			frames, violations := wire.snapshot()
			if len(frames) != 2 || wire.writeFunctions() != 1 || len(violations) != 1 {
				t.Fatalf("frames %d writes %d violations %v", len(frames), wire.writeFunctions(), violations)
			}
		})
	}
}

// managedReplayQueue is an in-memory peer whose reads return what was queued,
// then the end of the stream once closed, and a timeout while open.
type managedReplayQueue struct {
	mu     sync.Mutex
	in     []byte
	out    []byte
	closed bool
}

func (q *managedReplayQueue) push(data []byte) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.in = append(q.in, data...)
}

func (q *managedReplayQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
}

func (q *managedReplayQueue) Read(buffer []byte) (int, error) {
	q.mu.Lock()
	n := copy(buffer, q.in)
	q.in = q.in[n:]
	closed := q.closed
	q.mu.Unlock()
	switch {
	case n != 0:
		return n, nil
	case closed:
		return 0, io.EOF
	}
	time.Sleep(5 * time.Millisecond)
	return 0, os.ErrDeadlineExceeded
}

func (q *managedReplayQueue) Write(data []byte) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.out = append(q.out, data...)
	return len(data), nil
}

func (q *managedReplayQueue) SetReadDeadline(time.Time) error { return nil }

// This test drives the peer over an in-memory link. It shows that an altered
// request or a write function is recorded and that the write count sees it.
func TestManagedSessionReplayPeerRecordsWritesAndAlteredRequests(t *testing.T) {
	fixture := loadManagedReplayFixture(t)
	script := fixture.script(1)
	if len(script) != 7 || script[3].optional || !script[4].optional {
		t.Fatalf("script has %d exchanges", len(script))
	}
	run := func(t *testing.T, send func(link net.Conn, wire *managedReplayWire)) *managedReplayWire {
		t.Helper()
		driverSide, peerSide := net.Pipe()
		defer func() { _ = driverSide.Close() }()
		wire := newManagedReplayWire()
		stop := make(chan struct{})
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			serveManagedReplay(peerSide, script, wire, stop)
		}()
		send(driverSide, wire)
		close(stop)
		<-finished
		_ = peerSide.Close()
		return wire
	}
	t.Run("exact requests", func(t *testing.T) {
		wire := run(t, func(link net.Conn, wire *managedReplayWire) {
			for _, exchange := range script {
				if _, err := link.Write(exchange.request); err != nil {
					t.Error(err)
					return
				}
				reply := make([]byte, len(exchange.reply))
				if _, err := io.ReadFull(link, reply); err != nil || !bytes.Equal(reply, exchange.reply) {
					t.Errorf("reply for %s: %v %x", exchange.label, err, reply)
					return
				}
			}
			select {
			case <-wire.served:
			case <-time.After(5 * time.Second):
				t.Error("the peer did not finish the script")
			}
		})
		if frames, violations := wire.snapshot(); len(frames) != 7 || len(violations) != 0 || wire.writeFunctions() != 0 {
			t.Fatalf("frames %d violations %v writes %d", len(frames), violations, wire.writeFunctions())
		}
	})
	t.Run("write function", func(t *testing.T) {
		write := managedRTUSeal([]byte{7, 0x06, 0x00, 0x70, 0x00, 0x01})
		wire := run(t, func(link net.Conn, _ *managedReplayWire) { _, _ = link.Write(write) })
		if _, violations := wire.snapshot(); len(violations) == 0 || wire.writeFunctions() != 1 {
			t.Fatalf("violations %v writes %d", violations, wire.writeFunctions())
		}
	})
	t.Run("wrong unit", func(t *testing.T) {
		wrong := managedRTURequest(8, fixture.baseReads()[0])
		wire := run(t, func(link net.Conn, _ *managedReplayWire) { _, _ = link.Write(wrong) })
		if _, violations := wire.snapshot(); len(violations) != 1 || wire.writeFunctions() != 0 {
			t.Fatalf("violations %v", violations)
		}
	})
	t.Run("wrong offset", func(t *testing.T) {
		wrong := managedRTURequest(7, managedReplayRead{Offset: 2, Count: 7})
		wire := run(t, func(link net.Conn, _ *managedReplayWire) { _, _ = link.Write(wrong) })
		if _, violations := wire.snapshot(); len(violations) != 1 || wire.writeFunctions() != 0 {
			t.Fatalf("violations %v", violations)
		}
	})
	t.Run("wrong read function", func(t *testing.T) {
		wrong := managedRTUSeal([]byte{7, 0x04, 0x00, 0x01, 0x00, 0x07})
		wire := run(t, func(link net.Conn, _ *managedReplayWire) { _, _ = link.Write(wrong) })
		if _, violations := wire.snapshot(); len(violations) != 1 || wire.writeFunctions() != 0 {
			t.Fatalf("violations %v", violations)
		}
	})
	t.Run("wrong count", func(t *testing.T) {
		wrong := managedRTURequest(7, managedReplayRead{Offset: 1, Count: 8})
		wire := run(t, func(link net.Conn, _ *managedReplayWire) { _, _ = link.Write(wrong) })
		if _, violations := wire.snapshot(); len(violations) != 1 {
			t.Fatalf("violations %v", violations)
		}
	})
}

// managedReplayTerminal is one pseudo terminal. The instance opens path; the
// peer side answers the scripted frames. The ioctl numbers below are the
// generic Linux ones, so the replay runs only on the architectures that use
// them.
type managedReplayTerminal struct {
	peer *os.File
	path string
}

func openManagedReplayTerminal(t *testing.T) managedReplayTerminal {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skipf("the registered factory opens its serial endpoint through the Linux opener; %s has none, so nothing here ran", runtime.GOOS)
	}
	switch runtime.GOARCH {
	case "amd64", "386", "arm", "arm64", "riscv64", "loong64", "s390x":
	default:
		t.Skipf("the pseudo terminal ioctl numbers are not pinned for %s, so nothing here ran", runtime.GOARCH)
	}
	const setLock, getNumber = 0x40045431, 0x80045430
	fd, err := syscall.Open("/dev/ptmx", syscall.O_RDWR|syscall.O_NOCTTY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open the pseudo terminal multiplexer: %v", err)
	}
	peer := os.NewFile(uintptr(fd), "replay-terminal")
	t.Cleanup(func() { _ = peer.Close() })
	var unlock int32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), setLock, uintptr(unsafe.Pointer(&unlock))); errno != 0 {
		t.Fatalf("unlock the pseudo terminal: %v", errno)
	}
	var number uint32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), getNumber, uintptr(unsafe.Pointer(&number))); errno != 0 {
		t.Fatalf("number the pseudo terminal: %v", errno)
	}
	return managedReplayTerminal{peer: peer, path: "/dev/pts/" + strconv.FormatUint(uint64(number), 10)}
}

// The replay. The instance is declared through the host-instances flag
// parser, planned and constructed by the factory the gateway registers, and
// started by the gateway's own host. Its serial endpoint is a pseudo terminal
// whose peer answers the scripted frames. The only read of the result is the
// gateway's MCP request.

type managedReplaySurface struct {
	t   *testing.T
	mux http.Handler
}

func (s managedReplaySurface) call(name string, args any) (json.RawMessage, bool) {
	s.t.Helper()
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": name, "arguments": args}})
	if err != nil {
		s.t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	s.mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		s.t.Fatalf("tools/call %s status %d: %s", name, response.Code, response.Body.String())
	}
	var decoded struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &decoded); err != nil {
		s.t.Fatalf("tools/call %s: %v", name, err)
	}
	if decoded.Error != nil {
		s.t.Fatalf("tools/call %s: %s", name, decoded.Error.Message)
	}
	if len(decoded.Result.Content) == 0 {
		s.t.Fatalf("tools/call %s has no content", name)
	}
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal([]byte(decoded.Result.Content[0].Text), &envelope); err != nil {
		s.t.Fatalf("tools/call %s envelope: %v", name, err)
	}
	return envelope.Data, decoded.Result.IsError
}

type managedReplayMemberKey struct {
	Namespace string `json:"namespace"`
	Instance  string `json:"instance"`
	Node      string `json:"node"`
	Local     string `json:"local"`
}

// list reads every member the instance publishes directly under one node.
func (s managedReplaySurface) list(namespace, instance, node string) ([]managedReplayMember, bool) {
	s.t.Helper()
	args := map[string]any{"namespace": namespace, "instance": instance, "node": node, "page_size": 100}
	var members []managedReplayMember
	for {
		data, failed := s.call("driver_members_list", args)
		if failed {
			return nil, false
		}
		var page struct {
			Cut     string                `json:"cut"`
			Members []managedReplayMember `json:"members"`
			Next    string                `json:"next"`
		}
		if err := json.Unmarshal(data, &page); err != nil {
			s.t.Fatalf("members: %v %s", err, data)
		}
		members = append(members, page.Members...)
		if page.Next == "" {
			return members, true
		}
		args["cut"], args["page_token"] = page.Cut, page.Next
	}
}

type managedReplayMember struct {
	Key  *managedReplayMemberKey `json:"key"`
	Kind string                  `json:"kind"`
	Node string                  `json:"node"`
}

// find waits for the instance to publish its method and returns its key. It
// walks the nodes below the installation root; it assumes no node identity.
func (s managedReplaySurface) find(kind, instance, local string, wait time.Duration) (managedReplayMemberKey, bool) {
	s.t.Helper()
	deadline := time.Now().Add(wait)
	for {
		data, _ := s.call("driver_namespaces_list", map[string]any{})
		var roster struct {
			Root       string `json:"root"`
			Namespaces []struct {
				Owner     string   `json:"owner"`
				Namespace string   `json:"namespace"`
				Instances []string `json:"instances"`
			} `json:"namespaces"`
		}
		if err := json.Unmarshal(data, &roster); err != nil {
			s.t.Fatalf("namespaces: %v %s", err, data)
		}
		for _, entry := range roster.Namespaces {
			if entry.Owner != kind || !slices.Contains(entry.Instances, instance) {
				continue
			}
			queue, seen := []string{roster.Root}, map[string]bool{roster.Root: true}
			for len(queue) != 0 && len(seen) <= 64 {
				node := queue[0]
				queue = queue[1:]
				members, ok := s.list(entry.Namespace, instance, node)
				if !ok {
					continue
				}
				for _, member := range members {
					switch {
					case member.Kind == "method" && member.Key != nil && member.Key.Local == local:
						return *member.Key, true
					case member.Kind == "node" && member.Node != "" && !seen[member.Node]:
						seen[member.Node] = true
						queue = append(queue, member.Node)
					}
				}
			}
		}
		if time.Now().After(deadline) {
			return managedReplayMemberKey{}, false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func newManagedReplaySurface(t *testing.T, opened *gatewayHost) managedReplaySurface {
	t.Helper()
	bindGatewayComposedSurfaces(opened, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	gateway, builder, hub := composedSurfaceHTTPParts()
	query, snapshot, subscription, server, err := newHTTPControlPlaneSemanticHandlers(gateway, builder, hub, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	cfg := rootpkg.DefaultConfig()
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), cfg.DumpOutputDir,
		nil, query, snapshot, subscription, server, http.NotFoundHandler())
	return managedReplaySurface{t: t, mux: mux}
}

// managedReplayLines prints the comparison in the form the manifest tool reads.
func managedReplayLines(t *testing.T, fixture *managedReplayFixture, report managedReplayReport, extra []managedReplayField) {
	t.Helper()
	input, err := json.Marshal(fixture.Donor.SourceKey)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("MANIFEST_RESULT case=%s row=%s assertion=%s", fixture.Case, fixture.Row, fixture.Assertion)
	t.Logf("MANIFEST_INPUT raw=%s", input)
	emit := func(field managedReplayField, name string) {
		observed := field.Observed
		if observed == nil {
			observed = json.RawMessage("null")
		}
		payload, err := json.Marshal(map[string]any{"field": name, "expected": field.Expected, "observed": observed, "present": field.Present})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("MANIFEST_FIELD %s", payload)
	}
	for _, field := range report.Fields {
		emit(field, "mcp.data."+field.Path)
	}
	for _, field := range extra {
		emit(field, field.Path)
	}
}

func TestManagedSessionReplay(t *testing.T) {
	fixture := loadManagedReplayFixture(t)
	pair := openManagedReplayTerminal(t)

	transport := map[string]any{"serial_path": pair.path}
	for key, value := range fixture.DeclaredInstance.Transport {
		transport[key] = value
	}
	declaration, err := json.Marshal([]map[string]any{{
		"kind": fixture.DeclaredInstance.Kind, "instance": fixture.DeclaredInstance.Instance,
		"transport": transport, "options": fixture.DeclaredInstance.Options,
	}})
	if err != nil {
		t.Fatal(err)
	}
	declared, err := parseHostInstances(string(declaration))
	if err != nil {
		t.Fatal(err)
	}
	instances, refused := configuredHostInstances(declared, nil)
	if len(refused) != 0 || len(instances) != 1 {
		t.Fatalf("the registered factories refused the declared instance: %d planned, refused %v", len(instances), refused)
	}

	// One observation at start and one for the MCP request.
	const observations = 2
	script := fixture.script(observations)
	wire := newManagedReplayWire()
	stop := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		serveManagedReplay(pair.peer, script, wire, stop)
	}()
	stopped := false
	stopPeer := func() {
		if !stopped {
			stopped = true
			close(stop)
			<-finished
		}
	}
	t.Cleanup(stopPeer)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	opened, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime_state.json"), instances, gatewayDriverFactories()...)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	closeHost := func() {
		if !closed {
			closed = true
			if err := opened.Close(context.Background()); err != nil {
				t.Errorf("host close: %v", err)
			}
		}
	}
	t.Cleanup(closeHost)
	if err := opened.Start(ctx); err != nil {
		t.Fatalf("host start: %v", err)
	}
	surface := newManagedReplaySurface(t, opened)
	key, found := surface.find(fixture.DeclaredInstance.Kind, fixture.DeclaredInstance.Instance, fixture.Method, 90*time.Second)
	if !found {
		_, violations := wire.snapshot()
		t.Fatalf("the instance published no %s method through the MCP surface; peer violations: %v", fixture.Method, violations)
	}

	data, failed := surface.call("driver_method_call", map[string]any{"key": key, "input": []byte("{}")})
	var outcome struct {
		Native []byte `json:"native"`
		Error  string `json:"error"`
	}
	if err := json.Unmarshal(data, &outcome); err != nil {
		t.Fatalf("method outcome: %v %s", err, data)
	}
	if failed || outcome.Error != "" || len(outcome.Native) == 0 {
		t.Fatalf("the method call returned no observation: error=%q native=%d bytes", outcome.Error, len(outcome.Native))
	}
	select {
	case <-wire.served:
	case <-time.After(30 * time.Second):
		_, violations := wire.snapshot()
		t.Fatalf("the peer did not serve the whole script; violations: %v", violations)
	}
	closeHost()
	// The peer reads to the end of the closed link before it stops, and what is
	// still queued after that is read too, so a request queued after the last
	// scripted reply is recorded and counted.
	settleManagedReplay(finished, 10*time.Second)
	stopPeer()
	drainManagedReplay(pair.peer, wire)

	frames, violations := wire.snapshot()
	for _, violation := range violations {
		t.Errorf("wire: %s", violation)
	}
	perObservation := len(fixture.Donor.SourceKey.Calls) + len(fixture.OptionalDiagnosticReads)
	if len(frames) != observations*perObservation {
		t.Fatalf("the peer received %d request frames, want %d", len(frames), observations*perObservation)
	}
	decode := func(frame []byte) [3]uint16 {
		return [3]uint16{uint16(frame[0]), binary.BigEndian.Uint16(frame[2:4]), binary.BigEndian.Uint16(frame[4:6])}
	}
	var observedCalls [][2]uint16
	var optional []managedReplayRead
	last := frames[(observations-1)*perObservation:]
	for i, frame := range last {
		fields := decode(frame)
		if fields[0] != uint16(fixture.Donor.SourceKey.Unit) || frame[1] != 0x03 {
			t.Errorf("request %d: unit %d function %#x", i, fields[0], frame[1])
		}
		if i < len(fixture.Donor.SourceKey.Calls) {
			observedCalls = append(observedCalls, [2]uint16{fields[1], fields[2]})
		} else {
			optional = append(optional, managedReplayRead{Offset: fields[1], Count: fields[2]})
		}
	}
	if !slices.Equal(observedCalls, fixture.Donor.SourceKey.Calls) {
		t.Errorf("base reads = %v, want %v", observedCalls, fixture.Donor.SourceKey.Calls)
	}
	for i, read := range fixture.OptionalDiagnosticReads {
		if i >= len(optional) || optional[i].Offset != read.Offset || optional[i].Count != read.Count {
			t.Errorf("optional diagnostic reads = %+v, want %+v", optional, fixture.OptionalDiagnosticReads)
			break
		}
	}
	writes := wire.writeFunctions()
	if writes != 0 {
		t.Errorf("write functions seen: %d", writes)
	}

	report, err := compareManagedReplay(fixture, fixture.expected(t), decodeManagedJSON(t, outcome.Native))
	if err != nil {
		t.Fatal(err)
	}
	extra := managedReplayHarnessFields(fixture, frames, observedCalls, writes)
	managedReplayLines(t, fixture, report, extra)
	t.Logf("REPLAY_OPTIONAL_DIAGNOSTIC_READS count=%d reads=%+v (not part of the operand's four calls)", len(optional), optional)
	equal := 0
	for _, field := range report.Fields {
		if field.Equal {
			equal++
		}
	}
	t.Logf("REPLAY_DIFFERENCE source_key.tool: operand %q, observed driver_method_call:%s; no applicable record for this case", fixture.Donor.SourceKey.Tool, fixture.Method)
	for _, path := range report.DeclaredAbsent {
		t.Logf("REPLAY_DIFFERENCE %s: present in the operand, absent from the real response; no applicable record for this case", path)
	}
	for _, prefix := range fixture.UnrecordedAdditionPrefixes {
		if count := report.UnrecordedAdditions[prefix]; count != 0 {
			t.Logf("REPLAY_DIFFERENCE %s: %d response leaves absent from the operand; no applicable record for this case", prefix, count)
		}
	}
	for _, prefix := range fixture.ApprovedAdditionPrefixes {
		if count := report.ApprovedAdditions[prefix]; count != 0 {
			t.Logf("REPLAY_ADDITION %s: %d leaves of the class #1805 names (named conditions, unknown bits, raw words)", prefix, count)
		}
	}
	// The operand's two revision tuples sit at different JSON paths and are both
	// compared against the one tuple the response carries.
	for _, field := range report.Fields {
		if strings.Contains(field.Path, "revision.") {
			t.Logf("REPLAY_FIELD_PATH mcp.data.%s observed at %s present=%t equal=%t", field.Path, field.ObservedPath, field.Present, field.Equal)
		}
	}
	verdict := "pass"
	if t.Failed() || writes != 0 || len(report.failures()) != 0 {
		verdict = "fail"
	}
	t.Logf("REPLAY_HARNESS_STATUS operand_status=%d reported_by=exit code of this test process (the manifest harness boundary); mcp.data.status is a compared object and not this value; outcome=%s", fixture.Donor.Status, verdict)
	t.Logf("REPLAY_OUTCOME case=%s compared=%d equal=%d mismatched=%d absent=%d closed_gaps=%d unexpected=%d base_reads=%d optional_diagnostic_reads=%d write_count=%d outcome=%s",
		fixture.Case, len(report.Fields), equal, len(report.Mismatched), len(report.DeclaredAbsent)+len(report.UndeclaredAbsent),
		len(report.ClosedGaps), len(report.UnexpectedAdditions), len(observedCalls), len(optional), writes, verdict)
	for _, failure := range report.failures() {
		t.Errorf("%s", failure)
	}
}
