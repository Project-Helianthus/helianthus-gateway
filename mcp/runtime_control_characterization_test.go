package mcp

// G5 PR 1a.1 characterization baseline (issue #1147).
//
// Pins the CURRENT MCP payload that the G5 lifecycle work will touch:
// helianthus_runtime_status_get (daemon and adapter status). All inputs are
// synthetic and fixed. Each golden entry records, next to the
// envelope, the later production change that may legitimately alter it
// ("changes_when"); a later G5 PR that changes an envelope must update the
// golden and explain the difference in its PR body.
//
// Golden: testdata/runtime_control_characterization.json. Regenerate after a
// reviewed intentional change with either
//
//	go test ./mcp -run Characterization -count=1 -update-characterization
//	UPDATE=1 go test ./mcp -run Characterization -count=1
//
// Determinism: meta.data_timestamp is stamped from the wall clock by
// production code; the test asserts it is RFC 3339 and replaces it with a
// placeholder. meta.data_hash is never stored: the test recomputes SHA-256
// over the exact serialized data bytes, asserts equality, and stores a
// placeholder, so the golden carries no literal digest.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
)

var updateRuntimeControlCharacterization = flag.Bool("update-characterization", false, "rewrite testdata/runtime_control_characterization.json")

const runtimeControlCharacterizationGolden = "runtime_control_characterization.json"

type ctlStatusProvider struct {
	daemon  ServiceStatus
	adapter ServiceStatus
}

func (provider ctlStatusProvider) DaemonStatus() ServiceStatus  { return provider.daemon }
func (provider ctlStatusProvider) AdapterStatus() ServiceStatus { return provider.adapter }

type ctlCase struct {
	name        string
	changesWhen string
	tool        string
	args        string
	configure   func(*Server)
}

func ctlCases() []ctlCase {
	pre := ctlStatusProvider{
		daemon:  ServiceStatus{Status: "running", FirmwareVersion: "0.0.0-char", InitiatorAddress: "auto"},
		adapter: ServiceStatus{Status: "unknown"},
	}
	admitted := ctlStatusProvider{
		daemon:  ServiceStatus{Status: "running", FirmwareVersion: "0.0.0-char", UpdatesAvailable: true, InitiatorAddress: "0x1A"},
		adapter: ServiceStatus{Status: "running", FirmwareVersion: "char-adapter-1"},
	}
	// G5 shell integration (issue #1222): the production status provider
	// gates adapter status on current native admission. With eBUS STOPPED
	// (or not yet admitted) the retained firmware stays visible unchanged,
	// the adapter is not reported running, the admitted initiator is
	// withdrawn and daemon status still describes the process.
	stoppedRetained := ctlStatusProvider{
		daemon:  ServiceStatus{Status: "running", FirmwareVersion: "0.0.0-char", InitiatorAddress: "auto"},
		adapter: ServiceStatus{Status: "stopped", FirmwareVersion: "char-adapter-1"},
	}
	unavailableRetained := ctlStatusProvider{
		daemon:  ServiceStatus{Status: "running", FirmwareVersion: "0.0.0-char", InitiatorAddress: "auto"},
		adapter: ServiceStatus{Status: "unavailable", FirmwareVersion: "char-adapter-1"},
	}
	degradedTask := ctlStatusProvider{
		daemon:  ServiceStatus{Status: "running", FirmwareVersion: "0.0.0-char", InitiatorAddress: "0x1A"},
		adapter: ServiceStatus{Status: "degraded", FirmwareVersion: "char-adapter-1", Condition: "generation task ebus.passive-observe-first failed"},
	}
	return []ctlCase{
		{
			name:        "runtime_status_degraded_failed_startup_task",
			changesWhen: "a failed start-critical eBUS generation task stops being presented as a degraded adapter condition naming the task",
			tool:        toolRuntimeStatusGetName, args: `{}`,
			configure: func(server *Server) {
				server.SetStatusProvider(degradedTask)
			},
		},
		{
			name:        "runtime_status_stopped_retained_firmware",
			changesWhen: "the adapter status vocabulary for a natively unadmitted adapter changes, or retained firmware stops being shown while stopped",
			tool:        toolRuntimeStatusGetName, args: `{}`,
			configure: func(server *Server) {
				server.SetStatusProvider(stoppedRetained)
			},
		},
		{
			name:        "runtime_status_unavailable_retained_firmware",
			changesWhen: "the adapter status vocabulary for a starting, backing-off or failed adapter changes",
			tool:        toolRuntimeStatusGetName, args: `{}`,
			configure: func(server *Server) {
				server.SetStatusProvider(unavailableRetained)
			},
		},
		{
			name:        "runtime_status_default_provider",
			changesWhen: "1a.2 registry seam installs a non-static default status provider or adds driver lifecycle fields to runtime status",
			tool:        toolRuntimeStatusGetName, args: `{}`,
			configure: func(*Server) {},
		},
		{
			name:        "runtime_status_pre_admission",
			changesWhen: "1b durable control adds desired/observed driver state to runtime status or changes the pre-admission initiator projection",
			tool:        toolRuntimeStatusGetName, args: `{}`,
			configure: func(server *Server) {
				server.SetStatusProvider(pre)
			},
		},
		{
			name:        "runtime_status_admitted",
			changesWhen: "1b durable control or 1c bridge changes daemon/adapter status fields after admission",
			tool:        toolRuntimeStatusGetName, args: `{}`,
			configure: func(server *Server) {
				server.SetStatusProvider(admitted)
			},
		},
	}
}

// ctlCallNormalized invokes one tool and returns the envelope with
// data_timestamp and data_hash replaced by verified placeholders.
func ctlCallNormalized(t *testing.T, server *Server, tool, args string) map[string]any {
	t.Helper()
	res := doRPC(t, server.Handler(), rpcRequest{
		JSONRPC: "2.0", ID: 1, Method: "tools/call",
		Params: json.RawMessage(`{"name":"` + tool + `","arguments":` + args + `}`),
	})
	if res.Error != nil {
		// A tool that is not registered (for example bus tools without a
		// provider) answers with a JSON-RPC error; that is pinned as observed.
		return map[string]any{"rpc_error": map[string]any{"code": res.Error.Code, "message": res.Error.Message}}
	}
	result, _ := res.Result.(map[string]any)
	content, _ := result["content"].([]any)
	if len(content) != 1 {
		t.Fatalf("%s content = %#v", tool, result["content"])
	}
	text, _ := content[0].(map[string]any)["text"].(string)
	var raw struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal([]byte(text), &raw); err != nil {
		t.Fatalf("%s envelope text is not JSON: %v", tool, err)
	}
	var envelope map[string]any
	if err := json.Unmarshal([]byte(text), &envelope); err != nil {
		t.Fatalf("%s envelope text is not JSON: %v", tool, err)
	}
	meta, _ := envelope["meta"].(map[string]any)
	if meta == nil {
		t.Fatalf("%s meta missing", tool)
	}
	timestamp, _ := meta["data_timestamp"].(string)
	if _, err := time.Parse(time.RFC3339Nano, timestamp); err != nil {
		t.Fatalf("%s data_timestamp %q is not RFC 3339: %v", tool, timestamp, err)
	}
	meta["data_timestamp"] = "<data_timestamp>"
	sum := sha256.Sum256(raw.Data)
	if got, want := meta["data_hash"], hex.EncodeToString(sum[:]); got != want {
		// Changes when: data_hash stops being SHA-256 over the serialized data.
		t.Fatalf("%s data_hash is not SHA-256 of the serialized data", tool)
	}
	meta["data_hash"] = "<sha256(data) verified>"
	// Keep the exact serialized data bytes (production field order) so a
	// struct field reorder or rename is visible in the golden.
	envelope["data"] = raw.Data
	if isError, _ := result["isError"].(bool); isError {
		envelope["is_error"] = true
	}
	return envelope
}

// TestRuntimeControlCharacterizationMCPPayloads pins the MCP runtime status
// envelopes against one golden.
func TestRuntimeControlCharacterizationMCPPayloads(t *testing.T) {
	observed := map[string]any{}
	for _, tc := range ctlCases() {
		server, err := NewServer(registry.NewDeviceRegistry(nil), &testInvoker{})
		if err != nil {
			t.Fatalf("NewServer() error = %v", err)
		}
		tc.configure(server)
		first := ctlCallNormalized(t, server, tc.tool, tc.args)
		second := ctlCallNormalized(t, server, tc.tool, tc.args)
		firstBytes, _ := json.Marshal(first)
		secondBytes, _ := json.Marshal(second)
		// Changes when: never intentionally; identical inputs must produce
		// identical envelopes (pre-1.0 determinism rule).
		if string(firstBytes) != string(secondBytes) {
			t.Errorf("%s is not deterministic across identical calls", tc.name)
		}
		observed[tc.name] = map[string]any{"changes_when": tc.changesWhen, "tool": tc.tool, "arguments": json.RawMessage(tc.args), "envelope": first}
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(observed); err != nil {
		t.Fatalf("marshal observed: %v", err)
	}
	got := buffer.Bytes()
	path := filepath.Join("testdata", runtimeControlCharacterizationGolden)
	if *updateRuntimeControlCharacterization || os.Getenv("UPDATE") == "1" {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden: %v (regenerate with -update-characterization)", err)
	}
	if string(got) == string(want) {
		return
	}
	var wantCases map[string]json.RawMessage
	if err := json.Unmarshal(want, &wantCases); err != nil {
		t.Fatalf("golden is not JSON: %v", err)
	}
	var gotCases map[string]json.RawMessage
	_ = json.Unmarshal(got, &gotCases)
	for name, gotCase := range gotCases {
		wantCase, ok := wantCases[name]
		var gotCompact, wantCompact []byte
		gotCompact, _ = json.Marshal(gotCase)
		if ok {
			wantCompact, _ = json.Marshal(wantCase)
		}
		if !ok || string(gotCompact) != string(wantCompact) {
			t.Errorf("case %s drifted from the golden; see its changes_when note\nwant: %s\n got: %s", name, wantCompact, gotCompact)
		}
	}
	for name := range wantCases {
		if _, ok := gotCases[name]; !ok {
			t.Errorf("golden case %s is no longer produced", name)
		}
	}
	t.Errorf("golden mismatch; regenerate with -update-characterization after review")
}
