// Contract tests for the runtime-state package. Originally introduced as
// M1_TDD_RED contracts; M2_GATEWAY_LOADER + M3_GATEWAY_PERSISTER replaced the
// stubs with real implementations and turned this suite GREEN.
//
// Plan: runtime-state-w19-26.locked. ADs referenced inline per case.

package runtimestate

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func freshTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return dir
}

// helper: sample valid v1 file content as JSON bytes.
func validV1JSON(t *testing.T) []byte {
	t.Helper()
	src := `{
  "schema_version": 1,
  "meta": {
    "instance_guid": "8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b",
    "written_at": "2026-05-10T19:42:11Z",
    "gateway_build": "test-build",
    "addon_version": "0.4.7"
  },
  "ebus": {
    "schema_version": 1,
    "self": {
      "last_admitted_source": 247,
      "last_admitted_at": "2026-05-10T19:38:55Z",
      "selection_method": "source_selection_warmup",
      "companion_target": 252
    },
    "known_bus_members": [
      {
        "addr": 8,
        "companion_addr": 3,
        "identity": {"manufacturer":"Vaillant","device_id":"BAI00","sn":"0x21000567"},
        "last_seen_at": "2026-05-10T19:39:55Z",
        "last_source": "passive_observed",
        "confidence": "verified"
      },
      {
        "addr": 38,
        "companion_addr": null,
        "identity": null,
        "last_seen_at": "2026-05-10T19:39:48Z",
        "last_source": "passive_observed",
        "confidence": "corroborated"
      }
    ]
  }
}`
	return []byte(src)
}

// =============================================================================
// LOADER tests (M2_GATEWAY_LOADER will satisfy)
// =============================================================================

// AD11 — missing file = empty start, no error, no log fatal.
func TestLoad_MissingFile_ReturnsEmptyState(t *testing.T) {
	dir := freshTempDir(t)
	mgr := New(Options{Path: filepath.Join(dir, "runtime_state.json")})
	got, err := mgr.Load(context.Background())
	if err != nil {
		t.Fatalf("Load on missing file should NOT error, got: %v", err)
	}
	if got == nil {
		t.Fatalf("Load on missing file should return empty State, got nil")
	}
	if got.Meta.InstanceGUID != "" {
		t.Errorf("expected empty InstanceGUID, got %q", got.Meta.InstanceGUID)
	}
	if got.EBus != nil && len(got.EBus.KnownBusMembers) != 0 {
		t.Errorf("expected empty known_bus_members, got %d", len(got.EBus.KnownBusMembers))
	}
}

// AD11 — corrupt file is renamed to .corrupt-<ISO8601> and empty State is returned.
func TestLoad_CorruptFile_RenamesAndReturnsEmpty(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	if err := os.WriteFile(path, []byte("{not valid json"), 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}
	mgr := New(Options{Path: path})
	got, err := mgr.Load(context.Background())
	if err != nil {
		t.Fatalf("Load on corrupt file should NOT return error (per AD11 it falls through to empty), got: %v", err)
	}
	if got == nil {
		t.Fatalf("expected empty State, got nil")
	}
	// The corrupt file must be quarantined.
	matches, _ := filepath.Glob(filepath.Join(dir, "runtime_state.json.corrupt-*"))
	if len(matches) == 0 {
		t.Errorf("expected runtime_state.json.corrupt-<ts> file to be present, found: none in %s", dir)
	}
	// Original path must be absent or recreated by eager persist later (here we just check it was moved).
	if _, err := os.Stat(path); err == nil {
		t.Errorf("expected original corrupt file to be renamed away, but %s still exists", path)
	}
}

// AD12 — per-plugin schema_version mismatch is silently ignored (namespace dropped from in-memory load).
func TestLoad_PluginSchemaVersionMismatch_IgnoresNamespace(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	src := `{
  "schema_version": 1,
  "meta": {"instance_guid": "8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", "written_at": "2026-05-10T19:42:11Z"},
  "ebus": {"schema_version": 99, "self": {"last_admitted_source": 247}}
}`
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}
	mgr := New(Options{Path: path})
	got, err := mgr.Load(context.Background())
	if err != nil {
		t.Fatalf("Load with plugin-version mismatch should NOT error (per AD12), got: %v", err)
	}
	if got == nil {
		t.Fatalf("expected non-nil State")
	}
	if got.Meta.InstanceGUID != "8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b" {
		t.Errorf("meta should still load; got InstanceGUID=%q", got.Meta.InstanceGUID)
	}
	if got.EBus != nil {
		t.Errorf("ebus.* with mismatched schema_version should be dropped; got non-nil EBus")
	}
}

// Issue #936: a future plugin namespace is opaque gateway state. Loading an
// unsupported known ebus version must not discard that independent namespace,
// and every gateway-owned persistence trigger must carry it forward.
func TestLoad_UnsupportedEBusVersionWarnsOnceAndPreservesOpaqueNamespaces(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	fixture := `{
  "schema_version": 1,
  "meta": {"instance_guid": "8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", "written_at": "2026-05-10T19:42:11Z"},
  "ebus": {"schema_version": 99, "future_cache": ["must-not-load"]},
  "gree": {"schema_version": 7, "opaque": {"vendor": "future", "values": [3, 1, 4]}}
}`
	if err := os.WriteFile(path, []byte(fixture), 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}
	var logs bytes.Buffer
	mgr := New(Options{Path: path, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	loaded, err := mgr.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.EBus != nil {
		t.Fatal("unsupported ebus namespace must not enter current in-memory state")
	}
	line := logs.String()
	if strings.Count(line, "ignored unsupported namespace schema version") != 1 ||
		!strings.Contains(line, "namespace=ebus") ||
		!strings.Contains(line, "observed_version=99") ||
		!strings.Contains(line, "expected_version=1") {
		t.Fatalf("want exactly one structured ebus-version warning, got %q", line)
	}

	assertOpaqueGree := func(trigger string) {
		t.Helper()
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%s read: %v", trigger, err)
		}
		var root map[string]json.RawMessage
		if err := json.Unmarshal(body, &root); err != nil {
			t.Fatalf("%s parse: %v", trigger, err)
		}
		var got, want any
		if err := json.Unmarshal(root["gree"], &got); err != nil {
			t.Fatalf("%s gree parse: %v", trigger, err)
		}
		if err := json.Unmarshal([]byte(`{"schema_version":7,"opaque":{"vendor":"future","values":[3,1,4]}}`), &want); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s changed opaque gree namespace: got %#v want %#v", trigger, got, want)
		}
	}

	if err := mgr.EagerPersistInstanceGUID(context.Background(), "8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", IdentitySourceRuntimeState); err != nil {
		t.Fatalf("eager persist: %v", err)
	}
	assertOpaqueGree("eager")
	mgr.UpdateSelf(Self{LastAdmittedSource: 0xF1, SelectionMethod: SelectionMethodWarmup})
	if err := mgr.Flush(context.Background()); err != nil {
		t.Fatalf("periodic flush: %v", err)
	}
	assertOpaqueGree("periodic")
	mgr.UpdateSelf(Self{LastAdmittedSource: 0xF2, SelectionMethod: SelectionMethodWarmup})
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("shutdown flush: %v", err)
	}
	assertOpaqueGree("shutdown")
}

func TestLoad_DuplicateTopLevelKeyQuarantines(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	duplicate := `{"schema_version":1,"schema_version":1,"meta":{"instance_guid":"8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b","written_at":"2026-05-10T19:42:11Z"}}`
	if err := os.WriteFile(path, []byte(duplicate), 0o644); err != nil {
		t.Fatal(err)
	}
	mgr := New(Options{Path: path})
	state, err := mgr.Load(context.Background())
	if err != nil || state.Meta.InstanceGUID != "" {
		t.Fatalf("duplicate top-level keys must start empty, state=%+v err=%v", state, err)
	}
	if matches, _ := filepath.Glob(path + ".corrupt-*"); len(matches) != 1 {
		t.Fatalf("duplicate top-level JSON must quarantine once, got %v", matches)
	}
}

// AD05/AD22 — valid v1 file parses all fields including null companion + null identity.
func TestLoad_ValidV1_ParsesAllFields(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	if err := os.WriteFile(path, validV1JSON(t), 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}
	mgr := New(Options{Path: path})
	got, err := mgr.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.SchemaVersion != 1 {
		t.Errorf("SchemaVersion: want 1, got %d", got.SchemaVersion)
	}
	if got.Meta.InstanceGUID != "8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b" {
		t.Errorf("InstanceGUID: %q", got.Meta.InstanceGUID)
	}
	if got.EBus == nil || got.EBus.Self == nil {
		t.Fatalf("expected ebus.self to be parsed")
	}
	if got.EBus.Self.LastAdmittedSource != 0xF7 {
		t.Errorf("LastAdmittedSource: want 0xF7, got 0x%X", got.EBus.Self.LastAdmittedSource)
	}
	if got.EBus.Self.SelectionMethod != SelectionMethodWarmup {
		t.Errorf("SelectionMethod: %q", got.EBus.Self.SelectionMethod)
	}
	if len(got.EBus.KnownBusMembers) != 2 {
		t.Fatalf("KnownBusMembers: want 2 (one with non-null identity/companion, one with null both), got %d", len(got.EBus.KnownBusMembers))
	}
	// Member 0: non-null companion + non-null identity (BAI 0x08 ↔ 0x03 pinned pair).
	m0 := got.EBus.KnownBusMembers[0]
	if m0.Addr != 0x08 || m0.LastSource != LastSourcePassiveObserved || m0.Confidence != ConfidenceVerified {
		t.Errorf("member[0] fields: addr=0x%X source=%q confidence=%q", m0.Addr, m0.LastSource, m0.Confidence)
	}
	if m0.CompanionAddr == nil || *m0.CompanionAddr != 0x03 {
		t.Errorf("member[0] CompanionAddr: want 0x03 (per atr/02-companion-derivation pinned pair), got %v", m0.CompanionAddr)
	}
	if m0.Identity == nil || m0.Identity.DeviceID != "BAI00" {
		t.Errorf("member[0] Identity: %+v", m0.Identity)
	}
	// Member 1: null companion + null identity (AD22 optional axis; 0x26 has no
	// valid companion per ATR exception list; identity unknown is permitted at
	// any confidence). A loader that rejects null companion or null identity
	// MUST fail this assertion.
	m1 := got.EBus.KnownBusMembers[1]
	if m1.Addr != 0x26 {
		t.Errorf("member[1] Addr: want 0x26, got 0x%X", m1.Addr)
	}
	if m1.CompanionAddr != nil {
		t.Errorf("member[1] CompanionAddr: want nil (0x26 has no valid companion per ATR exception list), got %v", *m1.CompanionAddr)
	}
	if m1.Identity != nil {
		t.Errorf("member[1] Identity: want nil (AD22 optional regardless of confidence), got %+v", m1.Identity)
	}
	if m1.Confidence != ConfidenceCorroborated {
		t.Errorf("member[1] Confidence: want corroborated, got %q", m1.Confidence)
	}
}

// =============================================================================
// PERSISTER tests (M3_GATEWAY_PERSISTER will satisfy)
// =============================================================================

// AD13 — atomic temp+rename: file appears via rename, never via truncate-in-place.
// Asserts inode REPLACEMENT (different inode number post-write). A rename
// operation creates a NEW inode and unlinks the old one; truncate-in-place
// keeps the same inode and just updates ModTime, which would also pass a
// ModTime-only check. Codex R2 caught this and we now distinguish the two
// behaviors via syscall.Stat_t.Ino on Unix systems.
func TestPersist_AtomicTempRename(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	mgr := New(Options{Path: path})

	// Pre-existing valid file to preserve old-file authority.
	if err := os.WriteFile(path, validV1JSON(t), 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}
	preInfo, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat pre: %v", err)
	}
	preInode, ok := inodeOf(preInfo)
	if !ok {
		t.Skip("inode info unavailable on this platform; skipping rename-vs-truncate distinction")
	}

	// Mutate state and trigger persist.
	mgr.UpdateSelf(Self{LastAdmittedSource: 0xF1, SelectionMethod: SelectionMethodExplicitValidateOnly})
	// Allow a brief flush window via Stop (M3 will define Stop to flush).
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	postInfo, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat post: %v", err)
	}
	postInode, _ := inodeOf(postInfo)
	if postInode == preInode {
		t.Errorf("AD13 atomic-rename violation: post-write inode (%d) equals pre-write inode (%d). A truncate-in-place rewrite would also pass a ModTime-only check; rename MUST replace the inode. ModTime: pre=%v post=%v",
			postInode, preInode, preInfo.ModTime(), postInfo.ModTime())
	}
}

// AD13 — JSON output uses deterministic key order (stable across writes).
func TestPersist_DeterministicKeyOrder(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	mgr := New(Options{Path: path})

	if err := mgr.EagerPersistInstanceGUID(context.Background(),
		"8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", IdentitySourceGenerated); err != nil {
		t.Fatalf("eager persist: %v", err)
	}
	a, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := mgr.EagerPersistInstanceGUID(context.Background(),
		"8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", IdentitySourceGenerated); err != nil {
		t.Fatalf("eager persist 2: %v", err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read 2: %v", err)
	}

	// Strip ONLY the dynamic written_at value from the raw bytes (preserving
	// the surrounding key order) and compare the raw bytes. A naïve approach
	// that round-trips through map[string]interface{} would canonicalize the
	// key order on remarshal and silently mask non-deterministic order in the
	// persister output (Codex R2 caught this). Instead, we replace the
	// written_at value in-place with a fixed sentinel and byte-compare.
	writtenAtRe := regexp.MustCompile(`"written_at"\s*:\s*"[^"]*"`)
	stripWrittenAt := func(in []byte) []byte {
		return writtenAtRe.ReplaceAll(in, []byte(`"written_at":"<SENTINEL>"`))
	}
	stripA := stripWrittenAt(a)
	stripB := stripWrittenAt(b)
	if !bytes.Equal(stripA, stripB) {
		t.Errorf("AD13 deterministic key order violation: post-strip raw bytes differ between two writes (regex-strip preserves surrounding order, so any divergence reflects key-order non-determinism in the persister, not just timestamp drift):\nA=%s\nB=%s", stripA, stripB)
	}
}

// fakeExdevHooks is a FilesystemHooks impl that returns EXDEV from Rename and
// records calls. Used by TestPersist_RenameEXDEV_PreservesOldFile to fault-
// inject the AD13 cross-device-link failure without requiring filesystem
// misconfiguration.
type fakeExdevHooks struct {
	mu          sync.Mutex
	renameCalls int
	unlinkCalls int
	unlinkPaths []string
}

func (f *fakeExdevHooks) WriteFile(path string, data []byte, perm uint32) error {
	return os.WriteFile(path, data, os.FileMode(perm))
}
func (f *fakeExdevHooks) FsyncFile(path string) error { return nil }
func (f *fakeExdevHooks) FsyncDir(path string) error  { return nil }
func (f *fakeExdevHooks) Rename(oldpath, newpath string) error {
	f.mu.Lock()
	f.renameCalls++
	f.mu.Unlock()
	return &os.PathError{Op: "rename", Path: oldpath, Err: syscall.EXDEV}
}

func (f *fakeExdevHooks) Unlink(path string) error {
	f.mu.Lock()
	f.unlinkCalls++
	f.unlinkPaths = append(f.unlinkPaths, path)
	f.mu.Unlock()
	return os.Remove(path)
}

// AD13 EXDEV failure path: rename returning EXDEV (cross-device link) MUST be
// treated as a write failure that preserves the OLD file authority, unlinks
// the orphan temp, increments the rename_exdev metric, and leaves no partial
// state on disk. Per AD13 there is NO non-atomic fallback path. Per Codex R2
// P1 (3215158524) this RED contract must be in M1, not deferred.
func TestPersist_RenameEXDEV_PreservesOldFile(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")

	// Pre-existing valid file establishes "old file authority". After a failed
	// EXDEV rename, this content MUST still be on disk byte-for-byte.
	oldContent := validV1JSON(t)
	if err := os.WriteFile(path, oldContent, 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}

	hooks := &fakeExdevHooks{}
	tracker := &recordingMetrics{}
	mgr := New(Options{
		Path:    path,
		FsHooks: hooks,
		Metrics: tracker,
	})

	// Trigger a write. M3's persister MUST call FsHooks.Rename, get EXDEV,
	// then FsHooks.Unlink(temp), increment metric reason="rename_exdev",
	// and return without modifying the existing path.
	mgr.UpdateSelf(Self{LastAdmittedSource: 0xF1, SelectionMethod: SelectionMethodExplicitValidateOnly})
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// Old file content must be byte-identical (no partial-write artifacts).
	gotContent, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read post-EXDEV: %v", err)
	}
	if !bytes.Equal(gotContent, oldContent) {
		t.Errorf("AD13 EXDEV violation: old-file authority broken. Old content was overwritten or truncated despite EXDEV failure. want=%d bytes got=%d bytes", len(oldContent), len(gotContent))
	}

	// Rename hook must have been called.
	hooks.mu.Lock()
	rc := hooks.renameCalls
	uc := hooks.unlinkCalls
	hooks.mu.Unlock()
	if rc == 0 {
		t.Error("AD13 EXDEV: M3 persister never invoked FsHooks.Rename; can't have triggered the failure path")
	}
	if uc == 0 {
		t.Error("AD13 EXDEV: M3 persister never unlinked the orphan temp file after the failed rename")
	}

	// rename_exdev metric must have been incremented.
	tracker.mu.Lock()
	hasExdev := false
	for _, r := range tracker.writeReasons {
		if r == "rename_exdev" {
			hasExdev = true
			break
		}
	}
	tracker.mu.Unlock()
	if !hasExdev {
		t.Errorf("AD13 EXDEV: metric reason=%q not recorded; got reasons=%v", "rename_exdev", tracker.writeReasons)
	}

	// No partial state on disk: only the original path should exist (no .tmp leftovers).
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.Name() == filepath.Base(path) {
			continue
		}
		if strings.HasSuffix(e.Name(), ".tmp") || strings.Contains(e.Name(), ".tmp.") {
			t.Errorf("AD13 EXDEV: orphan temp file left on disk after failed rename: %s", e.Name())
		}
	}
}

// recordingHooks captures every FilesystemHooks invocation and forwards to
// the real os.* operations. Used by TestPersist_TempIsBesideTarget to
// OBSERVE the rename source path. Also the base type for fault-injection
// tests below — embed and override individual methods.
type recordingHooks struct {
	mu             sync.Mutex
	writeFilePaths []string
	fsyncFilePaths []string
	fsyncDirPaths  []string
	renameOlds     []string
	renameNews     []string
	unlinkPaths    []string
}

func (r *recordingHooks) WriteFile(path string, data []byte, perm uint32) error {
	r.mu.Lock()
	r.writeFilePaths = append(r.writeFilePaths, path)
	r.mu.Unlock()
	return os.WriteFile(path, data, os.FileMode(perm))
}
func (r *recordingHooks) FsyncFile(path string) error {
	r.mu.Lock()
	r.fsyncFilePaths = append(r.fsyncFilePaths, path)
	r.mu.Unlock()
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}
func (r *recordingHooks) FsyncDir(path string) error {
	r.mu.Lock()
	r.fsyncDirPaths = append(r.fsyncDirPaths, path)
	r.mu.Unlock()
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}
func (r *recordingHooks) Rename(oldpath, newpath string) error {
	r.mu.Lock()
	r.renameOlds = append(r.renameOlds, oldpath)
	r.renameNews = append(r.renameNews, newpath)
	r.mu.Unlock()
	return os.Rename(oldpath, newpath)
}

func (r *recordingHooks) Unlink(path string) error {
	r.mu.Lock()
	r.unlinkPaths = append(r.unlinkPaths, path)
	r.mu.Unlock()
	return os.Remove(path)
}

// AD13 — temp file MUST be created in the target directory itself
// (eliminating the EXDEV path under normal operation). Codex R3 P2
// (3215167134) caught that the previous version of this test only inspected
// directory contents after success — a persister using os.CreateTemp("")
// (i.e. /tmp) would pass on a same-fs test machine. The fix observes the
// rename source path via FsHooks and asserts its parent dir == target dir.
func TestPersist_TempIsBesideTarget(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	hooks := &recordingHooks{}
	mgr := New(Options{Path: path, FsHooks: hooks})

	if err := mgr.EagerPersistInstanceGUID(context.Background(),
		"8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", IdentitySourceGenerated); err != nil {
		t.Fatalf("eager persist: %v", err)
	}

	hooks.mu.Lock()
	olds := append([]string(nil), hooks.renameOlds...)
	news := append([]string(nil), hooks.renameNews...)
	hooks.mu.Unlock()

	if len(olds) == 0 {
		t.Fatalf("AD13 violation: M3 persister never called FsHooks.Rename — write path may have used direct os.WriteFile (truncate-in-place) instead of temp+rename")
	}

	// Every observed rename MUST have its source path in the same directory as
	// the destination (and as the target file). A persister using
	// os.CreateTemp("", ...) would have the source under TMPDIR, which is
	// typically /var/folders/... or /tmp on macOS/Linux — definitely not the
	// test's target dir.
	for i, src := range olds {
		dst := news[i]
		if filepath.Dir(src) != dir {
			t.Errorf("AD13 violation: rename source %q is in dir %q, expected %q (temp must be beside target)", src, filepath.Dir(src), dir)
		}
		if filepath.Dir(dst) != dir {
			t.Errorf("AD13 violation: rename dest %q is in dir %q, expected %q", dst, filepath.Dir(dst), dir)
		}
	}

	// No leftover temp files after success.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		name := e.Name()
		if name == filepath.Base(path) {
			continue
		}
		if strings.Contains(name, ".tmp") {
			t.Errorf("AD13: temp file leaked after successful write: %s", name)
		}
	}
}

// fsyncTempFailHooks returns ENOSPC from FsyncFile to simulate a disk-full
// or storage-error condition where the temp's contents are not durable.
type fsyncTempFailHooks struct {
	recordingHooks
}

func (f *fsyncTempFailHooks) FsyncFile(path string) error {
	f.mu.Lock()
	f.fsyncFilePaths = append(f.fsyncFilePaths, path)
	f.mu.Unlock()
	return &os.PathError{Op: "fsync", Path: path, Err: syscall.ENOSPC}
}

// AD13 — fsync(temp) failure must be treated as a write failure (reason="fsync_temp"):
// in-memory state retained, no rename attempted, retry on next trigger.
func TestPersist_FsyncTempFailure_RetainsInMemory(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")

	// Pre-existing valid file (old-file authority).
	oldContent := validV1JSON(t)
	if err := os.WriteFile(path, oldContent, 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}

	hooks := &fsyncTempFailHooks{}
	tracker := &recordingMetrics{}
	mgr := New(Options{Path: path, FsHooks: hooks, Metrics: tracker})

	mgr.UpdateSelf(Self{LastAdmittedSource: 0xF1, SelectionMethod: SelectionMethodExplicitValidateOnly})
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// Old file content untouched.
	got, _ := os.ReadFile(path)
	if !bytes.Equal(got, oldContent) {
		t.Errorf("AD13 fsync_temp violation: old file modified despite fsync failure")
	}

	// No rename should have been attempted (fsync failed first).
	hooks.mu.Lock()
	renameCount := len(hooks.renameOlds)
	hooks.mu.Unlock()
	if renameCount != 0 {
		t.Errorf("AD13 fsync_temp: rename was attempted (count=%d) despite fsync failure; persister should bail before rename", renameCount)
	}

	// fsync_temp metric must have been recorded.
	tracker.mu.Lock()
	hasFsyncTemp := false
	for _, r := range tracker.writeReasons {
		if r == "fsync_temp" {
			hasFsyncTemp = true
			break
		}
	}
	tracker.mu.Unlock()
	if !hasFsyncTemp {
		t.Errorf("AD13: metric reason=%q not recorded; got reasons=%v", "fsync_temp", tracker.writeReasons)
	}
}

// fsyncDirSwallowsHooks returns ENOSYS from FsyncDir — one of the four errno
// values AD13 explicitly says are SWALLOWED (along with ENOTSUP, EINVAL, EPERM).
type fsyncDirSwallowsHooks struct {
	recordingHooks
}

func (f *fsyncDirSwallowsHooks) FsyncDir(path string) error {
	f.mu.Lock()
	f.fsyncDirPaths = append(f.fsyncDirPaths, path)
	f.mu.Unlock()
	return &os.PathError{Op: "fsync", Path: path, Err: syscall.ENOSYS}
}

// AD13 — FsyncDir returning ENOSYS (or ENOTSUP/EINVAL/EPERM) MUST be swallowed
// silently; the write completes successfully with metric reason=
// "parent_fsync_unsupported" (distinct label from real failure).
func TestPersist_FsyncParentDirSwallowsENOSYS(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")

	hooks := &fsyncDirSwallowsHooks{}
	tracker := &recordingMetrics{}
	mgr := New(Options{Path: path, FsHooks: hooks, Metrics: tracker})

	if err := mgr.EagerPersistInstanceGUID(context.Background(),
		"8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", IdentitySourceGenerated); err != nil {
		t.Fatalf("eager persist should succeed (parent fsync swallowed): %v", err)
	}

	// File MUST exist post-write (the swallow means the write succeeded).
	if _, err := os.Stat(path); err != nil {
		t.Errorf("AD13: file missing after fsync_dir ENOSYS — must have been swallowed and write completed: %v", err)
	}

	// parent_fsync_unsupported metric must be recorded (distinct from real failure).
	tracker.mu.Lock()
	hasParentSwallow := false
	for _, r := range tracker.writeReasons {
		if r == "parent_fsync_unsupported" {
			hasParentSwallow = true
		}
	}
	tracker.mu.Unlock()
	if !hasParentSwallow {
		t.Errorf("AD13: metric reason=%q (parent_fsync_unsupported) not recorded; got reasons=%v", "parent_fsync_unsupported", tracker.writeReasons)
	}
}

// writeFailHooks returns ENOSPC from WriteFile to simulate disk-full.
type writeFailHooks struct {
	recordingHooks
}

func (w *writeFailHooks) WriteFile(path string, data []byte, perm uint32) error {
	w.mu.Lock()
	w.writeFilePaths = append(w.writeFilePaths, path)
	w.mu.Unlock()
	return &os.PathError{Op: "write", Path: path, Err: syscall.ENOSPC}
}

// AD13 — WriteFile failure (disk-full / permission denied / etc) must be
// treated as a write failure (reason="write"), in-memory state retained,
// no rename attempted, no orphan temp left.
func TestPersist_WriteFailure_RetainsInMemory(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")

	oldContent := validV1JSON(t)
	if err := os.WriteFile(path, oldContent, 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}

	hooks := &writeFailHooks{}
	tracker := &recordingMetrics{}
	mgr := New(Options{Path: path, FsHooks: hooks, Metrics: tracker})

	mgr.UpdateSelf(Self{LastAdmittedSource: 0xF1, SelectionMethod: SelectionMethodExplicitValidateOnly})
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	got, _ := os.ReadFile(path)
	if !bytes.Equal(got, oldContent) {
		t.Errorf("AD13: old file modified despite WriteFile ENOSPC")
	}

	hooks.mu.Lock()
	renameCount := len(hooks.renameOlds)
	hooks.mu.Unlock()
	if renameCount != 0 {
		t.Errorf("AD13: rename attempted after write failure (count=%d); persister should bail at write stage", renameCount)
	}

	tracker.mu.Lock()
	hasWrite := false
	for _, r := range tracker.writeReasons {
		if r == "write" {
			hasWrite = true
		}
	}
	tracker.mu.Unlock()
	if !hasWrite {
		t.Errorf("AD13: metric reason=%q not recorded; got reasons=%v", "write", tracker.writeReasons)
	}
}

// P6 — fault-injection crash-safety test (per consultant MF-2 acceptance).
// Simulates kill -9 mid-write under fsync(parent_dir) returning EINVAL by
// using FsHooks to inject the EINVAL after the temp+rename completed.
// Either the next Load returns the OLD content (if rename hadn't propagated)
// or the NEW content (if it did) — never partial.
type p6CrashHooks struct {
	recordingHooks
	failParentFsyncOnceWith error
}

func (p *p6CrashHooks) FsyncDir(path string) error {
	p.mu.Lock()
	p.fsyncDirPaths = append(p.fsyncDirPaths, path)
	first := p.failParentFsyncOnceWith
	p.failParentFsyncOnceWith = nil
	p.mu.Unlock()
	if first != nil {
		return first
	}
	return p.recordingHooks.FsyncDir(path)
}

// P6 falsifiability gate (consultant MF-2): kill -9 mid-write under simulated
// fsync-EINVAL → next start has FULLY OLD or FULLY NEW content; never partial,
// never empty, never an unrelated valid-JSON shape. Codex R5 P2 (3215181145)
// caught that a previous version only checked syntactic validity, so a
// persister leaving `{}` or `{"schema_version":1}` would pass — the test must
// require the EXACT old bytes or the EXACT expected new mutation.
func TestPersist_P6_KillMidWriteUnderFsyncEINVAL(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")

	oldContent := validV1JSON(t)
	if err := os.WriteFile(path, oldContent, 0o644); err != nil {
		t.Fatalf("setup: %v", err)
	}

	hooks := &p6CrashHooks{
		failParentFsyncOnceWith: &os.PathError{Op: "fsync", Path: dir, Err: syscall.EINVAL},
	}
	mgr := New(Options{Path: path, FsHooks: hooks})
	// Load old content into manager state so a successful new write preserves
	// meta.instance_guid (this mirrors the gateway's real startup sequence:
	// Load → UpdateSelf → persist).
	if _, err := mgr.Load(context.Background()); err != nil {
		t.Fatalf("Load: %v", err)
	}

	// Mutation marker — if the new content lands, it MUST contain
	// last_admitted_source=0xF1 (241) which is absent from oldContent (247).
	mgr.UpdateSelf(Self{LastAdmittedSource: 0xF1, SelectionMethod: SelectionMethodExplicitValidateOnly})
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("post-crash read: %v", err)
	}

	// Outcome 1: fully OLD — bytes are exactly oldContent (rename never
	// completed; persister bailed on FsyncDir EINVAL before publish).
	isExactlyOld := bytes.Equal(got, oldContent)

	// Outcome 2: fully NEW — bytes parse as a valid runtime_state.json AND
	// carry the mutation marker (last_admitted_source: 241 / 0xF1) AND retain
	// the original instance_guid. A persister that wrote the new content
	// before failing on FsyncDir is in this outcome.
	isFullyNew := false
	if !isExactlyOld {
		var parsed map[string]interface{}
		if err := json.Unmarshal(got, &parsed); err == nil {
			ebus, _ := parsed["ebus"].(map[string]interface{})
			self, _ := ebus["self"].(map[string]interface{})
			source, _ := self["last_admitted_source"].(float64)
			meta, _ := parsed["meta"].(map[string]interface{})
			guid, _ := meta["instance_guid"].(string)
			if int(source) == 0xF1 && guid == "8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b" {
				isFullyNew = true
			}
		}
	}

	if !isExactlyOld && !isFullyNew {
		t.Errorf("P6 falsifiability gate violation: post-crash file is neither EXACTLY the old bytes nor a complete new write carrying the 0xF1 mutation marker + original instance_guid. Empty `{}` or partial-write JSON would also fail this assertion.\n--- got %d bytes ---\n%s\n--- expected old ---\n%s",
			len(got), got, oldContent)
	}
}

// AD13 concurrent-write serialization: parallel UpdateSelf calls do not corrupt
// the file. After all writes flush, the file is parseable.
func TestPersist_ConcurrentWritesSerialized(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	mgr := New(Options{Path: path})
	if err := mgr.EagerPersistInstanceGUID(context.Background(),
		"8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", IdentitySourceGenerated); err != nil {
		t.Fatalf("eager: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			mgr.UpdateSelf(Self{LastAdmittedSource: byte(0xF0 + i%8), SelectionMethod: SelectionMethodWarmup})
		}(i)
	}
	wg.Wait()
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var v map[string]interface{}
	if err := json.Unmarshal(data, &v); err != nil {
		t.Errorf("post-concurrent file is not valid JSON (corrupted by interleaved writes): %v", err)
	}
}

// =============================================================================
// EAGER PERSIST tests (M2_GATEWAY_LOADER will satisfy AD08)
// =============================================================================

// AD08 — eager persist completes within 1 second of the call.
func TestEagerPersist_WithinOneSecond(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	mgr := New(Options{Path: path})

	start := time.Now()
	err := mgr.EagerPersistInstanceGUID(context.Background(),
		"8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", IdentitySourceGenerated)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("eager persist: %v", err)
	}
	if elapsed > time.Second {
		t.Errorf("eager persist took %v, exceeds AD08 1s budget", elapsed)
	}
	// File must exist and contain the supplied GUID.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !strings.Contains(string(data), "8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b") {
		t.Errorf("expected file to contain the persisted GUID; got: %s", data)
	}
}

// =============================================================================
// AD27 IDENTITY SOURCE tests
// =============================================================================

// AD27 — bare -instance-guid (no source flag) treated as cli-override; metric increments.
func TestEagerPersist_RecordsIdentitySource(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	tracker := &recordingMetrics{}
	mgr := New(Options{Path: path, Metrics: tracker})

	if err := mgr.EagerPersistInstanceGUID(context.Background(),
		"8a3f2b9e-4d7c-4f1a-9b5e-2c1f3e7a9d5b", IdentitySourceCLIOverride); err != nil {
		t.Fatalf("eager: %v", err)
	}
	if tracker.identitySource != IdentitySourceCLIOverride {
		t.Errorf("expected metric OnIdentitySource(cli-override), got %q", tracker.identitySource)
	}
}

type recordingMetrics struct {
	mu             sync.Mutex
	writeReasons   []string
	identitySource IdentitySource
	revalidates    []string
}

func (r *recordingMetrics) OnWrite(reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writeReasons = append(r.writeReasons, reason)
}
func (r *recordingMetrics) OnIdentitySource(s IdentitySource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.identitySource = s
}
func (r *recordingMetrics) OnRevalidate(o string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.revalidates = append(r.revalidates, o)
}

// =============================================================================
// AD18 UNIQUENESS tests
// =============================================================================

// AD18 — UpsertKnownBusMember with duplicate Addr replaces, never appends. The
// surviving entry MUST carry the second call's payload — an implementation
// that ignores the second upsert (no-op-on-duplicate) would also satisfy a
// count-only check and keep a stale cache (Codex R3 P2 caught this).
func TestUpsert_DuplicateAddrReplaces(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	mgr := New(Options{Path: path})

	earlier := time.Now().Add(-1 * time.Hour)
	later := time.Now()
	mgr.UpsertKnownBusMember(KnownBusMember{Addr: 0x08, LastSource: LastSourcePassiveObserved, Confidence: ConfidenceCorroborated, LastSeenAt: earlier})
	mgr.UpsertKnownBusMember(KnownBusMember{Addr: 0x08, LastSource: LastSourceDirected0704, Confidence: ConfidenceVerified, LastSeenAt: later})

	st := mgr.State()
	if st == nil || st.EBus == nil {
		t.Fatalf("expected ebus state present after upsert")
	}
	var found []KnownBusMember
	for _, m := range st.EBus.KnownBusMembers {
		if m.Addr == 0x08 {
			found = append(found, m)
		}
	}
	if len(found) != 1 {
		t.Fatalf("AD18 violation: expected exactly 1 entry for addr 0x08, got %d", len(found))
	}
	survivor := found[0]
	if survivor.LastSource != LastSourceDirected0704 {
		t.Errorf("AD18 violation: survivor LastSource is the FIRST call's value (%q), but the SECOND upsert (LastSource=%q) should have replaced it. A no-op-on-duplicate impl would silently keep stale cache.", survivor.LastSource, LastSourceDirected0704)
	}
	if survivor.Confidence != ConfidenceVerified {
		t.Errorf("AD18 violation: survivor Confidence is %q, expected %q from the second call", survivor.Confidence, ConfidenceVerified)
	}
	if !survivor.LastSeenAt.Equal(later) {
		t.Errorf("AD18 violation: survivor LastSeenAt is %v, expected %v from the second call", survivor.LastSeenAt, later)
	}
}

// AD23 — EvictKnownBusMember drops entry on no-reply.
func TestEvict_RemovesEntry(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	mgr := New(Options{Path: path})

	mgr.UpsertKnownBusMember(KnownBusMember{Addr: 0x99, LastSource: LastSourceDirected0704, Confidence: ConfidenceVerified, LastSeenAt: time.Now()})
	stPre := mgr.State()
	if stPre == nil || stPre.EBus == nil {
		t.Fatalf("AD23 test: expected upsert to populate state before evict (RED until M2 implements)")
	}
	foundPre := false
	for _, m := range stPre.EBus.KnownBusMembers {
		if m.Addr == 0x99 {
			foundPre = true
			break
		}
	}
	if !foundPre {
		t.Fatalf("AD23 test: upsert did not populate addr 0x99")
	}

	mgr.EvictKnownBusMember(0x99)
	stPost := mgr.State()
	if stPost == nil || stPost.EBus == nil {
		t.Fatalf("AD23 test: state nil after evict")
	}
	for _, m := range stPost.EBus.KnownBusMembers {
		if m.Addr == 0x99 {
			t.Errorf("AD23 violation: addr 0x99 should have been evicted")
		}
	}
}

// RefreshKnownBusMemberPresence — Codex P2 follow-up on PR #615.
// Passive-observation hook must NOT overwrite Identity / CompanionAddr /
// Confidence on existing entries. New addresses get inserted with
// conservative defaults (Confidence=Corroborated).
func TestRefreshKnownBusMemberPresence_PreservesIdentityAndConfidence(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	mgr := New(Options{Path: path})

	companion := byte(0x13)
	original := KnownBusMember{
		Addr:          0x08,
		CompanionAddr: &companion,
		Identity: &Identity{
			Manufacturer: "Vaillant",
			DeviceID:     "BAI00",
			SN:           "0x21000567",
		},
		LastSeenAt: time.Date(2026, 5, 11, 0, 0, 0, 0, time.UTC),
		LastSource: LastSourceDirected0704,
		Confidence: ConfidenceVerified,
	}
	mgr.UpsertKnownBusMember(original)

	refreshAt := time.Date(2026, 5, 11, 0, 5, 0, 0, time.UTC)
	mgr.RefreshKnownBusMemberPresence(0x08, refreshAt, LastSourcePassiveObserved)

	st := mgr.State()
	var got KnownBusMember
	for _, m := range st.EBus.KnownBusMembers {
		if m.Addr == 0x08 {
			got = m
			break
		}
	}
	if got.Addr != 0x08 {
		t.Fatalf("addr 0x08 missing after refresh")
	}
	if !got.LastSeenAt.Equal(refreshAt) {
		t.Errorf("LastSeenAt = %v; want %v", got.LastSeenAt, refreshAt)
	}
	if got.LastSource != LastSourcePassiveObserved {
		t.Errorf("LastSource = %v; want %v", got.LastSource, LastSourcePassiveObserved)
	}
	if got.Confidence != ConfidenceVerified {
		t.Errorf("Confidence = %v; want %v (passive refresh must not downgrade)", got.Confidence, ConfidenceVerified)
	}
	if got.Identity == nil || got.Identity.Manufacturer != "Vaillant" || got.Identity.DeviceID != "BAI00" {
		t.Errorf("Identity = %+v; want preserved Vaillant/BAI00", got.Identity)
	}
	if got.CompanionAddr == nil || *got.CompanionAddr != 0x13 {
		t.Errorf("CompanionAddr = %v; want preserved 0x13", got.CompanionAddr)
	}
}

func TestRefreshKnownBusMemberPresence_InsertsNewAddrWithCorroborated(t *testing.T) {
	dir := freshTempDir(t)
	path := filepath.Join(dir, "runtime_state.json")
	mgr := New(Options{Path: path})

	now := time.Date(2026, 5, 11, 0, 5, 0, 0, time.UTC)
	mgr.RefreshKnownBusMemberPresence(0x15, now, LastSourcePassiveObserved)

	st := mgr.State()
	if st == nil || st.EBus == nil {
		t.Fatalf("state nil after refresh of new addr")
	}
	if len(st.EBus.KnownBusMembers) != 1 {
		t.Fatalf("KnownBusMembers length = %d; want 1", len(st.EBus.KnownBusMembers))
	}
	got := st.EBus.KnownBusMembers[0]
	if got.Addr != 0x15 {
		t.Errorf("Addr = 0x%02x; want 0x15", got.Addr)
	}
	if got.Confidence != ConfidenceCorroborated {
		t.Errorf("Confidence = %v; want %v (initial passive observation is corroborated, not verified)", got.Confidence, ConfidenceCorroborated)
	}
	if got.LastSource != LastSourcePassiveObserved {
		t.Errorf("LastSource = %v; want %v", got.LastSource, LastSourcePassiveObserved)
	}
	if got.Identity != nil {
		t.Errorf("Identity = %+v; want nil for new passive entry", got.Identity)
	}
	if got.CompanionAddr != nil {
		t.Errorf("CompanionAddr = %v; want nil for new passive entry", got.CompanionAddr)
	}
}

// =============================================================================
// AD24 HINT VS SOURCE-OF-TRUTH (test scaffolds; full enforcement is M4)
// =============================================================================

// State() returning ebus.self before validation MUST be tagged as historical hint
// only. The Manager itself doesn't enforce the gateway-side surface gating; M4
// does that in the GraphQL/MCP/metrics layer. This test is a documentation marker
// confirming the API surface separation is in place.
func TestState_EBusSelfPresentDoesNotImplyAdmitted(t *testing.T) {
	t.Skip("AD24 enforcement is at the GraphQL/MCP/metrics consumer level (M4_SOURCE_SELECTION_HINT). The runtimestate package is intentionally agnostic.")
}
