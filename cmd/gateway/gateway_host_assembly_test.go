package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// TestGatewayHostRegistrationCopiesIdentityFields varies every field of the
// host instance identity.
//
//   - Kind: hostInstancesFromDescriptors copies DriverID. Replacing
//     family.alpha with family.beta changes Kind and leaves Enabled.
//   - Instance: gatewayHostConfig copies Instance, and an empty key becomes
//     primary. Replacing sample.one with sample.two changes only that key.
//   - Enabled: hostInstancesFromDescriptors copies Disposition. Replacing
//     enabled with disabled changes Enabled and leaves Kind.
//   - Transport: gatewayHostConfig copies the transport document. Replacing
//     the east document with the west document changes Transport and leaves
//     Options.
//   - Options: gatewayHostConfig copies the options document. Replacing the
//     first document with the second changes Options and leaves Transport.
//   - StateDir: gatewayHostConfig uses the directory of RuntimeStatePath.
//     An empty path selects /data. A file path selects its parent, not the
//     file and not a sibling directory.
func TestGatewayHostRegistrationCopiesIdentityFields(t *testing.T) {
	enabled := hostInstancesFromDescriptors([]runtimecontrol.Descriptor{{
		DriverID: "family.alpha", Disposition: runtimecontrol.DispositionEnabled,
	}})
	renamed := hostInstancesFromDescriptors([]runtimecontrol.Descriptor{{
		DriverID: "family.beta", Disposition: runtimecontrol.DispositionEnabled,
	}})
	disabled := hostInstancesFromDescriptors([]runtimecontrol.Descriptor{{
		DriverID: "family.alpha", Disposition: runtimecontrol.DispositionDisabled,
	}})
	if enabled[0].Kind != "family.alpha" || enabled[0].Enabled != true || enabled[0].Instance != "primary" {
		t.Fatalf("enabled identity = %+v", enabled[0])
	}
	if renamed[0].Kind != "family.beta" || renamed[0].Enabled != true {
		t.Fatalf("renamed identity = %+v; Kind must follow DriverID and Enabled must stay", renamed[0])
	}
	if disabled[0].Kind != "family.alpha" || disabled[0].Enabled != false {
		t.Fatalf("disabled identity = %+v; Enabled must follow Disposition and Kind must stay", disabled[0])
	}

	east := json.RawMessage(`{"lane":"east"}`)
	west := json.RawMessage(`{"lane":"west"}`)
	firstOptions := json.RawMessage(`{"limit":1}`)
	secondOptions := json.RawMessage(`{"limit":2}`)
	withEast := gatewayHostConfig("", []gatewayHostInstance{{
		Kind: "family.sample", Instance: "sample.one", Enabled: true, Transport: east, Options: firstOptions,
	}})
	withWest := gatewayHostConfig("", []gatewayHostInstance{{
		Kind: "family.sample", Instance: "sample.two", Enabled: true, Transport: west, Options: firstOptions,
	}})
	withSecondOptions := gatewayHostConfig("", []gatewayHostInstance{{
		Kind: "family.sample", Instance: "sample.one", Enabled: true, Transport: east, Options: secondOptions,
	}})
	if withEast.Instances[0].Instance != "sample.one" || withWest.Instances[0].Instance != "sample.two" || withEast.Instances[0].Kind != withWest.Instances[0].Kind {
		t.Fatalf("instance key did not change alone: %+v %+v", withEast.Instances[0], withWest.Instances[0])
	}
	if !bytesEqual(withEast.Instances[0].Transport, east) || bytesEqual(withEast.Instances[0].Transport, withWest.Instances[0].Transport) || !bytesEqual(withEast.Instances[0].Options, withWest.Instances[0].Options) {
		t.Fatalf("transport document did not change alone: %+v %+v", withEast.Instances[0], withWest.Instances[0])
	}
	if !bytesEqual(withSecondOptions.Instances[0].Options, secondOptions) || bytesEqual(withSecondOptions.Instances[0].Options, withEast.Instances[0].Options) || !bytesEqual(withSecondOptions.Instances[0].Transport, withEast.Instances[0].Transport) {
		t.Fatalf("options document did not change alone: %+v %+v", withEast.Instances[0], withSecondOptions.Instances[0])
	}
	filled := gatewayHostConfig("", []gatewayHostInstance{{Kind: "family.sample", Enabled: true}})
	if filled.Instances[0].Instance != "primary" {
		t.Fatalf("empty instance key = %q; want primary", filled.Instances[0].Instance)
	}

	if got := gatewayHostConfig("", nil).StateDir; got != "/data" {
		t.Fatalf("empty runtime state path directory = %q; want /data", got)
	}
	dir := t.TempDir()
	sibling := filepath.Join(filepath.Dir(dir), "other-state")
	path := filepath.Join(dir, "runtime_state.json")
	if got := gatewayHostConfig(path, nil).StateDir; got != dir || got == path || got == sibling {
		t.Fatalf("state directory = %q; want the parent %q of the runtime state file", got, dir)
	}
}

func bytesEqual(left, right []byte) bool { return string(left) == string(right) }

// TestGatewayHostRegistrationStartsTwoInstancesOfOneKind varies the instance
// key of one driver kind. Planning only the first key would leave sample.two
// unmatched and out of the plan.
func TestGatewayHostRegistrationStartsTwoInstancesOfOneKind(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	kind := "family.sample"
	instances := []gatewayHostInstance{
		{Kind: kind, Instance: "sample.one", Enabled: true},
		{Kind: kind, Instance: "sample.two", Enabled: true},
	}
	opened, err := openGatewayHost(ctx, filepath.Join(dir, "runtime_state.json"), instances, gatewayHostTestFactory{kind: driver.DriverKind(kind)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := opened.Close(context.Background()); err != nil {
			t.Errorf("close host: %v", err)
		}
	})
	if unmatched := opened.Unmatched(); len(unmatched) != 0 {
		t.Fatalf("unmatched = %v; both instances have a factory", unmatched)
	}
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	want := []string{"family.sample/sample.one", "family.sample/sample.two"}
	if got := opened.planned(); !slices.Equal(got, want) {
		t.Fatalf("planned = %v; want %v", got, want)
	}
}

// TestGatewayHostRegistrationLeavesEnabledOptionsUnmatched varies Enabled.
// An enabled option with no factory is unmatched and is not planned. A
// disabled option is planned and is not unmatched. Swapping the two flags
// swaps those results.
func TestGatewayHostRegistrationLeavesEnabledOptionsUnmatched(t *testing.T) {
	instances := []gatewayHostInstance{
		{Kind: "family.alpha", Instance: "primary", Enabled: true},
		{Kind: "family.beta", Instance: "primary", Enabled: false},
	}
	opened := openHostForTest(t, instances)
	if got, want := opened.Unmatched(), []string{"family.alpha/primary"}; !slices.Equal(got, want) {
		t.Fatalf("unmatched = %v; want %v", got, want)
	}
	if got, want := opened.planned(), []string{"family.beta/primary"}; !slices.Equal(got, want) {
		t.Fatalf("planned = %v; want %v", got, want)
	}
	swapped := []gatewayHostInstance{
		{Kind: "family.alpha", Instance: "primary", Enabled: false},
		{Kind: "family.beta", Instance: "primary", Enabled: true},
	}
	again := openHostForTest(t, swapped)
	if got, want := again.Unmatched(), []string{"family.beta/primary"}; !slices.Equal(got, want) {
		t.Fatalf("swapped unmatched = %v; want %v", got, want)
	}
	if got, want := again.planned(), []string{"family.alpha/primary"}; !slices.Equal(got, want) {
		t.Fatalf("swapped planned = %v; want %v", got, want)
	}
}

// TestGatewayHostRegistrationRepeatsTheSameAdmission opens the same configured
// instances twice. The unmatched set and the plan stay equal across the two
// lifecycles.
func TestGatewayHostRegistrationRepeatsTheSameAdmission(t *testing.T) {
	instances := []gatewayHostInstance{
		{Kind: "family.alpha", Instance: "primary", Enabled: true},
		{Kind: "family.beta", Instance: "primary", Enabled: false},
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "runtime_state.json")
	openOnce := func() (unmatched, planned []string) {
		t.Helper()
		opened, err := openGatewayHost(context.Background(), path, instances)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := opened.Close(context.Background()); err != nil {
				t.Errorf("close host: %v", err)
			}
		}()
		if err := opened.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		return append([]string(nil), opened.Unmatched()...), append([]string(nil), opened.planned()...)
	}
	firstUnmatched, firstPlanned := openOnce()
	secondUnmatched, secondPlanned := openOnce()
	if !reflect.DeepEqual(firstUnmatched, secondUnmatched) || !reflect.DeepEqual(firstPlanned, secondPlanned) {
		t.Fatalf("lifecycles differ: unmatched %v vs %v; planned %v vs %v", firstUnmatched, secondUnmatched, firstPlanned, secondPlanned)
	}
}

// TestGatewayHostRegistrationAdmitsConfiguredInstances uses the driver options
// the process composition registers. An enabled option is unmatched when no
// factory is selected. A disabled option is planned. Dropping either class
// fails the partition.
func TestGatewayHostRegistrationAdmitsConfiguredInstances(t *testing.T) {
	cfg := ebusgateway.Config{PortalConfigRoot: t.TempDir()}
	sidecars := prepareManagedSidecars(context.Background(), cfg, nil, "fixture", openGatewayPortalConfigRuntime(cfg))
	if len(sidecars.hostInstances) == 0 {
		t.Fatal("configured driver options produced no host instances")
	}
	opened := openHostForTest(t, sidecars.hostInstances)
	var wantUnmatched, wantPlanned []string
	seen := map[string]bool{}
	for _, instance := range sidecars.hostInstances {
		if instance.Kind == "" || instance.Instance == "" {
			t.Fatalf("incomplete identity %+v", instance)
		}
		id := instance.Kind + "/" + instance.Instance
		if seen[id] {
			t.Fatalf("duplicate host instance %s", id)
		}
		seen[id] = true
		if instance.Enabled {
			wantUnmatched = append(wantUnmatched, id)
			continue
		}
		wantPlanned = append(wantPlanned, id)
	}
	if !slices.Equal(opened.Unmatched(), wantUnmatched) {
		t.Fatalf("unmatched = %v; want enabled options %v", opened.Unmatched(), wantUnmatched)
	}
	gotPlanned := append([]string(nil), opened.planned()...)
	slices.Sort(wantPlanned)
	slices.Sort(gotPlanned)
	if !slices.Equal(gotPlanned, wantPlanned) {
		t.Fatalf("planned = %v; want disabled options %v", gotPlanned, wantPlanned)
	}
}

// TestGatewayHostShutdownWritesCheckpointInPlace is the process shutdown
// path. The close writes the host checkpoint into the state directory and no
// test hook moves anything aside: identity and lifecycle are still there after
// the process is joined, and the test removes the directory afterwards.
func TestGatewayHostShutdownWritesCheckpointInPlace(t *testing.T) {
	dir := t.TempDir()
	cfg := ebusgateway.Config{RuntimeStatePath: filepath.Join(dir, "runtime_state.json")}
	shell, err := newGatewayProcessShell(context.Background(), &cfg)
	if err != nil {
		t.Fatal(err)
	}
	shell.sidecars = &managedSidecars{hostInstances: []gatewayHostInstance{{Kind: "family.alpha", Instance: "primary", Enabled: false}}}
	if err := shell.acquireSemRegHost(nil); err != nil {
		t.Fatal(err)
	}
	if shell.semregHost == nil {
		t.Fatal("host was not opened")
	}
	if err := shell.runShutdown(nil); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	for _, name := range []string{"identity", "lifecycle"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("%s after shutdown: %v; the checkpoint is written in place", name, err)
		}
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("remove state directory after the process is joined: %v", err)
	}
}

// TestGatewayHostCloseReturnsTheCheckpointError pins that the close path
// returns the error the host close returns and never reports success because
// something else happened: a checkpoint that cannot be written is an error.
func TestGatewayHostCloseReturnsTheCheckpointError(t *testing.T) {
	dir := t.TempDir()
	opened, err := openGatewayHost(context.Background(), filepath.Join(dir, "runtime_state.json"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := opened.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	// A directory where the checkpoint's temporary file belongs makes the write fail.
	blocker := filepath.Join(dir, "identity", "checkpoint.json.tmp")
	if err := os.MkdirAll(blocker, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := opened.Close(context.Background()); err == nil {
		t.Fatal("Close = nil; a checkpoint that cannot be written is a close error")
	}
}

func TestGatewayHostStateDirUnavailableIsNarrow(t *testing.T) {
	root := t.TempDir()
	state := filepath.Join(root, "state")
	other := filepath.Join(root, "other", "x")
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"mkdir of the state directory", &os.PathError{Op: "mkdir", Path: state, Err: syscall.EACCES}, true},
		{"mkdir below the state directory", &os.PathError{Op: "mkdir", Path: filepath.Join(state, "lifecycle"), Err: syscall.EROFS}, true},
		{"path through a file", &os.PathError{Op: "open", Path: filepath.Join(state, "local-identity.json"), Err: syscall.ENOTDIR}, true},
		{"write refused in an existing directory", &os.PathError{Op: "open", Path: filepath.Join(state, "local-identity.json.1.tmp"), Err: syscall.EACCES}, true},
		{"operation not permitted in an existing directory", &os.PathError{Op: "open", Path: filepath.Join(state, "local-identity.json.1.tmp"), Err: syscall.EPERM}, true},
		{"read-only existing directory", &os.PathError{Op: "open", Path: filepath.Join(state, "local-identity.json.1.tmp"), Err: syscall.EROFS}, true},
		{"read error of a record", &os.PathError{Op: "open", Path: filepath.Join(state, "local-identity.json"), Err: syscall.EIO}, false},
		{"mkdir elsewhere", &os.PathError{Op: "mkdir", Path: other, Err: syscall.EACCES}, false},
		{"permission denied elsewhere", &os.PathError{Op: "open", Path: other, Err: syscall.EACCES}, false},
		{"not a path error", errors.New("local identity record is damaged"), false},
	}
	for _, tc := range cases {
		if got := gatewayHostStateDirUnavailable(tc.err, state); got != tc.want {
			t.Errorf("%s: unavailable = %v; want %v", tc.name, got, tc.want)
		}
	}
}

// TestGatewayHostRegistrationSkipsAnExistingUnwritableStateDirectory opens the
// real host on a directory that already exists and cannot be written. Creating
// the identity file is refused, and the process continues with no host, the
// same outcome as a directory that cannot be created.
func TestGatewayHostRegistrationSkipsAnExistingUnwritableStateDirectory(t *testing.T) {
	root := t.TempDir()
	state := filepath.Join(root, "state")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(state, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(state, 0o700) })

	path := filepath.Join(state, "runtime_state.json")
	opened, err := openGatewayHost(context.Background(), path, nil)
	if err == nil {
		if closeErr := opened.Close(context.Background()); closeErr != nil {
			t.Errorf("close host: %v", closeErr)
		}
		t.Fatal("host open on an existing unwritable state directory succeeded")
	}
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) || filepath.Dir(pathErr.Path) != state || !strings.HasPrefix(filepath.Base(pathErr.Path), "local-identity.json") || !errors.Is(pathErr.Err, os.ErrPermission) {
		t.Fatalf("open error = %v; want permission denied creating the identity file in %s", err, state)
	}
	if !gatewayHostStateDirUnavailable(err, state) {
		t.Fatalf("open error = %v; an existing unwritable state directory is skipped", err)
	}

	cfg := ebusgateway.Config{RuntimeStatePath: path}
	shell, err := newGatewayProcessShell(context.Background(), &cfg)
	if err != nil {
		t.Fatal(err)
	}
	shell.sidecars = &managedSidecars{hostInstances: []gatewayHostInstance{{Kind: "family.alpha", Instance: "primary", Enabled: false}}}
	if err := shell.acquireSemRegHost(nil); err != nil {
		t.Fatalf("unwritable state directory returned %v; the process continues", err)
	}
	if shell.semregHost != nil {
		t.Fatal("unwritable state directory opened a host")
	}
	if err := shell.runShutdown(nil); err != nil {
		t.Fatalf("shutdown = %v", err)
	}
}

func TestGatewayHostRegistrationSkipsAnUnusableStateDirectory(t *testing.T) {
	root := t.TempDir()
	blocker := filepath.Join(root, "blocked")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := ebusgateway.Config{RuntimeStatePath: filepath.Join(blocker, "runtime_state.json")}
	shell, err := newGatewayProcessShell(context.Background(), &cfg)
	if err != nil {
		t.Fatal(err)
	}
	shell.sidecars = &managedSidecars{hostInstances: []gatewayHostInstance{{Kind: "family.alpha", Instance: "primary", Enabled: false}}}
	if err := shell.acquireSemRegHost(nil); err != nil {
		t.Fatalf("unusable state directory returned %v; the process continues", err)
	}
	if shell.semregHost != nil {
		t.Fatal("unusable state directory opened a host")
	}
	if err := shell.runShutdown(nil); err != nil {
		t.Fatalf("shutdown = %v", err)
	}
}

func TestGatewayHostRefusesConflictingSourceContexts(t *testing.T) {
	instances, refused := flaggedFieldbusInstances(t, combinedFieldbusFlags(t, nil)...)
	if len(instances) != 3 || len(refused) != 0 {
		t.Fatalf("valid source contexts: host instances = %v, refusals = %v", instances, refused)
	}
	for _, tc := range []struct {
		name string
		edit func(map[string]any)
	}{
		{"source order", func(route map[string]any) { route["source"] = 1 }},
		{"source endpoint", func(route map[string]any) { route["endpoint"] = "01" }},
		{"conflicting destination", func(route map[string]any) { route["destination"] = 245 }},
		{"unknown destination", func(route map[string]any) { route["destination"] = 0 }},
		{"conflicting epoch", func(route map[string]any) { route["epoch"] = route["epoch"].(float64) + 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var contexts []map[string]any
			for _, doc := range fieldbusInstanceDocuments(t) {
				if doc.Name != "link-two-sources" {
					continue
				}
				for name, raw := range doc.GatewayOptions {
					if !strings.HasSuffix(name, "-context") {
						continue
					}
					var text string
					if err := json.Unmarshal(raw, &text); err != nil {
						text = string(raw)
					}
					if err := json.Unmarshal([]byte(text), &contexts); err != nil {
						t.Fatal(err)
					}
				}
			}
			if len(contexts) != 2 {
				t.Fatalf("source contexts = %v", contexts)
			}
			tc.edit(contexts[1])
			raw, err := json.Marshal(contexts)
			if err != nil {
				t.Fatal(err)
			}
			instances, refused := flaggedFieldbusInstances(t, combinedFieldbusFlags(t,
				map[string]map[string]string{"link-two-sources": {"context": string(raw)}})...)
			if len(instances) != 2 || !slices.Equal(refused, []runtimecontrol.DriverID{fieldbusStatusIDs()[fieldbusLINK]}) {
				t.Fatalf("host instances = %v, refusals = %v", instances, refused)
			}
		})
	}
}

func TestGatewayHostFencesTerminalProviderFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		family fieldbusFamily
	}{
		{"PCS", fieldbusPCS},
		{"LINK", fieldbusLINK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testGatewayHostTerminalFailure(t, tc.family)
		})
	}
}

func testGatewayHostTerminalFailure(t *testing.T, family fieldbusFamily) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	t.Cleanup(cancel)
	env, hub := newRCtlEnv(t), newTestSemanticHub(t)
	cfg := useGatewayFlags(t, combinedFieldbusFlags(t, nil)...)
	sidecars := prepareManagedSidecars(ctx, cfg, hub, env.guid, nil)
	instances, refused := configuredFieldbusInstances(declaredFieldbusInstances(flag.CommandLine))
	if len(refused) != 0 || len(instances) != 3 {
		t.Fatalf("host instances = %v, refusals = %v", instances, refused)
	}
	refs := make([]life.Ref, len(instances))
	factory := terminalProviderTestFactory{
		Factory: gatewayDriverFactories()[0],
		started: make(map[driver.InstanceKey]chan *terminalProviderTestInstance),
	}
	for i, instance := range instances {
		refs[i] = life.Ref{Driver: driver.DriverKind(instance.Kind), Instance: driver.InstanceKey(instance.Instance)}
		factory.started[refs[i].Instance] = make(chan *terminalProviderTestInstance, 1)
	}
	affected := refs[family]
	factory.affected = affected.Instance
	host, err := openGatewayHost(ctx, env.statePath, sidecars.hostInstances, &factory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := host.site.WaitInitial(ctx); err != nil {
		t.Fatal(err)
	}
	control := startDeclaredInstanceTestControl(t, ctx, env, hub, sidecars, host)
	call := serveDeclaredInstanceTools(t, control)
	id := string(fieldbusStatusIDs()[family])
	type entry struct {
		rctlWireDriver
		Recovery json.RawMessage `json:"recovery"`
	}
	readRuntimeList := func() entry {
		t.Helper()
		result := call(mcp.RuntimeControlListTool, `{}`)
		var list struct{ Drivers []entry }
		if err := json.Unmarshal(result.data, &list); err != nil || result.isError {
			t.Fatalf("runtime list = %+v, decode error = %v", result, err)
		}
		i := slices.IndexFunc(list.Drivers, func(got entry) bool { return got.DriverID == id })
		if i < 0 {
			t.Fatalf("runtime list is missing %s", id)
		}
		return list.Drivers[i]
	}
	assertRuntimeList := func(got entry, state life.ObservedState, reason life.ReasonCode, want *portal.ConfigDriverRecovery) {
		t.Helper()
		if got.ObservedState != string(state) || got.Reason != string(reason) {
			t.Fatalf("runtime list %s = %s/%s, want %s/%s", id, got.ObservedState, got.Reason, state, reason)
		}
		if want == nil {
			if got.Recovery != nil {
				t.Fatalf("runtime list %s recovery = %s, want absent", id, got.Recovery)
			}
			return
		}
		var recovery portal.ConfigDriverRecovery
		if err := json.Unmarshal(got.Recovery, &recovery); err != nil || recovery != *want {
			t.Fatalf("runtime list %s recovery = %s, want %+v", id, got.Recovery, *want)
		}
	}

	evidence := gatewayEvidenceSurface{tree: host.site.Tree()}
	read := func(ref life.Ref, instance *terminalProviderTestInstance) (tree.Value, error) {
		return evidence.Read(ctx, hookMemberKey(string(ref.Driver), ref.Instance, instance.root, "point"))
	}
	assertReadable := func(ref life.Ref, instance *terminalProviderTestInstance) {
		t.Helper()
		value, err := read(ref, instance)
		if err != nil || string(value.Encoded) != instance.value {
			t.Fatalf("retained value for %s = %q, %v; want %q", ref, value.Encoded, err, instance.value)
		}
	}
	assertUnavailable := func(ref life.Ref, instance *terminalProviderTestInstance) {
		t.Helper()
		value, err := read(ref, instance)
		if err != nil || value.Status != tree.StatusUnavailable || len(value.Encoded) != 0 || len(value.Raw) != 0 {
			t.Fatalf("retired evidence for %s = %+v, %v; want unavailable without a sample", ref, value, err)
		}
	}
	before := make([]life.Status, len(refs))
	admitted := make([]*terminalProviderTestInstance, len(refs))
	for i, ref := range refs {
		before[i] = waitForGatewayHostState(t, ctx, host, ref, life.ObservedRunning)
		admitted[i] = <-factory.started[ref.Instance]
		assertReadable(ref, admitted[i])
	}

	source := admitted[family]
	assertRuntimeList(readRuntimeList(), life.ObservedRunning, life.ReasonNone, nil)
	factory.absent.Store(true)
	close(source.failed)
	// Keep the fixture absent until the list has shown BACKOFF and at least one
	// reopen has failed. A retry can advance while MCP reads the snapshot.
	for {
		status, changed, err := host.site.Watch(affected)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == life.ObservedBackoff {
			got := readRuntimeList()
			select {
			case <-changed:
				continue
			default:
			}
			if status.Reason != life.ReasonRetryScheduled || status.DesiredState != life.DesiredRunning ||
				status.DesiredRevision != before[family].DesiredRevision || status.NextAttempt < 1 ||
				status.NextAttemptUTC.IsZero() || !source.fenced.Load() {
				t.Fatalf("backoff = %+v, initial = %+v, fenced = %t", status, before[family], source.fenced.Load())
			}
			class, cause := life.FailureClass("OTHER"), ""
			if status.NextAttempt > 1 {
				failure := (declaredRecoveryOpenError{}).FailureDetail()
				class, cause = failure.Class, failure.Cause
			} else if status.Epoch != before[family].Epoch || status.Generation != before[family].Generation {
				t.Fatalf("first backoff = %+v, initial = %+v", status, before[family])
			}
			assertRuntimeList(got, life.ObservedBackoff, life.ReasonRetryScheduled, &portal.ConfigDriverRecovery{
				Attempt: status.NextAttempt, NextAttemptAt: status.NextAttemptUTC.UTC().Format(time.RFC3339Nano),
				LastFailureClass: string(class), LastFailureCause: cause,
			})
			assertUnavailable(affected, source)
			t.Logf("runtime list %s showed BACKOFF with recovery attempt %d", id, status.NextAttempt)
			if status.NextAttempt > 1 {
				break
			}
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("absent interface status = %+v, want another scheduled attempt: %v", status, ctx.Err())
		}
	}
	factory.absent.Store(false)
	recovered := waitForGatewayHostState(t, ctx, host, affected, life.ObservedRunning)
	assertRuntimeList(readRuntimeList(), life.ObservedRunning, life.ReasonNone, nil)
	replacement := <-factory.started[affected.Instance]
	if recovered.DesiredRevision != before[family].DesiredRevision || replacement == source {
		t.Fatalf("recovery did not replace the provider under the original desired revision: before %+v, after %+v", before[family], recovered)
	}
	if source.closes.Load() != 1 {
		t.Fatalf("retired instance closed %d times", source.closes.Load())
	}
	if err := source.registerValue(); !errors.Is(err, tree.ErrFenced) {
		t.Fatalf("late retained value registration = %v, want fenced generation", err)
	}
	assertReadable(affected, replacement)
	t.Logf("runtime list %s returned to RUNNING at the original desired revision", id)

	for i, ref := range refs {
		if ref == affected {
			continue
		}
		status, err := host.site.Snapshot(ref)
		if err != nil || status.ObservedState != life.ObservedRunning ||
			status.Epoch != before[i].Epoch || status.Generation != before[i].Generation ||
			admitted[i].fenced.Load() || admitted[i].closes.Load() != 0 {
			t.Fatalf("peer status for %s = %+v, initial = %+v, err = %v", ref, status, before[i], err)
		}
		assertReadable(ref, admitted[i])
	}
}

func waitForGatewayHostState(t *testing.T, ctx context.Context, host *gatewayHost, ref life.Ref, want life.ObservedState) life.Status {
	t.Helper()
	for {
		status, changed, err := host.site.Watch(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == want {
			return status
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("%s status = %+v, want %s: %v", ref, status, want, ctx.Err())
		}
	}
}

// The registered factory still plans and constructs each profile. The synthetic
// instance exercises the same SemReg interface without opening a receiver.
type terminalProviderTestFactory struct {
	driver.Factory
	started  map[driver.InstanceKey]chan *terminalProviderTestInstance
	affected driver.InstanceKey
	absent   atomic.Bool
	serial   atomic.Uint64
}

func (f *terminalProviderTestFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := f.Factory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	if _, ok := instance.(driver.TerminalFailureSource); !ok {
		return nil, errors.New("configured instance has no terminal failure signal")
	}
	started := f.started[plan.Instance]
	if started == nil {
		return nil, errors.New("unexpected configured instance")
	}
	return &terminalProviderTestInstance{
		failed: make(chan struct{}), started: started, value: fmt.Sprintf("%s/%d", plan.Instance, f.serial.Add(1)),
		absent: plan.Instance == f.affected && f.absent.Load(),
	}, nil
}

type terminalProviderTestInstance struct {
	failed  chan struct{}
	started chan *terminalProviderTestInstance
	fenced  atomic.Bool
	closes  atomic.Int32
	native  driver.NativeRegistry
	root    driver.NodeRef
	value   string
	absent  bool
}

func (i *terminalProviderTestInstance) Start(ctx context.Context, session driver.Session) error {
	if i.absent {
		return declaredRecoveryOpenError{}
	}
	i.native = session.Native()
	rooted, ok := i.native.(interface{ Root() driver.NodeRef })
	if !ok {
		return errors.New("native registry has no instance root")
	}
	i.root = rooted.Root()
	if err := i.registerValue(); err != nil {
		return err
	}
	select {
	case i.started <- i:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (i *terminalProviderTestInstance) registerValue() error {
	return i.native.ReadMember(i.root, hookMemberSpec("point", "unit.test"), func(context.Context) ([]byte, error) {
		return []byte(i.value), nil
	})
}

func (i *terminalProviderTestInstance) TerminalFailure() <-chan struct{} { return i.failed }
func (i *terminalProviderTestInstance) FenceWithdrawal()                 { i.fenced.Store(true) }
func (i *terminalProviderTestInstance) Stop(context.Context) driver.CloseReport {
	i.closes.Add(1)
	return driver.CloseReport{Confirmed: true}
}

func openHostForTest(t *testing.T, instances []gatewayHostInstance) *gatewayHost {
	t.Helper()
	dir := t.TempDir()
	opened, err := openGatewayHost(context.Background(), filepath.Join(dir, "runtime_state.json"), instances)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := opened.Close(context.Background()); err != nil {
			t.Errorf("close host: %v", err)
		}
	})
	if err := opened.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "lifecycle")); err != nil {
		t.Fatalf("host state directory: %v", err)
	}
	return opened
}

type gatewayHostTestFactory struct{ kind driver.DriverKind }

func (f gatewayHostTestFactory) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{f.kind}}
}

func (f gatewayHostTestFactory) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	if !config.Enabled {
		return nil, nil
	}
	return []driver.InstancePlan{{Driver: f.kind, Instance: driver.InstanceKey(config.Instance)}}, nil
}

func (f gatewayHostTestFactory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return gatewayHostTestInstance{}, nil
}

type gatewayHostTestInstance struct{}

func (gatewayHostTestInstance) Start(context.Context, driver.Session) error { return nil }
func (gatewayHostTestInstance) FenceWithdrawal()                            {}
func (gatewayHostTestInstance) Stop(context.Context) driver.CloseReport {
	return driver.CloseReport{Confirmed: true}
}

// TestTrustedOperatorHomesFollowTheInstallationGrant varies every field of a
// grant and of the instance it names. Each case is refused by the comparison of
// the grant's owner with the one publisher of its home.
//
//   - driver, instance: the grant names another instance than the owner.
//   - home: the grant names a home of nobody, of a sibling or of the host.
//   - sole publisher: a second instance publishes in the same home.
func TestTrustedOperatorHomesFollowTheInstallationGrant(t *testing.T) {
	first := gatewayHostInstance{Kind: "family.alpha", Instance: "station", Enabled: true, asset: "asset:first"}
	sibling := gatewayHostInstance{Kind: "family.beta", Instance: "station", Enabled: true, asset: "asset:sibling"}
	derived := gatewayHostInstance{Kind: "family.alpha", Instance: "other"}
	sharing := gatewayHostInstance{Kind: "family.gamma", Instance: "station", asset: "asset:first"}
	const valid = `{"driver":"family.alpha","instance":"station","home":"asset:first"}`
	instances := []gatewayHostInstance{first, sibling, derived}
	for name, tc := range map[string]struct {
		document  string
		instances []gatewayHostInstance
		want      []semreg.AssetID
		refused   bool
	}{
		"no file":           {"", instances, nil, false},
		"empty":             {`[]`, instances, nil, false},
		"granted":           {`[` + valid + `]`, instances, []semreg.AssetID{"asset:first"}, false},
		"derived home":      {`[{"driver":"family.alpha","instance":"other","home":"` + string(gatewayInstanceAsset("family.alpha", "other")) + `"}]`, instances, []semreg.AssetID{gatewayInstanceAsset("family.alpha", "other")}, false},
		"other driver":      {`[{"driver":"family.beta","instance":"station","home":"asset:first"}]`, instances, nil, true},
		"other instance":    {`[{"driver":"family.alpha","instance":"other","home":"asset:first"}]`, instances, nil, true},
		"sibling home":      {`[{"driver":"family.alpha","instance":"station","home":"asset:sibling"}]`, instances, nil, true},
		"home of nobody":    {`[{"driver":"family.alpha","instance":"station","home":"asset:nobody"}]`, instances, nil, true},
		"installation home": {`[{"driver":"family.alpha","instance":"station","home":"asset:installation"}]`, instances, nil, true},
		"shared home":       {`[` + valid + `]`, append(slices.Clone(instances), sharing), nil, true},
		"named twice":       {`[` + valid + `,` + valid + `]`, instances, nil, true},
		"no instance":       {`[` + valid + `]`, nil, nil, true},
		"missing member":    {`[{"driver":"family.alpha","instance":"station"}]`, instances, nil, true},
		"unknown member":    {`[{"driver":"family.alpha","instance":"station","home":"asset:first","source":"source:other"}]`, instances, nil, true},
		"repeated member":   {`[{"driver":"family.beta","driver":"family.alpha","instance":"station","home":"asset:first"}]`, instances, nil, true},
		"other case":        {`[{"Driver":"family.alpha","instance":"station","home":"asset:first"}]`, instances, nil, true},
		"not a string":      {`[{"driver":"family.alpha","instance":1,"home":"asset:first"}]`, instances, nil, true},
		"not an array":      {valid, instances, nil, true},
		"trailing document": {`[` + valid + `][]`, instances, nil, true},
		"truncated":         {`[` + valid, instances, nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			if tc.document != "" {
				if err := os.WriteFile(filepath.Join(root, operatorHomeGrantsFile), []byte(tc.document), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			bindGatewayTrustedHost(root)
			t.Cleanup(clearGatewayTrustedHost)
			got, err := trustedOperatorHomes(instanceHomes(tc.instances))
			if !slices.Equal(got, tc.want) || (err != nil) != tc.refused {
				t.Fatalf("trusted homes = %v, %v, want %v and refused=%t", got, err, tc.want, tc.refused)
			}
			clearGatewayTrustedHost()
			if got, err := trustedOperatorHomes(instanceHomes(tc.instances)); len(got) != 0 || err != nil {
				t.Fatalf("a closed configuration still grants %v, %v", got, err)
			}
		})
	}

	root := t.TempDir()
	target := filepath.Join(t.TempDir(), "elsewhere.json")
	if err := errors.Join(os.WriteFile(target, []byte(`[]`), 0o600), os.Symlink(target, filepath.Join(root, operatorHomeGrantsFile))); err != nil {
		t.Fatal(err)
	}
	if _, err := loadOperatorHomeGrants(root); err == nil {
		t.Fatal("a symbolic link was followed")
	}
}
