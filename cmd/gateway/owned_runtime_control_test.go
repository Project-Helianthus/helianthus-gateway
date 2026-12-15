package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
)

func (env *rctlEnv) hostControlPath() string {
	return filepath.Join(filepath.Dir(env.statePath), "lifecycle", "runtime-control.json")
}

func (env *rctlEnv) corruptHostControl() {
	env.t.Helper()
	path := env.hostControlPath()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		env.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{malformed"), 0o600); err != nil {
		env.t.Fatal(err)
	}
}

func (env *rctlEnv) hostIntent() (runtimecontrol.DesiredView, uint64) {
	env.t.Helper()
	data, err := os.ReadFile(env.hostControlPath())
	if err != nil {
		env.t.Fatal(err)
	}
	var store struct {
		Mark      uint64 `json:"issued_revision_mark,string"`
		Instances map[string]struct {
			State    runtimecontrol.DesiredState    `json:"desired_state"`
			Revision runtimecontrol.DesiredRevision `json:"desired_revision,string"`
		} `json:"instances"`
	}
	if err := json.Unmarshal(data, &store); err != nil {
		env.t.Fatal(err)
	}
	record, ok := store.Instances[string(heatingRef.ID())]
	if !ok {
		env.t.Fatal("primary instance missing from host control store")
	}
	return runtimecontrol.DesiredView{DesiredState: record.State, DesiredRevision: record.Revision}, store.Mark
}

func (env *rctlEnv) bootWithHostIntent(state runtimecontrol.DesiredState) *rctlEnv {
	env.t.Helper()
	first := env.start(rctlProcessOptions{})
	first.waitObserved(drivermanager.ObservedRunning)
	if state == runtimecontrol.DesiredStopped {
		first.decide(runtimecontrol.MethodStop)
		first.waitObserved(drivermanager.ObservedStopped)
	}
	first.stop()
	before, _ := env.hostIntent()
	if before.DesiredState != state {
		env.t.Fatalf("persisted intent = %s; want %s", before.DesiredState, state)
	}
	next := newRCtlEnv(env.t)
	next.statePath = env.statePath
	return next
}

func (env *rctlEnv) deselectPrimary() {
	env.t.Helper()
	record := m28AdoptedRecord(true)
	for _, id := range append([]runtimecontrol.DriverID{primaryHeatingDriverID}, m28SidecarIDs...) {
		m28Select(env.t, &record, id, false)
	}
	root := filepath.Dir(env.statePath)
	if err := os.WriteFile(filepath.Join(root, portalConfigRecordFile), m28Marshal(env.t, record), 0o600); err != nil {
		env.t.Fatal(err)
	}
}

func (env *rctlEnv) seedCommittedRecovery(material *runtimestate.ControlRecovery) {
	env.t.Helper()
	ctx := context.Background()
	manager := runtimestate.New(runtimestate.Options{Path: env.statePath})
	if _, err := manager.Load(ctx); err != nil {
		env.t.Fatal(err)
	}
	defer func() {
		if err := manager.Stop(ctx); err != nil {
			env.t.Error(err)
		}
	}()
	if err := manager.EagerPersistInstanceGUID(ctx, env.guid, runtimestate.IdentitySourceRuntimeState); err != nil {
		env.t.Fatal(err)
	}
	if _, err := manager.BootstrapControl(ctx, []runtimestate.ControlDriverConfig{{DriverID: string(managedSunSpecID)}}); err != nil {
		env.t.Fatal(err)
	}
	if err := manager.CommitControlRecovery(ctx, material); err != nil {
		env.t.Fatal(err)
	}
}

func TestOwnedInvalidIdentityFailsWithRetainedStop(t *testing.T) {
	env := newRCtlEnv(t).bootWithHostIntent(runtimecontrol.DesiredStopped)
	before, _ := env.hostIntent()
	env.guid = "invalid"
	process := env.start(rctlProcessOptions{mcp: true})
	status := process.waitObserved(drivermanager.ObservedFailed)
	if status.Reason != drivermanager.ReasonConfigInvalid ||
		status.DesiredState != before.DesiredState || status.DesiredRevision != before.DesiredRevision {
		t.Fatalf("invalid identity status = %+v; want FAILED with retained intent %+v", status, before)
	}
	if !errors.Is(process.control.withheld, errPrimarySourceIdentityUnavailable) || process.control.publication != nil {
		t.Fatalf("invalid identity binding: error=%v publication=%v", process.control.withheld, process.control.publication != nil)
	}
	process.stop()
	after, _ := env.hostIntent()
	if after != before || env.dials.Load() != 0 {
		t.Fatalf("invalid identity changed intent from %+v to %+v or opened %d endpoints", before, after, env.dials.Load())
	}
}

func (process *rctlProcess) requireScopedRestoreRefusal(method runtimecontrol.Method, revision runtimecontrol.DesiredRevision) {
	t := process.env.t
	t.Helper()
	args := rctlMutationArgs(primaryHeatingDriverID, strconv.FormatUint(uint64(revision), 10))
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	_, err := process.lifecycle.Control(ctx, method, []byte(args))
	var refusal *runtimecontrol.Refusal
	if !errors.As(err, &refusal) || refusal.Code != runtimecontrol.RefusalFailedPrecondition || refusal.Row != 7 {
		t.Fatalf("%s after failed recovery = %v; want FAILED_PRECONDITION row 7", method, err)
	}
}
