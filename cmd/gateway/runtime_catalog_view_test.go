package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

// identifiedStatePath returns a state file that holds a synthetic instance GUID.
func identifiedStatePath(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "runtime_state.json")
	if err := os.WriteFile(path, []byte(`{"schema_version":1,"meta":{"instance_guid":"`+rccGUID+`","written_at":"2001-02-03T04:05:06Z"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func newRuntimeCatalogSidecar(t *testing.T, id runtimecontrol.DriverID, enabled bool) *runtimecontrol.Service {
	t.Helper()
	ctx := context.Background()
	store := runtimestate.New(runtimestate.Options{Path: identifiedStatePath(t)})
	if _, err := store.Load(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Stop(ctx) })
	if _, err := store.BootstrapControl(ctx, []runtimestate.ControlDriverConfig{{DriverID: string(id), Enabled: enabled}}); err != nil {
		t.Fatal(err)
	}
	service, err := runtimecontrol.New(runtimecontrol.Options{
		Store: &runtimeControlStore{m: store}, Recovery: rctlNoRecovery{}, Incarnation: "instance-view",
		Drivers: []runtimecontrol.DriverConfig{{DriverID: id, Executor: &rctlCountingExecutor{}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(service.Close)
	return service
}

type syntheticCatalogSource struct {
	mu      sync.Mutex
	catalog life.Catalog
	changed chan struct{}
}

func newSyntheticCatalogSource(t *testing.T) *syntheticCatalogSource {
	source := &syntheticCatalogSource{changed: make(chan struct{})}
	t.Cleanup(func() {
		source.mu.Lock()
		defer source.mu.Unlock()
		close(source.changed)
		source.changed = nil
	})
	return source
}

func (s *syntheticCatalogSource) watch() (life.Catalog, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	catalog := s.catalog
	catalog.Drivers = slices.Clone(catalog.Drivers)
	return catalog, s.changed
}

func (s *syntheticCatalogSource) publish(statuses []life.DriverStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.catalog.Revision++
	s.catalog.Drivers = statuses
	for i := range statuses {
		statuses[i].Revision = s.catalog.Revision
	}
	close(s.changed)
	s.changed = make(chan struct{})
}

func waitForCatalog(t *testing.T, condition func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("catalog did not publish the expected view")
		}
	}
}

func sameRuntimeCatalog(a, b runtimecontrol.Catalog) bool {
	return a.Revision == b.Revision && a.EventCursor == b.EventCursor && slices.Equal(a.Drivers, b.Drivers)
}

func sameRuntimeEntry(a, b rctlWireDriver) bool {
	a.Revision, b.Revision = "", ""
	return a == b
}

func requireCatalogReadback(t *testing.T, call func(string, string) rctlToolResult, list rctlWireList, id string) rctlWireDriver {
	t.Helper()
	for i, entry := range list.Drivers {
		if entry.Revision != list.CatalogRevision || (i > 0 && list.Drivers[i-1].DriverID >= entry.DriverID) {
			t.Fatalf("catalog entries are not ordered under revision %s: %+v", list.CatalogRevision, list.Drivers)
		}
	}
	row := getDeclaredInstanceTest(t, call, id)
	if !slices.Contains(list.Drivers, row) {
		t.Fatalf("readback of %s is absent from list: %+v / %+v", id, row, list)
	}
	return row
}

func TestRuntimeCatalogReadsFollowSignaledPublications(t *testing.T) {
	const sidecarID = "sidecar.sample"
	ref := life.Ref{Driver: "family", Instance: "primary"}
	hostID := declaredHostStatusID(ref)
	source := newSyntheticCatalogSource(t)
	service := newRuntimeCatalogSidecar(t, sidecarID, true)
	waitForCatalog(t, func() bool {
		status, _ := service.Get(sidecarID)
		return status.ObservedState == "RUNNING"
	})
	hostStatus := life.DriverStatus{
		InstanceID: ref.ID(), Enabled: true, DesiredState: life.DesiredRunning, DesiredRevision: 27,
		ObservedState: life.ObservedRunning,
	}
	source.publish([]life.DriverStatus{hostStatus})
	view := newRuntimeCatalogView(service, &declaredInstanceSnapshots{
		refs: map[runtimecontrol.DriverID]life.Ref{hostID: ref}, watch: source.watch,
	})
	initial := view.List()

	// Match a consumer reading after the host has published the loss, without
	// waiting for the gateway follower to be scheduled.
	hostStatus.ObservedState = life.ObservedBackoff
	hostStatus.NextAttempt = 1
	source.publish([]life.DriverStatus{hostStatus})
	got, err := view.Get(hostID)
	if err != nil || got.Revision <= initial.Revision || got.ObservedState != "BACKOFF" ||
		got.NextAttempt != 1 || got.DesiredRevision != 27 {
		t.Fatalf("Get after host publication = %+v, %v; initial catalog = %+v", got, err, initial)
	}

	// A sidecar command that bypasses the composed facade also publishes to
	// its own store before a reader asks the gateway for List.
	ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
	defer cancel()
	desired, err := service.Decide(ctx, runtimecontrol.MethodStop, runtimecontrol.Request{
		DriverID: sidecarID, ExpectedRevision: initial.Drivers[1].DesiredRevision,
	})
	if err != nil {
		t.Fatal(err)
	}
	list := view.List()
	if list.Revision <= got.Revision || len(list.Drivers) != 2 || list.Drivers[1].DriverID != sidecarID ||
		list.Drivers[1].DesiredState != runtimecontrol.DesiredStopped || list.Drivers[1].DesiredRevision != desired.DesiredRevision ||
		list.Drivers[1].Revision != list.Revision || list.Drivers[0].Revision != list.Revision {
		t.Fatalf("List after sidecar publication = %+v; accepted desired = %+v", list, desired)
	}
}

func TestRuntimeCatalogConcurrentObservations(t *testing.T) {
	const sidecarID = "sidecar.sample"
	const primaryID = "family.primary"
	ref := life.Ref{Driver: "family", Instance: "primary"}
	hostID := declaredHostStatusID(ref)
	source := newSyntheticCatalogSource(t)
	service := newRuntimeCatalogSidecar(t, sidecarID, true)
	waitForCatalog(t, func() bool {
		status, _ := service.Get(sidecarID)
		return status.ObservedState == "RUNNING"
	})
	sidecarStart := service.List()
	declarations := &declaredInstanceSnapshots{
		refs: map[runtimecontrol.DriverID]life.Ref{hostID: ref}, watch: source.watch,
		primary: &driverInstanceView{id: primaryID, ref: ref},
	}
	publish := func(attempt int) {
		source.publish([]life.DriverStatus{{
			InstanceID: ref.ID(), Enabled: true, DesiredState: life.DesiredRunning, DesiredRevision: 27,
			ObservedState: life.ObservedBackoff, NextAttempt: attempt,
		}})
	}
	publish(1)
	view := newRuntimeCatalogView(service, declarations)
	first := view.List()
	exposed := map[runtimecontrol.CatalogRevision][]runtimecontrol.DriverStatus{first.Revision: first.Drivers}
	var mu sync.Mutex
	record := func(revision runtimecontrol.CatalogRevision, entries []runtimecontrol.DriverStatus) {
		mu.Lock()
		defer mu.Unlock()
		if prior, ok := exposed[revision]; ok && !slices.Equal(prior, entries) {
			t.Errorf("revision %d reused: %+v / %+v", revision, prior, entries)
		}
		exposed[revision] = entries
	}
	detached := view.List()
	detached.Drivers[0].DriverID = "tampered"
	if !sameRuntimeCatalog(first, view.List()) {
		t.Fatal("List returned mutable publication storage")
	}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			var prior runtimecontrol.CatalogRevision
			for {
				select {
				case <-stop:
					return
				default:
				}
				list := view.List()
				if len(list.Drivers) != 3 || list.Revision < prior {
					t.Errorf("reader lost or rolled back its catalog: %+v", list)
					return
				}
				primary, alias := list.Drivers[0], list.Drivers[1]
				alias.DriverID = primary.DriverID
				if primary.DriverID != primaryID || list.Drivers[1].DriverID != hostID ||
					list.Drivers[2].DriverID != sidecarID || primary != alias {
					t.Errorf("unordered entries or split host identity: %+v", list)
					return
				}
				for _, item := range list.Drivers {
					if item.Revision != list.Revision {
						t.Errorf("entry revision differs from catalog: %+v", list)
						return
					}
				}
				record(list.Revision, list.Drivers)
				got, err := view.Get(primaryID)
				if err != nil || got.Revision < list.Revision || (got.Revision == list.Revision && got != primary) {
					t.Errorf("Get disagrees with List: %+v, %v / %+v", got, err, list)
					return
				}
				prior = got.Revision
			}
		}()
	}
	t.Cleanup(func() {
		close(stop)
		readers.Wait()
	})
	sidecarDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), rctlBound)
		defer cancel()
		_, err := service.Decide(ctx, runtimecontrol.MethodStop, runtimecontrol.Request{
			DriverID: sidecarID, ExpectedRevision: sidecarStart.Drivers[0].DesiredRevision,
		})
		sidecarDone <- err
	}()
	for attempt := 2; attempt <= 40; attempt++ {
		publish(attempt)
	}
	if err := <-sidecarDone; err != nil {
		t.Fatal(err)
	}
	waitForCatalog(t, func() bool {
		catalog := view.List()
		return catalog.Drivers[0].NextAttempt == 40 && catalog.Drivers[2].ObservedState == "STOPPED"
	})
	final := view.List()
	if final.Revision <= first.Revision || final.EventCursor != service.List().EventCursor || final.EventCursor <= first.EventCursor {
		t.Fatalf("final catalog or cursor failed to advance: %+v -> %+v", first, final)
	}
	page := service.EventsSince(final.EventCursor - 1)
	if page.Resync || len(page.Events) != 1 || page.Events[0].Cursor != final.EventCursor {
		t.Fatalf("sidecar cursor %d has no event: %+v", final.EventCursor, page)
	}
	for _, entry := range final.Drivers {
		if got, err := view.Get(entry.DriverID); err != nil || got != entry {
			t.Fatalf("final Get = %+v, %v, want %+v", got, err, entry)
		}
	}
}

func TestRuntimeCatalogRejectsRevisionOverflow(t *testing.T) {
	view := &runtimeCatalogView{primaryInstanceRuntimeControl: primaryInstanceRuntimeControl{
		declaredInstanceRuntimeControl{declarations: &declaredInstanceSnapshots{}},
	}}
	sidecars := runtimecontrol.Catalog{Revision: ^runtimecontrol.CatalogRevision(0)}
	view.publish(life.Catalog{}, sidecars, nil, nil)
	before := view.List()
	view.publish(life.Catalog{Revision: 1}, sidecars, nil, nil)
	if before.Revision != sidecars.Revision || !sameRuntimeCatalog(before, view.List()) {
		t.Fatalf("overflow replaced a committed view: %+v -> %+v", before, view.List())
	}
}

func TestRuntimeCatalogRejectsRegressedSource(t *testing.T) {
	for _, tt := range []struct {
		name     string
		host     life.CatalogRevision
		sidecars runtimecontrol.CatalogRevision
	}{
		{"host rolls back while sidecars advance", 6, 12},
		{"sidecars roll back while host advances", 9, 9},
	} {
		t.Run(tt.name, func(t *testing.T) {
			view := &runtimeCatalogView{primaryInstanceRuntimeControl: primaryInstanceRuntimeControl{
				declaredInstanceRuntimeControl{declarations: &declaredInstanceSnapshots{}},
			}}
			view.publish(life.Catalog{Revision: 7}, runtimecontrol.Catalog{Revision: 10}, nil, nil)
			before := view.List()
			view.publish(life.Catalog{Revision: tt.host}, runtimecontrol.Catalog{Revision: tt.sidecars}, nil, nil)
			if before.Revision != 17 || !sameRuntimeCatalog(before, view.List()) {
				t.Fatalf("regressed input replaced a committed view: %+v -> %+v", before, view.List())
			}
		})
	}
}
