package runtimecontrol

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
)

var errP10CommitFailure = errors.New("synthetic pre-persistence failure")

type p10Store struct {
	Store
	mu             sync.Mutex
	record         ControlRecord
	revision       CatalogRevision
	fail           bool
	adopted        bool
	afterPlan      func()
	driverBarrier  func()
	catalogBarrier func()
}

func (p *p10Store) AdmissionOpen() bool { return true }
func (p *p10Store) Driver(id DriverID) (ControlRecord, error) {
	p.mu.Lock()
	barrier := p.driverBarrier
	p.driverBarrier = nil
	p.mu.Unlock()
	if barrier != nil {
		barrier()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if id != p.record.DriverID {
		return ControlRecord{}, errors.New("unknown synthetic family")
	}
	r := p.record
	r.Current, r.Reserved = cloneTransition(r.Current), cloneTransition(r.Reserved)
	return r, nil
}
func (p *p10Store) Catalog() (ControlCatalog, error) {
	p.mu.Lock()
	barrier := p.catalogBarrier
	p.catalogBarrier = nil
	p.mu.Unlock()
	if barrier != nil {
		barrier()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	r := p.record
	r.Current, r.Reserved = cloneTransition(r.Current), cloneTransition(r.Reserved)
	return ControlCatalog{CatalogRevision: p.revision, Drivers: []ControlRecord{r}}, nil
}
func (p *p10Store) AdvanceCatalog(context.Context) (CatalogRevision, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.revision++
	return p.revision, nil
}
func (p *p10Store) CommitWork(_ context.Context, id DriverID, current, reserved *Transition) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if id != p.record.DriverID {
		return errors.New("wrong family")
	}
	p.record.Current, p.record.Reserved = cloneTransition(current), cloneTransition(reserved)
	return nil
}
func (p *p10Store) Decide(_ context.Context, method Method, req Request, planner Planner) (DesiredView, error) {
	p.mu.Lock()
	if req.ExpectedRevision != p.record.DesiredRevision {
		p.mu.Unlock()
		return DesiredView{}, &Refusal{Code: RefusalRevisionConflict}
	}
	plan, refusal := planner(PlanInput{Method: method, DriverID: req.DriverID, HasRecord: true, Current: cloneTransition(p.record.Current), Reserved: cloneTransition(p.record.Reserved)})
	if refusal != nil {
		p.mu.Unlock()
		return DesiredView{}, refusal
	}
	fail, adopted, hook := p.fail, p.adopted, p.afterPlan
	p.afterPlan = nil
	if !fail || adopted {
		p.record.DesiredRevision++
		p.record.DesiredState = DesiredRunning
		if method == MethodStop {
			p.record.DesiredState = DesiredStopped
		}
		p.record.Current, p.record.Reserved = plan.Current, plan.Reserved
		next := p.record.Current
		if p.record.Reserved != nil {
			next = p.record.Reserved
		}
		next.DesiredRevision, next.Sequence = p.record.DesiredRevision, 1
		if p.record.Reserved != nil {
			next.Sequence = p.record.Current.Sequence + 1
		}
		p.revision++
	}
	view := DesiredView{DesiredState: p.record.DesiredState, DesiredRevision: p.record.DesiredRevision}
	p.mu.Unlock()
	// The store's serialization point has ended; the caller has not yet
	// processed the commit result. No store mutex is held at this barrier.
	if hook != nil {
		hook()
	}
	if fail {
		return DesiredView{}, errP10CommitFailure
	}
	return view, nil
}

func p10Service(t *testing.T, id DriverID, revision DesiredRevision) (*Service, *p10Store, *fakeExec) {
	t.Helper()
	store := &p10Store{record: ControlRecord{DriverID: id, Enabled: true, HasRecord: true, DesiredState: DesiredStopped, DesiredRevision: revision}, revision: 1}
	exec := &fakeExec{}
	svc, err := New(Options{Store: store, Recovery: &fakeRecovery{}, Incarnation: "synthetic", Drivers: []DriverConfig{{DriverID: id, Executor: exec}}})
	if err != nil {
		t.Fatal(err)
	}
	svc.ctx, svc.cancel = context.WithCancel(context.Background())
	// Drive reconciliation explicitly so publication barriers cannot depend on
	// scheduler timing or an unrelated worker's catalog reads.
	svc.started, svc.admitting = true, true
	t.Cleanup(svc.Close)
	if !svc.commitView(svc.ctx, nil, false) {
		t.Fatal("initial publication failed")
	}
	return svc, store, exec
}

func p10Wait(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("barrier watchdog expired")
	}
}

func p10Busy(t *testing.T, err error) {
	t.Helper()
	var refusal *Refusal
	if !errors.As(err, &refusal) || refusal.Code != RefusalTransitionBusy || refusal.Row != 8 {
		t.Fatalf("want row-8 TRANSITION_BUSY, got %v", err)
	}
}

func TestP10FailedCommitsBalanceHolds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		id       DriverID
		revision DesiredRevision
	}{
		{"base", "family.alpha", 11},
		{"driver", "family.beta", 11},
		{"revision", "family.alpha", 17},
	} {
		t.Run(tc.name, func(t *testing.T) { p10FailedCommitsBalanceHolds(t, tc.id, tc.revision) })
	}
}

func p10FailedCommitsBalanceHolds(t *testing.T, id DriverID, revision DesiredRevision) {
	t.Helper()
	svc, store, exec := p10Service(t, id, revision)
	d := svc.drivers[id]
	// Two failed commits, each with a concurrent changing contender in the
	// post-planner/pre-result window. A contender must not acquire a second hold.
	for round := 0; round < 2; round++ {
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		t.Cleanup(func() { unblock(); p10Wait(t, done) })
		store.mu.Lock()
		store.fail = true
		store.afterPlan = func() { close(entered); <-release }
		store.mu.Unlock()
		var failed error
		go func() {
			defer close(done)
			_, failed = svc.Decide(context.Background(), MethodStart, Request{DriverID: d.id, ExpectedRevision: revision})
		}()
		p10Wait(t, entered)
		_, err := svc.Decide(context.Background(), MethodRestart, Request{DriverID: d.id, ExpectedRevision: revision})
		p10Busy(t, err)
		d.mu.Lock()
		holds := d.deciding
		d.mu.Unlock()
		if holds != 1 {
			t.Fatalf("overlapping owner: deciding=%d", holds)
		}
		unblock()
		p10Wait(t, done)
		if !errors.Is(failed, errP10CommitFailure) {
			t.Fatalf("failure = %v", failed)
		}
		d.mu.Lock()
		holds, ambiguous := d.deciding, d.ambiguous
		d.mu.Unlock()
		if holds != 0 || ambiguous != nil {
			t.Fatalf("leaked decision after failed commit: %d %+v", holds, ambiguous)
		}
	}
	if len(svc.EventsSince(0).Events) != 0 {
		t.Fatal("failed commits emitted acceptance")
	}
	store.mu.Lock()
	store.fail = false
	store.mu.Unlock()
	if _, err := svc.Decide(context.Background(), MethodStart, Request{DriverID: d.id, ExpectedRevision: revision}); err != nil {
		t.Fatal(err)
	}
	if progressed, _ := svc.reconcileStep(d); !progressed {
		t.Fatal("reconciliation did not progress")
	}
	if exec.count("start") != 1 {
		t.Fatalf("subsequent starts = %d", exec.count("start"))
	}
}

func TestP10AdoptedPublicationRetainsOwner(t *testing.T) {
	for _, tc := range []struct {
		name     string
		id       DriverID
		revision DesiredRevision
	}{
		{"base", "family.alpha", 11},
		{"driver", "family.beta", 11},
		{"revision", "family.alpha", 17},
	} {
		for _, blockRead := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/block-read-%t", tc.name, blockRead), func(t *testing.T) {
				p10AdoptedPublicationRetainsOwner(t, tc.id, tc.revision, blockRead)
			})
		}
	}
}

func p10AdoptedPublicationRetainsOwner(t *testing.T, id DriverID, revision DesiredRevision, blockRead bool) {
	t.Helper()
	svc, store, _ := p10Service(t, id, revision)
	d := svc.drivers[id]
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); p10Wait(t, done) })
	store.mu.Lock()
	store.fail, store.adopted = true, true
	barrier := func() { close(entered); <-release }
	if blockRead {
		store.driverBarrier = barrier
	} else {
		store.catalogBarrier = barrier
	}
	store.mu.Unlock()
	var failed error
	go func() {
		defer close(done)
		_, failed = svc.Decide(context.Background(), MethodStart, Request{DriverID: d.id, ExpectedRevision: revision})
	}()
	p10Wait(t, entered)
	// Direct marker oracle: deciding is a redundant admission guard, so busy
	// alone cannot detect premature removal of ambiguous ownership.
	d.mu.Lock()
	retained := d.ambiguous != nil && d.ambiguous.resolving && d.deciding == 1
	d.mu.Unlock()
	if !retained {
		t.Error("ambiguous owner cleared before acceptance publication")
	}
	if svc.List().Drivers[0].DesiredRevision != revision {
		t.Error("view published before barrier")
	}
	_, err := svc.Decide(context.Background(), MethodStop, Request{DriverID: d.id, ExpectedRevision: revision + 1})
	p10Busy(t, err)
	// A concurrent readback must return without publishing or waiting for the
	// resolver that owns the acceptance, whether it is reading or publishing.
	readbackDone := make(chan struct{})
	t.Cleanup(func() { unblock(); p10Wait(t, readbackDone) })
	go func() {
		defer close(readbackDone)
		svc.readbackResolved()
	}()
	p10Wait(t, readbackDone)
	if svc.List().Drivers[0].DesiredRevision != revision {
		t.Error("concurrent readback published adopted view before acceptance")
	}
	unblock()
	p10Wait(t, done)
	if !errors.Is(failed, errP10CommitFailure) {
		t.Fatalf("commit result = %v", failed)
	}
	page := svc.EventsSince(0)
	if page.Resync || len(page.Events) != 1 {
		t.Fatalf("want one retained acceptance: %+v", page)
	}
	event := page.Events[0]
	if event.Kind != EventDesiredAccepted || event.DriverID != id || event.DesiredRevision != revision+1 || event.DesiredState != DesiredRunning {
		t.Fatalf("acceptance = %+v", event)
	}
	if svc.List().Drivers[0].DesiredRevision != revision+1 {
		t.Fatal("adopted view not published")
	}
	d.mu.Lock()
	holds, ambiguous := d.deciding, d.ambiguous
	d.mu.Unlock()
	if holds != 0 || ambiguous != nil {
		t.Fatalf("owner not released: %d %+v", holds, ambiguous)
	}
	store.mu.Lock()
	store.fail, store.adopted = false, false
	store.mu.Unlock()
	if _, err := svc.Decide(context.Background(), MethodStop, Request{DriverID: d.id, ExpectedRevision: revision + 1}); err != nil {
		t.Fatalf("post-publication admission: %v", err)
	}
}

// p10TwoDriverStore composes two synthetic records into one catalog, as the
// production store does. Only the first driver's read is held by the barrier.
type p10TwoDriverStore struct {
	*p10Store
	other *p10Store
}

func (p *p10TwoDriverStore) Driver(id DriverID) (ControlRecord, error) {
	if id == p.other.record.DriverID {
		return p.other.Driver(id)
	}
	return p.p10Store.Driver(id)
}

func (p *p10TwoDriverStore) Catalog() (ControlCatalog, error) {
	catalog, err := p.p10Store.Catalog()
	if err != nil {
		return ControlCatalog{}, err
	}
	other, err := p.other.Catalog()
	catalog.Drivers = append(catalog.Drivers, other.Drivers...)
	return catalog, err
}

func TestP10TwoResolverAcceptanceOrdering(t *testing.T) {
	const revision DesiredRevision = 11
	a := &p10Store{record: ControlRecord{DriverID: "family.alpha", Enabled: true, HasRecord: true, DesiredState: DesiredStopped, DesiredRevision: revision}, revision: 1}
	b := &p10Store{record: ControlRecord{DriverID: "family.beta", Enabled: true, HasRecord: true, DesiredState: DesiredStopped, DesiredRevision: revision}, revision: 1}
	store := &p10TwoDriverStore{p10Store: a, other: b}
	svc, err := New(Options{Store: store, Recovery: &fakeRecovery{}, Incarnation: "synthetic", Drivers: []DriverConfig{
		{DriverID: a.record.DriverID, Executor: &fakeExec{}},
		{DriverID: b.record.DriverID, Executor: &fakeExec{}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	svc.ctx, svc.cancel = context.WithCancel(context.Background())
	svc.started, svc.admitting = true, true
	t.Cleanup(svc.Close)
	if !svc.commitView(svc.ctx, nil, false) {
		t.Fatal("initial publication failed")
	}
	// Both ambiguous commits have been adopted by readback. Their acceptance
	// events are still owned by the independent resolvers below.
	for _, p := range []*p10Store{a, b} {
		p.record.DesiredState = DesiredRunning
		p.record.DesiredRevision++
		d := svc.drivers[p.record.DriverID]
		d.mu.Lock()
		d.deciding = 1
		d.ambiguous = &ambiguousDecision{method: MethodStart, expected: revision}
		d.ambiguousHeld.Store(true)
		d.mu.Unlock()
	}
	a.revision++
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); p10Wait(t, done) })
	a.driverBarrier = func() { close(entered); <-release }
	go func() {
		defer close(done)
		svc.resolveAmbiguous([]*driverState{svc.drivers[a.record.DriverID]})
	}()
	p10Wait(t, entered)
	// Resolver B skips A's in-progress marker and adopts B. This must finish
	// while A is blocked, without exposing A's adopted desired revision.
	svc.readbackResolved()
	view := svc.List()
	if view.Drivers[0].DesiredRevision != revision || view.Drivers[0].DesiredState != DesiredStopped {
		t.Errorf("resolver B exposed A before acceptance: %+v", view)
	}
	if view.Drivers[1].DesiredRevision != revision+1 || view.Drivers[1].DesiredState != DesiredRunning {
		t.Errorf("resolver B did not publish B: %+v", view)
	}
	page := svc.EventsSince(0)
	if page.Resync || len(page.Events) != 1 || page.Events[0].Kind != EventDesiredAccepted || page.Events[0].DriverID != b.record.DriverID || page.Events[0].DesiredRevision != revision+1 || view.EventCursor != page.Events[0].Cursor {
		t.Errorf("resolver B acceptance = %+v, view = %+v", page, view)
	}
	d := svc.drivers[a.record.DriverID]
	d.mu.Lock()
	retained := d.deciding == 1 && d.ambiguous != nil && d.ambiguous.resolving
	d.mu.Unlock()
	if !retained {
		t.Error("resolver B released A's ownership")
	}
	unblock()
	p10Wait(t, done)
	view = svc.List()
	page = svc.EventsSince(0)
	if page.Resync || len(page.Events) != 2 {
		t.Fatalf("want both acceptances without a gap: %+v", page)
	}
	event := page.Events[1]
	if event.Kind != EventDesiredAccepted || event.DriverID != a.record.DriverID || event.DesiredRevision != revision+1 || event.DesiredState != DesiredRunning || view.EventCursor != event.Cursor || view.Revision != event.CatalogRevision {
		t.Fatalf("resolver A acceptance = %+v, view = %+v", event, view)
	}
	for _, entry := range view.Drivers {
		if entry.DesiredRevision != revision+1 || entry.DesiredState != DesiredRunning {
			t.Errorf("adopted view missing: %+v", entry)
		}
		d := svc.drivers[entry.DriverID]
		d.mu.Lock()
		released := d.deciding == 0 && d.ambiguous == nil
		d.mu.Unlock()
		if !released {
			t.Errorf("owner not released for %s", entry.DriverID)
		}
	}
}

func TestP10RecoveredCleanupCorrelation(t *testing.T) {
	type identity struct {
		id         DriverID
		epoch      SourceEpoch
		generation DriverGeneration
		revision   DesiredRevision
		sequence   LifecycleSequence
	}
	base := identity{"family.alpha", "historical.alpha", 3, 11, 7}
	variants := []struct {
		name     string
		identity identity
	}{{"base", base}}
	for _, field := range []string{"driver", "epoch", "generation", "revision", "sequence"} {
		v := base
		switch field {
		case "driver":
			v.id = "family.beta"
		case "epoch":
			v.epoch = "historical.beta"
		case "generation":
			v.generation = 5
		case "revision":
			v.revision = 17
		case "sequence":
			v.sequence = 13
		}
		variants = append(variants, struct {
			name     string
			identity identity
		}{field, v})
	}
	for _, kind := range []TransitionKind{KindStart, KindRestart} {
		for _, semantic := range []bool{false, true} {
			for _, variant := range variants {
				t.Run(fmt.Sprintf("%s/semantic-%t/%s", kind, semantic, variant.name), func(t *testing.T) {
					v := variant.identity
					svc, store, exec := p10Service(t, v.id, v.revision)
					d := svc.drivers[v.id]
					transition := Transition{Kind: kind, Phase: PhaseActive, Epoch: v.epoch, Generation: v.generation, DesiredRevision: v.revision, Sequence: v.sequence, NativeClosePending: true, SemanticCleanupPending: true, AttemptsUsed: svc.cleanupLimit() - 1, DeadlineUTC: time.Now().Add(svc.budget)}
					store.mu.Lock()
					store.record.DesiredState = DesiredRunning
					store.record.DesiredRevision = v.revision
					store.record.Current = &transition
					store.revision++
					store.mu.Unlock()
					exec.setStop(func(_ context.Context, c LifecycleCorrelation) StopOutcome {
						if c.DriverID != v.id || c.Epoch != v.epoch || c.Generation != v.generation || c.Sequence != v.sequence {
							t.Errorf("cleanup correlation = %+v, want %+v", c, v)
						}
						r, err := store.Driver(v.id)
						if err != nil || r.Current.AttemptsUsed != svc.cleanupLimit() {
							t.Error("cleanup effect preceded durable charge")
						}
						return StopOutcome{NativeClosed: semantic, SemanticCleaned: false}
					})
					svc.reconcileStep(d)
					if exec.count("stop") != 1 || exec.count("start") != 0 {
						t.Fatalf("unexpected executor calls: %+v", exec.snapshot())
					}
					events := svc.EventsSince(0).Events
					if len(events) != 1 {
						t.Fatalf("failure event count: %+v", events)
					}
					e := events[0]
					reason := drivermanager.ReasonCloseUnconfirmed
					outcome := "CLOSE_UNCONFIRMED"
					if semantic {
						reason = drivermanager.ReasonRetryExhausted
						outcome = "CLEANUP_STALLED"
					}
					if e.Kind != EventObservedChanged || e.ObservedState != drivermanager.ObservedFailed || e.Reason != reason || e.DriverID != v.id || e.Epoch != v.epoch || e.Generation != v.generation || e.DesiredRevision != v.revision {
						t.Fatalf("failure event = %+v, want %+v reason %s", e, v, reason)
					}
					// Events omit sequence; check the installed correlation directly as an
					// independent oracle rather than claiming event coverage of that field.
					d.mu.Lock()
					corr := d.corr
					d.mu.Unlock()
					if corr.DriverID != v.id || corr.Epoch != v.epoch || corr.Generation != v.generation || corr.Sequence != v.sequence {
						t.Fatalf("installed correlation = %+v, want %+v", corr, v)
					}
					diags := svc.Diagnostics(v.id)
					if len(diags) != 1 || diags[0].Outcome != outcome || diags[0].DesiredRevision != v.revision {
						t.Fatalf("cleanup diagnostic = %+v", diags)
					}
					r, _ := store.Driver(v.id)
					if r.Current.Epoch != v.epoch || r.Current.Generation != v.generation || r.Current.Sequence != v.sequence || r.Current.DesiredRevision != v.revision || !r.Current.SemanticCleanupPending || r.Current.NativeClosePending == semantic {
						t.Fatalf("lost native evidence: %+v", r.Current)
					}
				})
			}
		}
	}
}

// The second clock read after Start returns is the deadline revalidation in
// settle's callback, while d.mu is held, immediately before stageObservation.
func TestP10StartSettlementConcurrentPublication(t *testing.T) {
	for _, typed := range []bool{true, false} {
		t.Run(fmt.Sprintf("typed-%t", typed), func(t *testing.T) {
			const id DriverID = "family.alpha"
			store := &p10Store{record: ControlRecord{DriverID: id, Enabled: true, HasRecord: true, DesiredState: DesiredRunning, DesiredRevision: 11}, revision: 1}
			exec := &fakeExec{}
			svc, err := New(Options{Store: store, Recovery: &fakeRecovery{}, Incarnation: "synthetic", Drivers: []DriverConfig{{DriverID: id, Executor: exec}}})
			if err != nil {
				t.Fatal(err)
			}
			svc.ctx, svc.cancel = context.WithCancel(context.Background())
			// Cancel without taking driver locks even if the watchdog finds a
			// deadlock. Close is checked after both goroutines finish below.
			t.Cleanup(svc.cancel)
			if !svc.commitView(svc.ctx, nil, false) {
				t.Fatal("initial publication failed")
			}
			settling, resumeSettlement := make(chan struct{}), make(chan struct{})
			publishing, resumePublication := make(chan struct{}), make(chan struct{})
			var releaseSettlement, releasePublication sync.Once
			unblockSettlement := func() { releaseSettlement.Do(func() { close(resumeSettlement) }) }
			unblockPublication := func() { releasePublication.Do(func() { close(resumePublication) }) }
			t.Cleanup(unblockSettlement)
			t.Cleanup(unblockPublication)
			var returned atomic.Bool
			var clockReads atomic.Int32
			svc.now = func() time.Time {
				if returned.Load() && clockReads.Add(1) == 2 {
					close(settling)
					<-resumeSettlement
				}
				return time.Now()
			}
			exec.setStart(func(context.Context, LifecycleCorrelation) error {
				returned.Store(true)
				return nil
			})
			d := svc.drivers[id]
			settled := make(chan struct{})
			go func() {
				defer close(settled)
				if typed {
					transition := Transition{Kind: KindStart, Phase: PhaseActive, Epoch: "synthetic.start", Generation: 1, DesiredRevision: 11, Sequence: 1, NativeClosePending: true, SemanticCleanupPending: true, DeadlineUTC: time.Now().Add(svc.budget)}
					store.mu.Lock()
					store.record.Current = &transition
					store.mu.Unlock()
					a := svc.newAttempt(svc.corr(d, transition), transition.DeadlineUTC, transition.Sequence)
					defer a.cancel()
					svc.runTypedAttempt(d, transition, a)
				} else {
					svc.runUntyped(d)
				}
			}()
			p10Wait(t, settling)
			store.mu.Lock()
			store.catalogBarrier = func() {
				// publish owns viewMu; settlement already owns d.mu.
				close(publishing)
				<-resumePublication
			}
			store.mu.Unlock()
			published := make(chan struct{})
			go func() {
				defer close(published)
				svc.publish(nil)
			}()
			p10Wait(t, publishing)
			unblockSettlement()
			unblockPublication()
			p10Wait(t, published)
			p10Wait(t, settled)
			view, err := svc.Get(id)
			if err != nil || view.ObservedState != drivermanager.ObservedRunning {
				t.Fatalf("settled view = %+v, error = %v", view, err)
			}
			if exec.count("start") != 1 {
				t.Fatalf("starts = %d", exec.count("start"))
			}
			closed := make(chan struct{})
			go func() { svc.Close(); close(closed) }()
			p10Wait(t, closed)
		})
	}
}

// A Service assembled without a driver map must still publish; the held-
// intent guard may only consult drivers that exist.
func TestP10PublishToleratesUnregisteredDriver(t *testing.T) {
	for _, id := range []DriverID{"fam.alpha", "fam.beta"} {
		store := &p10Store{record: ControlRecord{DriverID: id, Enabled: true, HasRecord: true, DesiredState: DesiredRunning, DesiredRevision: 2}, revision: 3}
		s := &Service{store: store, ctx: context.Background(), order: []DriverID{id}, events: newEventLog(8),
			observed: map[DriverID]observation{id: {state: drivermanager.ObservedRunning, reason: drivermanager.ReasonNone}}}
		s.view.Store(&Catalog{})
		if !s.publish(nil) {
			t.Fatalf("%s: publish refused", id)
		}
		if got := s.List(); got.Revision != 3 || len(got.Drivers) != 1 || got.Drivers[0].DesiredRevision != 2 {
			t.Fatalf("%s: unexpected view %+v", id, got)
		}
	}
}

// p10OutageStore fails the read of the driver record, the read of the catalog,
// or both, while the matching switch is set.
type p10OutageStore struct {
	*p10Store
	recordDown, catalogDown atomic.Bool
}

func (p *p10OutageStore) Driver(id DriverID) (ControlRecord, error) {
	if p.recordDown.Load() {
		return ControlRecord{}, errors.New("synthetic record read failure")
	}
	return p.p10Store.Driver(id)
}

func (p *p10OutageStore) Catalog() (ControlCatalog, error) {
	if p.catalogDown.Load() {
		return ControlCatalog{}, errors.New("synthetic catalog read failure")
	}
	return p.p10Store.Catalog()
}

// p10OutageService is p10Service behind an outage store. A deferred publication
// is retried only when the test asks for it.
func p10OutageService(t *testing.T, id DriverID, revision DesiredRevision) (*Service, *p10OutageStore) {
	t.Helper()
	svc, inner, _ := p10Service(t, id, revision)
	store := &p10OutageStore{p10Store: inner}
	svc.store = store
	svc.retryDelay = func(int) time.Duration { return time.Hour }
	return svc, store
}

func p10Released(t *testing.T, svc *Service, id DriverID) {
	t.Helper()
	d := svc.drivers[id]
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.deciding != 0 || d.ambiguous != nil || d.ambiguousHeld.Load() {
		t.Fatalf("hold of %s not ended: deciding=%d ambiguous=%+v", id, d.deciding, d.ambiguous)
	}
}

var p10Identities = []struct {
	name     string
	id       DriverID
	revision DesiredRevision
}{
	{"base", "family.alpha", 11},
	{"driver", "family.beta", 11},
	{"revision", "family.alpha", 17},
}

// The record of the driver cannot be read while its decision is held. The hold
// ends, and the last published view has the adopted state and revision.
func TestP10UnreadDecisionPublishesAdoptedIntent(t *testing.T) {
	cases := []struct {
		name     string
		id       DriverID
		revision DesiredRevision
		method   Method
	}{
		{"base", "family.alpha", 11, MethodStart},
		{"driver", "family.beta", 11, MethodStart},
		{"revision", "family.alpha", 17, MethodStart},
		{"desired-state", "family.alpha", 11, MethodStop},
	}
	for _, tc := range cases {
		for _, deferred := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deferred-%t", tc.name, deferred), func(t *testing.T) {
				svc, store := p10OutageService(t, tc.id, tc.revision)
				before, want := DesiredStopped, DesiredRunning
				if tc.method == MethodStop {
					before, want = DesiredRunning, DesiredStopped
					store.mu.Lock()
					store.record.DesiredState = before
					store.revision++
					store.mu.Unlock()
					if !svc.commitView(svc.ctx, nil, false) {
						t.Fatal("running view not published")
					}
				}
				initial, notify := svc.List(), svc.EventNotify()
				store.mu.Lock()
				store.fail, store.adopted = true, true
				if deferred {
					store.afterPlan = func() { store.catalogDown.Store(true) }
				}
				store.mu.Unlock()
				store.recordDown.Store(true)
				_, err := svc.Decide(context.Background(), tc.method, Request{DriverID: tc.id, ExpectedRevision: tc.revision})
				if !errors.Is(err, errP10CommitFailure) {
					t.Fatalf("commit result = %v", err)
				}
				p10Released(t, svc, tc.id)
				if deferred {
					if got := svc.List().Drivers[0]; got.DesiredRevision != tc.revision || got.DesiredState != before {
						t.Fatalf("view changed without a publication: %+v", got)
					}
					store.catalogDown.Store(false)
					if !svc.commitView(svc.ctx, nil, true) {
						t.Fatal("deferred publication refused")
					}
				}
				view := svc.List()
				if got := view.Drivers[0]; got.DriverID != tc.id || got.DesiredState != want || got.DesiredRevision != tc.revision+1 {
					t.Fatalf("last published view = %+v, want %s at %d", got, want, tc.revision+1)
				}
				// One resync marker tells event readers to reload that view.
				page := svc.EventsSince(initial.EventCursor)
				if !page.Resync || len(page.Events) != 0 || view.EventCursor != initial.EventCursor+1 || page.Next != view.EventCursor {
					t.Fatalf("resync = %+v, view cursor %d after %d", page, view.EventCursor, initial.EventCursor)
				}
				select {
				case <-notify:
				default:
					t.Fatal("event readers were not woken")
				}
			})
		}
	}
}

// Every unread hold of one settlement ends before its publication, beside a
// readable decision that keeps its hold until its acceptance is published.
func TestP10UnreadAndReadDecisionsShareOnePublication(t *testing.T) {
	for _, unread := range [][]bool{{true, true}, {true, false}, {false, true}} {
		t.Run(fmt.Sprint(unread), func(t *testing.T) {
			const revision DesiredRevision = 11
			a := &p10Store{record: ControlRecord{DriverID: "family.alpha", Enabled: true, HasRecord: true, DesiredState: DesiredStopped, DesiredRevision: revision}, revision: 1}
			b := &p10Store{record: ControlRecord{DriverID: "family.beta", Enabled: true, HasRecord: true, DesiredState: DesiredStopped, DesiredRevision: revision}, revision: 1}
			store := &p10TwoDriverStore{p10Store: a, other: b}
			svc, err := New(Options{Store: store, Recovery: &fakeRecovery{}, Incarnation: "synthetic", Drivers: []DriverConfig{
				{DriverID: a.record.DriverID, Executor: &fakeExec{}},
				{DriverID: b.record.DriverID, Executor: &fakeExec{}},
			}})
			if err != nil {
				t.Fatal(err)
			}
			svc.ctx, svc.cancel = context.WithCancel(context.Background())
			svc.started, svc.admitting = true, true
			t.Cleanup(svc.Close)
			if !svc.commitView(svc.ctx, nil, false) {
				t.Fatal("initial publication failed")
			}
			readable := map[DriverID]bool{}
			for i, p := range []*p10Store{a, b} {
				id := p.record.DriverID
				p.record.DesiredState = DesiredRunning
				p.record.DesiredRevision++
				d := svc.drivers[id]
				d.deciding, d.ambiguous = 1, &ambiguousDecision{method: MethodStart, expected: revision}
				d.ambiguousHeld.Store(true)
				if unread[i] {
					p.driverBarrier = func() {}
				} else {
					readable[id] = true
				}
			}
			a.revision++
			svc.store = &p10SelectiveStore{p10TwoDriverStore: store, unread: map[DriverID]bool{a.record.DriverID: unread[0], b.record.DriverID: unread[1]}}
			svc.readbackResolved()
			view := svc.List()
			for _, entry := range view.Drivers {
				if entry.DesiredState != DesiredRunning || entry.DesiredRevision != revision+1 {
					t.Errorf("adopted intent not published: %+v", entry)
				}
				p10Released(t, svc, entry.DriverID)
			}
			page := svc.EventsSince(0)
			if !page.Resync {
				t.Fatalf("no resync marker: %+v", page)
			}
			accepted := svc.EventsSince(view.EventCursor - uint64(len(readable))).Events
			if len(accepted) != len(readable) {
				t.Fatalf("acceptances = %+v, want %v", accepted, readable)
			}
			for _, e := range accepted {
				if e.Kind != EventDesiredAccepted || !readable[e.DriverID] || e.DesiredRevision != revision+1 {
					t.Errorf("acceptance = %+v", e)
				}
			}
		})
	}
}

// p10SelectiveStore fails the record read of the listed drivers.
type p10SelectiveStore struct {
	*p10TwoDriverStore
	unread map[DriverID]bool
}

func (p *p10SelectiveStore) Driver(id DriverID) (ControlRecord, error) {
	if p.unread[id] {
		return ControlRecord{}, errors.New("synthetic record read failure")
	}
	return p.p10TwoDriverStore.Driver(id)
}

// p10StartStore adds the empty recovery envelope that Start reads.
type p10StartStore struct{ *p10Store }

func (p10StartStore) Recovery() *RecoveryMaterial { return nil }

// p10StartRecovery runs a hook at the restore step, which Start takes after its
// first catalog read and before it builds the initial observations.
type p10StartRecovery struct {
	*fakeRecovery
	restore func()
}

func (p p10StartRecovery) RestoreEmpty(context.Context) error {
	p.restore()
	return nil
}

// p10HeldBeforeStart returns an unstarted service with one adopted decision that
// is still held.
func p10HeldBeforeStart(t *testing.T, id DriverID, revision DesiredRevision, restore func()) (*Service, *p10Store) {
	t.Helper()
	store := &p10Store{record: ControlRecord{DriverID: id, Enabled: true, HasRecord: true, DesiredState: DesiredRunning, DesiredRevision: revision + 1}, revision: 1}
	svc, err := New(Options{Store: p10StartStore{store}, Recovery: p10StartRecovery{&fakeRecovery{}, restore}, Incarnation: "synthetic",
		Drivers: []DriverConfig{{DriverID: id, Executor: &fakeExec{}}}})
	if err != nil {
		t.Fatal(err)
	}
	d := svc.drivers[id]
	d.deciding, d.ambiguous = 1, &ambiguousDecision{method: MethodStart, expected: revision}
	d.ambiguousHeld.Store(true)
	return svc, store
}

func p10RequireAcceptedOnce(t *testing.T, svc *Service, id DriverID, revision DesiredRevision) {
	t.Helper()
	got, err := svc.Get(id)
	if err != nil || got.DesiredState != DesiredRunning || got.DesiredRevision != revision+1 {
		t.Fatalf("view = %+v, error = %v", got, err)
	}
	var accepted []Event
	for _, e := range svc.EventsSince(0).Events {
		if e.Kind == EventDesiredAccepted {
			accepted = append(accepted, e)
		}
	}
	if len(accepted) != 1 || accepted[0].DriverID != id || accepted[0].DesiredRevision != revision+1 || accepted[0].DesiredState != DesiredRunning {
		t.Fatalf("acceptance = %+v", accepted)
	}
	p10Released(t, svc, id)
}

// Start runs while a held decision is being settled: either the settlement is
// still reading the record, or Start is publishing its first view under the view
// lock when the settlement asks for it.
func TestP10StartConcurrentWithHeldSettlement(t *testing.T) {
	for _, tc := range p10Identities {
		for _, startPublishing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/start-publishing-%t", tc.name, startPublishing), func(t *testing.T) {
				reading, resume := make(chan struct{}), make(chan struct{})
				settled := make(chan struct{})
				var svc *Service
				var store *p10Store
				settle := func() {
					go func() {
						defer close(settled)
						svc.resolveAmbiguous([]*driverState{svc.drivers[tc.id]})
					}()
					p10Wait(t, reading)
				}
				svc, store = p10HeldBeforeStart(t, tc.id, tc.revision, func() {
					if !startPublishing {
						return
					}
					store.mu.Lock()
					defer store.mu.Unlock()
					// The next catalog read is inside Start's publication.
					store.catalogBarrier = func() {
						settle()
						close(resume)
					}
				})
				store.driverBarrier = func() { close(reading); <-resume }
				started := make(chan error, 1)
				done := make(chan struct{})
				if startPublishing {
					go func() { started <- svc.Start(context.Background()); close(done) }()
				} else {
					// Start must finish while the settlement is still reading;
					// its context has to exist for the settlement to publish.
					svc.ctx = context.Background()
					settle()
					go func() { started <- svc.Start(context.Background()); close(done) }()
				}
				p10Wait(t, done)
				if err := <-started; err != nil {
					t.Fatal(err)
				}
				if !startPublishing {
					close(resume)
				}
				p10Wait(t, settled)
				p10RequireAcceptedOnce(t, svc, tc.id, tc.revision)
				closed := make(chan struct{})
				go func() { svc.Close(); close(closed) }()
				p10Wait(t, closed)
			})
		}
	}
}

// The lock order of Start is observable: a settlement holds the driver lock and
// takes the view lock, so Start must not hold the view lock while it waits for
// the driver lock.
func TestP10StartWaitsForTheDriverLockWithoutTheViewLock(t *testing.T) {
	for _, tc := range p10Identities {
		t.Run(tc.name, func(t *testing.T) {
			restoring, proceed := make(chan struct{}), make(chan struct{})
			svc, _ := p10HeldBeforeStart(t, tc.id, tc.revision, func() { close(restoring); <-proceed })
			started := make(chan error, 1)
			go func() { started <- svc.Start(context.Background()) }()
			p10Wait(t, restoring)
			d := svc.drivers[tc.id]
			d.mu.Lock()
			close(proceed)
			p10WaitStartBlockedOnLock(t)
			free := svc.viewMu.TryLock()
			if free {
				svc.viewMu.Unlock()
			}
			d.mu.Unlock()
			if !free {
				t.Fatal("Start holds the view lock while it waits for the driver lock")
			}
			select {
			case err := <-started:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Start did not return")
			}
			svc.resolveAmbiguous([]*driverState{d})
			p10RequireAcceptedOnce(t, svc, tc.id, tc.revision)
			svc.Close()
		})
	}
}

func p10WaitStartBlockedOnLock(t *testing.T) {
	t.Helper()
	buffer := make([]byte, 1<<20)
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		for _, stack := range strings.Split(string(buffer[:runtime.Stack(buffer, true)]), "\n\n") {
			if strings.Contains(stack, "(*Service).start(") && strings.Contains(stack, "sync.(*Mutex).Lock") {
				return
			}
		}
	}
	t.Fatal("Start did not reach the driver lock")
}

// A changing STOP is refused only while the acceptance of the previous decision
// is still to be published.
func TestP10ChangingStopWaitsOnlyForAcceptancePublication(t *testing.T) {
	for _, tc := range p10Identities {
		for _, pending := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/pending-%t", tc.name, pending), func(t *testing.T) {
				svc, store := p10OutageService(t, tc.id, tc.revision)
				store.catalogDown.Store(pending)
				if _, err := svc.Decide(context.Background(), MethodStart, Request{DriverID: tc.id, ExpectedRevision: tc.revision}); err != nil {
					t.Fatal(err)
				}
				stop := Request{DriverID: tc.id, ExpectedRevision: tc.revision + 1}
				if pending {
					// A failed retry keeps the refusal.
					for range 2 {
						_, err := svc.Decide(context.Background(), MethodStop, stop)
						p10Busy(t, err)
						if svc.commitView(svc.ctx, nil, true) {
							t.Fatal("published without a catalog")
						}
					}
					if len(svc.EventsSince(0).Events) != 0 || svc.List().Drivers[0].DesiredRevision != tc.revision {
						t.Fatal("acceptance visible before its publication")
					}
					store.catalogDown.Store(false)
					if !svc.commitView(svc.ctx, nil, true) {
						t.Fatal("publication refused")
					}
				}
				p10RequireAcceptedOnce(t, svc, tc.id, tc.revision)
				view, err := svc.Decide(context.Background(), MethodStop, stop)
				if err != nil || view.DesiredState != DesiredStopped || view.DesiredRevision != tc.revision+2 {
					t.Fatalf("STOP after publication = %+v, %v", view, err)
				}
			})
		}
	}
}

// Two resolvers meet on one rejected decision. The one that does not own it
// publishes nothing, and the owner has nothing to publish; the next resolution
// refreshes the exposed catalog revision.
func TestP10RejectedDecisionWithTwoResolversRefreshesRevision(t *testing.T) {
	for _, tc := range p10Identities {
		t.Run(tc.name, func(t *testing.T) {
			svc, store, _ := p10Service(t, tc.id, tc.revision)
			d := svc.drivers[tc.id]
			d.deciding, d.ambiguous = 1, &ambiguousDecision{method: MethodStart, expected: tc.revision, fence: true}
			d.ambiguousHeld.Store(true)
			initial := svc.List()
			entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			t.Cleanup(func() { unblock(); p10Wait(t, done) })
			store.mu.Lock()
			store.revision++
			refreshed := store.revision
			store.driverBarrier = func() { close(entered); <-release }
			store.mu.Unlock()
			go func() {
				defer close(done)
				svc.resolveAmbiguous([]*driverState{d})
			}()
			p10Wait(t, entered)
			svc.readbackResolved()
			if got := svc.List(); got.Revision != initial.Revision {
				t.Fatalf("second resolver published over the owner: %+v", got)
			}
			unblock()
			p10Wait(t, done)
			p10Released(t, svc, tc.id)
			svc.readbackResolved()
			view := svc.List()
			if view.Revision != refreshed || view.Drivers[0].Revision != refreshed {
				t.Fatalf("catalog revision = %+v, want %d", view, refreshed)
			}
			if got := view.Drivers[0]; got.DriverID != tc.id || got.DesiredState != DesiredStopped || got.DesiredRevision != tc.revision {
				t.Fatalf("rejected decision changed intent: %+v", got)
			}
			if page := svc.EventsSince(0); page.Resync || len(page.Events) != 0 {
				t.Fatalf("rejected decision emitted: %+v", page)
			}
		})
	}
}
