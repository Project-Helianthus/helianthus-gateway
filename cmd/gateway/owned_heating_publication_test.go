package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

type ownedHeatingTestFactory struct {
	recoveryFixtureFactory
	instances chan *ownedHeatingTestInstance
}

func (f *ownedHeatingTestFactory) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	select {
	case instance := <-f.instances:
		return instance, nil
	default:
		return nil, errors.New("unexpected synthetic start")
	}
}

type ownedHeatingTestInstance struct {
	start       chan life.NativeStart
	loss        chan struct{}
	admit       func(life.NativeStart)
	hold        bool
	reject      bool
	unconfirmed bool
	tx          driver.PublicationTransaction
}

func (i *ownedHeatingTestInstance) Start(ctx context.Context, session driver.Session) error {
	start, _ := life.NativeStartFromContext(ctx)
	if i.admit != nil {
		i.admit(start)
	}
	i.start <- start
	if i.reject {
		return errors.New("synthetic start rejected")
	}
	if i.hold {
		var err error
		i.tx, err = session.Publisher().Begin(ctx)
		return err
	}
	return nil
}

func (*ownedHeatingTestInstance) FenceWithdrawal() {}

func (i *ownedHeatingTestInstance) TerminalFailure() <-chan struct{} { return i.loss }

func (i *ownedHeatingTestInstance) Stop(ctx context.Context) driver.CloseReport {
	if i.tx != nil {
		err := i.tx.Abort(ctx)
		return driver.CloseReport{Confirmed: err == nil, Err: err}
	}
	return driver.CloseReport{Confirmed: !i.unconfirmed}
}

func startOwnedHeatingTest(t *testing.T, instances ...*ownedHeatingTestInstance) (context.Context, *host.Site, *ownedHeatingPublication) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := primaryHeatingSourceID(rctlGUID)
	if err != nil {
		t.Fatal(err)
	}
	lines := newRecoveryLines(&driverInstanceView{id: "fixture.primary"}, heatingRef, func(string, ...any) {})
	lifetime := newOwnedHeatingPublication(hub, semreg.SourceID(source), string(lines.prefix), heatingRef, &lines.journal)
	factory := &ownedHeatingTestFactory{
		recoveryFixtureFactory: recoveryFixtureFactory{ref: heatingRef, policy: recoveryFixturePolicy()},
		instances:              make(chan *ownedHeatingTestInstance, len(instances)),
	}
	var unconfirmed bool
	for _, instance := range instances {
		instance.start, instance.loss = make(chan life.NativeStart, 1), make(chan struct{})
		if instance.hold || instance.reject {
			instance.admit = lifetime.admit
		}
		factory.instances <- instance
		unconfirmed = unconfirmed || instance.unconfirmed
	}
	site, err := host.Open(ctx, host.Config{
		StateDir: t.TempDir(), Instances: []host.InstanceConfig{{Kind: heatingRef.Driver, Instance: heatingRef.Instance, Enabled: true}},
	}, recoveryLogFactory{Factory: factory, lines: lines, lent: func(string) bool { return false }, publication: lifetime})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := lifetime.close(); err != nil {
			t.Error(err)
		}
		err := site.Close(ctx)
		if unconfirmed {
			if err == nil || !strings.Contains(err.Error(), "a native close is unproven") {
				t.Errorf("expected host to retain the unconfirmed close, got %v", err)
			}
		} else if err != nil {
			t.Error(err)
		}
	})
	if err := site.Start(lines.context(ctx)); err != nil {
		t.Fatal(err)
	}
	watchCtx, stopWatch := context.WithCancel(ctx)
	followed := make(chan struct{})
	go func() {
		defer close(followed)
		lifetime.follow(watchCtx, func(err error) { t.Error(err) })
	}()
	t.Cleanup(func() {
		stopWatch()
		<-followed
	})
	return ctx, site, lifetime
}

func receiveOwnedHeatingStart(t *testing.T, ctx context.Context, instance *ownedHeatingTestInstance) life.NativeStart {
	t.Helper()
	select {
	case start := <-instance.start:
		if start.InstanceID != heatingRef.ID() || start.Epoch == "" || start.HostGeneration == 0 {
			t.Fatalf("invalid native start: %+v", start)
		}
		return start
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return life.NativeStart{}
	}
}

func ownedHeatingHandle(t *testing.T, lifetime *ownedHeatingPublication, start life.NativeStart) *semhub.Handle {
	t.Helper()
	handle, err := lifetime.publicationHandle(start)
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

func requireOwnedHeatingHandle(t *testing.T, lifetime *ownedHeatingPublication, start life.NativeStart) *semhub.Handle {
	t.Helper()
	handle := ownedHeatingHandle(t, lifetime, start)
	source, _ := primaryHeatingSourceID(rctlGUID)
	info, ok := lifetime.hub.Source(semreg.SourceID(source))
	if handle == nil || !ok || !info.Live || info.Driver != lifetime.driver ||
		handle.Source() != info.Source || info.Epoch != handle.Epoch() || info.Generation != handle.Generation() || len(lifetime.hub.Sources()) != 1 {
		t.Fatalf("handle %v does not own the one live hub source: %+v", handle, info)
	}
	return handle
}

func TestOwnedHeatingPublicationRecoveryAndRestart(t *testing.T) {
	first, refused, replacement, restarted := &ownedHeatingTestInstance{}, &ownedHeatingTestInstance{hold: true}, &ownedHeatingTestInstance{}, &ownedHeatingTestInstance{}
	ctx, site, lifetime := startOwnedHeatingTest(t, first, refused, replacement, restarted)
	start := receiveOwnedHeatingStart(t, ctx, first)
	waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
	if ownedHeatingHandle(t, lifetime, start) != nil || len(lifetime.hub.Sources()) != 0 {
		t.Fatal("host RUNNING alone granted publication authority")
	}
	lifetime.admit(start)
	initial := requireOwnedHeatingHandle(t, lifetime, start)
	publication := m57ThermalPublication()
	if err := publication.declare(lifetime.hub, initial, runtimecontrol.DriverID(lifetime.driver)); err != nil {
		t.Fatal(err)
	}
	publish := func(handle *semhub.Handle, want semreg.ErrorID) {
		t.Helper()
		err := publication.publish(lifetime.hub, handle, m57Mode("heat"))
		if (want == "" && err != nil) || (want != "" && semreg.ErrorIdentifier(err) != want) {
			t.Fatalf("Thermal publication error = %v, want %q", err, want)
		}
	}
	publish(initial, "")
	close(first.loss)
	held := receiveOwnedHeatingStart(t, ctx, refused)
	if ownedHeatingHandle(t, lifetime, held) != nil {
		t.Fatal("source admission before host admission granted authority")
	}
	publish(initial, semreg.StaleDriverGeneration)
	close(refused.loss)
	successor := receiveOwnedHeatingStart(t, ctx, replacement)
	waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
	if start == successor || start.InstanceID != successor.InstanceID || start.Epoch != successor.Epoch || start.HostGeneration != successor.HostGeneration {
		t.Fatalf("expected same-key replacement, got %+v and %+v", start, successor)
	}
	instance, epoch, generation := successor, successor, successor
	instance.InstanceID += ".other"
	epoch.Epoch += ".other"
	generation.HostGeneration++
	foreign := []life.NativeStart{instance, epoch, generation, start}
	for _, changed := range foreign {
		lifetime.admit(changed)
		if ownedHeatingHandle(t, lifetime, successor) != nil {
			t.Fatalf("foreign admission %+v admitted successor %+v", changed, successor)
		}
	}
	lifetime.admit(successor)
	second := requireOwnedHeatingHandle(t, lifetime, successor)
	if second.Epoch() != initial.Epoch() || second.Generation() != initial.Generation()+1 {
		t.Fatalf("recovery advanced the wrong hub key: %s/%d to %s/%d", initial.Epoch(), initial.Generation(), second.Epoch(), second.Generation())
	}
	publish(initial, semreg.StaleDriverGeneration)
	for _, changed := range foreign {
		if err := lifetime.withdraw(changed); err != nil {
			t.Fatal(err)
		}
		if ownedHeatingHandle(t, lifetime, changed) != nil || requireOwnedHeatingHandle(t, lifetime, successor) != second {
			t.Fatalf("foreign attempt %+v accessed or withdrew the successor", changed)
		}
	}
	publish(second, "")
	running := waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
	requireRecoveryFixtureDecision(t, ctx, site, heatingRef, life.MethodRestart, running.DesiredRevision)
	restart := receiveOwnedHeatingStart(t, ctx, restarted)
	waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
	if restart.Epoch == successor.Epoch || ownedHeatingHandle(t, lifetime, restart) != nil {
		t.Fatal("explicit restart did not require a separately admitted epoch")
	}
	publish(second, semreg.StaleSourceEpoch)
	lifetime.admit(restart)
	third := requireOwnedHeatingHandle(t, lifetime, restart)
	if third.Epoch() == second.Epoch() || third.Generation() != 1 {
		t.Fatalf("restart hub key = %s/%d", third.Epoch(), third.Generation())
	}
	publish(second, semreg.StaleSourceEpoch)
	publish(third, "")
	if err := lifetime.withdraw(restart); err != nil {
		t.Fatal(err)
	}
	lifetime.admit(restart)
	if ownedHeatingHandle(t, lifetime, restart) != nil {
		t.Fatal("withdrawn start reopened")
	}
	publish(third, semreg.StaleDriverGeneration)
	running = waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
	requireRecoveryFixtureDecision(t, ctx, site, heatingRef, life.MethodStop, running.DesiredRevision)
	waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedStopped)
}

func TestOwnedHeatingPublicationStopFencesLiveHandle(t *testing.T) {
	instance := &ownedHeatingTestInstance{}
	ctx, site, lifetime := startOwnedHeatingTest(t, instance)
	start := receiveOwnedHeatingStart(t, ctx, instance)
	running := waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
	lifetime.admit(start)
	handle := requireOwnedHeatingHandle(t, lifetime, start)
	publication := m57ThermalPublication()
	if err := publication.declare(lifetime.hub, handle, runtimecontrol.DriverID(lifetime.driver)); err != nil {
		t.Fatal(err)
	}
	if err := publication.publish(lifetime.hub, handle, m57Mode("heat")); err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, ctx, site, heatingRef, life.MethodStop, running.DesiredRevision)
	waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedStopped)
	info, _ := lifetime.hub.Source(handle.Source())
	if ownedHeatingHandle(t, lifetime, start) != nil || info.Live {
		t.Fatal("host stop left publication authority live")
	}
	cut, err := lifetime.hub.CaptureCut(ctx)
	if err != nil || len(cut.NotIncluded) != 1 || cut.NotIncluded[0].Asset != publication.asset || cut.NotIncluded[0].Reason != semhub.CutSourceUnavailable {
		t.Fatalf("Thermal graph after host stop: %+v, %v", cut.NotIncluded, err)
	}
	if err := publication.publish(lifetime.hub, handle, m57Mode("off")); semreg.ErrorIdentifier(err) != semreg.StaleSourceEpoch {
		t.Fatalf("publication after host stop: %v", err)
	}
}

func TestOwnedHeatingPublicationRejectedStartAndUnconfirmedClose(t *testing.T) {
	t.Run("rejected start", func(t *testing.T) {
		rejected := &ownedHeatingTestInstance{reject: true}
		ctx, site, lifetime := startOwnedHeatingTest(t, rejected)
		start := receiveOwnedHeatingStart(t, ctx, rejected)
		waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedFailed)
		if ownedHeatingHandle(t, lifetime, start) != nil || len(lifetime.hub.Sources()) != 0 {
			t.Fatal("rejected start granted authority")
		}
	})
	t.Run("unconfirmed close", func(t *testing.T) {
		first, blocked := &ownedHeatingTestInstance{unconfirmed: true}, &ownedHeatingTestInstance{}
		ctx, site, lifetime := startOwnedHeatingTest(t, first, blocked)
		start := receiveOwnedHeatingStart(t, ctx, first)
		waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
		lifetime.admit(start)
		handle := requireOwnedHeatingHandle(t, lifetime, start)
		close(first.loss)
		failed := waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedFailed)
		info, _ := lifetime.hub.Source(handle.Source())
		if failed.Reason != life.ReasonCloseUnconfirmed || ownedHeatingHandle(t, lifetime, start) != nil || info.Live {
			t.Fatalf("unconfirmed close left publication authority: %+v, %+v", failed, info)
		}
		if _, err := site.SetDesired(ctx, heatingRef, life.MethodRestart, failed.DesiredRevision); err == nil {
			t.Fatal("host allowed restart over an unconfirmed close")
		}
		select {
		case <-blocked.start:
			t.Fatal("unconfirmed close allowed a successor start")
		default:
		}
	})
}
