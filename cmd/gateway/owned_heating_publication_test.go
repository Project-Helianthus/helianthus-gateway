package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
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
	// fenced runs before the host stops the instance. A test that breaks the
	// host's store there expects reconciliation failures: they are logged.
	fenced func()
	// stateDir is the state directory of the host that runs the instance.
	stateDir string
	// clock is the clock of that host. A test that breaks the host's store
	// through it expects reconciliation failures too.
	clock life.Clock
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

func (i *ownedHeatingTestInstance) FenceWithdrawal() {
	if i.fenced != nil {
		i.fenced()
	}
}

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
	return startOwnedHeatingTestWithGrants(t, nil, instances...)
}

// startOwnedHeatingTestWithGrants binds the publication to the host when the
// grants name its source.
func startOwnedHeatingTestWithGrants(t *testing.T, grants []host.HostPublicationGrant, instances ...*ownedHeatingTestInstance) (context.Context, *host.Site, *ownedHeatingPublication) {
	t.Helper()
	return startOwnedHeatingTestOnHub(t, semhub.Options{}, grants, instances...)
}

func startOwnedHeatingTestOnHub(t *testing.T, options semhub.Options, grants []host.HostPublicationGrant, instances ...*ownedHeatingTestInstance) (context.Context, *host.Site, *ownedHeatingPublication) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	hub, err := semhub.New(options)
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
	var clock life.Clock
	stateDir, report := t.TempDir(), func(err error) { t.Error(err) }
	for _, instance := range instances {
		instance.start, instance.loss, instance.stateDir = make(chan life.NativeStart, 1), make(chan struct{}), stateDir
		if instance.clock != nil {
			clock = instance.clock
		}
		if instance.fenced != nil || instance.clock != nil {
			report = func(err error) { t.Log(err) }
		}
		if instance.hold || instance.reject {
			instance.admit = lifetime.admit
		}
		factory.instances <- instance
		unconfirmed = unconfirmed || instance.unconfirmed
	}
	site, err := host.Open(ctx, host.Config{
		StateDir: stateDir, Instances: []host.InstanceConfig{{Kind: heatingRef.Driver, Instance: heatingRef.Instance, Enabled: true}},
		HostPublicationGrants: grants, Clock: clock,
	}, recoveryLogFactory{Factory: factory, lines: lines, publication: lifetime})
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
	for _, grant := range grants {
		if grant.Source == lifetime.source {
			lifetime.bindHost(&hostPublication{site: site, hub: hub, source: grant.Source, homes: grant.Assets, subjects: heatingSubjectSource})
		}
	}
	if err := site.Start(lines.context(ctx)); err != nil {
		t.Fatal(err)
	}
	watchCtx, stopWatch := context.WithCancel(ctx)
	followed := make(chan struct{})
	go func() {
		defer close(followed)
		lifetime.follow(watchCtx, report)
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

func TestOwnedHeatingDeclarationRefreshesControlDelivery(t *testing.T) {
	first, second := &ownedHeatingTestInstance{}, &ownedHeatingTestInstance{}
	ctx, site, owner := startOwnedHeatingTest(t, first, second)
	start := receiveOwnedHeatingStart(t, ctx, first)
	waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
	owner.admit(start)
	current := requireOwnedHeatingHandle(t, owner, start)
	subject := m57ThermalPublication()
	packs := []semreg.PackValidator{subject.validator}

	var original, rebound, successor atomic.Int32
	callback := func(count *atomic.Int32) func(semreg.Snapshot) error {
		return func(semreg.Snapshot) error {
			count.Add(1)
			return nil
		}
	}
	declare := owner.declarer(current)
	if err := declare(subject.asset, current.Source(), packs, callback(&original)); err != nil {
		t.Fatal(err)
	}
	if err := declare(subject.asset, current.Source(), packs, callback(&rebound)); err != nil {
		t.Fatal(err)
	}
	if original.Load() != 0 || rebound.Load() != 0 {
		t.Fatal("declaring the asset delivered a control event")
	}
	if err := subject.publish(owner.hub, current, m57Mode("heat")); err != nil {
		t.Fatal(err)
	}
	close(first.loss)
	start = receiveOwnedHeatingStart(t, ctx, second)
	waitRecoveryFixtureState(t, ctx, site, heatingRef, life.ObservedRunning)
	owner.admit(start)
	handle := requireOwnedHeatingHandle(t, owner, start)
	if original.Load() != 0 || rebound.Load() != 1 {
		t.Fatalf("first fence reached original=%d rebound=%d", original.Load(), rebound.Load())
	}
	if err := owner.declarer(handle)(subject.asset, handle.Source(), packs, callback(&successor)); err != nil {
		t.Fatal(err)
	}
	if err := declare(subject.asset, current.Source(), packs, callback(&original)); err == nil {
		t.Fatal("stale registration replaced the successor callback")
	}
	if successor.Load() != 0 {
		t.Fatal("replacement declaration delivered a control event")
	}
	if err := subject.publish(owner.hub, handle, m57Mode("off")); err != nil {
		t.Fatal(err)
	}
	if err := owner.withdraw(start); err != nil {
		t.Fatal(err)
	}
	if original.Load() != 0 || rebound.Load() != 1 || successor.Load() != 1 {
		t.Fatalf("replacement fence reached original=%d rebound=%d successor=%d", original.Load(), rebound.Load(), successor.Load())
	}
}

// syntheticFlowQualification is a qualified flow binding of a synthetic heat
// source.
func syntheticFlowQualification(asset semreg.AssetID, handle *semhub.Handle, initiator byte) string {
	return fmt.Sprintf(`{
		"Identity":{"Asset":%q,"Source":%q,"Epoch":%q,"Generation":%q,"Binding":"binding:synthetic-boiler",
			"Service":"service:synthetic-boiler","Product":"synthetic-boiler-family","Profile":"boiler.synthetic",
			"Revision":"1","Codec":"DATA2c","ResponseForm":"operation_selector",
			"Initiator":%d,"Target":8,"PB":181,"SB":9,"Operation":13,"Selector":[24,0]},
		"Qualified":true,
		"Basis":[{"owner":"test.synthetic","kind":"identity.witness","digest":"sha256:%x","contract":"semreg.kernel.v1","access":"authorized","redaction":"metadata_only"}],
		"Policy":{"policy_id":"policy:synthetic-boiler","version":"1.0.0","fresh_for_ns":"10000000000","retain_for_ns":"20000000000","max_wall_uncertainty_ns":"0"}
	}`, asset, handle.Source(), handle.Epoch(), fmt.Sprint(handle.Generation()), initiator, sha256.Sum256([]byte("synthetic flow")))
}

func TestOwnedHeatingQualifiedWithdrawalOrders(t *testing.T) {
	for _, loss := range []bool{false, true} {
		for _, readerFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("loss=%v/reader_first=%v", loss, readerFirst), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				t.Cleanup(cancel)
				hub, err := semhub.New(semhub.Options{})
				if err != nil {
					t.Fatal(err)
				}
				lines := newRecoveryLines(&driverInstanceView{id: "fixture.primary"}, heatingRef, t.Logf)
				const asset = "asset:synthetic-boiler"
				const sourceID = "source:synthetic-boiler"
				lifetime := newOwnedHeatingPublication(hub, sourceID, string(lines.prefix), heatingRef, &lines.journal)
				factory := newOwningHeatingFactory()
				wire := &pf02Wire{
					connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()},
					identities: map[byte]controllerlessDevice{
						connectedSiteAddresses.heatSource: {
							deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler")),
						},
					},
				}
				cfg := rccOwnedConfig()
				cfg.TransportConfig.Address = wire.listen(t)
				cfg.ScanOnStart = true
				cfg.ScanInterval = time.Hour
				cfg.BroadcastListen = false
				cfg.ObserveFirstEnabled = false
				cfg.SemanticCachePath = filepath.Join(t.TempDir(), "cache.json")
				cfg.StartupProbeTargets = []byte{connectedSiteAddresses.heatSource}
				source := connectedSiteAddresses.initiator
				cfg.StartupSource.Source = &source
				cfg.ScanSource = source
				step := connectedSteppedFactory{Factory: factory, ready: make(chan connectedRefresh, 2), now: time.Now}
				reports := make(chan driver.CloseReport, 4)
				lost := make(chan struct{})
				wrapped := &qualifiedCloseObserver{Factory: recoveryLogFactory{
					Factory: step, lines: lines, publication: lifetime,
				}, reports: reports, lost: lost}
				grants := []host.HostPublicationGrant{{Source: sourceID, Assets: []semreg.AssetID{asset}}, {Source: heatingSubjectSource, Assets: []semreg.AssetID{asset}}}
				host, err := openGatewayHostWithRestore(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{heatingHostInstance(cfg, true)}, grants, nil, wrapped)
				if err != nil {
					t.Fatal(err)
				}
				lifetime.bindHost(&hostPublication{site: host.site, hub: hub, source: sourceID, homes: grants[0].Assets, subjects: heatingSubjectSource})
				t.Cleanup(func() {
					if err := host.Close(context.WithoutCancel(ctx)); err != nil {
						t.Error(err)
					}
				})
				if err := host.Start(lines.context(ctx)); err != nil {
					t.Fatal(err)
				}
				waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
				lifetime.mu.Lock()
				start := lifetime.start
				lifetime.mu.Unlock()
				lifetime.admit(start)
				handle := ownedHeatingHandle(t, lifetime, start)
				if handle == nil {
					t.Fatal("owned start has no publication authority")
				}
				scan, err := factory.StartupScanSignals(heatingInstanceKey)
				if err != nil {
					t.Fatal(err)
				}
				select {
				case <-scan.SemanticBootstrapReady:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				refresh := <-step.ready
				if err := refresh.RunRefreshStep(ctx, "discovery"); err != nil {
					t.Fatal(err)
				}
				flow, err := factory.OwnedBoilerFlow(heatingRef.Instance)
				if err != nil {
					t.Fatal(err)
				}
				declare := lifetime.declarer(handle)
				lifetime.mu.Lock()
				owned := lifetime.owned
				lifetime.mu.Unlock()
				entered := make(chan struct{})
				release := make(chan struct{})
				var withdrawing atomic.Bool
				var first atomic.Bool
				defer func() {
					select {
					case <-release:
					default:
						close(release)
					}
				}()
				qualification := syntheticFlowQualification(asset, handle, source)
				if err := flow.Bind(source, 0, handle, qualification,
					func(id semreg.AssetID, source semreg.SourceID, packs []semreg.PackValidator, fenced func(semreg.Snapshot) error) error {
						if withdrawing.Load() && first.CompareAndSwap(false, true) {
							close(entered)
							select {
							case <-release:
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						return declare(id, source, packs, fenced)
					},
					func(authority any, id semreg.AssetID) (any, error) {
						if authority != handle {
							return nil, errors.New("wrong authority")
						}
						tx, err := hub.Begin(handle, id)
						if err != nil {
							return nil, err
						}
						return heatingTransaction{Tx: tx, host: lifetime.host, owned: owned}, nil
					}, hub.ReadAdmitted,
					func(id semreg.AssetID) (semreg.Snapshot, error) {
						view, err := hub.Inspect(id)
						return view.Snapshot, err
					},
				); err != nil {
					t.Fatal(err)
				}
				if err := refresh.RunRefreshStep(ctx, "boiler_fast"); err != nil {
					t.Fatal(err)
				}
				view, err := hub.Inspect(asset)
				if err != nil || len(view.Snapshot.Facts) == 0 {
					t.Fatalf("qualified refresh did not publish flow: %v", err)
				}
				activity := wire.sent()
				served := hostHomeSnapshot(t, ctx, host.site, asset)
				if len(served.Facts) != 1 || !reflect.DeepEqual(served.Facts[0].Candidates[0].Value, view.Snapshot.Facts[0].Candidates[0].Value) {
					t.Fatalf("host facts = %+v, want the qualified flow %+v", served.Facts, view.Snapshot.Facts)
				}
				if after := wire.sent(); after != activity {
					t.Fatalf("reading the host snapshot moved the bus from %+v to %+v", activity, after)
				}
				withdrawing.Store(true)
				if loss {
					close(lost)
				} else {
					running, err := host.site.Snapshot(heatingRef)
					if err != nil {
						t.Fatal(err)
					}
					requireRecoveryFixtureDecision(t, ctx, host.site, heatingRef, life.MethodStop, running.DesiredRevision)
				}
				select {
				case <-entered:
				case report := <-reports:
					t.Fatalf("driver closed before waiting for withdrawal: %+v", report)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				var refreshed <-chan error
				if readerFirst {
					probe := make(chan error, 1)
					refreshed = probe
					go func() {
						got, err := lifetime.publicationHandle(start)
						if got != nil {
							err = errors.New("reader obtained retiring publication authority")
						}
						probe <- err
					}()
					awaitConnectedCondition(t, ctx, "hub control revocation", func() bool {
						info, ok := hub.Source(sourceID)
						return ok && !info.Live
					})
				}
				close(release)
				select {
				case report := <-reports:
					if !report.Confirmed || report.Err != nil {
						t.Fatalf("qualified native close: %+v", report)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if refreshed != nil {
					select {
					case err := <-refreshed:
						if err != nil {
							t.Fatal(err)
						}
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				cleaned, err := hub.Inspect(asset)
				if err != nil || len(cleaned.Snapshot.Facts) != 0 {
					t.Fatalf("withdrawn projection has %d live facts: %v", len(cleaned.Snapshot.Facts), err)
				}
				if facts := hostHomeSnapshot(t, ctx, host.site, asset).Facts; len(facts) != 0 {
					t.Fatalf("host kept %d facts after the withdrawal", len(facts))
				}
				if tx, err := hub.Begin(handle, asset); err == nil {
					tx.Abort()
					t.Fatal("the predecessor retained ordinary publication authority")
				}
				if !loss {
					waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedStopped)
					stopped, err := host.site.Snapshot(heatingRef)
					if err != nil {
						t.Fatal(err)
					}
					requireRecoveryFixtureDecision(t, ctx, host.site, heatingRef, life.MethodStart, stopped.DesiredRevision)
				}
				waitForGatewayHostState(t, ctx, host, heatingRef, life.ObservedRunning)
				lifetime.mu.Lock()
				replacement := lifetime.start
				lifetime.mu.Unlock()
				if replacement == start {
					t.Fatal("the host reused the predecessor's start")
				}
				lifetime.admit(replacement)
				next := ownedHeatingHandle(t, lifetime, replacement)
				if next == nil || next == handle || (next.Epoch() == handle.Epoch() && next.Generation() == handle.Generation()) {
					t.Fatal("the replacement did not receive new publication authority")
				}
				if err := declare(asset, handle.Source(), nil, func(semreg.Snapshot) error { return nil }); err == nil {
					t.Fatal("the predecessor registered a callback after replacement")
				}
			})
		}
	}
}

type qualifiedCloseObserver struct {
	driver.Factory
	reports chan driver.CloseReport
	lost    <-chan struct{}
	first   sync.Once
}

func (f *qualifiedCloseObserver) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	i, err := f.Factory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	wrapped := i.(*recoveryLogInstance)
	var lost <-chan struct{}
	f.first.Do(func() { lost = f.lost })
	return &qualifiedCloseInstance{wrapped, f.reports, lost}, nil
}

type qualifiedCloseInstance struct {
	*recoveryLogInstance
	reports chan driver.CloseReport
	lost    <-chan struct{}
}

func (i *qualifiedCloseInstance) TerminalFailure() <-chan struct{} { return i.lost }

func (i *qualifiedCloseInstance) Stop(ctx context.Context) driver.CloseReport {
	report := i.recoveryLogInstance.Stop(ctx)
	i.reports <- report
	return report
}
