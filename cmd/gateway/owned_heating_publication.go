package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// ownedHeatingPublication maps the host's exact native starts to the process
// hub. A start needs both the host's RUNNING decision and source admission
// before it receives authority.
type ownedHeatingPublication struct {
	hub     *semhub.Hub
	source  semreg.SourceID
	driver  string
	ref     life.Ref
	journal *life.AdmissionObservation
	wake    chan struct{}
	clock   semreg.ClockEpochID
	base    time.Time

	mu            sync.Mutex
	cursor        uint64
	start         life.NativeStart
	running       bool
	admitted      bool
	admission     *instanceAdmission
	bound         *instanceAdmission
	declarationMu sync.Mutex
	closed        bool
	handle        *semhub.Handle
	issuedTo      life.NativeStart
	retirePending bool
	retired       bool
	// host is nil until the driver host is bound. owned is the host authority
	// of the handle in force; it ends when the handle's authority ends.
	host  *hostPublication
	owned *hostAuthority
	// expired is the host authority that a refused publication ended. The start
	// that holds it is reissued under the next generation, because the host
	// takes no binding identifier of an ended authority again.
	expired atomic.Pointer[hostAuthority]
	reissue bool
}

func newOwnedHeatingPublication(hub *semhub.Hub, source semreg.SourceID, driver string, ref life.Ref, journal *life.AdmissionObservation) *ownedHeatingPublication {
	return &ownedHeatingPublication{
		hub: hub, source: source, driver: driver, ref: ref, journal: journal, wake: make(chan struct{}, 1),
		clock: semreg.ClockEpochID("monotonic:" + newGatewayIncarnation()), base: time.Now(),
	}
}

func (p *ownedHeatingPublication) begin(start life.NativeStart) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed && start.InstanceID == p.ref.ID() && start != p.start {
		p.clearStart()
		p.start = start
	}
}

// admit is called by the source-admission binding with the NativeStart from
// its Start context. A successful driver Start alone grants no authority.
func (p *ownedHeatingPublication) admit(start life.NativeStart) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed && p.start != (life.NativeStart{}) && p.start == start {
		p.admitted = true
		select {
		case p.wake <- struct{}{}:
		default:
		}
	}
}

// The driver drains admission callbacks before a replacement can Start.
func (p *ownedHeatingPublication) admitCurrent(source, companion byte) {
	if source == 0 {
		return
	}
	p.mu.Lock()
	start := p.start
	if start != (life.NativeStart{}) {
		p.admission = &instanceAdmission{source: source, companion: companion}
	}
	p.mu.Unlock()
	p.admit(start)
}

func (p *ownedHeatingPublication) withdraw(start life.NativeStart) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.start == (life.NativeStart{}) || p.start != start {
		return nil
	}
	p.observe()
	p.clearStart()
	return p.reconcile()
}

func (p *ownedHeatingPublication) clearStart() {
	p.start, p.running, p.admitted = life.NativeStart{}, false, false
	p.admission, p.bound = nil, nil
}

// publicationHandle selects the live handle for this attempt. A retired
// caller cannot ask for the replacement's authority.
func (p *ownedHeatingPublication) publicationHandle(start life.NativeStart) (*semhub.Handle, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, err := p.refresh(); err != nil {
		return nil, err
	}
	if p.handle == nil || start != p.start || start != p.issuedTo || !p.running || !p.admitted {
		return nil, nil
	}
	if !p.handleLive() {
		return nil, fmt.Errorf("owned heating publication: source handle is no longer current")
	}
	return p.handle, nil
}

// ownedHeatingRetryInterval separates the attempts at a reconciliation that
// failed.
const ownedHeatingRetryInterval = time.Second

// follow reconciles after every lifecycle notification. A failed attempt is
// repeated without one, because a stop sends no later notification and the host
// would keep its last sample. The same failure is reported once.
func (p *ownedHeatingPublication) follow(ctx context.Context, report func(error)) {
	reported := ""
	for {
		p.mu.Lock()
		changed, err := p.refresh()
		start, admission, owned := p.start, p.admission, p.owned
		bind := err == nil && p.running && p.admitted && admission != nil && admission != p.bound
		if bind {
			p.bound = admission
		}
		p.mu.Unlock()
		if err == nil && owned != nil {
			err = owned.settle()
		}
		var retry <-chan time.Time
		if err != nil {
			if err.Error() != reported {
				report(err)
			}
			reported, retry = err.Error(), time.After(ownedHeatingRetryInterval)
		} else {
			reported = ""
		}
		if bind {
			if err := p.bindCurrent(start, admission); err != nil {
				report(err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-p.wake:
		case <-retry:
		}
	}
}

// refresh folds a whole journal page before granting authority. It is also
// called on handle selection so that a queued withdrawal beats the reader.
func (p *ownedHeatingPublication) refresh() (<-chan struct{}, error) {
	changed := p.observe()
	return changed, p.reconcile()
}

func (p *ownedHeatingPublication) observe() <-chan struct{} {
	page := p.journal.Read(p.cursor)
	p.cursor = page.Next
	if page.Gap {
		p.clearStart()
	}
	for _, event := range page.Events {
		if p.start == (life.NativeStart{}) || event.Start != p.start {
			continue
		}
		switch event.Kind {
		case life.NativeAdmitted:
			p.running = true
		case life.NativeLost:
			p.clearStart()
		case life.NativeRetired:
			// A loss has already cleared the attempt. Retirement of a still
			// admitted start is an outer lifetime fence: retire it directly.
			p.retirePending = p.issuedTo == event.Start
			p.clearStart()
		}
	}
	return page.Changed
}

func (p *ownedHeatingPublication) reconcile() error {
	ready := !p.closed && p.running && p.admitted
	if p.owned != nil && p.expired.Load() == p.owned {
		p.reissue, p.bound = true, nil
	}
	if ready && p.issuedTo == p.start && !p.reissue {
		return nil
	}
	// Both ends of the authority are attempted, so a host that refuses the
	// withdrawal cannot keep the hub handle live, nor the reverse.
	err := errors.Join(p.endHubAuthority(ready), p.withdrawOwned())
	if err != nil || !ready {
		return err
	}
	if p.host != nil {
		if p.owned, err = p.host.renew(); err != nil {
			return fmt.Errorf("owned heating publication host admission: %w", err)
		}
	}
	return p.admitHandle()
}

func (p *ownedHeatingPublication) endHubAuthority(ready bool) error {
	if p.retirePending || (ready && p.handle != nil && p.start.Epoch != p.issuedTo.Epoch) {
		if err := p.retire(); err != nil {
			return err
		}
		p.retirePending = false
	} else if p.handle != nil && p.handleLive() {
		wall, mono := p.instants()
		_, err := p.hub.Fence(semhub.FenceRequest{
			Source: p.source, Epoch: p.handle.Epoch(), Generation: p.handle.Generation(),
			Reason: "lifecycle.driver_generation_replaced", Evidence: p.evidence("lifecycle.heating.generation_fence"),
			ObservedAt: wall, Monotonic: mono,
		})
		if err != nil {
			return fmt.Errorf("owned heating publication fence: %w", err)
		}
	}
	return nil
}

func (p *ownedHeatingPublication) admitHandle() error {
	var next *semhub.Handle
	var err error
	switch {
	case p.handle == nil:
		next, err = p.hub.AdmitSource(semhub.Admission{Source: p.source, Driver: p.driver})
	case p.start.Epoch == p.issuedTo.Epoch:
		next, err = p.hub.Activate(p.handle, p.handle.Generation()+1)
	default:
		next, err = p.hub.AdmitSuccessor(semhub.Succession{
			Previous: p.handle, Operation: string(p.start.Epoch),
		})
	}
	if err != nil {
		return fmt.Errorf("owned heating publication admission: %w", err)
	}
	p.handle, p.issuedTo, p.retired, p.reissue = next, p.start, false, false
	return nil
}

// bindHost names the host publication before the first handle is issued.
func (p *ownedHeatingPublication) bindHost(publication *hostPublication) {
	p.mu.Lock()
	defer p.mu.Unlock()
	publication.expire, publication.retry = p.expire, p.notify
	p.host = publication
}

// expire asks for a new authority in place of the ended one. A publication
// calls it on its own goroutine, so it takes no lock that a fence can hold.
func (p *ownedHeatingPublication) expire(owned *hostAuthority) {
	p.expired.Store(owned)
	p.notify()
}

// notify starts another reconciliation. It takes no lock.
func (p *ownedHeatingPublication) notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// releaseHost withdraws the host records while the host still accepts a
// publication. A closing host refuses them, so nothing is tried again after it.
func (p *ownedHeatingPublication) releaseHost() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	err := p.withdrawOwned()
	p.host, p.owned = nil, nil
	return err
}

// withdrawOwned ends the host authority. A failed withdrawal keeps it, so the
// next reconciliation tries again.
func (p *ownedHeatingPublication) withdrawOwned() error {
	if p.owned == nil {
		return nil
	}
	if err := p.owned.Withdraw(context.Background()); err != nil {
		return fmt.Errorf("owned heating publication host withdrawal: %w", err)
	}
	p.owned = nil
	return nil
}

func (p *ownedHeatingPublication) handleLive() bool {
	info, ok := p.hub.Source(p.source)
	return ok && info.Live && info.Driver == p.driver && info.Epoch == p.handle.Epoch() && info.Generation == p.handle.Generation()
}

func (p *ownedHeatingPublication) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	p.clearStart()
	err := p.withdrawOwned()
	// A completed generation fence already revoked the last handle. A
	// process close does not need to reserve a successor epoch.
	if p.handle != nil && p.handleLive() {
		return errors.Join(err, p.retire())
	}
	return err
}

func (p *ownedHeatingPublication) retire() error {
	if p.handle == nil || p.retired {
		return nil
	}
	wall, mono := p.instants()
	_, err := p.hub.RetireEpoch(semhub.RetireRequest{
		Source: p.source, Epoch: p.handle.Epoch(), Reason: "lifecycle.source_stopped",
		Evidence: p.evidence("lifecycle.heating.epoch_retirement"), ObservedAt: wall, Monotonic: mono,
	})
	if err != nil && semreg.ErrorIdentifier(err) != semreg.StaleSourceEpoch {
		return fmt.Errorf("owned heating publication retirement: %w", err)
	}
	p.retired = true
	return nil
}

func (p *ownedHeatingPublication) instants() (semreg.TimePoint, semreg.MonotonicPoint) {
	now := time.Now()
	return semreg.TimePoint{UnixNanoseconds: semreg.Int64(strconv.FormatInt(now.UnixNano(), 10)), ClockID: "wall.utc", UncertaintyNS: "0"},
		semreg.MonotonicPoint{ClockEpochID: p.clock, Nanoseconds: semreg.Uint64(strconv.FormatInt(now.Sub(p.base).Nanoseconds(), 10))}
}

func (p *ownedHeatingPublication) evidence(kind semreg.DefinitionID) []semreg.EvidenceRef {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d", p.source, p.handle.Epoch(), p.handle.Generation())))
	return []semreg.EvidenceRef{{Owner: "helianthus.gateway.runtime", Kind: kind, Digest: semreg.Digest(fmt.Sprintf("sha256:%x", sum)),
		Contract: semreg.ContractKernelV1, Access: semreg.EvidenceAccessAuthorized, Redaction: semreg.RedactionMetadataOnly}}
}

func (p *ownedHeatingPublication) bindCurrent(start life.NativeStart, admission *instanceAdmission) error {
	handle, err := p.publicationHandle(start)
	if err != nil || handle == nil {
		return err
	}
	flow, err := heatingFactory().OwnedBoilerFlow(heatingRef.Instance)
	if err != nil {
		return err
	}
	p.mu.Lock()
	current := p.start == start && p.handle == handle && p.admission == admission
	// The transactions of this binding keep the host authority it was bound
	// with. A withdrawal fences it, so a late commit reaches neither store.
	publication, owned := p.host, p.owned
	p.mu.Unlock()
	if !current {
		return nil
	}
	// The production qualification owner has no eligible binding.
	return flow.Bind(admission.source, admission.companion, handle, "", p.declarer(handle),
		func(authority any, asset semreg.AssetID) (any, error) {
			if authority != handle {
				return nil, errors.New("heating publication authority changed")
			}
			tx, err := p.hub.Begin(handle, asset)
			if err != nil {
				return nil, err
			}
			return heatingTransaction{Tx: tx, host: publication, owned: owned}, nil
		},
		p.hub.ReadAdmitted,
		func(asset semreg.AssetID) (semreg.Snapshot, error) {
			view, err := p.hub.Inspect(asset)
			return view.Snapshot, err
		},
	)
}

func (p *ownedHeatingPublication) declarer(handle *semhub.Handle) func(semreg.AssetID, semreg.SourceID, []semreg.PackValidator, func(semreg.Snapshot) error) error {
	return func(asset semreg.AssetID, source semreg.SourceID, validators []semreg.PackValidator, fenced func(semreg.Snapshot) error) error {
		p.declarationMu.Lock()
		defer p.declarationMu.Unlock()
		info, ok := p.hub.Source(source)
		if !ok || source != p.source || !info.Live || info.Driver != p.driver ||
			info.Epoch != handle.Epoch() || info.Generation != handle.Generation() {
			return errors.New("heating declaration authority changed")
		}
		declaration, err := p.hub.Declare(semhub.AssetSpec{
			AssetID: asset, SourceID: source, Driver: p.driver,
			Validators: validators, Graph: semanticFamilyGraph(semanticFamilyThermal),
		})
		if err != nil {
			return err
		}
		declaration.SetReprojection(func(event semhub.ControlEvent) error {
			return fenced(event.View.Snapshot)
		})
		return nil
	}
}

// installationHome is the asset the host keeps for the installation root. It
// grants that home to no other source.
const installationHome semreg.AssetID = "asset:installation"

// heatingSubjectSource publishes the resources that name the subjects of the
// heating facts. The host never gives a resource name to another source, and
// the heating source changes with the instance identity, so these names belong
// to a source that stays the same.
const heatingSubjectSource semreg.SourceID = "source:gateway-heating-subjects"

// hostAuthority is one opened source in the host. A source with its own subject
// source opens that one with its first publication.
type hostAuthority struct {
	records *runtime.OwnedPublication

	mu    sync.Mutex
	ended bool
	// nonce separates the bindings of the subject source from those of an ended
	// one, because the host takes no retired binding again.
	nonce string
	// subjects is nil until a subject is published.
	subjects *runtime.OwnedPublication
	// unsettled returns the subjects to those of the accepted facts. It is nil
	// once that is done. One that failed is completed before the next publication.
	unsettled func() error
	// restoring returns the records to those of the hub after a refused hub
	// commit whose return the host could not store. It is nil otherwise.
	restoring func() error
}

// Withdraw ends the authority. A fact needs its subject, so the source leaves
// before its subject source. A failed withdrawal can be repeated.
func (a *hostAuthority) Withdraw(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ended = true
	if err := a.records.Withdraw(ctx); err != nil || a.subjects == nil {
		return err
	}
	return a.subjects.Withdraw(ctx)
}

// settle completes a return of the subjects or of the records that failed. The
// end of the authority withdraws both itself.
func (a *hostAuthority) settle() error {
	a.mu.Lock()
	if a.ended {
		a.mu.Unlock()
		return nil
	}
	err, restoring := a.settleLocked(), a.restoring
	a.mu.Unlock()
	if err != nil || restoring == nil {
		return err
	}
	if err := restoring(); err != nil {
		return fmt.Errorf("records of a refused publication: %w", err)
	}
	return nil
}

func (a *hostAuthority) settleLocked() error {
	if a.unsettled == nil {
		return nil
	}
	if err := a.unsettled(); err != nil {
		return fmt.Errorf("heating subjects of a finished publication: %w", err)
	}
	a.unsettled = nil
	return nil
}

// retractSubjects withdraws a subject source that no accepted fact uses. a.mu
// must be held.
func (a *hostAuthority) retractSubjects() error {
	if err := a.subjects.Withdraw(context.Background()); err != nil {
		return err
	}
	a.subjects, a.nonce = nil, newGatewayIncarnation()
	return nil
}

// hostPublication carries the accepted records of one hub source into the
// homes the driver host granted to that source. The hub transaction stays the
// one writer of the records: the host receives what the transaction staged,
// and no copy is kept here.
type hostPublication struct {
	site   *host.Site
	hub    *semhub.Hub
	source semreg.SourceID
	homes  []semreg.AssetID
	// subjects is the source of the resources that name the subjects of the
	// facts. When it is empty the source publishes them itself.
	subjects semreg.SourceID
	// declarer owns the evidence of the source's operator-origin records. A
	// native record names its source itself.
	declarer semreg.DefinitionID
	// earlier are the homes that only an earlier process published on. They are
	// granted once more so that their records can leave.
	earlier []semreg.AssetID
	// expire replaces an authority that a refused publication ended. It is nil
	// for a source that publishes no binding.
	expire func(*hostAuthority)
	// retry asks the source's owner for another attempt when the subjects or the
	// records of a refused publication did not return.
	retry func()
	// commits keeps a later return of the records out of a publication that is
	// in the host and not yet in the hub.
	commits sync.Mutex

	mu sync.Mutex
	// leaving is an earlier authority whose withdrawal has not completed. The
	// host admits the source again only after that same authority is withdrawn.
	leaving *hostAuthority
	// cleared is set once the records of an earlier process have left.
	cleared bool
}

func (p *hostPublication) grants(home semreg.AssetID) bool {
	return slices.Contains(p.homes, home)
}

// open takes the authority of the source over from an earlier one.
func (p *hostPublication) open() (*hostAuthority, error) {
	records, err := p.site.OpenOwnedPublication(context.Background(), p.source)
	if err != nil {
		return nil, err
	}
	return &hostAuthority{records: records, nonce: newGatewayIncarnation()}, nil
}

// clear withdraws the records an earlier authority of the source left, for
// example the last samples of a process that ended without a withdrawal.
func (p *hostPublication) clear() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.clearLocked()
}

func (p *hostPublication) clearLocked() error {
	if p.leaving == nil {
		left, err := p.open()
		if err != nil {
			return err
		}
		p.leaving = left
	}
	if err := p.leaving.Withdraw(context.Background()); err != nil {
		return err
	}
	p.leaving, p.cleared = nil, true
	return nil
}

// clearAgain repeats the clear calls of a start that failed, until each is done
// or the context ends, and reports whether all are done. A source that was
// cleared meanwhile is left alone, because it can publish again by then.
func clearAgain(ctx context.Context, failed []*hostPublication) bool {
	for len(failed) != 0 {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(ownedHeatingRetryInterval):
		}
		failed = slices.DeleteFunc(failed, func(publication *hostPublication) bool {
			publication.mu.Lock()
			defer publication.mu.Unlock()
			return publication.cleared || publication.clearLocked() == nil
		})
	}
	return true
}

// renew opens the source without the records an earlier authority left.
func (p *hostPublication) renew() (*hostAuthority, error) {
	if err := p.clear(); err != nil {
		return nil, err
	}
	return p.open()
}

// commit publishes the staged records to the host and then commits the hub
// transaction. A host refusal leaves both as they were. When the hub refuses
// at its own commit point, the host is returned to the hub's records.
func (p *hostPublication) commit(owned *hostAuthority, tx *semhub.Tx) error {
	if p == nil || owned == nil {
		_, err := tx.Commit(nil)
		return err
	}
	p.commits.Lock()
	defer p.commits.Unlock()
	home := tx.Incarnation().Asset
	staged, _ := tx.Current()
	if err := p.available(staged); err != nil {
		tx.Abort()
		return err
	}
	if err := p.publish(owned, home, staged); err != nil {
		// The refusal is returned as it is, so its SemReg identifier stays
		// readable for the publisher and the Portal.
		tx.Abort()
		return err
	}
	outcome, err := tx.Commit(nil)
	if err == nil || outcome != "" {
		return err
	}
	if restoreErr := p.restore(owned, home); restoreErr != nil {
		// No later publication has to follow, so the source's owner tries again.
		if p.retry != nil {
			p.retry()
		}
		return errors.Join(err, restoreErr)
	}
	return err
}

// restore returns the host's records in one home to those of the hub after the
// hub refused a publication that the host had accepted. A failed return stays
// with the authority, whose settle repeats it. p.commits must be held.
func (p *hostPublication) restore(owned *hostAuthority, home semreg.AssetID) error {
	err := p.returnToHub(owned, home)
	owned.mu.Lock()
	defer owned.mu.Unlock()
	owned.restoring = nil
	if err != nil {
		owned.restoring = func() error {
			p.commits.Lock()
			defer p.commits.Unlock()
			return p.restore(owned, home)
		}
	}
	return err
}

// returnToHub is one attempt of restore. A binding and its source leave the host
// only with the whole authority, so a binding that the hub does not hold ends it.
func (p *hostPublication) returnToHub(owned *hostAuthority, home semreg.AssetID) error {
	view, err := p.hub.Inspect(home)
	if err != nil {
		return err
	}
	err = p.publish(owned, home, view.Snapshot)
	if p.expire == nil {
		return err
	}
	snapshot, heldErr := p.held(home)
	if heldErr != nil {
		return errors.Join(err, heldErr)
	}
	kept := p.records(view.Snapshot).bindings
	for id := range p.records(snapshot).bindings {
		if _, both := kept[id]; !both {
			p.expire(owned)
			return owned.Withdraw(context.Background())
		}
	}
	return err
}

// available refuses a staged binding, service or capability identifier that
// belongs to another driver before the host sees it. The host does not know the
// identifiers of drivers that publish in the hub alone. Nothing is claimed
// here: the hub's commit claims the identifiers of an accepted publication, so
// a refused one leaves them free.
func (p *hostPublication) available(staged semreg.Snapshot) error {
	info, _ := p.hub.Source(p.source)
	records := p.records(staged)
	var ids []string
	for id := range records.bindings {
		ids = append(ids, string(id))
	}
	for id := range records.services {
		ids = append(ids, string(id))
	}
	for id := range records.capabilities {
		ids = append(ids, string(id))
	}
	slices.Sort(ids)
	for _, id := range ids {
		if err := p.heldByAnother(info.Driver, id); err != nil {
			return err
		}
	}
	return nil
}

// heldByAnother returns the hub's collision when another driver holds the
// identifier. The hub has no read of its identifier owners. A declaration
// checks its identifier against them before it builds the kernel, and a kernel
// refuses a pack that is named twice, so this one never declares or claims
// anything.
func (p *hostPublication) heldByAnother(driverID, id string) error {
	pack := operatorRecordPacks()[0]
	_, err := p.hub.Declare(semhub.AssetSpec{
		AssetID: semreg.AssetID(id), SourceID: p.source, Driver: driverID, Validators: []semreg.PackValidator{pack, pack},
	})
	var collision *semhub.CollisionError
	if errors.As(err, &collision) && collision.Drivers[1] != driverID {
		return collision
	}
	return nil
}

// foreignIdentity returns the refusal the host gives to a staged record that
// another owner holds: a resource in this home in any state and in another home
// while it is current, and any other record in every home. A resource of another
// name takes its anchor key in this home while it is current. The host has no read
// of its record owners. A record of this source in another home is left to the
// caller, who withdraws it there first.
func (p *hostPublication) foreignIdentity(home semreg.AssetID, staged semreg.Snapshot) error {
	filter := driver.Filter{}
	cut, err := p.site.Tree().SemanticInput(filter).Capture(context.Background(), filter)
	if err != nil {
		return err
	}
	wanted := p.records(staged)
	anchors := make(map[resourceAnchorKey]bool, len(wanted.resources))
	for _, resource := range wanted.resources {
		anchors[anchorKeyOf(resource)] = true
	}
	for _, snapshot := range cut.Snapshots {
		if err := p.foreignBound(wanted, snapshot); err != nil {
			return err
		}
		for _, resource := range snapshot.Resources {
			_, names := wanted.resources[resource.ResourceID]
			if names && !p.owns(resource.Origin) && (snapshot.AssetID == home || resource.State != semreg.ResourceWithdrawn) {
				return &semreg.Error{ID: semreg.DuplicateIdentity, Detail: fmt.Sprintf("resource %s belongs to another owner in %s", resource.ResourceID, snapshot.AssetID)}
			}
			if snapshot.AssetID == home && resource.State == semreg.ResourceCurrent && !p.owns(resource.Origin) && anchors[anchorKeyOf(resource)] {
				return &semreg.Error{ID: semreg.DuplicateIdentity, Detail: fmt.Sprintf("resource %s of another owner has the same anchor in %s", resource.ResourceID, home)}
			}
		}
		for _, relation := range snapshot.Relations {
			if _, names := wanted.relations[publicationRelationKey(relationKeyOf(relation))]; names && !p.owns(relation.Origin) {
				return &semreg.Error{ID: semreg.DuplicateIdentity, Detail: fmt.Sprintf("a relation from %s belongs to another owner in %s", relation.From, snapshot.AssetID)}
			}
		}
	}
	return nil
}

// foreignBound is foreignIdentity for the bindings of one home and the records
// that name a binding.
func (p *hostPublication) foreignBound(wanted hostRecords, snapshot semreg.Snapshot) error {
	ours := map[semreg.NativeBindingID]bool{}
	taken := func(id string) error {
		return &semreg.Error{ID: semreg.DuplicateIdentity, Detail: fmt.Sprintf("%s belongs to another owner in %s", id, snapshot.AssetID)}
	}
	for _, binding := range snapshot.Bindings {
		ours[binding.BindingID] = binding.SourceID == p.source
		if _, names := wanted.bindings[binding.BindingID]; names && !ours[binding.BindingID] {
			return taken(string(binding.BindingID))
		}
	}
	for _, service := range snapshot.Services {
		if _, names := wanted.services[service.InstanceID]; names && !ours[service.BindingID] {
			return taken(string(service.InstanceID))
		}
	}
	for _, capability := range snapshot.Capabilities {
		if _, names := wanted.capabilities[capability.InstanceID]; names && !ours[capability.BindingID] {
			return taken(string(capability.InstanceID))
		}
	}
	var candidates []semreg.FactCandidate
	for _, envelope := range snapshot.Facts {
		candidates = append(candidates, envelope.Candidates...)
	}
	for _, retained := range snapshot.Retained {
		candidates = append(candidates, retained.Candidate)
	}
	for _, candidate := range candidates {
		if _, names := wanted.facts[candidate.CandidateID]; names && (candidate.BindingID == nil || !ours[*candidate.BindingID]) {
			return taken(string(candidate.CandidateID))
		}
	}
	return nil
}

// rehearse returns the refusal the host would give to the subjects or to the
// records that need them, and changes neither store. The host commits each source
// by itself and keeps the name of a withdrawn resource under its source, so a
// subject must not reach it before a batch that it refuses. The rehearsal applies
// both batches to a kernel that starts from the host's snapshot of the home.
func (p *hostPublication) rehearse(subjects *hostPublication, home semreg.AssetID, before, needed, wanted semreg.Snapshot) error {
	if err := p.foreignIdentity(home, wanted); err != nil {
		return err
	}
	catalog, err := graph.Embedded()
	if err != nil {
		return err
	}
	kernel, err := semreg.NewPublicationKernelWithOptions(home, semreg.PublicationOptions{Catalog: catalog, RetainedObservationCapacity: hostRetainedObservations}, operatorRecordPacks()...)
	if err != nil {
		return err
	}
	at := semreg.MonotonicPoint{ClockEpochID: "clock:gateway-rehearsal", Nanoseconds: "0"}
	if before.SnapshotID != "" {
		at = before.EvaluateMonotonic
		state := semreg.AcceptedState{Current: before}
		for _, cursor := range before.Cursors {
			state.Results = append(state.Results, semreg.AcceptedResult{SourceID: cursor.SourceID, SourceEpochID: cursor.SourceEpochID, DriverGeneration: cursor.DriverGeneration, Snapshot: before})
		}
		if err := kernel.RestoreState(state); err != nil {
			return fmt.Errorf("rehearsal of %s: %w", home, err)
		}
	}
	held := before
	for _, step := range []struct {
		publication *hostPublication
		wanted      semreg.Snapshot
	}{{subjects, needed}, {p, wanted}} {
		batch, changed, err := step.publication.difference(home, step.wanted, held)
		if err != nil {
			return err
		}
		if !changed {
			continue
		}
		if batch, err = sealRehearsal(batch, held); err != nil {
			return err
		}
		if held, _, err = kernel.Apply(batch, at); err != nil {
			return err
		}
	}
	return nil
}

// sealRehearsal adds the lifecycle fields that the host assigns to a batch of
// difference: those of the source's current epoch, or of a new one.
func sealRehearsal(batch semreg.PublicationBatch, held semreg.Snapshot) (semreg.PublicationBatch, error) {
	epoch, generation, sequence := semreg.SourceEpochID("epoch.gateway-rehearsal"), semreg.Uint64("1"), semreg.Uint64("1")
	for _, cursor := range held.Cursors {
		if cursor.SourceID == batch.SourceID && !cursor.Fenced && operatorSourceDescribed(held, cursor.SourceID, cursor.SourceEpochID) {
			epoch, generation, sequence = cursor.SourceEpochID, cursor.DriverGeneration, laterRevision(cursor.LastSequence, "1")
		}
	}
	origin := func(ref *semreg.OriginRef) {
		if ref.Kind == semreg.OriginNativeObservation {
			ref.SourceID, ref.SourceEpochID = &batch.SourceID, &epoch
		}
	}
	for i := range batch.SourceUpserts {
		batch.SourceUpserts[i].SourceEpochID = epoch
	}
	for i := range batch.BindingUpserts {
		batch.BindingUpserts[i].SourceEpochID, batch.BindingUpserts[i].DriverGeneration = epoch, generation
	}
	for i := range batch.ServiceUpserts {
		batch.ServiceUpserts[i].SourceEpochID, batch.ServiceUpserts[i].DriverGeneration = epoch, generation
	}
	for i := range batch.CapabilityUpserts {
		batch.CapabilityUpserts[i].SourceEpochID, batch.CapabilityUpserts[i].DriverGeneration = epoch, generation
	}
	for i := range batch.ResourceUpserts {
		origin(&batch.ResourceUpserts[i].Origin)
	}
	for i := range batch.RelationUpserts {
		origin(&batch.RelationUpserts[i].Origin)
	}
	for i := range batch.FactUpserts {
		// The records of a source hold only facts with a binding.
		batch.FactUpserts[i].SourceEpochID, batch.FactUpserts[i].DriverGeneration = &epoch, &generation
		origin(&batch.FactUpserts[i].Origin)
	}
	batch.Contract, batch.BatchID = semreg.ContractKernelV1, "batch:gateway-rehearsal"
	batch.SourceEpochID, batch.DriverGeneration, batch.Sequence = epoch, generation, sequence
	batch.ExpectedSemanticRevision, batch.ObservedAt = "0", hostWallPoint(time.Now())
	if held.SnapshotID != "" {
		batch.ExpectedSemanticRevision = held.Revisions.Semantic
	}
	// The contract tells an empty collection from an absent one.
	batch.SourceUpserts, batch.SourceRetirements = notNil(batch.SourceUpserts), notNil(batch.SourceRetirements)
	batch.BindingUpserts, batch.IdentityLinkUpserts = notNil(batch.BindingUpserts), notNil(batch.IdentityLinkUpserts)
	batch.FactUpserts, batch.FactWithdrawals = notNil(batch.FactUpserts), notNil(batch.FactWithdrawals)
	batch.ServiceUpserts, batch.ServiceWithdrawals = notNil(batch.ServiceUpserts), notNil(batch.ServiceWithdrawals)
	batch.CapabilityUpserts, batch.CapabilityWithdrawals = notNil(batch.CapabilityUpserts), notNil(batch.CapabilityWithdrawals)
	batch.GenerationFences = notNil(batch.GenerationFences)
	digest, err := batch.ComputedDigest()
	batch.BatchDigest = digest
	return batch, err
}

func notNil[R any](records []R) []R {
	return append([]R{}, records...)
}

// resourceAnchorKey is the anchor key that no two current resources of one home
// share: the kind with the native key, or with the parent and the slot.
type resourceAnchorKey struct {
	kind         semreg.DefinitionID
	native       bool
	parent, name string
}

func anchorKeyOf(resource semreg.Resource) resourceAnchorKey {
	anchor := resource.Anchor
	key := resourceAnchorKey{kind: resource.Kind, native: anchor.Basis == semreg.AnchorNativeIdentity}
	if key.native {
		if anchor.Key != nil {
			key.name = string(*anchor.Key)
		}
		return key
	}
	if anchor.Parent != nil {
		key.parent = string(*anchor.Parent)
	}
	if anchor.Slot != nil {
		key.name = *anchor.Slot
	}
	return key
}

// publish makes the source's records in one home equal to those of the hub
// snapshot. The subjects of its facts are there before the facts, and leave
// after them. A batch that needs another subject is rehearsed first, so one that
// the host refuses changes nothing there. When the store fails between the two, the
// subjects are taken back.
func (p *hostPublication) publish(owned *hostAuthority, home semreg.AssetID, wanted semreg.Snapshot) error {
	if p.subjects == "" {
		return p.send(owned.records, home, wanted)
	}
	owned.mu.Lock()
	defer owned.mu.Unlock()
	if owned.ended {
		// The host refuses a fenced authority with its own identifier.
		return p.send(owned.records, home, wanted)
	}
	if err := owned.settleLocked(); err != nil {
		return err
	}
	before, err := p.held(home)
	if err != nil {
		return err
	}
	subjects := &hostPublication{site: p.site, source: p.subjects}
	held := subjects.records(before)
	named, err := p.subjectSnapshot(owned.nonce, home, wanted, before)
	if err != nil {
		return err
	}
	if len(named.Resources) != 0 || len(held.sources) != 0 {
		// A subject no longer wanted stays until the facts that name it left.
		needed := named
		needed.Resources = slices.Clone(named.Resources)
		for id, resource := range held.resources {
			if !slices.ContainsFunc(named.Resources, func(next semreg.Resource) bool { return next.ResourceID == id }) {
				needed.Resources = append(needed.Resources, resource)
			}
		}
		_, changed, err := subjects.difference(home, needed, before)
		if err == nil && changed {
			err = p.rehearse(subjects, home, before, needed, wanted)
		}
		if err != nil {
			return err
		}
		if owned.subjects == nil {
			if owned.subjects, err = p.site.OpenOwnedPublication(context.Background(), p.subjects); err != nil {
				return err
			}
		}
		if err := subjects.send(owned.subjects, home, needed); err != nil {
			return err
		}
	}
	refusal := p.send(owned.records, home, wanted)
	if owned.subjects == nil {
		return refusal
	}
	switch {
	case refusal == nil:
		owned.unsettled = func() error { return subjects.send(owned.subjects, home, named) }
	case len(held.sources) == 0:
		owned.unsettled = owned.retractSubjects
	default:
		owned.unsettled = func() error { return subjects.send(owned.subjects, home, before) }
	}
	// No later publication has to follow, so the source's owner tries again.
	if err := owned.settleLocked(); err != nil {
		logHostPublication(err)
		if p.retry != nil {
			p.retry()
		}
	}
	return refusal
}

// send publishes the difference between the host's records of the source and the
// wanted ones only, so it also completes an earlier failed or interrupted
// publication, and equal records publish nothing.
func (p *hostPublication) send(owned *runtime.OwnedPublication, home semreg.AssetID, wanted semreg.Snapshot) error {
	batch, changed, err := p.outstanding(home, wanted)
	if err != nil || !changed {
		return err
	}
	refusal := owned.Publish(context.Background(), batch)
	if refusal == nil {
		return nil
	}
	// The host applies a batch before it stores the outcome. When only that
	// write failed, the host already serves the records and stores the outcome
	// with its next publication, so the records are accepted.
	if _, changed, err := p.outstanding(home, wanted); err != nil || changed {
		return refusal
	}
	logHostPublication(fmt.Errorf("records of %s are served, but their outcome is not stored yet: %w", home, refusal))
	return nil
}

// outstanding is the difference between the host's records of the source in
// one home and the wanted ones.
func (p *hostPublication) outstanding(home semreg.AssetID, wanted semreg.Snapshot) (semreg.PublicationBatch, bool, error) {
	held, err := p.held(home)
	if err != nil {
		return semreg.PublicationBatch{}, false, err
	}
	return p.difference(home, wanted, held)
}

// held is the host's current snapshot of one home.
func (p *hostPublication) held(home semreg.AssetID) (semreg.Snapshot, error) {
	filter := driver.Filter{Assets: []semreg.AssetID{home}}
	cut, err := p.site.Tree().SemanticInput(filter).Capture(context.Background(), filter)
	if err != nil {
		return semreg.Snapshot{}, err
	}
	for _, snapshot := range cut.Snapshots {
		if snapshot.AssetID == home {
			return snapshot, nil
		}
	}
	return semreg.Snapshot{}, nil
}

// release withdraws the resources and relations of the source in one home that
// are not wanted there, and adds none.
func (p *hostPublication) release(owned *hostAuthority, home semreg.AssetID, wanted semreg.Snapshot) error {
	snapshot, err := p.held(home)
	if err != nil {
		return err
	}
	held := p.records(snapshot)
	wanted.Resources = slices.DeleteFunc(slices.Clone(wanted.Resources), func(resource semreg.Resource) bool {
		_, here := held.resources[resource.ResourceID]
		return !here
	})
	wanted.Relations = slices.DeleteFunc(slices.Clone(wanted.Relations), func(relation semreg.RelationInstance) bool {
		_, here := held.relations[publicationRelationKey(relationKeyOf(relation))]
		return !here
	})
	return p.publish(owned, home, wanted)
}

// owns reports whether a graph record of a home belongs to this source. The
// host home can also hold the records of a driver instance.
func (p *hostPublication) owns(origin semreg.OriginRef) bool {
	if origin.SourceID != nil {
		return *origin.SourceID == p.source
	}
	return p.declarer != "" && len(origin.Evidence) != 0 && origin.Evidence[0].Owner == p.declarer
}

// hostRecords are the current records of one source in one snapshot, without
// the lifecycle fields that each store assigns itself.
type hostRecords struct {
	sources      []semreg.SourceDescriptor
	bindings     map[semreg.NativeBindingID]semreg.NativeBinding
	links        map[semreg.NativeBindingID]semreg.IdentityLink
	resources    map[semreg.ResourceID]semreg.Resource
	relations    map[string]semreg.RelationInstance
	facts        map[semreg.CandidateID]semreg.FactCandidate
	services     map[semreg.ServiceInstanceID]semreg.ServiceInstance
	capabilities map[semreg.CapabilityInstanceID]semreg.CapabilityInstance
}

func (p *hostPublication) records(snapshot semreg.Snapshot) hostRecords {
	out := hostRecords{
		bindings: map[semreg.NativeBindingID]semreg.NativeBinding{}, links: map[semreg.NativeBindingID]semreg.IdentityLink{},
		resources: map[semreg.ResourceID]semreg.Resource{}, relations: map[string]semreg.RelationInstance{},
		facts: map[semreg.CandidateID]semreg.FactCandidate{}, services: map[semreg.ServiceInstanceID]semreg.ServiceInstance{},
		capabilities: map[semreg.CapabilityInstanceID]semreg.CapabilityInstance{},
	}
	for _, source := range snapshot.Sources {
		if source.SourceID == p.source && source.State == semreg.SourceCurrent {
			source.SourceEpochID = ""
			out.sources = append(out.sources, source)
		}
	}
	for _, binding := range snapshot.Bindings {
		if binding.SourceID == p.source && binding.State == semreg.BindingCurrent {
			binding.SourceEpochID, binding.DriverGeneration = "", ""
			out.bindings[binding.BindingID] = binding
		}
	}
	for _, link := range snapshot.IdentityLinks {
		if _, ours := out.bindings[link.BindingID]; ours {
			out.links[link.BindingID] = link
		}
	}
	for _, resource := range snapshot.Resources {
		if resource.State == semreg.ResourceCurrent && p.owns(resource.Origin) {
			resource.Origin.SourceEpochID = nil
			out.resources[resource.ResourceID] = resource
		}
	}
	for _, relation := range snapshot.Relations {
		if p.owns(relation.Origin) {
			// A conflict is the kernel's own finding.
			if relation.State == semreg.LinkConflict {
				relation.State = semreg.LinkQualified
			}
			relation.Origin.SourceEpochID = nil
			out.relations[publicationRelationKey(relationKeyOf(relation))] = relation
		}
	}
	for _, envelope := range snapshot.Facts {
		for _, fact := range envelope.Candidates {
			if fact.BindingID == nil {
				continue
			}
			if _, ours := out.bindings[*fact.BindingID]; ours {
				fact.SourceEpochID, fact.DriverGeneration, fact.Origin.SourceEpochID = nil, nil, nil
				out.facts[fact.CandidateID] = fact
			}
		}
	}
	for _, service := range snapshot.Services {
		if _, ours := out.bindings[service.BindingID]; ours && service.Availability != semreg.AvailabilityWithdrawn {
			service.SourceEpochID, service.DriverGeneration = "", ""
			out.services[service.InstanceID] = service
		}
	}
	for _, capability := range snapshot.Capabilities {
		if _, ours := out.bindings[capability.BindingID]; ours && capability.Availability != semreg.AvailabilityWithdrawn {
			capability.SourceEpochID, capability.DriverGeneration = "", ""
			out.capabilities[capability.InstanceID] = capability
		}
	}
	return out
}

func relationKeyOf(relation semreg.RelationInstance) semreg.RelationKey {
	return semreg.RelationKey{Definition: relation.Definition, From: relation.From, To: relation.To}
}

// nameSubjects adds the graph records a host kernel requires and a hub asset
// without graph enforcement does not carry. A fact already names its subject
// in its resource dimension, and the element catalog states the kind of that
// subject. The resource takes that name; no value or identity changes. A link
// keeps the resource it already names in the host when its fact is withdrawn.
// The facts are read in key order, so equal records always give equal resources
// and an accepted publication compares equal to the host's records.
func (r hostRecords) nameSubjects(source semreg.SourceID, held hostRecords) error {
	catalog, err := graph.Embedded()
	if err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(r.facts)) {
		fact := r.facts[id]
		link, linked := r.links[*fact.BindingID]
		subject, known := catalog.FactSubject(semreg.PackRef{ID: fact.Key.PackID, Version: fact.Key.PackVersion}, fact.Key.FactID)
		if !linked || link.Resource != nil || !known || !subject.Resolved || subject.Kind == "" {
			continue
		}
		at := slices.IndexFunc(fact.Key.Dimensions, func(dimension semreg.Dimension) bool { return dimension.ID == subject.Dimension })
		class, classed := catalog.ResourceKindClass(subject.Kind)
		if at < 0 || fact.Key.Dimensions[at].Value.Text == nil || !classed {
			continue
		}
		slot := *fact.Key.Dimensions[at].Value.Text
		id := semreg.ResourceID(slot)
		link.Resource = &id
		r.links[link.BindingID] = link
		if _, named := r.resources[id]; named {
			continue
		}
		binding := r.bindings[link.BindingID]
		evidence := []semreg.EvidenceRef{binding.NativeResource}
		r.resources[id] = semreg.Resource{
			ResourceID: id, Kind: subject.Kind, State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorNativeSlot, Slot: &slot, Evidence: evidence},
			Origin: semreg.OriginRef{OriginID: semreg.OriginID("origin:subject:" + operatorHash("subject", string(source), slot)),
				Kind: semreg.OriginNativeObservation, SourceID: &source, BindingID: &binding.BindingID, Evidence: evidence},
		}
	}
	for id, link := range r.links {
		if before, ok := held.links[id]; ok && link.Resource == nil && before.Resource != nil {
			link.Resource = before.Resource
			r.links[id] = link
			if resource, ok := held.resources[*before.Resource]; ok {
				r.resources[*before.Resource] = resource
			}
		}
	}
	for id, service := range r.services {
		if link, ok := r.links[service.BindingID]; ok && service.Resource == nil {
			service.Resource = link.Resource
			r.services[id] = service
		}
	}
	return nil
}

// named returns the wanted records of the source with their subjects named, and
// apart from them the subject resources that its subject source publishes.
func (p *hostPublication) named(wantedIn, heldIn semreg.Snapshot) (hostRecords, []semreg.Resource, error) {
	wanted, held := p.records(wantedIn), p.records(heldIn)
	if p.subjects == "" {
		return wanted, nil, wanted.nameSubjects(p.source, held)
	}
	own := maps.Clone(wanted.resources)
	maps.Copy(held.resources, (&hostPublication{source: p.subjects}).records(heldIn).resources)
	if err := wanted.nameSubjects(p.source, held); err != nil {
		return hostRecords{}, nil, err
	}
	var subjects []semreg.Resource
	for _, id := range slices.Sorted(maps.Keys(wanted.resources)) {
		if _, mine := own[id]; !mine {
			subjects = append(subjects, wanted.resources[id])
		}
	}
	wanted.resources = own
	return wanted, subjects, nil
}

// subjectSnapshot is what the subject source publishes for the wanted records.
// A native origin names a binding of its own source. A binding leaves the host
// only with its whole source, so all subjects share one, on the registry evidence
// of the source that they are read from. A refused batch with a new subject then
// leaves no binding behind. The evidence of each subject names its own native
// resource.
func (p *hostPublication) subjectSnapshot(nonce string, home semreg.AssetID, wantedIn, heldIn semreg.Snapshot) (semreg.Snapshot, error) {
	wanted, subjects, err := p.named(wantedIn, heldIn)
	if err != nil {
		return semreg.Snapshot{}, err
	}
	source := p.subjects
	out := semreg.Snapshot{AssetID: home}
	for _, descriptor := range wanted.sources {
		descriptor.SourceID = source
		out.Sources = append(out.Sources, descriptor)
	}
	if len(subjects) == 0 || len(out.Sources) == 0 {
		return out, nil
	}
	native := out.Sources[0].RegistryEvidence
	binding := semreg.NativeBindingID("binding:subject:" + operatorHash("subject-binding", nonce, string(home), string(native.Digest)))
	out.Bindings = []semreg.NativeBinding{{BindingID: binding, AssetID: home, SourceID: source, NativeResource: native, State: semreg.BindingCurrent, Revision: "1"}}
	for _, resource := range subjects {
		resource.Origin.SourceID, resource.Origin.BindingID = &source, &binding
		out.Resources = append(out.Resources, resource)
	}
	return out, nil
}

// difference is the batch that turns the held records of the source into the
// wanted ones. SemReg assigns its epoch, generation, sequence and digest.
func (p *hostPublication) difference(home semreg.AssetID, wantedIn, heldIn semreg.Snapshot) (semreg.PublicationBatch, bool, error) {
	held := p.records(heldIn)
	wanted, _, err := p.named(wantedIn, heldIn)
	if err != nil {
		return semreg.PublicationBatch{}, false, err
	}
	batch := semreg.PublicationBatch{AssetID: home, SourceID: p.source}
	batch.BindingUpserts, _ = recordChanges(wanted.bindings, held.bindings, func(r *semreg.NativeBinding) *semreg.Uint64 { return &r.Revision })
	batch.IdentityLinkUpserts, _ = recordChanges(wanted.links, held.links, func(r *semreg.IdentityLink) *semreg.Uint64 { return &r.Revision })
	// A withdrawn resource keeps its record and its revisions in the host.
	for _, resource := range heldIn.Resources {
		if _, current := held.resources[resource.ResourceID]; !current && p.owns(resource.Origin) {
			resource.Origin.SourceEpochID = nil
			held.resources[resource.ResourceID] = resource
		}
	}
	var gone []semreg.ResourceID
	batch.ResourceUpserts, gone = recordChanges(wanted.resources, held.resources, func(r *semreg.Resource) *semreg.Uint64 { return &r.Revision })
	for _, id := range gone {
		if resource := held.resources[id]; resource.State == semreg.ResourceCurrent {
			resource.State, resource.Revision = semreg.ResourceWithdrawn, laterRevision(resource.Revision, "1")
			batch.ResourceUpserts = append(batch.ResourceUpserts, resource)
		}
	}
	slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return strings.Compare(string(a.ResourceID), string(b.ResourceID)) })
	var ended []string
	batch.RelationUpserts, ended = recordChanges(wanted.relations, held.relations, func(r *semreg.RelationInstance) *semreg.Uint64 { return &r.Revision })
	for _, key := range ended {
		batch.RelationWithdrawals = append(batch.RelationWithdrawals, relationKeyOf(held.relations[key]))
	}
	batch.FactUpserts, batch.FactWithdrawals = recordChanges(wanted.facts, held.facts, func(r *semreg.FactCandidate) *semreg.Uint64 { return &r.Revision })
	batch.ServiceUpserts, batch.ServiceWithdrawals = recordChanges(wanted.services, held.services, func(r *semreg.ServiceInstance) *semreg.Uint64 { return &r.Revision })
	batch.CapabilityUpserts, batch.CapabilityWithdrawals = recordChanges(wanted.capabilities, held.capabilities, func(r *semreg.CapabilityInstance) *semreg.Uint64 { return &r.Revision })
	changed := len(batch.BindingUpserts)+len(batch.IdentityLinkUpserts)+len(batch.ResourceUpserts)+len(batch.RelationUpserts)+len(batch.RelationWithdrawals)+
		len(batch.FactUpserts)+len(batch.FactWithdrawals)+len(batch.ServiceUpserts)+len(batch.ServiceWithdrawals)+len(batch.CapabilityUpserts)+len(batch.CapabilityWithdrawals) != 0
	if changed && len(held.sources) == 0 {
		batch.SourceUpserts = wanted.sources
	}
	return batch, changed, nil
}

// recordChanges returns, in key order, the wanted records that differ from the
// held ones with a revision above the held one, and the held keys that are not
// wanted.
func recordChanges[K ~string, R any](wanted, held map[K]R, revision func(*R) *semreg.Uint64) ([]R, []K) {
	var upserts []R
	var gone []K
	keys := make([]K, 0, len(wanted)+len(held))
	for key := range wanted {
		keys = append(keys, key)
	}
	for key := range held {
		if _, both := wanted[key]; !both {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	for _, key := range keys {
		next, want := wanted[key]
		before, had := held[key]
		switch {
		case !want:
			gone = append(gone, key)
			continue
		case had:
			own, theirs := *revision(&next), *revision(&before)
			*revision(&before) = own
			if reflect.DeepEqual(next, before) {
				continue
			}
			*revision(&next) = laterRevision(theirs, own)
		}
		upserts = append(upserts, next)
	}
	return upserts, gone
}

// laterRevision is the publisher's own revision, or the one after the held
// revision when that is higher.
func laterRevision(held, own semreg.Uint64) semreg.Uint64 {
	after, _ := strconv.ParseUint(string(held), 10, 64)
	proposed, _ := strconv.ParseUint(string(own), 10, 64)
	return semreg.Uint64(strconv.FormatUint(max(after+1, proposed), 10))
}

// logHostPublication reports a host publication that did not complete at
// startup. The hub keeps its records and the next publication tries again.
func logHostPublication(err error) {
	if err != nil {
		log.Printf("driver host publication: %v", err)
	}
}
