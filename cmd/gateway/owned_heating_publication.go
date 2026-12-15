package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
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

func (p *ownedHeatingPublication) follow(ctx context.Context, report func(error)) {
	for {
		p.mu.Lock()
		changed, err := p.refresh()
		start, admission := p.start, p.admission
		bind := err == nil && p.running && p.admitted && admission != nil && admission != p.bound
		if bind {
			p.bound = admission
		}
		p.mu.Unlock()
		if err != nil {
			report(err)
		} else if bind {
			if err := p.bindCurrent(start, admission); err != nil {
				report(err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-p.wake:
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
	if ready && p.issuedTo == p.start {
		return nil
	}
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
	if !ready {
		return nil
	}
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
	p.handle, p.issuedTo, p.retired = next, p.start, false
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
	// A completed generation fence already revoked the last handle. A
	// process close does not need to reserve a successor epoch.
	if p.handle != nil && p.handleLive() {
		return p.retire()
	}
	return nil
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
			return heatingTransaction{tx}, nil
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
