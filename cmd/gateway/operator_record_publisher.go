package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// The configuration provider is one hub-native source of the gateway. It
// publishes operator records: records whose origin is an operator
// declaration rather than a native observation. A record whose starting end
// is a driver's resource is published on the driver's asset, where the
// provider is a declared contributor; a resource that only configuration
// knows is homed in an asset the provider owns alone.
const (
	operatorRecordSource semreg.SourceID = "source:gateway-configuration"
	operatorRecordDriver string          = "gateway-configuration"
	// operatorRecordOwner owns the provider's evidence references.
	operatorRecordOwner semreg.DefinitionID = "helianthus.gateway.configuration"
)

// Reasons of an operator-record refusal.
const (
	// operatorReasonStartingEndUnresolved refuses a relation whose starting
	// end is not a current resource of the asset it is published on.
	operatorReasonStartingEndUnresolved semreg.DefinitionID = "operator.record.starting_end_unresolved"
	// operatorReasonAuditMissing refuses a record set without the digest of
	// the operator declaration that carries it.
	operatorReasonAuditMissing semreg.DefinitionID = "operator.record.audit_missing"
	// operatorReasonDuplicate refuses a record set that names one record key
	// twice.
	operatorReasonDuplicate semreg.DefinitionID = "operator.record.duplicate"
	// operatorReasonNativeUnobserved defers an identity link whose native
	// resource no binding of the asset observes yet. The rest of that asset's
	// set is not submitted. The hub keeps a link pending for the binding's
	// source, and that source is not known before the binding is published.
	operatorReasonNativeUnobserved semreg.DefinitionID = "operator.record.native_unobserved"
)

// operatorRecordRefusal is a refused operator record set. Nothing of the set
// was submitted.
type operatorRecordRefusal struct {
	Asset    semreg.AssetID
	Resource semreg.ResourceID
	Reason   semreg.DefinitionID
}

func (e *operatorRecordRefusal) Error() string {
	return fmt.Sprintf("operator records of %s refused: %s (%s)", e.Asset, e.Reason, e.Resource)
}

// operatorAudit is the audit evidence of one operator declaration: the
// digest of the configuration entry that declares the records. Every record
// of the set carries it as its origin evidence; a relation also carries it
// as its basis and a resource as its anchor evidence.
type operatorAudit struct {
	Declaration semreg.Digest
}

// evidence returns the audit evidence reference of the declaration.
func (a operatorAudit) evidence() semreg.EvidenceRef {
	return semreg.EvidenceRef{Owner: operatorRecordOwner, Kind: "configuration.operator_declaration", Digest: a.Declaration, Contract: semreg.ContractKernelV1, Access: semreg.EvidenceAccessAuthorized, Redaction: semreg.RedactionMetadataOnly}
}

// operatorResource is one resource that only configuration knows. Its anchor
// is an operator slot: Slot within Parent, or within the installation when
// Parent is empty.
type operatorResource struct {
	ID     semreg.ResourceID
	Kind   semreg.DefinitionID
	Class  semreg.AnchorClass
	Parent semreg.ResourceID
	Slot   string
}

// operatorRelation is one configured relation instance, keyed by its
// definition and both ends. From is a resource of the asset the relation is
// published on; To may be homed in another asset.
type operatorRelation struct {
	Definition semreg.DefinitionRef
	From       semreg.ResourceID
	To         semreg.ResourceID
}

// operatorIdentityLink is one configured identity link. The provider does not
// publish it: only the binding's source can publish an identity link. The
// provider declares it to the hub as pending for the source whose binding
// observes Native, and that source's next transaction carries it.
type operatorIdentityLink struct {
	Native     semreg.EvidenceRef
	Resource   semreg.ResourceID
	BasisClass string
}

// operatorRecords is the complete desired operator-record set of one asset.
type operatorRecords struct {
	Resources []operatorResource
	Relations []operatorRelation
	Links     []operatorIdentityLink
}

// operatorAssetRecords is the configured record set of one asset.
// ConfigurationOnly is set when the home holds a resource that only
// configuration knows. A relation or an identity link does not make its home
// configuration-only. Startup declares a configuration-only home that no
// driver has declared, and leaves every other absent home undeclared. The
// identifier's shape is not ownership.
type operatorAssetRecords struct {
	Asset             semreg.AssetID
	Records           operatorRecords
	Audit             operatorAudit
	ConfigurationOnly bool
}

// operatorDesiredResource and operatorDesiredRelation are one desired
// record with the provider's own revision of it.
type operatorDesiredResource struct {
	Record   operatorResource
	Revision uint64
}

type operatorDesiredRelation struct {
	Record   operatorRelation
	Revision uint64
}

// operatorDesired is the provider's desired record set of one asset, in key
// order.
type operatorDesired struct {
	Resources []operatorDesiredResource
	Relations []operatorDesiredRelation
}

// operatorAssetState holds the desired records of one asset. revisions keep
// the latest revision of every record key the provider ever published on the
// asset, so a withdrawn and re-added record continues its revisions. records
// and audit are the accepted set itself.
type operatorAssetState struct {
	records   operatorRecords
	audit     operatorAudit
	resources map[semreg.ResourceID]operatorDesiredResource
	relations map[string]operatorDesiredRelation
	revisions map[string]uint64
}

// operatorRecordOptions configures the provider. Zero values select the
// gateway's configuration source and the process clocks.
type operatorRecordOptions struct {
	Now func() (semreg.TimePoint, semreg.MonotonicPoint)
}

// operatorRecordPublisher is the hub-native publisher of the configuration
// provider. Set never runs inside a hub commit callback: it takes the
// asset's commit lock.
type operatorRecordPublisher struct {
	hub     *semhub.Hub
	now     func() (semreg.TimePoint, semreg.MonotonicPoint)
	started semreg.TimePoint

	mu      sync.Mutex
	handle  *semhub.Handle
	desired map[semreg.AssetID]*operatorAssetState
	pending map[semreg.AssetID]operatorAssetRecords
	failed  map[semreg.AssetID]error
	// startup holds validated configurations until the recovered host has
	// decided which ones can become current in the hub.
	startup map[semreg.AssetID]operatorStartupSet
	// links holds the identity links declared to the hub, by asset and by
	// the source whose binding observes their native resource.
	links map[semreg.AssetID]map[semreg.SourceID][]semhub.OperatorLink
	// declared holds the homes declared for the provider alone.
	declared map[semreg.AssetID]bool
	// host is nil until the driver host is bound. owned is nil when the host
	// granted the provider no home or did not admit it.
	host  *hostPublication
	owned *hostAuthority
	// returning holds the homes of a failed move that the hub has not returned to
	// their earlier records yet.
	returning []operatorReturn
	// settling is open while a home still has to return, or the host still has to
	// be made equal to the hub. settled then tells the Portal runtime to try its
	// waiting homes again.
	settling chan struct{}
	settled  chan struct{}
	// driverHomes and trusted are the homes of the configured driver instances and
	// those of them that the installation granted to the provider.
	driverHomes map[semreg.AssetID]bool
	trusted     map[semreg.AssetID]bool
	// hosted holds the granted homes whose records only the driver host has, with
	// the instance that owns each of them. waiting names those with a set that a
	// later host commit can complete, retryHosted reports a store failure among
	// them, and following ends their watcher.
	hosted      map[semreg.AssetID]life.Ref
	waiting     map[semreg.AssetID]bool
	retryHosted bool
	following   context.CancelFunc
}

// hostHomes are the homes the hub has admitted the provider to, in order: the
// ones declared for it and the ones it has already published on. Startup
// passes them to the host as the provider's grant. A driver's home that the
// installation granted is one of them. The home of a driver whose set still
// waits is not: a waiting record authorizes nothing. The home the host keeps for
// the installation root is not granted to any other source.
func (p *operatorRecordPublisher) hostHomes() []semreg.AssetID {
	p.mu.Lock()
	defer p.mu.Unlock()
	homes := map[semreg.AssetID]bool{}
	for id := range p.declared {
		homes[id] = true
	}
	for id := range p.desired {
		homes[id] = true
	}
	for id := range p.startup {
		homes[id] = true
	}
	for id := range p.pending {
		if p.driverHomes[id] {
			delete(homes, id)
		}
	}
	for id := range p.trusted {
		homes[id] = true
	}
	delete(homes, installationHome)
	return portalOperatorHomes(homes)
}

// trustDriverHomes names the homes of the configured driver instances and those
// that the installation granted. The set of a granted home waits for its driver,
// whose records are only in the host.
func (p *operatorRecordPublisher) trustDriverHomes(homes map[semreg.AssetID][]life.Ref, trusted []semreg.AssetID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.driverHomes, p.trusted = make(map[semreg.AssetID]bool, len(homes)), make(map[semreg.AssetID]bool, len(trusted))
	for home := range homes {
		p.driverHomes[home] = true
	}
	for _, home := range trusted {
		p.trusted[home] = true
		if prepared, ok := p.startup[home]; ok {
			if p.pending == nil {
				p.pending = make(map[semreg.AssetID]operatorAssetRecords)
			}
			p.pending[home] = prepared.set
			delete(p.startup, home)
		}
	}
}

type operatorStartupSet struct {
	set      operatorAssetRecords
	snapshot semreg.Snapshot
}

// prepareStartup validates operator records without committing their identities
// to the hub. The host can still hold an accepted anchor for the same resource.
func (p *operatorRecordPublisher) prepareStartup(sets []operatorAssetRecords) (result error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(sets) == 0 {
		return nil
	}
	handle, admitted, err := p.handleLocked()
	if err != nil {
		return err
	}
	if admitted {
		defer func() {
			if err := p.hub.Withdraw(handle); err != nil {
				result = errors.Join(result, err)
			} else {
				p.handle = nil
			}
		}()
	}
	p.startup = make(map[semreg.AssetID]operatorStartupSet, len(sets))
	for _, set := range sets {
		snapshot, err := p.stageLocked(set)
		switch {
		case err == nil:
			p.startup[set.Asset] = operatorStartupSet{set: set, snapshot: snapshot}
		case operatorRecordDeferred(err):
			if p.pending == nil {
				p.pending = make(map[semreg.AssetID]operatorAssetRecords)
			}
			p.pending[set.Asset] = set
		case errors.Is(err, semhub.ErrTransaction) && !p.declared[set.Asset]:
			log.Printf("operator records: configured records of %s were not published because the owner has not admitted the configuration provider: %v", set.Asset, err)
		default:
			return err
		}
	}
	return nil
}

// composeUnhostedStartup applies startup records that have no serving host and
// starts the existing watcher for declarations that need a driver publication.
func (p *operatorRecordPublisher) composeUnhostedStartup() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	host := p.host
	// An unavailable host leaves its startup records in the hub alone.
	p.host = nil
	defer func() { p.host = host }()
	for _, home := range portalOperatorHomes(p.startup) {
		if p.owned != nil && host.grants(home) {
			continue
		}
		set := p.startup[home].set
		if err := p.replaceLocked(home, set.Records, set.Audit, nil); err != nil {
			return err
		}
		delete(p.startup, home)
	}
	if len(p.pending) != 0 {
		go p.watch(p.hub.Subscribe())
	}
	return nil
}

// errOperatorHostUnsettled marks a refusal that can come from records which one
// of the stores could not take back yet. The attempt is repeated once both are
// settled.
var errOperatorHostUnsettled = errors.New("operator records: the driver host and the semantic hub do not hold the same records yet")

// bindHost opens the provider's source on the started host and publishes what
// startup composed before the host existed. Records of an earlier process are
// taken over: an equal record stays as it is and one no longer configured is
// withdrawn, also in a home that this start no longer has.
func (p *operatorRecordPublisher) bindHost(publication *hostPublication) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.host, p.owned, p.hosted = publication, nil, nil
	if len(publication.homes)+len(publication.earlier) == 0 {
		return nil
	}
	owned, err := publication.open()
	if err != nil {
		return err
	}
	p.owned = owned
	p.bindHostedLocked()
	return p.settleLocked()
}

// settleLocked returns the homes of a failed move to their earlier records in the
// hub and then makes the host's operator records equal to those of the hub. What
// a failing store left undone is tried again every second. p.mu must be held.
func (p *operatorRecordPublisher) settleLocked() error {
	returnErr := p.returnMovesLocked()
	settled, hostErr := p.settleHostLocked()
	if returnErr != nil || !settled {
		p.keepSettlingLocked()
	} else if p.settling != nil {
		p.stopSettlingLocked()
		select {
		case p.settled <- struct{}{}:
		default:
		}
	}
	return errors.Join(returnErr, hostErr)
}

// settleHostLocked publishes the startup state, including any moves from homes
// that only the previous process knew. A stable refusal leaves the affected
// home and its move partners untouched while independent homes can publish.
func (p *operatorRecordPublisher) settleHostLocked() (bool, error) {
	publication, owned := p.host, p.owned
	if owned == nil {
		return true, nil
	}
	wanted := make(map[semreg.AssetID]semreg.Snapshot)
	for _, home := range publication.earlier {
		wanted[home] = semreg.Snapshot{}
	}
	for _, home := range publication.homes {
		if _, hosted := p.hosted[home]; hosted {
			continue
		}
		snapshot, returning, err := p.wantedLocked(home)
		if errors.Is(err, semhub.ErrUnknownAsset) {
			// Nobody declared the home, so there is nothing to compare with what
			// the host holds.
			continue
		}
		if err != nil {
			return false, err
		}
		if prepared, ok := p.startup[home]; ok && !returning {
			snapshot = prepared.snapshot
		}
		wanted[home] = snapshot
	}
	held, err := publication.capture(driver.Filter{})
	if err != nil {
		return false, err
	}
	refused := make(map[semreg.AssetID]error)
	for home, snapshot := range wanted {
		if err := publication.foreignIdentityIn(home, snapshot, held); err != nil {
			refused[home] = err
		}
	}
	var moves []operatorMove
	placed := make(map[semreg.ResourceID]semreg.AssetID)
	for _, snapshot := range held {
		for id := range publication.records(snapshot).resources {
			placed[id] = snapshot.AssetID
		}
	}
	for home, snapshot := range wanted {
		for id := range publication.records(snapshot).resources {
			if from, ok := placed[id]; ok && from != home {
				moves = append(moves, operatorMove{from: from, to: home})
			}
		}
	}
	// Only the homes joined by a move have to stage together. A refusal by
	// the kernel in one group cannot keep an independent home from publishing.
	settled := true
	retained := make(map[semreg.AssetID]bool)
	var failed []error
	for _, group := range operatorMoveGroups(wanted, moves) {
		var groupErr error
		for _, home := range portalOperatorHomes(group) {
			if groupErr = refused[home]; groupErr != nil {
				break
			}
		}
		if groupErr == nil {
			groupErr = p.commitStartupGroupLocked(group, held)
		}
		stable := operatorHostIdentityRefused(groupErr)
		for _, home := range portalOperatorHomes(group) {
			if groupErr != nil {
				retained[home] = !stable
				failed = append(failed, fmt.Errorf("operator records of %s: %w", home, groupErr))
				settled = settled && stable
			}
			if err := p.finishStartupHomeLocked(home, held, groupErr, stable); err != nil {
				settled = false
				failed = append(failed, fmt.Errorf("operator records of %s: %w", home, err))
			}
		}
	}
	publication.earlier = slices.DeleteFunc(slices.Clone(publication.earlier), func(home semreg.AssetID) bool {
		return !retained[home]
	})
	return settled, errors.Join(failed...)
}

// operatorMoveGroups partitions the startup sets into homes that must change
// together and single homes that can settle independently.
func operatorMoveGroups(wanted map[semreg.AssetID]semreg.Snapshot, moves []operatorMove) []map[semreg.AssetID]semreg.Snapshot {
	partners := make(map[semreg.AssetID][]semreg.AssetID)
	for _, move := range moves {
		partners[move.from] = append(partners[move.from], move.to)
		partners[move.to] = append(partners[move.to], move.from)
	}
	var groups []map[semreg.AssetID]semreg.Snapshot
	seen := make(map[semreg.AssetID]bool, len(wanted))
	for _, home := range portalOperatorHomes(wanted) {
		if seen[home] {
			continue
		}
		group := make(map[semreg.AssetID]semreg.Snapshot)
		queue := []semreg.AssetID{home}
		seen[home] = true
		for len(queue) != 0 {
			next := queue[0]
			queue = queue[1:]
			if snapshot, ok := wanted[next]; ok {
				group[next] = snapshot
			}
			for _, partner := range partners[next] {
				if !seen[partner] {
					queue = append(queue, partner)
					seen[partner] = true
				}
			}
		}
		groups = append(groups, group)
	}
	return groups
}

// commitStartupGroupLocked keeps the staged host cut private until the hub has
// accepted each prepared home. The caller restores the recovered hub records
// if either store refuses the change.
func (p *operatorRecordPublisher) commitStartupGroupLocked(group map[semreg.AssetID]semreg.Snapshot, held []semreg.Snapshot) error {
	staged, err := p.host.stageFromCut(p.owned, group, held)
	if err != nil {
		return err
	}
	for _, home := range portalOperatorHomes(group) {
		prepared, ok := p.startup[home]
		if _, returning, _ := p.wantedLocked(home); !ok || returning {
			continue
		}
		if err := p.replaceLocked(home, prepared.set.Records, prepared.set.Audit, nil); err != nil {
			return err
		}
	}
	if staged != nil {
		return staged.Commit(context.Background())
	}
	return nil
}

// finishStartupHomeLocked clears a committed set or restores a refused home
// from the accepted cut. A failed restoration remains pending.
func (p *operatorRecordPublisher) finishStartupHomeLocked(home semreg.AssetID, held []semreg.Snapshot, hostErr error, stable bool) error {
	_, wasPrepared := p.startup[home]
	if hostErr == nil {
		delete(p.startup, home)
		return nil
	}
	if _, returning, _ := p.wantedLocked(home); returning || !stable && !wasPrepared {
		return nil
	}
	var recovered semreg.Snapshot
	if at := slices.IndexFunc(held, func(snapshot semreg.Snapshot) bool { return snapshot.AssetID == home }); at >= 0 {
		recovered = held[at]
	}
	err := p.restoreOperatorHomeLocked(home, recovered)
	if stable {
		delete(p.startup, home)
		if err != nil {
			p.returning = append(p.returning, operatorReturn{home: home, snapshot: recovered, recovered: true})
		}
	}
	return err
}

func operatorHostIdentityRefused(err error) bool {
	var refusal *semreg.Error
	return errors.As(err, &refusal) && (refusal.ID == semreg.DuplicateIdentity || refusal.ID == semreg.IdentityDrift)
}

// restoreOperatorHomeLocked replaces the hub's refused startup set with the
// operator records the host had already accepted. The captured cut stays in the
// host untouched. Every record of the accepted set carries the same audit.
// p.mu must be held.
func (p *operatorRecordPublisher) restoreOperatorHomeLocked(home semreg.AssetID, recovered semreg.Snapshot) error {
	var records operatorRecords
	var evidence []semreg.EvidenceRef
	for _, resource := range recovered.Resources {
		if resource.State != semreg.ResourceCurrent || !p.host.owns(resource.Origin) {
			continue
		}
		if resource.Anchor.Slot == nil || resource.Anchor.Basis != semreg.AnchorOperatorSlot {
			return fmt.Errorf("recovered operator resource %s in %s has no operator slot", resource.ResourceID, home)
		}
		record := operatorResource{ID: resource.ResourceID, Kind: resource.Kind, Class: resource.Anchor.Class, Slot: *resource.Anchor.Slot}
		if resource.Anchor.Parent != nil {
			record.Parent = *resource.Anchor.Parent
		}
		records.Resources = append(records.Resources, record)
		evidence = resource.Origin.Evidence
	}
	for _, relation := range recovered.Relations {
		if !p.host.owns(relation.Origin) {
			continue
		}
		definition, ok := relation.Definition.DefinitionRef()
		if !ok {
			return fmt.Errorf("recovered operator relation from %s in %s has no pack definition", relation.From, home)
		}
		records.Relations = append(records.Relations, operatorRelation{Definition: definition, From: relation.From, To: relation.To})
		evidence = relation.Origin.Evidence
	}
	audit := portalOperatorAudit(home, nil)
	if len(evidence) != 0 {
		audit.Declaration = evidence[0].Digest
	}
	if _, err := p.hub.Inspect(home); errors.Is(err, semhub.ErrUnknownAsset) && len(records.Resources) != 0 {
		if _, err := p.hub.Declare(semhub.AssetSpec{AssetID: home, SourceID: operatorRecordSource, Driver: operatorRecordDriver, Validators: operatorRecordPacks(), Graph: true}); err != nil {
			return err
		}
	}
	// Earlier homes are authorised for recovery even when the new section
	// omits them. Republish their accepted records only in the hub.
	publication := p.host
	p.host = nil
	defer func() { p.host = publication }()
	return p.replaceLocked(home, records, audit, nil)
}

// wantedLocked is what the host has to hold in one home: the earlier records of a
// home that the hub has not returned yet, which it reports, and otherwise the
// hub's own. p.mu must be held.
func (p *operatorRecordPublisher) wantedLocked(home semreg.AssetID) (semreg.Snapshot, bool, error) {
	for _, earlier := range p.returning {
		if earlier.home == home {
			return earlier.snapshot, true, nil
		}
	}
	view, err := p.hub.Inspect(home)
	return view.Snapshot, false, err
}

// keepSettlingLocked repeats settleLocked every second until it is done or the
// host is released. p.mu must be held.
func (p *operatorRecordPublisher) keepSettlingLocked() {
	if p.settling != nil {
		return
	}
	settling := make(chan struct{})
	p.settling = settling
	go func() {
		reported := ""
		for {
			select {
			case <-settling:
				return
			case <-time.After(ownedHeatingRetryInterval):
			}
			p.mu.Lock()
			if p.settling != settling {
				p.mu.Unlock()
				return
			}
			err := p.settleLocked()
			p.mu.Unlock()
			if err != nil && err.Error() != reported {
				logHostPublication(err)
				reported = err.Error()
			}
		}
	}()
}

func (p *operatorRecordPublisher) stopSettlingLocked() {
	if p.settling != nil {
		close(p.settling)
		p.settling = nil
	}
}

// unsettledLocked marks a failure that happened while a store is not settled.
// p.mu must be held.
func (p *operatorRecordPublisher) unsettledLocked(err error) error {
	var refusal *semreg.Error
	if err == nil || p.settling == nil || errors.As(err, &refusal) && refusal.ID == semreg.IdentityDrift {
		return err
	}
	return fmt.Errorf("%w: %w", errOperatorHostUnsettled, err)
}

// releaseHost detaches the publisher before the host closes. Its declarations
// are durable configuration and remain the accepted cut for the next start.
func (p *operatorRecordPublisher) releaseHost() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.host, p.owned, p.hosted, p.waiting = nil, nil, nil, nil
	if p.following != nil {
		p.following()
		p.following = nil
	}
	p.stopSettlingLocked()
}

// operatorHostedWait is a refusal that a later commit of the driver host can end.
type operatorHostedWait struct{ error }

func (w *operatorHostedWait) Unwrap() error { return w.error }

// bindHostedLocked finds the granted homes that belong to one driver instance
// and that the hub does not hold. Their configured relations are published in
// the host directly, against the records that the driver has there. A home whose
// set waits keeps the relations of an earlier process until that set is
// accepted. One without a set gives them up. p.mu must be held.
func (p *operatorRecordPublisher) bindHostedLocked() {
	p.hosted = make(map[semreg.AssetID]life.Ref)
	for _, home := range p.host.homes {
		ref, ok := p.host.drivers[home]
		if !ok {
			continue
		}
		if _, err := p.hub.Inspect(home); !p.trusted[home] && !errors.Is(err, semhub.ErrUnknownAsset) {
			continue
		}
		p.hosted[home] = ref
		if _, waits := p.pending[home]; !waits {
			p.withdrawHostedLocked(home)
		}
	}
}

// withdrawHostedLocked withdraws the configured relations of a home that has no
// set any more. A withdrawal that fails stays pending. p.mu must be held.
func (p *operatorRecordPublisher) withdrawHostedLocked(home semreg.AssetID) {
	audit := portalOperatorAudit(home, nil)
	err := p.setLocked(home, operatorRecords{}, audit)
	if err == nil {
		return
	}
	logHostPublication(fmt.Errorf("operator records of %s: %w", home, err))
	if p.pending == nil {
		p.pending = make(map[semreg.AssetID]operatorAssetRecords)
	}
	p.pending[home] = operatorAssetRecords{Asset: home, Audit: audit}
}

// noteHostedLocked keeps the host watcher running while the set of a hosted home
// waits. p.mu must be held.
func (p *operatorRecordPublisher) noteHostedLocked(home semreg.AssetID, err error) {
	if err == nil || !operatorRecordDeferred(err) {
		delete(p.waiting, home)
		return
	}
	if p.waiting == nil {
		p.waiting = make(map[semreg.AssetID]bool)
	}
	p.waiting[home] = true
	p.retryHosted = p.retryHosted || errors.Is(err, errOperatorHostUnsettled)
	if p.following == nil {
		ctx, cancel := context.WithCancel(context.Background())
		p.following = cancel
		go p.followHosted(ctx, p.host.site.Tree().SemanticInput(driver.Filter{}), driver.Filter{Assets: portalOperatorHomes(p.hosted)})
	}
}

// followHosted tries the waiting sets of the hosted homes again after each host
// commit in one of these homes, and every second after a store failure. It ends
// when none waits. The Portal runtime tries its own sets when settled tells it.
func (p *operatorRecordPublisher) followHosted(ctx context.Context, input *tree.ScopedInput, filter driver.Filter) {
	// again reports whether a set still waits and whether to try it without a
	// commit.
	again := func() (waits, now bool) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if ctx.Err() != nil {
			return false, false
		}
		if len(p.waiting) == 0 {
			p.following()
			p.following = nil
			return false, false
		}
		now, p.retryHosted = p.retryHosted, false
		return true, now
	}
	for {
		// The position is read before the attempt, so no later commit is missed.
		captured, err := input.CaptureGroups(ctx, []driver.Filter{filter})
		if err == nil {
			p.retryLogged()
			select {
			case p.settled <- struct{}{}:
			default:
			}
		}
		for waiting := true; waiting; {
			step, cancel := context.WithTimeout(ctx, ownedHeatingRetryInterval)
			changed := false
			if err == nil {
				_, resumeErr := input.Resume(step, captured.Cursor, filter)
				changed = resumeErr == nil
			}
			if !changed {
				<-step.Done()
			}
			cancel()
			waits, now := again()
			if !waits {
				return
			}
			waiting = !changed && !now && err == nil
		}
	}
}

// publishHostedLocked replaces the configured relations of a home that belongs
// to a driver instance of the host. A relation that is new there needs a
// publication of the instance's current attempt and both of its ends among that
// instance's current resources.
// One that is already accepted stays while the driver is stopped, and a
// withdrawal needs no driver. The host commits the whole set or keeps the
// earlier one. p.mu must be held.
func (p *operatorRecordPublisher) publishHostedLocked(home semreg.AssetID, ref life.Ref, records operatorRecords, audit operatorAudit) error {
	if len(records.Resources)+len(records.Links) != 0 {
		return fmt.Errorf("%w: home %s of a driver takes configured relations only", semhub.ErrTransaction, home)
	}
	if err := validateOperatorRecords(home, records, audit); err != nil {
		return err
	}
	unsettled := func(err error) error {
		return &operatorHostedWait{fmt.Errorf("%w: %w", errOperatorHostUnsettled, err)}
	}
	capture := func() (semreg.Snapshot, error) {
		snapshots, err := p.host.capture(driver.Filter{Assets: []semreg.AssetID{home}})
		if err != nil || len(snapshots) == 0 {
			return semreg.Snapshot{AssetID: home}, err
		}
		return snapshots[0], nil
	}
	held, err := capture()
	if err != nil {
		return unsettled(err)
	}
	for {
		attempted := p.attemptHostedLocked(home, ref, records, audit, held)
		if attempted == nil || operatorRecordDeferred(attempted) {
			return attempted
		}
		// The driver can commit between the capture and the host's decision. The
		// decision then says nothing about the records that are there now.
		now, err := capture()
		if err != nil {
			return unsettled(err)
		}
		if now.Revisions.Semantic != held.Revisions.Semantic {
			held = now
			continue
		}
		var refusal *semreg.Error
		if errors.As(attempted, &refusal) {
			return attempted
		}
		return unsettled(attempted)
	}
}

func (p *operatorRecordPublisher) attemptHostedLocked(home semreg.AssetID, ref life.Ref, records operatorRecords, audit operatorAudit, held semreg.Snapshot) error {
	next := &operatorAssetState{records: records, audit: audit, resources: map[semreg.ResourceID]operatorDesiredResource{}, relations: map[string]operatorDesiredRelation{}, revisions: map[string]uint64{}}
	if state := p.desired[home]; state != nil {
		maps.Copy(next.revisions, state.revisions)
	}
	accepted := p.host.records(held).relations
	wanted := semreg.Snapshot{AssetID: home, Sources: []semreg.SourceDescriptor{p.sourceDescriptor()}}
	desired := make(map[string]operatorRelation, len(records.Relations))
	for _, relation := range records.Relations {
		record := operatorRelationRecord(home, relation, []semreg.EvidenceRef{audit.evidence()})
		key := publicationRelationKey(relationKeyOf(record))
		if _, ok := accepted[key]; !ok {
			if err := p.hostedRelationError(home, ref, held, relation); err != nil {
				return err
			}
		}
		record.Revision = semreg.Uint64(strconv.FormatUint(next.revisions["relation\x00"+operatorRelationKey(relation)]+1, 10))
		wanted.Relations = append(wanted.Relations, record)
		desired[key] = relation
	}
	staged, err := p.host.stageFromCut(p.owned, map[semreg.AssetID]semreg.Snapshot{home: wanted}, []semreg.Snapshot{held})
	if err != nil {
		return err
	}
	after := held
	if staged != nil {
		if err := staged.Commit(context.Background()); err != nil {
			return err
		}
		after = staged.Snapshots()[0]
	}
	for key, record := range p.host.records(after).relations {
		relation, ok := desired[key]
		if !ok {
			continue
		}
		revision, _ := strconv.ParseUint(string(record.Revision), 10, 64)
		own := operatorRelationKey(relation)
		next.revisions["relation\x00"+own] = max(next.revisions["relation\x00"+own], revision)
		next.relations[own] = operatorDesiredRelation{Record: relation, Revision: revision}
	}
	p.desired[home] = next
	return nil
}

// hostedRelationError refuses a new relation whose ends the owning instance does
// not hold as current resources, or whose far end the instance itself anchored
// below another resource of the starting end's kind. The host's own checks still
// apply.
func (p *operatorRecordPublisher) hostedRelationError(home semreg.AssetID, ref life.Ref, held semreg.Snapshot, relation operatorRelation) error {
	source, admitted := p.host.instanceSource(ref, held)
	if !admitted {
		return &operatorHostedWait{fmt.Errorf("%w: %s has not published in %s", semhub.ErrControlPending, ref, home)}
	}
	resources := make(map[semreg.ResourceID]semreg.Resource, len(held.Resources))
	for _, resource := range held.Resources {
		origin := resource.Origin.SourceID
		if resource.State == semreg.ResourceCurrent && !p.host.owns(resource.Origin) && (origin == nil || *origin == source) {
			resources[resource.ResourceID] = resource
		}
	}
	for _, end := range []semreg.ResourceID{relation.From, relation.To} {
		if _, ok := resources[end]; !ok {
			return &operatorRecordRefusal{Asset: home, Resource: end, Reason: operatorReasonStartingEndUnresolved}
		}
	}
	parent := resources[relation.To].Anchor.Parent
	if parent == nil || *parent == relation.From || resources[*parent].Kind != resources[relation.From].Kind {
		return nil
	}
	catalog, err := graph.Embedded()
	if err != nil {
		return err
	}
	if definition, ok := catalog.RelationDefinition(semreg.PackElement(relation.Definition)); ok && definition.CoreType == string(graph.CoreContains) {
		return &semreg.Error{ID: semreg.RelationNotQualified, Detail: fmt.Sprintf("%s is a component of %s and not of %s", relation.To, *parent, relation.From)}
	}
	return nil
}

// operatorPublishers keeps the one provider of each hub. Startup composition
// and the portal runtime share it, so a source admitted by the first
// publication is the source the later runtime uses.
var operatorPublishers sync.Map

// operatorPublisherFor returns the provider already retained for the hub, or
// retains a new one. The new provider admits its source only when it first
// publishes.
func operatorPublisherFor(hub *semhub.Hub) (*operatorRecordPublisher, error) {
	if hub == nil {
		return nil, errors.New("operator records: no semantic publication hub")
	}
	if value, ok := operatorPublishers.Load(hub); ok {
		if publisher, _ := value.(*operatorRecordPublisher); publisher != nil {
			return publisher, nil
		}
	}
	publisher, err := newOperatorRecordPublisher(hub, operatorRecordOptions{})
	if err != nil {
		return nil, err
	}
	actual, loaded := operatorPublishers.LoadOrStore(hub, publisher)
	if loaded {
		if publisher, _ := actual.(*operatorRecordPublisher); publisher != nil {
			return publisher, nil
		}
	}
	return publisher, nil
}

// newOperatorRecordPublisher returns the provider. It admits its source only
// when it first publishes, so a provider without records leaves the hub
// untouched.
func newOperatorRecordPublisher(hub *semhub.Hub, options operatorRecordOptions) (*operatorRecordPublisher, error) {
	if hub == nil {
		return nil, errors.New("operator records: no semantic publication hub")
	}
	now := options.Now
	if now == nil {
		start := time.Now()
		clock := semreg.ClockEpochID("clock:gateway-configuration:" + strconv.FormatInt(start.UnixNano(), 10))
		now = func() (semreg.TimePoint, semreg.MonotonicPoint) {
			return semreg.TimePoint{UnixNanoseconds: semreg.Int64(strconv.FormatInt(time.Now().UnixNano(), 10)), ClockID: "clock.utc", UncertaintyNS: "0"},
				semreg.MonotonicPoint{ClockEpochID: clock, Nanoseconds: semreg.Uint64(strconv.FormatInt(time.Since(start).Nanoseconds(), 10))}
		}
	}
	started, _ := now()
	return &operatorRecordPublisher{hub: hub, now: now, started: started, desired: make(map[semreg.AssetID]*operatorAssetState), settled: make(chan struct{}, 1)}, nil
}

// Contributor returns the contributor declaration an asset's owner names so
// the provider may publish operator records on that asset. The validators
// name the packs of the records' definitions and must be a subset of the
// asset's packs. The provider keeps no cache of the asset, so it needs no
// reprojection.
func (p *operatorRecordPublisher) Contributor(validators ...semreg.PackValidator) semhub.ContributorSpec {
	return semhub.ContributorSpec{SourceID: operatorRecordSource, Driver: operatorRecordDriver, Validators: validators}
}

// DeclareHome declares an asset whose single source is the configuration
// provider, to home resources that only configuration knows. It is
// graph-enforced.
func (p *operatorRecordPublisher) DeclareHome(id semreg.AssetID, validators ...semreg.PackValidator) error {
	_, err := p.hub.Declare(semhub.AssetSpec{AssetID: id, SourceID: operatorRecordSource, Driver: operatorRecordDriver, Validators: validators, Graph: true})
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.declared == nil {
		p.declared = make(map[semreg.AssetID]bool)
	}
	p.declared[id] = true
	return nil
}

// Compose applies every configured record set in order. A set whose starting
// end does not resolve yet, or whose asset is not declared yet, because its
// owner has not published, stays pending and is applied again after each
// later publication of the hub; any other refusal stops the composition.
func (p *operatorRecordPublisher) Compose(sets []operatorAssetRecords) error {
	if len(sets) == 0 {
		return nil
	}
	// Subscribing before the first attempt leaves no publication unseen.
	subscription := p.hub.Subscribe()
	for _, set := range sets {
		err := p.Set(set.Asset, set.Records, set.Audit)
		if err == nil {
			continue
		}
		if !operatorRecordDeferred(err) {
			subscription.Close()
			return err
		}
		p.mu.Lock()
		if p.pending == nil {
			p.pending = make(map[semreg.AssetID]operatorAssetRecords)
		}
		p.pending[set.Asset] = set
		p.mu.Unlock()
	}
	if len(p.Pending()) == 0 {
		subscription.Close()
		return nil
	}
	go p.watch(subscription)
	return nil
}

// operatorRecordDeferred reports a refusal that a later publication of the
// asset's owner can resolve.
func operatorRecordDeferred(err error) bool {
	var refusal *operatorRecordRefusal
	if errors.As(err, &refusal) {
		return refusal.Reason == operatorReasonStartingEndUnresolved || refusal.Reason == operatorReasonNativeUnobserved
	}
	var wait *operatorHostedWait
	return errors.As(err, &wait) || errors.Is(err, semhub.ErrUnknownAsset)
}

// Pending returns the assets whose configured records wait for their owner's
// resources, in order.
func (p *operatorRecordPublisher) Pending() []semreg.AssetID {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]semreg.AssetID, 0, len(p.pending))
	for id := range p.pending {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Failures returns the deferred record sets that were refused for a reason a
// later publication cannot resolve, by asset. Those records are not published.
func (p *operatorRecordPublisher) Failures() map[semreg.AssetID]error {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[semreg.AssetID]error, len(p.failed))
	for id, err := range p.failed {
		out[id] = err
	}
	return out
}

// Retry applies the pending record sets again and keeps those that still
// wait. A set refused for another reason is dropped from the pending sets,
// recorded for Failures and returned: every refusal of one retry is joined
// into the returned error, in asset order, so none is lost.
func (p *operatorRecordPublisher) Retry() error {
	var refused []error
	for _, id := range p.Pending() {
		p.mu.Lock()
		set, ok := p.pending[id]
		if !ok {
			p.mu.Unlock()
			continue
		}
		if p.movingLocked(set) {
			p.mu.Unlock()
			continue
		}
		// Hold the publisher lock across the attempt so a Portal replacement
		// cannot clear this set and then lose a publication of it.
		err := p.setLocked(set.Asset, set.Records, set.Audit)
		if err == nil || !operatorRecordDeferred(err) {
			if current, still := p.pending[id]; !still || reflect.DeepEqual(current, set) {
				delete(p.pending, id)
			}
			if err != nil {
				if p.failed == nil {
					p.failed = make(map[semreg.AssetID]error)
				}
				p.failed[id] = err
			}
		}
		p.mu.Unlock()
		if err != nil && !operatorRecordDeferred(err) {
			refused = append(refused, err)
		}
	}
	return errors.Join(refused...)
}

// operatorRecordRefusals splits an error returned by Retry into its
// refusals, one per record set.
func operatorRecordRefusals(err error) []error {
	if err == nil {
		return nil
	}
	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) {
		return joined.Unwrap()
	}
	return []error{err}
}

func (p *operatorRecordPublisher) retryLogged() {
	for _, err := range operatorRecordRefusals(p.Retry()) {
		log.Printf("operator records: a deferred record set was refused and is not published: %v", err)
	}
}

// watch retries the pending sets after every hub event until none is left.
func (p *operatorRecordPublisher) watch(subscription *semhub.Subscription) {
	defer subscription.Close()
	for {
		// Retry first: an event queued before the goroutine started is covered.
		p.retryLogged()
		if len(p.Pending()) == 0 {
			return
		}
		if _, err := subscription.Next(context.Background()); err != nil && !errors.Is(err, context.Canceled) {
			return
		}
	}
}

// Desired returns the provider's desired records of one asset with their
// revisions, in key order.
func (p *operatorRecordPublisher) Desired(id semreg.AssetID) operatorDesired {
	p.mu.Lock()
	defer p.mu.Unlock()
	state := p.desired[id]
	out := operatorDesired{Resources: []operatorDesiredResource{}, Relations: []operatorDesiredRelation{}}
	if state == nil {
		return out
	}
	for _, resource := range state.resources {
		out.Resources = append(out.Resources, resource)
	}
	for _, relation := range state.relations {
		out.Relations = append(out.Relations, relation)
	}
	sort.Slice(out.Resources, func(i, j int) bool { return out.Resources[i].Record.ID < out.Resources[j].Record.ID })
	sort.Slice(out.Relations, func(i, j int) bool {
		return operatorRelationKey(out.Relations[i].Record) < operatorRelationKey(out.Relations[j].Record)
	})
	return out
}

// supersedePending replaces the startup-pending sets with the records a
// Portal replacement still wants. A home the replacement omits is dropped,
// so the startup watcher cannot publish a relation the operator deleted.
// Homes that were not pending are not added; the Portal runtime retries those.
func (p *operatorRecordPublisher) supersedePending(sets []operatorAssetRecords) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for home, prepared := range p.startup {
		if !slices.ContainsFunc(sets, func(set operatorAssetRecords) bool { return reflect.DeepEqual(set, prepared.set) }) {
			delete(p.startup, home)
		}
	}
	if len(p.pending) == 0 {
		return
	}
	keep := make(map[semreg.AssetID]operatorAssetRecords, len(sets))
	for _, set := range sets {
		if len(set.Records.Resources) == 0 && len(set.Records.Relations) == 0 && len(set.Records.Links) == 0 {
			continue
		}
		keep[set.Asset] = set
	}
	next := make(map[semreg.AssetID]operatorAssetRecords)
	var ended []semreg.AssetID
	for id := range p.pending {
		if set, ok := keep[id]; ok {
			next[id] = set
		} else if _, hosted := p.hosted[id]; hosted {
			ended = append(ended, id)
		}
	}
	p.pending = next
	// The host can still hold what an earlier set of the home published.
	for _, id := range ended {
		p.withdrawHostedLocked(id)
	}
}

// finishPendingLocked records the effect of Set on the startup-pending entry
// of one asset. A refusal a later publication can resolve keeps the records
// just set, so a replacement is what the watcher retries. Any other result
// drops the entry: the set was published, withdrawn or refused for good.
// p.mu must be held.
func (p *operatorRecordPublisher) finishPendingLocked(id semreg.AssetID, records operatorRecords, audit operatorAudit, err error) {
	if err != nil && operatorRecordDeferred(err) {
		// A deferred Set is a deliberate attempt (composition or a Portal
		// replacement). The startup watcher reads this entry and must not
		// keep a set the replacement has moved on from. A missing entry stays
		// missing: composition installs it after Set returns, and a
		// replacement that dropped the home must not be undone.
		if _, had := p.pending[id]; !had {
			return
		}
		p.pending[id] = operatorAssetRecords{Asset: id, Records: records, Audit: audit}
		return
	}
	delete(p.pending, id)
}

// Set replaces the desired operator records of one asset and publishes the
// difference to the asset's current snapshot as one batch of the provider's
// own source, epoch and generation: new and changed records are upserted
// with their next revision, records no longer desired are withdrawn. A set
// whose records do not resolve is refused with an operatorRecordRefusal
// before anything is submitted, and the desired records stay as they were.
// The call also supersedes any startup-pending set of the same asset.
func (p *operatorRecordPublisher) Set(id semreg.AssetID, records operatorRecords, audit operatorAudit) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	err := p.setLocked(id, records, audit)
	p.finishPendingLocked(id, records, audit, err)
	return p.unsettledLocked(err)
}

// setLocked is Set without the publisher lock. It resolves the identity links
// before it publishes the resources and relations, then declares the links.
// A link that does not resolve refuses the whole set before anything is
// submitted, so a replacement cannot withdraw records that were already
// published. p.mu must be held.
func (p *operatorRecordPublisher) setLocked(id semreg.AssetID, records operatorRecords, audit operatorAudit) error {
	if ref, ok := p.hosted[id]; ok {
		err := p.publishHostedLocked(id, ref, records, audit)
		p.noteHostedLocked(id, err)
		return err
	}
	if _, returning, _ := p.wantedLocked(id); returning {
		return fmt.Errorf("%w: %s", errOperatorHostUnsettled, id)
	}
	err := p.replaceLocked(id, records, audit, p.owned)
	if err == nil {
		delete(p.startup, id)
	}
	return err
}

// replaceLocked publishes a set under the given host authority, or in the hub
// alone without one. p.mu must be held.
func (p *operatorRecordPublisher) replaceLocked(id semreg.AssetID, records operatorRecords, audit operatorAudit, owned *hostAuthority) error {
	plan, err := p.prepareLinksLocked(id, records.Links, audit)
	if err != nil {
		return err
	}
	if err := p.publishLocked(id, records, audit, owned); err != nil {
		return err
	}
	return p.applyLinksLocked(id, plan)
}

// moveRecords publishes the sets of the homes between which a resource moves.
// It stages their final host placement together, applies the hub changes, and
// then commits the host once. A refusal keeps the old host cut. If the hub has
// already applied a home, the publisher restores its previous records.
func (p *operatorRecordPublisher) moveRecords(sets map[semreg.AssetID]operatorAssetRecords) (map[semreg.AssetID]error, error) {
	placed := map[semreg.ResourceID]semreg.AssetID{}
	for home, set := range sets {
		for _, resource := range set.Records.Resources {
			placed[resource.ID] = home
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.settling != nil {
		// What fails here stays unsettled and is reported by the repetition.
		_ = p.settleLocked()
	}
	losing, moving, held := map[semreg.AssetID]bool{}, map[semreg.AssetID]bool{}, map[semreg.AssetID]error{}
	var moves []operatorMove
	for _, home := range portalOperatorHomes(sets) {
		state := p.desired[home]
		if state == nil {
			continue
		}
		for _, id := range slices.Sorted(maps.Keys(state.resources)) {
			if to, wanted := placed[id]; wanted && to != home {
				losing[home], moving[home], moving[to] = true, true, true
				moves = append(moves, operatorMove{from: home, to: to})
			}
		}
	}
	for _, earlier := range p.returning {
		held[earlier.home] = fmt.Errorf("%w: %s", errOperatorHostUnsettled, earlier.home)
	}
	staged := map[semreg.AssetID]semreg.Snapshot{}
	for _, home := range portalOperatorHomes(moving) {
		if held[home] != nil {
			continue
		}
		var err error
		if staged[home], err = p.stageLocked(sets[home]); err != nil {
			held[home] = err
		}
	}
	holdOperatorMoves(moves, held)
	// A home that only receives commits first, so a reader between two commits
	// finds each resource of a plain move in a home.
	var order []semreg.AssetID
	for _, loses := range []bool{false, true} {
		for _, home := range portalOperatorHomes(moving) {
			if held[home] == nil && losing[home] == loses {
				order = append(order, home)
			}
		}
	}
	hostCommit, err := p.stageMovesLocked(order, staged)
	var earlier []operatorReturn
	for _, home := range order {
		if err != nil {
			break
		}
		var last operatorReturn
		if last, err = p.acceptedLocked(sets[home]); err != nil {
			break
		}
		// The failed home is returned too: its links can fail after its records.
		earlier = append(earlier, last)
		// The host still serves the accepted cut while the hub decides.
		err = p.replaceLocked(home, sets[home].Records, sets[home].Audit, nil)
	}
	var transientHostFailure bool
	if err == nil && hostCommit != nil {
		err = hostCommit.Commit(context.Background())
		var refusal *semreg.Error
		if err != nil && !errors.As(err, &refusal) {
			transientHostFailure = true
		}
	}
	if err == nil {
		return held, nil
	}
	slices.Reverse(earlier)
	p.returning = append(p.returning, earlier...)
	settleErr := p.settleLocked()
	if transientHostFailure {
		p.keepSettlingLocked()
	}
	err = p.unsettledLocked(err)
	for _, home := range order {
		held[home] = err
	}
	return held, errors.Join(err, settleErr)
}

// operatorReturn is what one home held before a move that failed.
type operatorReturn struct {
	recovered bool
	home      semreg.AssetID
	snapshot  semreg.Snapshot
	records   operatorRecords
	audit     operatorAudit
	links     map[semreg.SourceID][]semhub.OperatorLink
}

// acceptedLocked is what the home of the set holds now. A home without an
// accepted set returns to none under the audit of the new one. p.mu must be held.
func (p *operatorRecordPublisher) acceptedLocked(set operatorAssetRecords) (operatorReturn, error) {
	view, err := p.hub.Inspect(set.Asset)
	last := operatorReturn{home: set.Asset, snapshot: view.Snapshot, audit: set.Audit, links: maps.Clone(p.links[set.Asset])}
	if state := p.desired[set.Asset]; state != nil {
		last.records, last.audit = state.records, state.audit
	}
	return last, err
}

// returnMovesLocked returns the homes of a failed move to their earlier records in
// the hub, and keeps those that fail. p.mu must be held.
func (p *operatorRecordPublisher) returnMovesLocked() error {
	var failed []error
	p.returning = slices.DeleteFunc(p.returning, func(earlier operatorReturn) bool {
		if earlier.recovered {
			if err := p.restoreOperatorHomeLocked(earlier.home, earlier.snapshot); err != nil {
				failed = append(failed, fmt.Errorf("earlier operator records of %s: %w", earlier.home, err))
				return false
			}
			return true
		}
		err := p.publishLocked(earlier.home, earlier.records, earlier.audit, nil)
		if err == nil {
			links := maps.Clone(p.links[earlier.home])
			if links == nil {
				links = map[semreg.SourceID][]semhub.OperatorLink{}
			}
			maps.Copy(links, earlier.links)
			err = p.applyLinksLocked(earlier.home, operatorLinkPlan{next: earlier.links, changed: slices.Sorted(maps.Keys(links)), apply: true})
		}
		if err != nil {
			failed = append(failed, fmt.Errorf("earlier operator records of %s: %w", earlier.home, err))
		}
		return err == nil
	})
	return errors.Join(failed...)
}

// movingLocked reports a startup-pending set that only a move can publish: another
// home still holds one of its resources, or its own home still has to return.
// p.mu must be held.
func (p *operatorRecordPublisher) movingLocked(set operatorAssetRecords) bool {
	if _, returning, _ := p.wantedLocked(set.Asset); returning {
		return true
	}
	for home, state := range p.desired {
		if home != set.Asset && slices.ContainsFunc(set.Records.Resources, func(resource operatorResource) bool {
			_, held := state.resources[resource.ID]
			return held
		}) {
			return true
		}
	}
	return false
}

// stageMovesLocked prepares a single host commit across the admitted homes.
func (p *operatorRecordPublisher) stageMovesLocked(homes []semreg.AssetID, staged map[semreg.AssetID]semreg.Snapshot) (*runtime.OwnedCommit, error) {
	if p.owned == nil {
		return nil, nil
	}
	wanted := make(map[semreg.AssetID]semreg.Snapshot, len(homes))
	for _, home := range homes {
		if home != installationHome {
			wanted[home] = staged[home]
		}
	}
	return p.host.stage(p.owned, wanted)
}

// operatorMove is a resource that leaves one home for another.
type operatorMove struct{ from, to semreg.AssetID }

// holdOperatorMoves adds to held the other end of each move that has a held home,
// so a resource neither leaves its earlier home without the later one nor is in
// both. The installation home is no exception: its records are in the hub, where
// they would be current twice.
func holdOperatorMoves(moves []operatorMove, held map[semreg.AssetID]error) {
	for before := -1; before != len(held); {
		before = len(held)
		for _, move := range moves {
			if held[move.to] != nil && held[move.from] == nil {
				held[move.from] = held[move.to]
			}
			if held[move.from] != nil && held[move.to] == nil {
				held[move.to] = held[move.from]
			}
		}
	}
}

// stageLocked asks whether both stores would take the whole set, and changes
// neither. It returns the home's records with the set in place. A resource the
// provider is about to withdraw is no starting end. p.mu must be held.
func (p *operatorRecordPublisher) stageLocked(set operatorAssetRecords) (semreg.Snapshot, error) {
	refused := func(err error) (semreg.Snapshot, error) { return semreg.Snapshot{}, err }
	if _, err := p.prepareLinksLocked(set.Asset, set.Records.Links, set.Audit); err != nil {
		return refused(err)
	}
	if err := validateOperatorRecords(set.Asset, set.Records, set.Audit); err != nil {
		return refused(err)
	}
	view, err := p.hub.Inspect(set.Asset)
	if err != nil {
		return refused(err)
	}
	if err := p.grantedLocked(set.Asset); err != nil {
		return refused(err)
	}
	current, state := view.Snapshot, p.desired[set.Asset]
	if state != nil {
		current.Resources = slices.DeleteFunc(slices.Clone(current.Resources), func(resource semreg.Resource) bool {
			_, own := state.resources[resource.ResourceID]
			return own
		})
	}
	if err := resolveOperatorStartingEnds(set.Asset, set.Records, current); err != nil {
		return refused(err)
	}
	tx, err := p.hub.Begin(p.handle, set.Asset)
	if err != nil {
		return refused(err)
	}
	defer tx.Abort()
	accepted, _ := tx.Current()
	_, batch, changed, err := p.buildLocked(tx, state, set.Records, set.Audit, accepted)
	if err != nil {
		return refused(err)
	}
	if !changed {
		return accepted, nil
	}
	_, mono := p.now()
	staged, _, err := tx.Apply(batch, mono)
	if err != nil || p.owned == nil || set.Asset == installationHome {
		return staged, err
	}
	return staged, p.host.foreignIdentity(set.Asset, staged)
}

// operatorLinkPlan is the identity-link declarations of one asset after they
// have resolved. apply is false when the asset has no links to declare and
// none held, so the caller submits nothing for links.
type operatorLinkPlan struct {
	next    map[semreg.SourceID][]semhub.OperatorLink
	changed []semreg.SourceID
	apply   bool
}

// prepareLinksLocked resolves the configured identity links of one asset to
// the sources whose bindings observe each native resource. It does not
// declare them. A link whose native resource no binding observes yet is
// deferred with operatorReasonNativeUnobserved, and a duplicate native
// resource or a missing audit digest is refused. Either result is returned
// before the rest of the set is submitted. p.mu must be held.
func (p *operatorRecordPublisher) prepareLinksLocked(id semreg.AssetID, links []operatorIdentityLink, audit operatorAudit) (operatorLinkPlan, error) {
	held := p.links[id]
	if len(links) == 0 && len(held) == 0 {
		return operatorLinkPlan{}, nil
	}
	if len(links) > 0 && audit.evidence().Validate() != nil {
		return operatorLinkPlan{}, &operatorRecordRefusal{Asset: id, Reason: operatorReasonAuditMissing}
	}
	view, err := p.hub.Inspect(id)
	if err != nil {
		return operatorLinkPlan{}, err
	}
	next := make(map[semreg.SourceID][]semhub.OperatorLink)
	seen := make(map[semreg.EvidenceRef]bool, len(links))
	for _, link := range links {
		if seen[link.Native] {
			return operatorLinkPlan{}, &operatorRecordRefusal{Asset: id, Resource: link.Resource, Reason: operatorReasonDuplicate}
		}
		seen[link.Native] = true
		sources := map[semreg.SourceID]bool{}
		for _, binding := range view.Snapshot.Bindings {
			if binding.NativeResource == link.Native && binding.SourceID != operatorRecordSource {
				sources[binding.SourceID] = true
			}
		}
		if len(sources) == 0 {
			return operatorLinkPlan{}, &operatorRecordRefusal{Asset: id, Resource: link.Resource, Reason: operatorReasonNativeUnobserved}
		}
		for src := range sources {
			next[src] = append(next[src], semhub.OperatorLink{Native: link.Native, Resource: link.Resource, Basis: []semreg.EvidenceRef{audit.evidence()}})
		}
	}
	changed := make([]semreg.SourceID, 0, len(next)+len(held))
	for src := range held {
		if _, kept := next[src]; !kept {
			changed = append(changed, src)
		}
	}
	for src, declared := range next {
		if !reflect.DeepEqual(held[src], declared) {
			changed = append(changed, src)
		}
	}
	sort.Slice(changed, func(i, j int) bool { return changed[i] < changed[j] })
	return operatorLinkPlan{next: next, changed: changed, apply: true}, nil
}

// applyLinksLocked declares a resolved link plan to the hub and withdraws the
// declarations no longer configured. Nothing is published: the binding's
// source carries the links in its next transaction. p.mu must be held.
func (p *operatorRecordPublisher) applyLinksLocked(id semreg.AssetID, plan operatorLinkPlan) error {
	if !plan.apply {
		return nil
	}
	for _, src := range plan.changed {
		if err := p.hub.SetOperatorLinks(id, src, plan.next[src]); err != nil {
			return err
		}
		if p.links == nil {
			p.links = make(map[semreg.AssetID]map[semreg.SourceID][]semhub.OperatorLink)
		}
		if p.links[id] == nil {
			p.links[id] = make(map[semreg.SourceID][]semhub.OperatorLink)
		}
		if len(plan.next[src]) == 0 {
			delete(p.links[id], src)
		} else {
			p.links[id][src] = plan.next[src]
		}
	}
	if len(p.links[id]) == 0 {
		delete(p.links, id)
	}
	return nil
}

// publishLocked publishes the resources and relations of one asset, in the hub
// alone without a host authority. p.mu must be held.
func (p *operatorRecordPublisher) publishLocked(id semreg.AssetID, records operatorRecords, audit operatorAudit, owned *hostAuthority) error {
	state := p.desired[id]
	if state == nil && len(records.Resources) == 0 && len(records.Relations) == 0 {
		return nil
	}
	if err := validateOperatorRecords(id, records, audit); err != nil {
		return err
	}
	// The starting ends are resolved against the published snapshot before
	// the source is admitted, so a refused set leaves the hub untouched, and
	// again under the asset commit lock below.
	view, err := p.hub.Inspect(id)
	if err != nil {
		return err
	}
	if err := resolveOperatorStartingEnds(id, records, view.Snapshot); err != nil {
		return err
	}
	if err := p.grantedLocked(id); err != nil {
		return err
	}
	publication := p.host
	if id == installationHome {
		owned = nil
	}
	handle, admitted, err := p.handleLocked()
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		// An admission whose first publication did not commit is withdrawn,
		// so a refused set leaves no source behind.
		if admitted && !committed {
			if p.hub.Withdraw(handle) == nil {
				p.handle = nil
			}
		}
	}()
	tx, err := p.hub.Begin(handle, id)
	if err != nil {
		return err
	}
	defer tx.Abort()
	current, _ := tx.Current()
	if err := resolveOperatorStartingEnds(id, records, current); err != nil {
		return err
	}
	next, batch, changed, err := p.buildLocked(tx, state, records, audit, current)
	if err != nil {
		return err
	}
	if !changed {
		// The hub already holds the set. An earlier host publication of it may
		// have failed.
		if owned != nil {
			if err := publication.publish(owned, id, current); err != nil {
				return err
			}
		}
		committed = !admitted
		p.desired[id] = next
		return nil
	}
	_, mono := p.now()
	if _, _, err := tx.Apply(batch, mono); err != nil {
		return err
	}
	if err := publication.commit(owned, tx); err != nil {
		return err
	}
	committed = true
	p.desired[id] = next
	return nil
}

// grantedLocked refuses a home that the bound host has not granted. The host's
// grants are fixed when it opens. A home admitted later waits for the next
// start, as a home declared without the provider does. The installation home is
// the host's own and is never granted, so its records are published and
// withdrawn in the hub alone. p.mu must be held.
func (p *operatorRecordPublisher) grantedLocked(id semreg.AssetID) error {
	if p.host != nil && id != installationHome && !p.host.grants(id) {
		return fmt.Errorf("%w: the driver host has not granted home %s", semhub.ErrTransaction, id)
	}
	return nil
}

// handleLocked returns the provider's publication handle, admitting the
// source on first use. p.mu must be held.
func (p *operatorRecordPublisher) handleLocked() (*semhub.Handle, bool, error) {
	if p.handle != nil {
		return p.handle, false, nil
	}
	handle, err := p.hub.AdmitSource(semhub.Admission{Source: operatorRecordSource, Driver: operatorRecordDriver})
	if err != nil {
		return nil, false, err
	}
	p.handle = handle
	return handle, true, nil
}

// validateOperatorRecords applies the checks that need no snapshot: the
// audit digest is present and no record key repeats.
func validateOperatorRecords(id semreg.AssetID, records operatorRecords, audit operatorAudit) error {
	if audit.evidence().Validate() != nil {
		return &operatorRecordRefusal{Asset: id, Reason: operatorReasonAuditMissing}
	}
	resources := make(map[semreg.ResourceID]bool, len(records.Resources))
	for _, resource := range records.Resources {
		if resources[resource.ID] {
			return &operatorRecordRefusal{Asset: id, Resource: resource.ID, Reason: operatorReasonDuplicate}
		}
		resources[resource.ID] = true
	}
	relations := make(map[string]bool, len(records.Relations))
	for _, relation := range records.Relations {
		key := operatorRelationKey(relation)
		if relations[key] {
			return &operatorRecordRefusal{Asset: id, Resource: relation.From, Reason: operatorReasonDuplicate}
		}
		relations[key] = true
	}
	return nil
}

// resolveOperatorStartingEnds refuses a relation whose starting end is
// neither a current resource of the asset's snapshot nor a resource of the
// same record set.
func resolveOperatorStartingEnds(id semreg.AssetID, records operatorRecords, current semreg.Snapshot) error {
	homed := make(map[semreg.ResourceID]bool, len(current.Resources)+len(records.Resources))
	for _, resource := range current.Resources {
		if resource.State == semreg.ResourceCurrent {
			homed[resource.ResourceID] = true
		}
	}
	for _, resource := range records.Resources {
		homed[resource.ID] = true
	}
	for _, relation := range records.Relations {
		if !homed[relation.From] {
			return &operatorRecordRefusal{Asset: id, Resource: relation.From, Reason: operatorReasonStartingEndUnresolved}
		}
	}
	return nil
}

// buildLocked builds the provider's next batch from the transaction's
// current snapshot, under the asset commit lock. It returns the next desired
// state and whether the batch changes anything. p.mu must be held.
func (p *operatorRecordPublisher) buildLocked(tx *semhub.Tx, state *operatorAssetState, records operatorRecords, audit operatorAudit, current semreg.Snapshot) (*operatorAssetState, semreg.PublicationBatch, bool, error) {
	inc := tx.Incarnation()
	next := &operatorAssetState{records: records, audit: audit, resources: map[semreg.ResourceID]operatorDesiredResource{}, relations: map[string]operatorDesiredRelation{}, revisions: map[string]uint64{}}
	if state != nil {
		for key, revision := range state.revisions {
			next.revisions[key] = revision
		}
	}
	heldResources := make(map[semreg.ResourceID]semreg.Resource, len(current.Resources))
	for _, resource := range current.Resources {
		heldResources[resource.ResourceID] = resource
	}
	heldRelations := make(map[string]semreg.RelationInstance, len(current.Relations))
	for _, relation := range current.Relations {
		if definition, ok := relation.Definition.DefinitionRef(); ok {
			heldRelations[operatorRelationKey(operatorRelation{Definition: definition, From: relation.From, To: relation.To})] = relation
		}
	}
	evidence := []semreg.EvidenceRef{audit.evidence()}
	// revise returns the record's next revision: above the provider's own
	// latest revision of the key and above the snapshot's.
	revise := func(key string, held semreg.Uint64, present bool) uint64 {
		revision := next.revisions[key] + 1
		if present {
			if value, err := strconv.ParseUint(string(held), 10, 64); err == nil && value >= revision {
				revision = value + 1
			}
		}
		next.revisions[key] = revision
		return revision
	}

	var resourceUpserts []semreg.Resource
	for _, desired := range records.Resources {
		key := "resource\x00" + string(desired.ID)
		record := semreg.Resource{ResourceID: desired.ID, Kind: desired.Kind, Anchor: operatorAnchor(desired, evidence), State: semreg.ResourceCurrent, Origin: operatorOrigin(inc.Asset, key, evidence)}
		held, present := heldResources[desired.ID]
		if present {
			compare := held
			compare.Revision = ""
			if reflect.DeepEqual(compare, record) {
				revision, _ := strconv.ParseUint(string(held.Revision), 10, 64)
				next.revisions[key] = max(next.revisions[key], revision)
				next.resources[desired.ID] = operatorDesiredResource{Record: desired, Revision: revision}
				continue
			}
		}
		revision := revise(key, held.Revision, present)
		record.Revision = semreg.Uint64(strconv.FormatUint(revision, 10))
		resourceUpserts = append(resourceUpserts, record)
		next.resources[desired.ID] = operatorDesiredResource{Record: desired, Revision: revision}
	}
	if state != nil {
		for resourceID := range state.resources {
			if _, kept := next.resources[resourceID]; kept {
				continue
			}
			held, present := heldResources[resourceID]
			if !present || held.State != semreg.ResourceCurrent {
				continue
			}
			key := "resource\x00" + string(resourceID)
			withdrawn := held
			withdrawn.State = semreg.ResourceWithdrawn
			withdrawn.Revision = semreg.Uint64(strconv.FormatUint(revise(key, held.Revision, true), 10))
			resourceUpserts = append(resourceUpserts, withdrawn)
		}
	}

	var relationUpserts []semreg.RelationInstance
	for _, desired := range records.Relations {
		key := operatorRelationKey(desired)
		record := operatorRelationRecord(inc.Asset, desired, evidence)
		held, present := heldRelations[key]
		if present {
			compare := held
			compare.Revision = ""
			if compare.State == semreg.LinkConflict {
				compare.State = semreg.LinkQualified
			}
			if reflect.DeepEqual(compare, record) {
				revision, _ := strconv.ParseUint(string(held.Revision), 10, 64)
				next.revisions["relation\x00"+key] = max(next.revisions["relation\x00"+key], revision)
				next.relations[key] = operatorDesiredRelation{Record: desired, Revision: revision}
				continue
			}
		}
		revision := revise("relation\x00"+key, held.Revision, present)
		record.Revision = semreg.Uint64(strconv.FormatUint(revision, 10))
		relationUpserts = append(relationUpserts, record)
		next.relations[key] = operatorDesiredRelation{Record: desired, Revision: revision}
	}
	var relationWithdrawals []semreg.RelationKey
	if state != nil {
		for key, desired := range state.relations {
			if _, kept := next.relations[key]; kept {
				continue
			}
			if _, present := heldRelations[key]; present {
				relationWithdrawals = append(relationWithdrawals, semreg.RelationKey{Definition: semreg.PackElement(desired.Record.Definition), From: desired.Record.From, To: desired.Record.To})
			}
		}
	}

	if len(resourceUpserts) == 0 && len(relationUpserts) == 0 && len(relationWithdrawals) == 0 {
		return next, semreg.PublicationBatch{}, false, nil
	}
	sort.Slice(resourceUpserts, func(i, j int) bool { return resourceUpserts[i].ResourceID < resourceUpserts[j].ResourceID })
	sort.Slice(relationUpserts, func(i, j int) bool {
		left, right := relationUpserts[i], relationUpserts[j]
		return publicationRelationKey(semreg.RelationKey{Definition: left.Definition, From: left.From, To: left.To}) <
			publicationRelationKey(semreg.RelationKey{Definition: right.Definition, From: right.From, To: right.To})
	})
	sort.Slice(relationWithdrawals, func(i, j int) bool {
		return publicationRelationKey(relationWithdrawals[i]) < publicationRelationKey(relationWithdrawals[j])
	})

	observed, _ := p.now()
	generation := semreg.Uint64(strconv.FormatUint(inc.Generation, 10))
	sequence := tx.NextSequence()
	expected := semreg.Uint64("0")
	if current.SnapshotID != "" {
		expected = current.Revisions.Semantic
	}
	batch := semreg.PublicationBatch{Contract: semreg.ContractKernelV1,
		BatchID: semreg.BatchID("batch:gateway-configuration:" + operatorHash("batch", string(inc.Asset), string(inc.Epoch), string(generation), string(sequence))),
		AssetID: inc.Asset, SourceID: inc.Source, SourceEpochID: inc.Epoch, DriverGeneration: generation, Sequence: sequence, ExpectedSemanticRevision: expected, ObservedAt: observed,
		SourceUpserts: []semreg.SourceDescriptor{}, SourceRetirements: tx.SourceRetirements(), BindingUpserts: []semreg.NativeBinding{}, IdentityLinkUpserts: []semreg.IdentityLink{},
		ResourceUpserts: resourceUpserts, RelationUpserts: relationUpserts, RelationWithdrawals: relationWithdrawals,
		FactUpserts: []semreg.FactCandidate{}, FactWithdrawals: []semreg.CandidateID{}, ServiceUpserts: []semreg.ServiceInstance{}, ServiceWithdrawals: []semreg.ServiceInstanceID{},
		CapabilityUpserts: []semreg.CapabilityInstance{}, CapabilityWithdrawals: []semreg.CapabilityInstanceID{}, GenerationFences: []semreg.GenerationFence{}}
	if !operatorSourceDescribed(current, inc.Source, inc.Epoch) {
		descriptor := p.sourceDescriptor()
		descriptor.SourceID, descriptor.SourceEpochID = inc.Source, inc.Epoch
		batch.SourceUpserts = []semreg.SourceDescriptor{descriptor}
	}
	digest, err := batch.ComputedDigest()
	if err != nil {
		return nil, semreg.PublicationBatch{}, false, err
	}
	batch.BatchDigest = digest
	return next, batch, true, nil
}

// sourceDescriptor describes the provider's source without an epoch.
func (p *operatorRecordPublisher) sourceDescriptor() semreg.SourceDescriptor {
	registry := semreg.EvidenceRef{Owner: operatorRecordOwner, Kind: "configuration.provider", Digest: semreg.Digest("sha256:" + operatorHash("provider")), Contract: semreg.ContractKernelV1, Access: semreg.EvidenceAccessAuthorized, Redaction: semreg.RedactionMetadataOnly}
	return semreg.SourceDescriptor{SourceID: operatorRecordSource, ProtocolID: "gateway.configuration", ProfileID: "gateway.configuration.operator_records", ProfileVersion: "1", RegistryEvidence: registry, StartedAt: p.started, State: semreg.SourceCurrent, Revision: "1"}
}

// operatorAnchor is the operator slot anchor of a configuration-only
// resource, with the declaration's audit evidence.
func operatorAnchor(resource operatorResource, evidence []semreg.EvidenceRef) semreg.ResourceAnchor {
	slot := resource.Slot
	anchor := semreg.ResourceAnchor{Class: resource.Class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: evidence}
	if resource.Parent != "" {
		parent := resource.Parent
		anchor.Parent = &parent
	}
	return anchor
}

// operatorRelationRecord is one configured relation of a home without its
// revision.
func operatorRelationRecord(id semreg.AssetID, relation operatorRelation, evidence []semreg.EvidenceRef) semreg.RelationInstance {
	return semreg.RelationInstance{Definition: semreg.PackElement(relation.Definition), From: relation.From, To: relation.To, State: semreg.LinkQualified, BasisClass: semreg.RelationConfiguration, Basis: evidence, Origin: operatorOrigin(id, "relation\x00"+operatorRelationKey(relation), evidence)}
}

// operatorOrigin is the operator origin of one record: no native path, the
// declaration's audit evidence, and an origin identifier derived from the
// asset and the record key.
func operatorOrigin(id semreg.AssetID, key string, evidence []semreg.EvidenceRef) semreg.OriginRef {
	return semreg.OriginRef{OriginID: semreg.OriginID("origin:gateway-configuration:" + operatorHash("origin", string(id), key)), Kind: semreg.OriginOperator, Evidence: evidence}
}

// operatorSourceDescribed reports whether the snapshot holds the provider's
// current source descriptor of its epoch.
func operatorSourceDescribed(snapshot semreg.Snapshot, src semreg.SourceID, epoch semreg.SourceEpochID) bool {
	for _, descriptor := range snapshot.Sources {
		if descriptor.SourceID == src && descriptor.SourceEpochID == epoch && descriptor.State == semreg.SourceCurrent {
			return true
		}
	}
	return false
}

// operatorRelationKey keys configured relations and their origin IDs by the
// configured definition reference and the two resource IDs.
func operatorRelationKey(relation operatorRelation) string {
	definition, err := semreg.CanonicalJSON(relation.Definition)
	if err != nil {
		definition = []byte(fmt.Sprintf("%v", relation.Definition))
	}
	return string(definition) + "\x00" + string(relation.From) + "\x00" + string(relation.To)
}

// operatorHash is the provider's domain-separated identifier hash.
func operatorHash(parts ...string) string {
	sum := sha256.Sum256([]byte("helianthus.gateway.configuration.v1\x00" + strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:])
}

// publicationRelationKey orders relation keys as the kernel does: the canonical
// definition bytes, then the two endpoints.
func publicationRelationKey(key semreg.RelationKey) string {
	definition, _ := semreg.CanonicalJSON(key.Definition)
	return string(definition) + "\x00" + string(key.From) + "\x00" + string(key.To)
}
