package main

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

type runtimeCatalogView struct {
	primaryInstanceRuntimeControl
	mu              sync.Mutex
	hostRevision    life.CatalogRevision
	sidecarRevision runtimecontrol.CatalogRevision
	current         atomic.Pointer[runtimeCatalogPublication]
}

type runtimeCatalogPublication struct {
	catalog         *runtimecontrol.Catalog
	hostChanged     <-chan struct{}
	sidecarsChanged <-chan struct{}
	superseded      chan struct{}
}

func newRuntimeCatalogView(service *runtimecontrol.Service, declarations *declaredInstanceSnapshots) *runtimeCatalogView {
	// Ownership comes from the configured composition. Keep it fixed for
	// this publication and its decisions, including between lent generations.
	sources := *declarations
	if primary := sources.primary; primary != nil {
		selected := *primary
		lent := primary.lent(string(primary.ref.Instance))
		selected.lent = func(string) bool { return lent }
		sources.primary = &selected
	}
	view := &runtimeCatalogView{primaryInstanceRuntimeControl: primaryInstanceRuntimeControl{
		declaredInstanceRuntimeControl{Service: service, declarations: &sources},
	}}
	hostChanged, sidecarsChanged := view.refresh()
	go view.follow(hostChanged, sidecarsChanged)
	return view
}

func (v *runtimeCatalogView) follow(hostChanged, sidecarsChanged <-chan struct{}) {
	for hostChanged != nil || sidecarsChanged != nil {
		select {
		case <-hostChanged:
		case <-sidecarsChanged:
		}
		hostChanged, sidecarsChanged = v.refresh()
	}
}

func (v *runtimeCatalogView) Control(ctx context.Context, method runtimecontrol.Method, body []byte) (runtimecontrol.DesiredView, error) {
	desired, err := v.primaryInstanceRuntimeControl.Control(ctx, method, body)
	if err == nil {
		// Readback after an accepted reply must pick up the owner's publication,
		// even if the notification goroutine has not been scheduled yet.
		v.refresh()
	}
	return desired, err
}

func (v *runtimeCatalogView) refresh() (<-chan struct{}, <-chan struct{}) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for {
		host, hostChanged := v.declarations.watch()
		sidecars, sidecarsChanged := v.WatchCatalog()
		_, currentHost := v.declarations.watch()
		if hostChanged != currentHost {
			// The sources must overlap: the host publication must still be
			// current at the instant we captured the sidecar publication.
			continue
		}
		v.publish(host, sidecars, hostChanged, sidecarsChanged)
		return hostChanged, sidecarsChanged
	}
}

func (v *runtimeCatalogView) publish(host life.Catalog, sidecars runtimecontrol.Catalog, hostChanged, sidecarsChanged <-chan struct{}) {
	next := &runtimeCatalogPublication{
		hostChanged: hostChanged, sidecarsChanged: sidecarsChanged, superseded: make(chan struct{}),
	}
	prior := v.current.Load()
	if prior != nil {
		next.catalog = prior.catalog
	}
	if catalog := v.compose(host, sidecars, next.catalog); catalog != nil {
		next.catalog = catalog
		v.hostRevision, v.sidecarRevision = host.Revision, sidecars.Revision
	}
	v.current.Store(next)
	if prior != nil {
		close(prior.superseded)
	}
}

func (v *runtimeCatalogView) readCatalog() *runtimecontrol.Catalog {
	view := v.current.Load()
	if view == nil {
		return nil
	}
	// Follow only the changes already signaled at the start of this read.
	// The sources have published those views, so this waits for the in-memory
	// follower, without waiting for native work or a store write.
	host, sidecars := signaledCatalogChange(view.hostChanged), signaledCatalogChange(view.sidecarsChanged)
	for (host != nil && host == view.hostChanged) || (sidecars != nil && sidecars == view.sidecarsChanged) {
		<-view.superseded
		view = v.current.Load()
	}
	return view.catalog
}

func signaledCatalogChange(ch <-chan struct{}) <-chan struct{} {
	select {
	case <-ch:
		return ch
	default:
		return nil
	}
}

func (v *runtimeCatalogView) compose(host life.Catalog, sidecars runtimecontrol.Catalog, prior *runtimecontrol.Catalog) *runtimecontrol.Catalog {
	// The sources' committed revisions are nondecreasing along these ordered
	// cuts. Advancing either component strictly advances their checked sum,
	// with no extra durable counter or startup write.
	if host.Revision < v.hostRevision || sidecars.Revision < v.sidecarRevision ||
		uint64(host.Revision) > math.MaxUint64-uint64(sidecars.Revision) {
		return nil
	}
	revision := sidecars.Revision + runtimecontrol.CatalogRevision(host.Revision)
	entries := make(map[runtimecontrol.DriverID]runtimecontrol.DriverStatus, len(sidecars.Drivers)+len(v.declarations.refs))
	for _, status := range sidecars.Drivers {
		status.Revision = revision
		entries[status.DriverID] = status
	}
	hostEntries := make(map[life.InstanceID]life.Status, len(host.Drivers))
	for _, status := range host.Drivers {
		hostEntries[status.InstanceID] = status
	}
	primary := v.declarations.primary
	for id, ref := range v.declarations.refs {
		if primary == nil || id != primary.ID() {
			status, found := hostEntries[ref.ID()]
			entries[id] = v.declarations.projectStatus(id, ref, status, found, revision)
		}
	}
	if primary != nil && !primary.lent(string(primary.ref.Instance)) {
		status, found := hostEntries[primary.ref.ID()]
		entries[primary.ID()] = v.declarations.projectStatus(primary.ID(), primary.ref, status, found, revision)
	}
	next := &runtimecontrol.Catalog{Revision: revision, EventCursor: sidecars.EventCursor}
	for _, status := range entries {
		next.Drivers = append(next.Drivers, status)
	}
	slices.SortFunc(next.Drivers, func(a, b runtimecontrol.DriverStatus) int { return cmp.Compare(a.DriverID, b.DriverID) })
	if prior != nil && next.Revision == prior.Revision &&
		(!slices.Equal(next.Drivers, prior.Drivers) || next.EventCursor == prior.EventCursor) {
		return nil
	}
	return next
}
