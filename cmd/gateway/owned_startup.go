package main

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

// ownedStartupRecovery shares one Gateway D5 restoration between the owning
// host's startup barrier and the sidecar service. The sidecar service still
// owns its existing control store, Secure calls and bounded readback resolver.
type ownedStartupRecovery struct {
	controlRecovery
	once sync.Once
	err  error

	readbackMu      sync.Mutex
	armReadback     func()
	readbackPending bool
}

func newOwnedStartupRecovery(inner runtimecontrol.RecoveryAdapter, sidecars *managedSidecars) *ownedStartupRecovery {
	recovery := &ownedStartupRecovery{controlRecovery: controlRecovery{inner: inner}}
	for _, sidecar := range sidecars.entries {
		recovery.drivers = append(recovery.drivers, sidecar.descriptor.DriverID)
	}
	return recovery
}

func (r *ownedStartupRecovery) restoreBeforeHostStart(ctx context.Context, store *runtimeControlStore, declarations *declaredInstanceSnapshots) ([]life.Ref, error) {
	refsByID := declaredRecoveryRefs(declarations)
	for id := range refsByID {
		r.drivers = append(r.drivers, id)
	}
	restoreCtx, cancel := context.WithTimeout(ctx, gatewayControlStartBudget)
	defer cancel()
	err := r.Restore(restoreCtx, store.Recovery())
	var scoped *runtimecontrol.RestoreError
	if !errors.As(err, &scoped) {
		return nil, err
	}
	var refs []life.Ref
	for _, id := range scoped.Drivers {
		if ref, ok := refsByID[id]; ok && !slices.Contains(refs, ref) {
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		// SemReg treats a nonnil error with no matching ref as a failure
		// of every planned instance. The sidecar service receives this result.
		return nil, nil
	}
	return refs, err
}

func declaredRecoveryRefs(declarations *declaredInstanceSnapshots) map[runtimecontrol.DriverID]life.Ref {
	if declarations == nil {
		return nil
	}
	refs := make(map[runtimecontrol.DriverID]life.Ref, len(declarations.refs)+1)
	for id, ref := range declarations.refs {
		if slices.Contains(declarations.unmatched, ref.String()) {
			continue
		}
		refs[id] = ref
		if id == heatingStatusID && ref == heatingRef {
			refs[primaryHeatingDriverID] = ref
		}
	}
	return refs
}

func (r *ownedStartupRecovery) Restore(ctx context.Context, material *runtimecontrol.RecoveryMaterial) error {
	r.once.Do(func() {
		r.controlRecovery.BindReadback(r.requestReadback)
		if material == nil {
			r.err = r.controlRecovery.RestoreEmpty(ctx)
			return
		}
		r.err = r.controlRecovery.Restore(ctx, material)
	})
	return r.err
}

func (r *ownedStartupRecovery) RestoreEmpty(ctx context.Context) error {
	return r.Restore(ctx, nil)
}

// BindReadback passes any request made during host startup to the sidecar
// service as soon as its resolver is installed.
func (r *ownedStartupRecovery) BindReadback(arm func()) {
	r.readbackMu.Lock()
	r.armReadback = arm
	pending := r.readbackPending
	r.readbackPending = false
	r.readbackMu.Unlock()
	if pending {
		arm()
	}
}

func (r *ownedStartupRecovery) requestReadback() {
	r.readbackMu.Lock()
	arm := r.armReadback
	r.readbackPending = arm == nil
	r.readbackMu.Unlock()
	if arm != nil {
		arm()
	}
}

// applicationRecoveryWithheld retains the host only when Start returned the
// application failure and the catalog proves that scope settled fail-closed.
func (opened *gatewayHost) applicationRecoveryWithheld(startErr, appErr error) bool {
	if appErr == nil {
		return false
	}
	joined, ok := startErr.(interface{ Unwrap() []error })
	if !ok || len(joined.Unwrap()) == 0 {
		return false
	}
	catalog, _ := opened.site.WatchLifecycleCatalog()
	for _, cause := range joined.Unwrap() {
		semantic, ok := cause.(*life.SemanticError)
		if !ok || semantic.Op != "restore" {
			return false
		}
		scope, ok := semantic.Err.(*life.RestoreError)
		if !ok {
			return false
		}
		combined, ok := scope.Err.(interface{ Unwrap() []error })
		if !ok || len(combined.Unwrap()) != 1 || combined.Unwrap()[0] != appErr {
			return false
		}
		if !slices.ContainsFunc(catalog.Drivers, func(status life.DriverStatus) bool {
			if status.InstanceID != semantic.InstanceID {
				return false
			}
			return status.ObservedState == life.ObservedFailed && status.Reason == life.ReasonDependencyUnavailable ||
				!status.Enabled && status.ObservedState == life.ObservedDisabled
		}) {
			return false
		}
	}
	return true
}
