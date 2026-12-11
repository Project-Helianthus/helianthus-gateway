package main

import (
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

// driverInstanceView selects the readback owner for one compatibility ID.
type driverInstanceView struct {
	id           runtimecontrol.DriverID
	service      *runtimecontrol.Service
	declarations *declaredInstanceSnapshots
	ref          life.Ref
	lent         func(string) bool
}

func (v *driverInstanceView) ID() runtimecontrol.DriverID {
	return v.id
}

func (v *driverInstanceView) Get(id runtimecontrol.DriverID) (runtimecontrol.DriverStatus, error) {
	if id == v.ID() {
		if status, ok := v.hostStatus(v.service.List().Revision); ok {
			return status, nil
		}
	}
	return v.service.Get(id)
}

func (v *driverInstanceView) hostStatus(revision runtimecontrol.CatalogRevision) (runtimecontrol.DriverStatus, bool) {
	if v.declarations == nil || v.lent(string(v.ref.Instance)) {
		return runtimecontrol.DriverStatus{}, false
	}
	return v.declarations.status(v.ID(), v.ref, revision), true
}
