package main

import (
	"context"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

type primaryInstanceRuntimeControl struct {
	declaredInstanceRuntimeControl
}

func (s primaryInstanceRuntimeControl) Control(ctx context.Context, method runtimecontrol.Method, body []byte) (runtimecontrol.DesiredView, error) {
	request, err := runtimecontrol.ParseRequest(body)
	if err != nil {
		return runtimecontrol.DesiredView{}, err
	}
	primary := s.declarations.primary
	if primary != nil && request.DriverID == primary.ID() && !primary.lent(string(primary.ref.Instance)) {
		// Use the same host operation and refusal mapping as a declared instance.
		decision := declaredInstanceRuntimeControl{declarations: &declaredInstanceSnapshots{
			refs: map[runtimecontrol.DriverID]life.Ref{request.DriverID: primary.ref}, setDesired: s.declarations.setDesired,
		}}
		return decision.Control(ctx, method, body)
	}
	return s.declaredInstanceRuntimeControl.Control(ctx, method, body)
}
