package main

import (
	"context"
	"errors"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

func (s declaredInstanceRuntimeControl) Control(ctx context.Context, method runtimecontrol.Method, body []byte) (runtimecontrol.DesiredView, error) {
	request, err := runtimecontrol.ParseRequest(body)
	if err != nil {
		return runtimecontrol.DesiredView{}, err
	}
	ref, declared := s.declarations.refs[request.DriverID]
	if !declared {
		return s.Decide(ctx, method, request)
	}

	view, err := s.declarations.setDesired(ctx, ref, life.Method(method), life.DesiredRevision(request.ExpectedRevision))
	if err == nil {
		return declaredInstanceDesiredView(view), nil
	}
	var refusal *life.Refusal
	if !errors.As(err, &refusal) {
		return runtimecontrol.DesiredView{}, err
	}
	mapped := &runtimecontrol.Refusal{Code: runtimecontrol.RefusalCode(refusal.Code), Row: refusal.Row, Reason: refusal.Reason}
	if refusal.Code == life.RefusalRevisionConflict && refusal.View != nil {
		current := declaredInstanceDesiredView(*refusal.View)
		mapped.View = &current
	}
	return runtimecontrol.DesiredView{}, mapped
}

func declaredInstanceDesiredView(view life.DesiredView) runtimecontrol.DesiredView {
	return runtimecontrol.DesiredView{
		DesiredState:    runtimecontrol.DesiredState(view.DesiredState),
		DesiredRevision: runtimecontrol.DesiredRevision(view.DesiredRevision),
	}
}
