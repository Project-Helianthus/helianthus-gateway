package main

import (
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

type currentReaders func() (mcp.Registry, mcp.Invoker)

func (read currentReaders) registry() mcp.Registry {
	registry, _ := read()
	return registry
}

func gatewayReaders[
	R any, Reg interface {
		*R
		mcp.Registry
	}, Inv interface {
		comparable
		mcp.Invoker
	}, Key ~string,
](lentRegistry Reg, lentRouter Inv, status *adapterInstanceStatus, factory interface {
	Registry(Key) (Reg, error)
	Router(Key) (Inv, error)
}) currentReaders {
	empty := Reg(new(R))
	var missingRouter Inv
	return func() (mcp.Registry, mcp.Invoker) {
		if status == nil || !status.hostOwnsInstance() {
			return lentRegistry, lentRouter
		}
		if status.readAdmission == nil {
			return empty, lentRouter
		}
		admission := status.readAdmission()
		if admission == nil || status.hostState() != "RUNNING" {
			return empty, lentRouter
		}
		registry, registryErr := factory.Registry(Key(status.key))
		router, routerErr := factory.Router(Key(status.key))
		// A replacement can reuse the same source address. Compare the
		// admission record so the registry and router belong to one run.
		if registryErr != nil || routerErr != nil || registry == nil || router == missingRouter ||
			status.readAdmission() != admission || status.hostState() != "RUNNING" {
			return empty, lentRouter
		}
		return registry, router
	}
}

func composedReaderStatus() *adapterInstanceStatus {
	if surface := gatewayComposedSurfaceState.Load(); surface != nil {
		return surface.adapterStatus
	}
	return nil
}

type currentSnapshots[S any] func(func(S) bool)

func (read currentSnapshots[S]) IterateSnapshots(visit func(S) bool) {
	read(visit)
}

func readerSnapshots[R any, S any](get func() R, iterate func(R, func(S) bool)) currentSnapshots[S] {
	return func(visit func(S) bool) { iterate(get(), visit) }
}
