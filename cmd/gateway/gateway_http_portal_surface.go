package main

import (
	"context"
	"fmt"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
)

// gatewayHTTPPortalSurface holds the collaborators of the Portal surface that
// the HTTP server mounts when a Portal path is configured. portalConfig is
// required; every other collaborator keeps its own nil handling inside the
// Portal.
type gatewayHTTPPortalSurface struct {
	cfg                ebusgateway.Config
	peerStatus         func() runtimecontrol.DriverStatus
	ebusProxyReadiness func() string
	busObservability   *ebusgateway.BusObservabilityStore
	buildInfo          gatewayBuildInfo
	runtimeControl     *gatewayRuntimeControl
	portalConfig       *gatewayPortalConfigRuntime
	semanticPV         func(context.Context) (portal.ForwardedResponse, error)
	semanticStorage    func(context.Context) (portal.ForwardedResponse, error)
	storageAvailable   bool
}

func (surface gatewayHTTPPortalSurface) validate() error {
	if surface.portalConfig == nil {
		return fmt.Errorf("portal configuration missing for http portal surface")
	}
	return nil
}

// newGatewayHTTPPortalOptions builds the Portal options of the mounted Portal
// path. The shared semantic read, the catalog route and the mount itself are
// added by the HTTP server after these options are built.
func newGatewayHTTPPortalOptions(surface gatewayHTTPPortalSurface) (portal.Options, error) {
	if err := surface.validate(); err != nil {
		return portal.Options{}, err
	}
	cfg := surface.cfg
	getPortalBusObservability := gatewayPortalBusObservability(surface.busObservability)
	opts := portal.Options{
		Config:                 surface.portalConfig.callbacks(cfg, surface.runtimeControl),
		GraphQLPath:            cfg.GraphQLPath,
		SnapshotPath:           cfg.SnapshotPath,
		SubscriptionPath:       cfg.SubscriptionPath,
		MCPPath:                cfg.MCPPath,
		Readiness:              gatewayPortalReadiness(surface.peerStatus, surface.ebusProxyReadiness),
		GatewayVersion:         surface.buildInfo.ReleaseVersion,
		BuildID:                surface.buildInfo.BuildID,
		SemanticPVEnabled:      cfg.PortalPV.SemanticEnabled,
		SemanticStorageEnabled: cfg.PortalStorage.SemanticEnabled && surface.storageAvailable,
		SemanticPV:             surface.semanticPV,
		SemanticStorage:        surface.semanticStorage,
		ReadInstallation:       gatewayPortalInstallation(gatewayComposedTree),
		GetBusObservability:    getPortalBusObservability,
	}
	return opts, nil
}

// gatewayPortalBusObservability reads the bus summary per call; no store
// leaves the read unset.
func gatewayPortalBusObservability(store *ebusgateway.BusObservabilityStore) func() any {
	if store == nil {
		return nil
	}
	return func() any {
		return store.Snapshot().Summary
	}
}
