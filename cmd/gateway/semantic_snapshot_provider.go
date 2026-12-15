package main

import (
	"context"
	"net/http"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

type semanticHubCapture interface {
	Capture(context.Context, []semreg.AssetID, func() time.Time) (semhub.CoherentCapture, error)
}

type hubSemanticSnapshotProvider struct {
	hub semanticHubCapture
	now func() time.Time
}

var _ graphql.SemanticSnapshotProvider = (*hubSemanticSnapshotProvider)(nil)
var _ mcp.SemanticSnapshotProvider = (*hubSemanticSnapshotProvider)(nil)

func newGatewaySemanticSnapshotProvider(control *gatewayRuntimeControl) *hubSemanticSnapshotProvider {
	provider := &hubSemanticSnapshotProvider{now: time.Now}
	if control != nil && control.hub != nil {
		provider.hub = control.hub
	}
	return provider
}

func (p *hubSemanticSnapshotProvider) Capture(ctx context.Context, ids []semreg.AssetID) (*semreg.PackMetadataRegistry, []semanticview.Input, error) {
	if p == nil || p.hub == nil {
		return nil, nil, semhub.ErrCaptureUnavailable
	}
	capture, err := p.hub.Capture(ctx, ids, p.now)
	if err != nil {
		return nil, nil, err
	}
	inputs := make([]semanticview.Input, 0, len(capture.Assets))
	// Preserve each publication's evaluation coordinate at the captured instant.
	for _, asset := range capture.Assets {
		inputs = append(inputs, semanticview.Input{AssetID: asset.AssetID, Snapshot: asset.Snapshot, Evaluation: asset.Evaluation, UnavailableReason: asset.UnavailableReason})
	}
	return capture.Metadata, inputs, nil
}

// The ordinary HTTP composition installs the same adapter on both surfaces,
// before either handler can serve requests. Each surface captures once per read.
func newHTTPControlPlaneSemanticHandlers(gateway *gatewaycore.Gateway, builder *graphql.Builder, broadcast *graphql.BroadcastHub, provider *hubSemanticSnapshotProvider) (http.Handler, http.Handler, http.Handler, *mcp.Server, error) {
	builder.SetSemanticSnapshotProvider(provider)
	status := composedReaderStatus()
	readers := readersForGateway(gateway, status)
	query, snapshot, subscription, err := newHTTPControlPlaneGraphQLHandlers(builder, broadcast, readers)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	registry, router := readers()
	server, err := mcp.NewServer(registry, router)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	server.SetReaderSource(readers)
	if err := mcp.RegisterSemanticSnapshotTool(server, provider); err != nil {
		return nil, nil, nil, nil, err
	}
	return query, snapshot, subscription, server, nil
}

func readersForGateway(gateway *gatewaycore.Gateway, status *adapterInstanceStatus) currentReaders {
	factory := heatingFactory()
	if gateway == nil {
		return gatewayReaders(nil, nil, status, factory)
	}
	return gatewayReaders(gateway.Registry, gateway.Router, status, factory)
}
