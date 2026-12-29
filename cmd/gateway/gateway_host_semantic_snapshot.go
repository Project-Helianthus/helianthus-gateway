package main

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs"
)

// hostSemanticSnapshotProvider is the shared snapshot provider as the public
// snapshot reads use it. It reads the assets of hosted drivers from the host tree
// and every other asset from the publication hub. The metrics and the Portal use
// the same provider through its hub read alone. That read also covers the assets
// of the managed driver instances; both reads admit these by the same rules, so
// they keep one answer on every surface.
type hostSemanticSnapshotProvider hubSemanticSnapshotProvider

var _ graphql.SemanticSnapshotProvider = (*hostSemanticSnapshotProvider)(nil)
var _ mcp.SemanticSnapshotProvider = (*hostSemanticSnapshotProvider)(nil)

func (p *hostSemanticSnapshotProvider) Capture(ctx context.Context, ids []semreg.AssetID) (*semreg.PackMetadataRegistry, []semanticview.Input, error) {
	// The host is opened after the provider is built.
	hostTree := gatewayComposedTree()
	if hostTree == nil || p == nil {
		return (*hubSemanticSnapshotProvider)(p).Capture(ctx, ids)
	}
	return p.captureHost(ctx, frozenHostInput{hostTree.SemanticInput(driver.Filter{})}, ids)
}

// frozenHostInput captures one selection as a group of one. The host starts an
// ordinary capture again whenever a driver commits before that capture ends, so
// a read beside a busy driver could spend its whole deadline on captures that
// it discards. A grouped capture assembles one frozen host view and is not
// started again.
type frozenHostInput struct{ driver.GroupedSemanticInput }

func (in frozenHostInput) Capture(ctx context.Context, filter driver.Filter) (driver.SemanticCut, error) {
	captured, err := in.CaptureGroups(ctx, []driver.Filter{filter})
	if err != nil {
		return driver.SemanticCut{}, err
	}
	return captured.Groups[0].SemanticCut, nil
}

func (p *hostSemanticSnapshotProvider) captureHost(ctx context.Context, scope driver.GroupedSemanticInput, ids []semreg.AssetID) (*semreg.PackMetadataRegistry, []semanticview.Input, error) {
	// The hub refuses the same selections. An empty filter would select every
	// hosted asset.
	if len(ids) < 1 || len(ids) > 32 {
		return nil, nil, &semreg.Error{ID: semreg.BoundsExceeded}
	}
	managed, _ := p.hub.(*managedInstanceCapture)
	// Try the whole-host cut first, so lenses can cite those same revisions.
	// Managed instances and other hosted assets can use separate cuts from one
	// frozen view when they share a resource identity.
	hosted := slices.DeleteFunc(slices.Clone(ids), managed.serves)
	instances := slices.DeleteFunc(slices.Clone(ids), func(id semreg.AssetID) bool { return !managed.serves(id) })
	snapshots, notIncluded, cut, err := captureHostGroups(ctx, scope, hosted, instances)
	if err != nil {
		return nil, nil, err
	}
	held := make(map[semreg.AssetID]semreg.Snapshot, len(snapshots))
	for _, snapshot := range snapshots {
		held[snapshot.AssetID] = snapshot
	}
	omitted := make(map[semreg.AssetID]string, len(notIncluded))
	for _, row := range notIncluded {
		if !managed.serves(row.AssetID) {
			omitted[row.AssetID] = hostOmissionReason(row.Reason)
		}
	}
	var others []semreg.AssetID
	for _, id := range ids {
		if _, ok := held[id]; !ok && omitted[id] == "" && !managed.serves(id) {
			others = append(others, id)
		}
	}

	metadata, rest, at, err := p.captureOthers(ctx, others)
	if err != nil {
		return nil, nil, err
	}
	inputs := make([]semanticview.Input, 0, len(ids))
	for _, id := range ids {
		input := semanticview.Input{AssetID: id, UnavailableReason: omitted[id]}
		snapshot, ok := held[id]
		switch {
		case input.UnavailableReason != "":
		case managed.serves(id):
			input = metricInputs([]semhub.CapturedAsset{managedInstanceAssetAt(id, snapshot, ok, at)})[0]
		case !ok:
			input = rest[id]
		default:
			// One publication that cannot be evaluated does not fail the others.
			evaluation, err := semhub.EvaluatePublication(snapshot, at)
			if err != nil || evaluation == nil {
				input.UnavailableReason = "semantic.read.reason.publication_withheld"
				break
			}
			input.Snapshot, input.Evaluation = &snapshot, evaluation
		}
		if ok && input.Snapshot != nil {
			input.ReportLens = hostProjectionLens(ctx, scope, cut, snapshot, snapshotPacks(snapshot)...)
		}
		inputs = append(inputs, input)
	}
	return metadata, inputs, nil
}

// hostPackMetadata is the metadata of the accepted packs. The registry is
// immutable and has no input, and building it validates every pack, so the host
// reads share the one that the first of them builds.
var hostPackMetadata = sync.OnceValues(packs.NewMetadataRegistry)

// captureOthers reads the assets that the host does not own and returns the one
// instant at which the whole request is evaluated. The instant is taken after
// the host capture. When the hub is read, the hub takes it under its own lock,
// so that no asset of the request is published after it.
func (p *hostSemanticSnapshotProvider) captureOthers(ctx context.Context, ids []semreg.AssetID) (*semreg.PackMetadataRegistry, map[semreg.AssetID]semanticview.Input, time.Time, error) {
	rest := make(map[semreg.AssetID]semanticview.Input, len(ids))
	if len(ids) == 0 || p.hub == nil {
		for _, id := range ids {
			rest[id] = semanticview.Input{AssetID: id, UnavailableReason: "semantic.read.reason.asset_unknown"}
		}
		metadata, err := hostPackMetadata()
		return metadata, rest, p.now(), err
	}
	var at time.Time
	capture, err := captureHubAssets(ctx, p.hub, ids, func() time.Time {
		at = p.now()
		return at
	})
	for _, input := range metricInputs(capture.Assets) {
		rest[input.AssetID] = input
	}
	return capture.Metadata, rest, at, err
}

// hostOmissionReason is the read reason of an asset that the host owns and does
// not serve in this cut.
func hostOmissionReason(reason graph.NotIncludedReason) string {
	if reason == graph.NotIncludedSourceUnavailable {
		return "semantic.read.reason.source_unavailable"
	}
	return "semantic.read.reason.publication_withheld"
}
