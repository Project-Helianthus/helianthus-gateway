package main

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

var errHostSemanticUnavailable = errors.New("host semantic publication unavailable")

// The domains with a typed current read. Each one is the asset set of one pack
// in the host cut.
var (
	hostPVPack      = catalogv1.FivePacks[1]
	hostStoragePack = catalogv1.FivePacks[2]
	hostEVSEPack    = catalogv1.FivePacks[3]
)

// hostSemanticCurrent is one published asset of the host cut, evaluated at the
// instant of the read. The projection lists every published fact of the pack
// as exact, because the driver states the semantic facts itself.
type hostSemanticCurrent struct {
	Snapshot   semreg.Snapshot             `json:"snapshot"`
	Evaluation semreg.EvaluationView       `json:"evaluation"`
	Selections []semreg.Selection          `json:"selections"`
	Projection projection.ProjectionReport `json:"projection"`
}

func hostPackDomain(pack contributionv1.PackRef) string {
	return pack.ID[strings.LastIndexByte(pack.ID, '.')+1:]
}

// hostSemanticCurrents reads the assets that publish a fact or a service of
// the pack, in cut order; named assets limit the read to those. It reads one
// cut and starts no native work.
func hostSemanticCurrents(ctx context.Context, graphTree *tree.Tree, pack contributionv1.PackRef, at time.Time, assets ...semreg.AssetID) ([]hostSemanticCurrent, error) {
	if graphTree == nil || at.IsZero() {
		return nil, errHostSemanticUnavailable
	}
	filter := driver.Filter{Assets: assets}
	cut, err := graphTree.SemanticInput(filter).Capture(ctx, filter)
	if err != nil {
		return nil, err
	}
	var out []hostSemanticCurrent
	for _, snapshot := range cut.Snapshots {
		if !slices.ContainsFunc(snapshot.Facts, func(envelope semreg.FactEnvelope) bool {
			return string(envelope.Key.PackID) == pack.ID
		}) && !slices.ContainsFunc(snapshot.Services, func(service semreg.ServiceInstance) bool {
			return string(service.Definition.Pack.ID) == pack.ID && service.Availability != semreg.AvailabilityWithdrawn
		}) {
			continue
		}
		evaluationContext, err := hostEvaluationContext(snapshot, at)
		if err != nil {
			return nil, err
		}
		evaluation, err := semreg.EvaluateSnapshot(snapshot, evaluationContext)
		if err != nil {
			return nil, err
		}
		report, err := hostFactProjection(snapshot, pack)
		if err != nil {
			return nil, err
		}
		out = append(out, hostSemanticCurrent{Snapshot: snapshot, Evaluation: evaluation, Selections: []semreg.Selection{}, Projection: report})
	}
	return out, nil
}

// hostEvaluationContext advances the publication's own aging coordinate by the
// wall time elapsed since it was evaluated. A read before that instant fails.
func hostEvaluationContext(snapshot semreg.Snapshot, at time.Time) (semreg.EvaluationContext, error) {
	base, baseOK := new(big.Int).SetString(string(snapshot.EvaluateMonotonic.Nanoseconds), 10)
	then, thenOK := new(big.Int).SetString(string(snapshot.EvaluatedAt.UnixNanoseconds), 10)
	if !baseOK || !thenOK {
		return semreg.EvaluationContext{}, &semreg.Error{ID: semreg.InvalidTime}
	}
	elapsed := new(big.Int).Sub(big.NewInt(at.UnixNano()), then)
	ticks := new(big.Int).Add(base, elapsed)
	if elapsed.Sign() < 0 || !ticks.IsUint64() {
		return semreg.EvaluationContext{}, &semreg.Error{ID: semreg.InvalidTime}
	}
	return semreg.EvaluationContext{
		EvaluatedAt:       semreg.TimePoint{UnixNanoseconds: semreg.Int64(strconv.FormatInt(at.UnixNano(), 10)), ClockID: "clock.utc", UncertaintyNS: "0"},
		EvaluateMonotonic: semreg.MonotonicPoint{ClockEpochID: snapshot.EvaluateMonotonic.ClockEpochID, Nanoseconds: semreg.Uint64(ticks.String())},
	}, nil
}

func hostFactProjection(snapshot semreg.Snapshot, pack contributionv1.PackRef) (projection.ProjectionReport, error) {
	domain := hostPackDomain(pack)
	keys := map[semreg.DefinitionID][]semreg.FactKey{}
	var items []semreg.DefinitionID
	for _, envelope := range snapshot.Facts {
		id := envelope.Key.FactID
		if !strings.HasPrefix(string(id), domain+".") {
			continue
		}
		if _, seen := keys[id]; !seen {
			items = append(items, id)
		}
		keys[id] = append(keys[id], envelope.Key)
	}
	slices.Sort(items)
	requested := make([]projection.RequestedItem, 0, len(items))
	dispositions := make([]projection.ProjectionDisposition, 0, len(items))
	for _, id := range items {
		requested = append(requested, projection.RequestedItem{Kind: projection.ItemFact, ItemID: id})
		dispositions = append(dispositions, projection.ProjectionDisposition{
			Kind: projection.ItemFact, ItemID: id, Outcome: projection.ProjectionExact, SourceKeys: keys[id], Loss: []projection.LossDetail{},
		})
	}
	return projection.Project(snapshot, projection.ProjectionManifest{
		TargetID: semreg.TargetID("target:gateway-semantic-" + domain), TargetVersion: "1.0.0", KernelVersion: semreg.ContractKernelV1,
		PackVersions: []semreg.PackRef{{ID: semreg.DefinitionID(pack.ID), Version: semreg.SemanticVersion(pack.Version)}}, MappingRevision: "1",
	}, requested, dispositions, nil)
}

// hostSemanticCurrentRead is the typed current read of one pack: the asset the
// caller names must publish that pack in the host cut.
func hostSemanticCurrentRead(graphTree func() *tree.Tree, pack contributionv1.PackRef) func(context.Context, string) (json.RawMessage, bool) {
	return func(ctx context.Context, asset string) (json.RawMessage, bool) {
		currents, err := hostSemanticCurrents(ctx, graphTree(), pack, time.Now(), semreg.AssetID(asset))
		if err != nil || len(currents) != 1 {
			return nil, false
		}
		encoded, err := json.Marshal(currents[0])
		return encoded, err == nil
	}
}

// hostSemanticDomains renders the configured packs for the scrape. A pack with
// no published asset reports its projection as unavailable. Only the first
// asset of a pack carries the projection record, so the per-domain
// availability series stays single; the facts of every asset are rendered.
func hostSemanticDomains(ctx context.Context, graphTree *tree.Tree, packs []contributionv1.PackRef, at time.Time) []ebusgateway.SemanticMetricsDomain {
	domains := make([]ebusgateway.SemanticMetricsDomain, 0, len(packs))
	for _, pack := range packs {
		name := hostPackDomain(pack)
		currents, err := hostSemanticCurrents(ctx, graphTree, pack, at)
		if err != nil || len(currents) == 0 {
			domains = append(domains, ebusgateway.SemanticMetricsDomain{Name: name})
			continue
		}
		for i, current := range currents {
			domain := ebusgateway.SemanticMetricsDomain{Name: name, Snapshot: current.Snapshot, Evaluation: current.Evaluation, Available: true}
			if i == 0 {
				domain.Projection = current.Projection
			}
			domains = append(domains, domain)
		}
	}
	return domains
}
