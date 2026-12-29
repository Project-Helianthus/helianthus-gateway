package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticmetrics"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// gatewayHostCut is one read of the complete cut of the driver host, with every
// asset evaluated at one instant. The scrape and slot assignment both use
// this capture without a configured asset list or family option.
type gatewayHostCut struct {
	at time.Time
	// assets has one entry for every asset of the cut, served or omitted, in
	// bytewise order, under the admission rules of the other reads.
	assets []semhub.CapturedAsset
	// published are the publications the per-fact series may state: their
	// evidence is public or metadata-only and they can be evaluated at the
	// instant. A source that is no longer current keeps its quality state.
	published []metricPublication
	// partial is the host's own statement that the cut lacks a member.
	partial bool
}

type metricPublication struct {
	snapshot   semreg.Snapshot
	evaluation semreg.EvaluationView
}

// captureGatewayHostCut reads the host and starts no native work. The cut
// is taken first, so publications that arrive during capture precede the
// clock sample. A backwards clock step can withhold an individual publication.
func captureGatewayHostCut(ctx context.Context, graphTree *tree.Tree, now func() time.Time) (gatewayHostCut, error) {
	if graphTree == nil {
		return gatewayHostCut{}, errHostSemanticUnavailable
	}
	cut, err := captureEveryHostAsset(ctx, graphTree.SemanticInput(driver.Filter{}))
	if err != nil {
		return gatewayHostCut{}, err
	}
	out := gatewayHostCut{at: now(), partial: cut.Ref.Completeness != graph.CutComplete}
	for _, snapshot := range cut.Snapshots {
		asset := managedInstanceAssetAt(snapshot.AssetID, snapshot, true, out.at)
		out.assets = append(out.assets, asset)
		if !publicEvidenceOnly(reflect.ValueOf(snapshot)) {
			continue
		}
		evaluation := asset.Evaluation
		if evaluation == nil {
			evaluationContext, err := hostEvaluationContext(snapshot, out.at)
			if err != nil {
				continue
			}
			evaluated, err := semreg.EvaluateSnapshot(snapshot, evaluationContext)
			if err != nil {
				continue
			}
			evaluation = &evaluated
		}
		out.published = append(out.published, metricPublication{snapshot: snapshot, evaluation: *evaluation})
	}
	for _, omitted := range cut.Ref.NotIncluded {
		out.assets = append(out.assets, semhub.CapturedAsset{AssetID: omitted.AssetID, UnavailableReason: hostOmissionReason(omitted.Reason)})
	}
	sortCapturedAssets(out.assets)
	return out, ctx.Err()
}

// captureEveryHostAsset reads the cut of the whole host. That cut leaves out
// the assets that share a resource identity. Each of them is then admitted in a
// cut of its own, beside a whole cut of the same frozen host view. An asset
// that neither holds stays not included, and the cut stays partial.
func captureEveryHostAsset(ctx context.Context, input driver.GroupedSemanticInput) (driver.SemanticCut, error) {
	first, err := input.Capture(ctx, driver.Filter{})
	if err != nil {
		return driver.SemanticCut{}, err
	}
	filters := []driver.Filter{{}}
	for _, row := range first.Ref.NotIncluded {
		if row.Reason == graph.NotIncludedExcluded {
			filters = append(filters, driver.Filter{Assets: []semreg.AssetID{row.AssetID}})
		}
	}
	if len(filters) == 1 {
		return first, nil
	}
	grouped, err := input.CaptureGroups(ctx, filters)
	if err != nil {
		return driver.SemanticCut{}, err
	}
	alone := map[semreg.AssetID]semreg.Snapshot{}
	for _, group := range grouped.Groups[1:] {
		for _, snapshot := range group.Snapshots {
			alone[snapshot.AssetID] = snapshot
		}
	}
	out := grouped.Groups[0].SemanticCut
	var omitted []graph.NotIncludedAsset
	for _, row := range out.Ref.NotIncluded {
		if snapshot, ok := alone[row.AssetID]; ok {
			out.Snapshots = append(out.Snapshots, snapshot)
		} else {
			omitted = append(omitted, row)
		}
	}
	out.Ref.NotIncluded = omitted
	if len(omitted) == 0 {
		out.Ref.Completeness = graph.CutComplete
	}
	// The order decides which of two equal series is rendered.
	slices.SortFunc(out.Snapshots, func(a, b semreg.Snapshot) int { return strings.Compare(string(a.AssetID), string(b.AssetID)) })
	return out, nil
}

// capture is the shared source for the scrape and slot assignment.
func (m *gatewaySemanticMetrics) capture(ctx context.Context) (gatewayHostCut, error) {
	return captureGatewayHostCut(ctx, m.tree, m.clock())
}

func sortCapturedAssets(assets []semhub.CapturedAsset) {
	slices.SortFunc(assets, func(a, b semhub.CapturedAsset) int { return strings.Compare(string(a.AssetID), string(b.AssetID)) })
}

// whole reports why the cut cannot be read completely: an asset it names has
// no publication that may be read, or the host states that a member is missing.
func (c gatewayHostCut) whole() error {
	for _, asset := range c.assets {
		if asset.Snapshot == nil {
			return fmt.Errorf("cut is not whole: asset %s is unavailable", asset.AssetID)
		}
	}
	if c.partial {
		return errors.New("cut is not whole: the host cut is partial")
	}
	return nil
}

// unreadable reports why the cut must change no slot. Without a record the cut
// must be whole. With one, the process reads while publications still arrive:
// an asset that it has never read and that holds no slot has nothing to lose,
// such as a host instance that publishes nothing to the host, and does not stop
// the assignment of the others.
func (c gatewayHostCut) unreadable(seen map[string]bool, stored []semanticmetrics.Binding) error {
	if seen == nil {
		return c.whole()
	}
	holds := map[semreg.AssetID]bool{}
	for _, binding := range stored {
		if !binding.Retired {
			holds[binding.AssetID] = true
		}
	}
	omitted := false
	for _, asset := range c.assets {
		key := "asset\x00" + string(asset.AssetID)
		if asset.Snapshot != nil {
			seen[key] = true
			continue
		}
		omitted = true
		if holds[asset.AssetID] || seen[key] {
			return fmt.Errorf("cut is not whole: asset %s is unavailable", asset.AssetID)
		}
	}
	if c.partial && !omitted {
		return errors.New("cut is not whole: the host cut is partial")
	}
	return nil
}

func metricInputs(assets []semhub.CapturedAsset) []semanticview.Input {
	inputs := make([]semanticview.Input, 0, len(assets))
	for _, asset := range assets {
		inputs = append(inputs, semanticview.Input{AssetID: asset.AssetID, Snapshot: asset.Snapshot, Evaluation: asset.Evaluation, UnavailableReason: asset.UnavailableReason})
	}
	return inputs
}

// Reconcile assigns durable slots from the host cut and persists them before
// the next scrape reads them: a published resource takes a free slot, a
// withdrawn resource retires its slot, and a cut with no resource retires every
// slot. A cut that cannot be read whole changes nothing, because a publication
// that is only unavailable must not retire its slots. It works through the held
// store. Without a host there is no cut to sync. A scrape never calls it.
func (m *gatewaySemanticMetrics) Reconcile(ctx context.Context) error {
	return m.reconcile(ctx, nil)
}

// reconcile is Reconcile with an optional record of the identities this process
// has read. With a record, the cut is read while publications still arrive: a
// stored assignment that the process has not read yet keeps its slot, unless
// the cut lists its resource as not current. Without one, the cut is complete.
func (m *gatewaySemanticMetrics) reconcile(ctx context.Context, seen map[string]bool) error {
	registry, _ := m.configured()
	if m.slots == nil || registry.StoreError != "" || m.tree == nil {
		return nil
	}
	cut, err := m.capture(ctx)
	if err != nil {
		return fmt.Errorf("cut capture: %w", err)
	}
	var members []semanticmetrics.CutMember
	current, listed := map[semreg.ResourceID]bool{}, map[semreg.ResourceID]bool{}
	stored := m.slots.Export().Bindings
	unavailable := cut.unreadable(seen, stored)
	for _, asset := range cut.assets {
		if asset.Snapshot == nil {
			continue
		}
		members = append(members, cutMembersOf(*asset.Snapshot)...)
		for _, resource := range asset.Snapshot.Resources {
			listed[resource.ResourceID] = true
			if resource.State == semreg.ResourceCurrent {
				current[resource.ResourceID] = true
			}
		}
	}
	if seen != nil {
		for _, member := range members {
			seen[slotIdentity(member.ResourceID, member.FactID, member.Dimensions)] = true
		}
	}
	if unavailable != nil {
		return unavailable
	}
	// A missing binding can remove the fact along with its provenance. The
	// explicit current resource still holds its existing fact identities.
	for _, binding := range stored {
		if binding.Retired || len(binding.Fields) != 1 {
			continue
		}
		unread := seen != nil && !listed[binding.ResourceID] && !seen[slotIdentity(binding.ResourceID, binding.Fields[0], binding.Dimensions)]
		if current[binding.ResourceID] || unread {
			members = append(members, semanticmetrics.CutMember{
				Domain: binding.Domain, ResourceID: binding.ResourceID, FactID: binding.Fields[0],
				Dimensions: binding.Dimensions, Current: true, Held: true,
			})
		}
	}
	next, err := assignGatewaySemanticSlots(m.slots, registry.StoreDirectory, members)
	if err != nil {
		m.logf("semantic metric store: %s", err.Error())
		m.adopt(semanticmetrics.Registry{StoreError: err.Error(), StoreDirectory: registry.StoreDirectory})
		return err
	}
	if _, err = semanticmetrics.Render(semanticview.View{}, next); err != nil {
		return errors.Join(fmt.Errorf("semantic metric registry"), err)
	}
	m.adopt(next)
	return nil
}

// slotIdentity is the resource, fact and qualifiers that a slot is keyed by.
func slotIdentity(resource semreg.ResourceID, fact semreg.DefinitionID, dimensions []semreg.Dimension) string {
	raw, _ := json.Marshal(dimensions)
	return string(resource) + "\x00" + string(fact) + "\x00" + string(raw)
}

// cutMembersOf lists the facts of one publication that the slot renderer
// declares, keyed by the resource the qualifier names. Without provenance,
// only an explicitly current resource can hold a member, and a held member
// cannot create a slot. A noncurrent resource is not listed, so its slot retires.
func cutMembersOf(snapshot semreg.Snapshot) []semanticmetrics.CutMember {
	current := map[semreg.ResourceID]bool{}
	for _, resource := range snapshot.Resources {
		current[resource.ResourceID] = resource.State == semreg.ResourceCurrent
	}
	var members []semanticmetrics.CutMember
	for _, envelope := range snapshot.Facts {
		domain, ok := semanticmetrics.MetricDomain(envelope.Key.FactID)
		if !ok || len(envelope.Key.Dimensions) != 1 {
			continue
		}
		text := envelope.Key.Dimensions[0].Value.Text
		if envelope.Key.Dimensions[0].Value.Kind != semreg.ValueText || text == nil || *text == "" {
			continue
		}
		resource := semreg.ResourceID(*text)
		if len(snapshot.Resources) > 0 && !current[resource] {
			continue
		}
		member, ok := cutMemberProvenance(snapshot, envelope, domain)
		if !ok && !current[resource] {
			continue
		}
		member.Domain, member.Held = domain, !ok
		member.ResourceID, member.FactID, member.Dimensions, member.Current = resource, envelope.Key.FactID, envelope.Key.Dimensions, true
		members = append(members, member)
	}
	return members
}

func cutMemberProvenance(snapshot semreg.Snapshot, envelope semreg.FactEnvelope, domain string) (semanticmetrics.CutMember, bool) {
	for _, candidate := range envelope.Candidates {
		if candidate.BindingID == nil || candidate.SourceEpochID == nil || candidate.DriverGeneration == nil {
			continue
		}
		member := semanticmetrics.CutMember{Domain: domain, BindingID: *candidate.BindingID, SourceEpochID: *candidate.SourceEpochID, DriverGeneration: *candidate.DriverGeneration}
		found := false
		for _, binding := range snapshot.Bindings {
			if binding.BindingID == member.BindingID && binding.State == semreg.BindingCurrent {
				member.AssetID, member.SourceID, found = binding.AssetID, binding.SourceID, true
				break
			}
		}
		if !found {
			continue
		}
		for _, service := range snapshot.Services {
			if service.BindingID == member.BindingID && service.SourceEpochID == member.SourceEpochID && string(service.Definition.Pack.ID) == "helianthus.pack."+domain {
				member.ServiceInstance = service.InstanceID
				return member, true
			}
		}
	}
	return semanticmetrics.CutMember{}, false
}
