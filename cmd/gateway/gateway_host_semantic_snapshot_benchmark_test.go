package main

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

const snapshotPVKind driver.DriverKind = "test.pv-snapshot"

type snapshotPVFactory struct {
	gatewayHostTestFactory
	batches map[driver.InstanceKey]semreg.PublicationBatch
}

func (f snapshotPVFactory) Construct(_ context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	return snapshotPVInstance{batch: f.batches[plan.Instance]}, nil
}

type snapshotPVInstance struct {
	gatewayHostTestInstance
	batch semreg.PublicationBatch
}

func (i snapshotPVInstance) Start(ctx context.Context, session driver.Session) error {
	return publishHostCutBatch(ctx, session, i.batch)
}

// openSnapshotPVHost publishes through the same session API as a native
// driver. The two inverter assets carry inverter, phase and system readings.
// Each logger asset carries independent energy readings for two child systems.
func openSnapshotPVHost(tb testing.TB, family string) (*hostSemanticSnapshotProvider, frozenHostInput, []semreg.AssetID) {
	tb.Helper()
	ctx := tb.Context()
	at := time.Now().UTC()
	factory := snapshotPVFactory{
		gatewayHostTestFactory: gatewayHostTestFactory{kind: snapshotPVKind},
		batches:                make(map[driver.InstanceKey]semreg.PublicationBatch),
	}
	var configured []gatewayHostInstance
	var ids []semreg.AssetID
	for _, name := range []string{"a", "b"} {
		key := driver.InstanceKey(family + "." + name)
		batch := snapshotPVBatch(family, name)
		batch.SourceUpserts[0].StartedAt = surfaceTime(at.Add(-time.Second))
		for j := range batch.FactUpserts {
			batch.FactUpserts[j].Times = semreg.Times{ReceivedAt: surfaceTime(at), EvaluatedAt: surfaceTime(at)}
		}
		factory.batches[key] = batch
		configured = append(configured, gatewayHostInstance{Kind: string(snapshotPVKind), Instance: string(key), Enabled: true, statusID: runtimecontrol.DriverID(key)})
		ids = append(ids, gatewayInstanceAsset(snapshotPVKind, key))
	}
	host, err := openGatewayHost(ctx, filepath.Join(tb.TempDir(), "runtime.json"), configured, factory)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			tb.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		tb.Fatal(err)
	}
	for _, item := range configured {
		ref := hostInstanceRef(item)
		for {
			status, changed, err := host.site.Watch(ref)
			if err != nil {
				tb.Fatal(err)
			}
			if status.ObservedState == life.ObservedRunning {
				break
			}
			if status.ObservedState != life.ObservedStarting && status.ObservedState != life.ObservedStopped {
				tb.Fatalf("%s did not publish: %+v", ref.Instance, status)
			}
			select {
			case <-changed:
			case <-ctx.Done():
				tb.Fatal(ctx.Err())
			}
		}
	}
	bindGatewayComposedSurfaces(host, nil)
	tb.Cleanup(resetGatewayComposedSurfaces)
	// Host publication time is stamped by the session at commit. Freeze the
	// wall instant after start so even a slow commit precedes the read.
	readAt := time.Now()
	provider := &hostSemanticSnapshotProvider{now: func() time.Time { return readAt }}
	return provider, frozenHostInput{gatewayComposedTree().SemanticInput(driver.Filter{})}, ids
}

func snapshotPVBatch(family, name string) semreg.PublicationBatch {
	pv := siblingFamilies()[1]
	if family == "inverter" {
		frequency := hostCutPV
		frequency.field = "pv.ac.frequency"
		pv.facts = append(pv.facts, siblingFact{"resource:inverter.", frequency, "inverter", "unit.hertz", 505})
		return pv.batch(name, false)
	}

	energy := pv.facts[1].definition
	var batch semreg.PublicationBatch
	for child := 1; child <= 2; child++ {
		slot := fmt.Sprintf("logger.%s.%d", name, child)
		energy.value = m57Quantity(uint64(42000+1500*child)*3600000, "unit.joule")
		one := hostCutBatch(hostCutDriver{runtimecontrol.DriverID(slot), pv.pack, semreg.ResourceID("resource:" + slot), energy})
		if child == 1 {
			batch.SourceUpserts = one.SourceUpserts
		}
		batch.BindingUpserts = append(batch.BindingUpserts, one.BindingUpserts...)
		batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, one.IdentityLinkUpserts...)
		batch.ResourceUpserts = append(batch.ResourceUpserts, one.ResourceUpserts...)
		batch.ServiceUpserts = append(batch.ServiceUpserts, one.ServiceUpserts...)
		batch.CapabilityUpserts = append(batch.CapabilityUpserts, one.CapabilityUpserts...)
		batch.FactUpserts = append(batch.FactUpserts, one.FactUpserts...)
	}
	return batch
}

type timedSnapshotLensInput struct {
	driver.SemanticInput
	elapsed time.Duration
}

func (in *timedSnapshotLensInput) RetrieveLens(ctx context.Context, cut graph.CutRef, request graph.LensRequest) (graph.LensResult, error) {
	started := time.Now()
	result, err := in.SemanticInput.RetrieveLens(ctx, cut, request)
	in.elapsed += time.Since(started)
	return result, err
}

func BenchmarkHostSemanticSnapshotPV(b *testing.B) {
	for _, family := range []string{"inverter", "logger"} {
		b.Run(family, func(b *testing.B) {
			provider, scope, ids := openSnapshotPVHost(b, family)
			ctx := b.Context()
			b.Run("read", func(b *testing.B) {
				for b.Loop() {
					metadata, inputs, err := provider.Capture(ctx, ids)
					if err != nil {
						b.Fatal(err)
					}
					view, err := semanticview.Build(metadata, inputs)
					if err != nil || len(view.Assets) != len(ids) || slices.ContainsFunc(view.Assets, func(a semanticview.Asset) bool {
						return a.Projection == nil || a.Projection.Manifest.Lens == nil
					}) {
						b.Fatalf("incomplete view: %v", err)
					}
				}
			})
			b.Run("capture", func(b *testing.B) {
				for b.Loop() {
					if snapshots, omitted, _, err := captureHostGroups(ctx, scope, ids); err != nil || len(snapshots) != len(ids) || len(omitted) != 0 {
						b.Fatalf("captured %d snapshots and omitted %d: %v", len(snapshots), len(omitted), err)
					}
				}
			})
			snapshots, _, cut, err := captureHostGroups(ctx, scope, ids)
			if err != nil || len(snapshots) != len(ids) {
				b.Fatalf("captured %d snapshots: %v", len(snapshots), err)
			}
			for index, id := range ids {
				pos := slices.IndexFunc(snapshots, func(s semreg.Snapshot) bool { return s.AssetID == id })
				if pos < 0 {
					b.Fatalf("missing snapshot for %s", id)
				}
				snapshot := snapshots[pos]
				b.Run(fmt.Sprintf("evaluate-%d", index+1), func(b *testing.B) {
					at := provider.now()
					for b.Loop() {
						if evaluation, err := semhub.EvaluatePublication(snapshot, at); err != nil || evaluation == nil {
							b.Fatalf("evaluation failed: %v", err)
						}
					}
				})
				b.Run(fmt.Sprintf("lens-%d", index+1), func(b *testing.B) {
					timed := &timedSnapshotLensInput{SemanticInput: scope}
					for b.Loop() {
						if lens := hostProjectionLens(ctx, timed, cut, snapshot, snapshotPacks(snapshot)...); lens == nil {
							b.Fatal("report lens unavailable")
						}
					}
					b.ReportMetric(float64(timed.elapsed.Nanoseconds())/float64(b.N), "retrieve-ns/op")
				})
			}
			metadata, inputs, err := provider.Capture(ctx, ids)
			if err != nil {
				b.Fatal(err)
			}
			b.Run("build", func(b *testing.B) {
				for b.Loop() {
					if _, err := semanticview.Build(metadata, inputs); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("pack-sources", func(b *testing.B) {
				for b.Loop() {
					if len(semanticview.PackSources()) == 0 {
						b.Fatal("no pack definitions")
					}
				}
			})
		})
	}
}
