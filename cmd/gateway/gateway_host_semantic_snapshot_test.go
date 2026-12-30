package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// newHostedHub returns a publication hub that serves one asset.
func newHostedHub(t *testing.T) (*semhub.Hub, semreg.AssetID) {
	t.Helper()
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := hub.AdmitSource(semhub.Admission{Source: "source:hosted-hub", Driver: string(settingsDriverKind)})
	if err != nil {
		t.Fatal(err)
	}
	publication := m57ThermalPublication()
	if err := publication.declare(hub, handle, "settingsfixture"); err != nil {
		t.Fatal(err)
	}
	if err := publication.publish(hub, handle, m57Mode("off")); err != nil {
		t.Fatal(err)
	}
	return hub, publication.asset
}

// snapshotTool reads assets through the MCP snapshot tool.
func (s hostedSurface) snapshotTool(t *testing.T, ids ...semreg.AssetID) semanticview.View {
	t.Helper()
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": mcp.SemanticSnapshotTool, "arguments": map[string]any{"asset_ids": ids}}})
	if err != nil {
		t.Fatal(err)
	}
	response := mcpRPC(t, s.tools, string(body))
	if response.Error != nil {
		t.Fatalf("snapshot tool: %+v", response.Error)
	}
	var envelope struct {
		Data  semanticview.View
		Error any
	}
	text := response.Result["content"].([]any)[0].(map[string]any)["text"].(string)
	if err := json.Unmarshal([]byte(text), &envelope); err != nil || envelope.Error != nil {
		t.Fatalf("snapshot tool: %v %v", err, envelope.Error)
	}
	return envelope.Data
}

// requireHostedAsset checks a served asset against the publication it is read
// from. All parts of the reply must name that publication.
func requireHostedAsset(t *testing.T, asset semanticview.Asset, want semreg.Snapshot) {
	t.Helper()
	if asset.UnavailableReason != "" || asset.Snapshot == nil || asset.Evaluation == nil || asset.Projection == nil {
		t.Fatalf("%s is not served: %+v", want.AssetID, asset)
	}
	got, err := semreg.CanonicalJSON(*asset.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	held, err := semreg.CanonicalJSON(want)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, held) {
		t.Fatalf("%s snapshot differs from its publication:\n%s\n%s", want.AssetID, got, held)
	}
	if asset.Evaluation.SnapshotID != want.SnapshotID || asset.Evaluation.Revisions != want.Revisions || asset.Projection.Revisions != want.Revisions {
		t.Fatalf("%s mixes publications: evaluation %+v", want.AssetID, asset.Evaluation)
	}
}

func hostedInstant(t *testing.T, asset semanticview.Asset) semreg.TimePoint {
	t.Helper()
	if asset.Evaluation == nil {
		t.Fatalf("%s has no evaluation: %s", asset.AssetID, asset.UnavailableReason)
	}
	return asset.Evaluation.Context.EvaluatedAt
}

// Every asset that semantic_resources lists for the hosted drivers is served
// by both snapshot surfaces, next to an asset of the publication hub, at one
// evaluation time.
func TestHostSemanticSnapshotServesEveryListedAssetWithHubAssets(t *testing.T) {
	hub, hubAsset := newHostedHub(t)
	surface, _ := openSettingsHost(t, hub)
	listed, omitted := surface.resources(t)
	cut, err := gatewayComposedTree().SemanticInput(driver.Filter{}).Capture(surface.ctx, driver.Filter{Assets: listed})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) == 0 || len(cut.Snapshots) != len(listed) || len(omitted) != 1 {
		t.Fatalf("listed %v, published %d, omitted %v", listed, len(cut.Snapshots), omitted)
	}
	published := map[semreg.AssetID]semreg.Snapshot{}
	for _, snapshot := range cut.Snapshots {
		published[snapshot.AssetID] = snapshot
	}
	held, err := hub.Inspect(hubAsset)
	if err != nil {
		t.Fatal(err)
	}
	published[hubAsset] = held.Snapshot

	// One request mixes hosted assets, a hub asset, an unknown asset and the
	// asset of an instance that published nothing.
	selection := append([]semreg.AssetID{hubAsset, listed[0], "asset:unknown", omitted[0]}, listed[1:]...)
	for name, read := range map[string]func(*testing.T, ...semreg.AssetID) semanticview.View{"GraphQL": surface.snapshot, "MCP": surface.snapshotTool} {
		t.Run(name, func(t *testing.T) {
			before := time.Now().UnixNano()
			view := read(t, selection...)
			after := time.Now().UnixNano()
			if len(view.Assets) != len(selection) {
				t.Fatalf("%d assets of %d", len(view.Assets), len(selection))
			}
			var instant semreg.TimePoint
			facts := 0
			for _, id := range selection {
				asset := m57Asset(t, view, id)
				switch asset.AssetID {
				case "asset:unknown":
					if asset.UnavailableReason != "semantic.read.reason.asset_unknown" || asset.Snapshot != nil {
						t.Fatalf("unknown asset: %+v", asset)
					}
					continue
				case omitted[0]:
					if asset.UnavailableReason != "semantic.read.reason.source_unavailable" || asset.Snapshot != nil {
						t.Fatalf("asset without a publication: %+v", asset)
					}
					continue
				}
				requireHostedAsset(t, asset, published[asset.AssetID])
				if instant == (semreg.TimePoint{}) {
					instant = hostedInstant(t, asset)
				}
				if hostedInstant(t, asset) != instant {
					t.Fatalf("%s is evaluated at %+v; the first asset at %+v", asset.AssetID, hostedInstant(t, asset), instant)
				}
				facts += len(asset.Snapshot.Facts)
			}
			var at int64
			if _, err := fmt.Sscan(string(instant.UnixNanoseconds), &at); err != nil || at < before || at > after {
				t.Fatalf("evaluated at %d; the read ran from %d to %d", at, before, after)
			}
			if facts <= len(held.Snapshot.Facts) {
				t.Fatal("the hosted assets have no fact")
			}
		})
	}
}

// The evaluation follows the time of the read. A fact is fresh at first and
// stale after its period, in the same publication.
func TestHostSemanticSnapshotEvaluatesAtTheTimeOfTheRead(t *testing.T) {
	surface, _ := openSettingsHost(t, nil)
	first := surface.settingsAsset(t)
	surface.provider.now = func() time.Time { return time.Now().Add(90 * time.Minute) }
	later := surface.settingsAsset(t)
	if first.Snapshot.SnapshotID != later.Snapshot.SnapshotID || len(first.Evaluation.Facts) == 0 {
		t.Fatal("the reads name different publications")
	}
	for i := range first.Evaluation.Facts {
		if first.Evaluation.Facts[i].Freshness != semreg.FreshnessFresh || later.Evaluation.Facts[i].Freshness != semreg.FreshnessStale {
			t.Fatalf("fact %d is %s, then %s", i, first.Evaluation.Facts[i].Freshness, later.Evaluation.Facts[i].Freshness)
		}
	}
}

// The provider keeps the selection bounds of the hub, and a failed part fails
// the read.
func TestHostSemanticSnapshotRefusesUnboundedAndFailedReads(t *testing.T) {
	hub, hubAsset := newHostedHub(t)
	surface, _ := openSettingsHost(t, hub)
	provider := (*hostSemanticSnapshotProvider)(surface.provider)
	for _, count := range []int{0, 33} {
		ids := make([]semreg.AssetID, count)
		for i := range ids {
			ids[i] = semreg.AssetID(fmt.Sprintf("asset:%02d", i))
		}
		if _, inputs, err := provider.Capture(surface.ctx, ids); semreg.ErrorIdentifier(err) != semreg.BoundsExceeded || inputs != nil {
			t.Fatalf("%d assets: %d inputs, %v", count, len(inputs), err)
		}
	}
	hosted := surface.settingsAsset(t).AssetID
	failed := &hostSemanticSnapshotProvider{now: time.Now, hub: &m11CaptureSource{err: errors.New("synthetic failure")}}
	if _, _, err := failed.Capture(surface.ctx, []semreg.AssetID{hosted, hubAsset}); err == nil {
		t.Fatal("a failed hub capture was served")
	}
	if _, inputs, err := failed.Capture(surface.ctx, []semreg.AssetID{hosted}); err != nil || len(inputs) != 1 || inputs[0].Snapshot == nil {
		t.Fatalf("a hosted asset needs the hub: %v", err)
	}
	ended, cancel := context.WithCancel(surface.ctx)
	cancel()
	if _, _, err := provider.Capture(ended, []semreg.AssetID{hosted}); err == nil {
		t.Fatal("an ended read was served")
	}
}

// Without an open host the hub assets are read as before.
func TestHostSemanticSnapshotUnbound(t *testing.T) {
	hub, hubAsset := newHostedHub(t)
	surface, _ := openSettingsHost(t, hub)
	hosted := surface.settingsAsset(t).AssetID
	resetGatewayComposedSurfaces()
	held, err := hub.Inspect(hubAsset)
	if err != nil {
		t.Fatal(err)
	}
	for name, read := range map[string]func(*testing.T, ...semreg.AssetID) semanticview.View{"GraphQL": surface.snapshot, "MCP": surface.snapshotTool} {
		t.Run(name, func(t *testing.T) {
			view := read(t, hubAsset, hosted)
			requireHostedAsset(t, m57Asset(t, view, hubAsset), held.Snapshot)
			if asset := m57Asset(t, view, hosted); asset.UnavailableReason != "semantic.read.reason.asset_unknown" {
				t.Fatalf("hosted asset without a host: %+v", asset)
			}
		})
	}
	at := time.Now()
	surface.provider.now = func() time.Time { return at }
	_, got, err := (*hostSemanticSnapshotProvider)(surface.provider).Capture(surface.ctx, []semreg.AssetID{hubAsset})
	if err != nil {
		t.Fatal(err)
	}
	_, want, err := surface.provider.Capture(surface.ctx, []semreg.AssetID{hubAsset})
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("the hub reply changed: %v", err)
	}
}

// busyHostInput is a real host input whose driver commits before every capture
// can end. The host starts an ordinary capture again after such a commit, so
// here an ordinary capture never ends. A grouped capture does.
type busyHostInput struct {
	driver.GroupedSemanticInput
	publish  func() error
	captures int
}

func (*busyHostInput) Capture(context.Context, driver.Filter) (driver.SemanticCut, error) {
	return driver.SemanticCut{}, errors.New("the capture starts again after every commit")
}

func (b *busyHostInput) CaptureGroups(ctx context.Context, filters []driver.Filter) (driver.GroupedCapture, error) {
	b.captures++
	captured, err := b.GroupedSemanticInput.CaptureGroups(ctx, filters)
	if err == nil {
		err = b.publish()
	}
	return captured, err
}

// A driver that publishes during the read does not start the capture again. The
// read serves the publication of its one frozen view with the lens of that
// view, and an ended read is refused.
func TestHostSemanticSnapshotReadsAPublishingHostOnce(t *testing.T) {
	_, asset, feeder := openFeederHost(t, feederStations, feederSupply)
	host := gatewayComposedTree().SemanticInput(driver.Filter{})
	current := func() semreg.Snapshot {
		t.Helper()
		cut, err := host.Capture(t.Context(), driver.Filter{Assets: []semreg.AssetID{asset}})
		if err != nil || len(cut.Snapshots) != 1 {
			t.Fatalf("%d snapshots: %v", len(cut.Snapshots), err)
		}
		return cut.Snapshots[0]
	}
	revision := 1
	busy := &busyHostInput{GroupedSemanticInput: host, publish: func() error {
		revision++
		return feeder.revise(t.Context(), feederStations, feederStationOne, revision)
	}}
	provider := &hostSemanticSnapshotProvider{now: time.Now}
	var registry *semreg.PackMetadataRegistry
	for range 2 {
		held := current()
		busy.captures = 0
		metadata, inputs, err := provider.captureHost(t.Context(), frozenHostInput{busy}, []semreg.AssetID{asset})
		if err != nil || len(inputs) != 1 || busy.captures != 1 {
			t.Fatalf("%d inputs from %d captures: %v", len(inputs), busy.captures, err)
		}
		if metadata == nil || registry != nil && metadata != registry {
			t.Fatal("the read built the pack metadata again")
		}
		registry = metadata
		view, err := semanticview.Build(metadata, inputs)
		if err != nil {
			t.Fatal(err)
		}
		requireHostedAsset(t, view.Assets[0], held)
		if lens := inputs[0].ReportLens; lens == nil || !slices.Contains(lens.Cut.Members, graph.CutMember{AssetID: asset, SnapshotID: held.SnapshotID}) {
			t.Fatalf("the report cites another cut: %+v", lens)
		}
		if current().SnapshotID == held.SnapshotID {
			t.Fatal("nothing was published during the read")
		}
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if _, inputs, err := provider.captureHost(ended, frozenHostInput{busy}, []semreg.AssetID{asset}); !errors.Is(err, context.Canceled) || inputs != nil {
		t.Fatalf("an ended read: %d inputs, %v", len(inputs), err)
	}
}

func TestHostSemanticSnapshotBatchedPVMatchesIndividualReads(t *testing.T) {
	for _, family := range []string{"inverter", "logger"} {
		t.Run(family, func(t *testing.T) {
			provider, _, ids := openSnapshotPVHost(t, family)
			surface := newHostedSurface(t, t.Context(), nil)
			at := provider.now()
			var snapshots []semreg.SnapshotID
			for i, freshness := range []semreg.Freshness{semreg.FreshnessFresh, semreg.FreshnessStale} {
				surface.provider.now = func() time.Time { return at.Add(time.Duration(i) * 90 * time.Minute) }
				batched := surface.snapshotTool(t, ids[1], ids[0])
				if len(batched.Assets) != len(ids) || !reflect.DeepEqual(batched, surface.snapshot(t, ids...)) {
					t.Fatal("MCP and GraphQL serve different batched views")
				}
				for index, id := range ids {
					asset := m57Asset(t, batched, id)
					if single := surface.snapshotTool(t, id); len(single.Assets) != 1 || !reflect.DeepEqual(asset, single.Assets[0]) {
						t.Fatalf("%s changed when read beside its sibling", id)
					}
					if asset.Snapshot == nil || asset.Evaluation == nil || len(asset.Evaluation.Facts) == 0 ||
						asset.Projection == nil || asset.Projection.Manifest.Lens == nil || *asset.Projection.Manifest.Lens != "lens.energy_flow" {
						t.Fatalf("%s has no complete PV report", id)
					}
					if i == 0 {
						snapshots = append(snapshots, asset.Snapshot.SnapshotID)
					} else if asset.Snapshot.SnapshotID != snapshots[index] {
						t.Fatalf("%s has a different publication after aging", id)
					}
					for _, fact := range asset.Evaluation.Facts {
						if fact.Freshness != freshness {
							t.Fatalf("%s fact %s has freshness %s, want %s", id, fact.CandidateID, fact.Freshness, freshness)
						}
					}
					citations := 0
					for _, item := range asset.Projection.Dispositions {
						for _, cited := range item.Resources {
							if !slices.ContainsFunc(asset.Snapshot.Resources, func(r semreg.Resource) bool { return r.ResourceID == cited }) {
								t.Fatalf("%s cites another asset's resource %s", id, cited)
							}
							citations++
						}
					}
					if citations == 0 {
						t.Fatalf("%s cites no resources", id)
					}
				}
			}
		})
	}
}

func TestHostSemanticSnapshotBatchedRelatedAssetsFollowRelationChanges(t *testing.T) {
	_, stations, feeder := openFeederHost(t, feederStations, feederSupply)
	supply := gatewayInstanceAsset(feederDriverKind, feederSupply)
	surface := newHostedSurface(t, t.Context(), nil)
	at := time.Now().Add(time.Minute)
	surface.provider.now = func() time.Time { return at }

	read := func(want ...semreg.ResourceID) semanticview.View {
		t.Helper()
		view := surface.snapshotTool(t, stations, supply)
		if len(view.Assets) != 2 {
			t.Fatalf("read served %d assets", len(view.Assets))
		}
		for _, id := range []semreg.AssetID{stations, supply} {
			if single := surface.snapshotTool(t, id); len(single.Assets) != 1 || !reflect.DeepEqual(m57Asset(t, view, id), single.Assets[0]) {
				t.Fatalf("%s changed when read beside a related asset", id)
			}
		}
		asset := m57Asset(t, view, stations)
		if asset.Projection == nil || asset.Projection.Manifest.Lens == nil {
			t.Fatal("the stations have no report lens")
		}
		if got := feederEnergy(t, *asset.Projection).Resources; !slices.Equal(got, want) {
			t.Fatalf("the stations cite %v, want %v", got, want)
		}
		return view
	}

	before := read(feederStationOne, feederStationTwo)
	if err := feeder.unplug(t.Context()); err != nil {
		t.Fatal(err)
	}
	after := read(feederStationOne)
	if !reflect.DeepEqual(m57Asset(t, before, stations).Snapshot, m57Asset(t, after, stations).Snapshot) ||
		reflect.DeepEqual(m57Asset(t, before, supply).Snapshot, m57Asset(t, after, supply).Snapshot) {
		t.Fatal("the withdrawal should change the feeder publication alone")
	}
}
