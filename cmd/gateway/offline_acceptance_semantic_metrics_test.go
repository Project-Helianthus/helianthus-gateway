package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// composedMetricsSample is one value sample that the scrape serves for an
// element of a configured instance. The element is the resource with this kind
// and anchor slot in the semantic read of the instance's asset.
type composedMetricsSample struct{ kind, slot, fact, dimension, unit, value string }

type composedMetricsElement struct{ kind, slot string }

type composedMetricsInstance struct {
	ref      life.Ref
	samples  []composedMetricsSample
	elements map[composedMetricsElement]string
}

// composedMetrics is the served /metrics route of one composed gateway and the
// /mcp route that names the canonical resources of its assets.
type composedMetrics struct {
	scrape func(*testing.T) string
	mcp    http.Handler
}

// composedMetricsClock is the evaluation clock of a metrics route. Scrapes made
// during a read at a proved cut evaluate at that instant, so a freshness window
// cannot end between two scrapes of one state.
type composedMetricsClock struct{ held atomic.Pointer[time.Time] }

func (c *composedMetricsClock) now() time.Time {
	if at := c.held.Load(); at != nil {
		return *at
	}
	return time.Now()
}

func (c *composedMetricsClock) during(at time.Time, read func() string) string {
	c.held.Store(&at)
	defer c.held.Store(nil)
	return read()
}

// mountComposedMetrics builds the production metrics target and mounts it on
// the gateway's own route set, over the surfaces the family fixture bound.
func mountComposedMetrics(t *testing.T) composedMetrics {
	t.Helper()
	return mountComposedMetricsWithClock(t, nil)
}

func mountComposedMetricsWithClock(t *testing.T, now func() time.Time) composedMetrics {
	t.Helper()
	closeGatewayMetricStore()
	cfg := ebusgateway.DefaultConfig()
	builder, broadcast := composedSurfaceHTTPParts()
	providers, err := newHTTPControlPlaneProviders(cfg, builder, broadcast, nil, nil, nil,
		gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, &gatewayRuntimeControl{hub: newTestSemanticHub(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeGatewayMetricStore)
	if now != nil {
		// Join the constructor's follower before changing the reader clock.
		// The replacement subscribes to the same source with the held store.
		follower := gatewayMetricSlotFollower.Swap(nil)
		if follower != nil {
			follower.stop()
		}
		providers.semanticMetrics.now = now
		if follower != nil {
			followGatewaySemanticSlots(providers.semanticMetrics)
		}
	}
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, true),
		newGatewayMetricsHandler(newSyntheticHostStore(cfg), providers.semanticMetrics),
		providers.queryHandler, providers.snapshotHandler, providers.subscriptionHandler, providers.mcpServer)
	return composedMetrics{
		scrape: func(t *testing.T) string { t.Helper(); return m38Scrape(t, mux) },
		mcp:    providers.mcpServer.Handler(),
	}
}

// readElements reads the requested assets in one cut and indexes each asset
// by its declared identity, independent of the order in the response.
func (m composedMetrics) readElements(t *testing.T, refs ...life.Ref) map[life.Ref]map[composedMetricsElement]string {
	t.Helper()
	declared := gatewayComposedSurfaceState.Load().declarations.assets
	assets := make([]string, 0, len(refs))
	requested := make(map[string]life.Ref, len(refs))
	for _, ref := range refs {
		id := string(declared.of(ref))
		if _, repeated := requested[id]; id == "" || repeated {
			t.Fatalf("%s has a missing or duplicate asset ID %q", ref.Instance, id)
		}
		assets = append(assets, id)
		requested[id] = ref
	}
	var view plantLoggerSemantic
	plantLoggerDecode(t, plantLoggerReads{mcp: m.mcp}.mcpCall(t, "semantic_v1_snapshot_get",
		map[string]any{"asset_ids": assets}), &view)
	result := make(map[life.Ref]map[composedMetricsElement]string, len(refs))
	for _, asset := range view.Assets {
		ref, wanted := requested[asset.ID]
		if !wanted || result[ref] != nil || asset.Snapshot == nil || asset.Reason != "" {
			t.Fatalf("unexpected or unavailable asset %q: %s", asset.ID, asset.Reason)
		}
		elements := map[composedMetricsElement]string{}
		for _, resource := range asset.Snapshot.Resources {
			key := composedMetricsElement{resource.Kind, resource.Anchor.Slot}
			if _, repeated := elements[key]; repeated {
				t.Fatalf("%s: two resources for %+v", ref.Instance, key)
			}
			elements[key] = resource.ID
		}
		result[ref] = elements
	}
	for _, ref := range refs {
		if result[ref] == nil {
			t.Fatalf("%s has no semantic snapshot", ref.Instance)
		}
	}
	return result
}

// bind resolves the elements of every instance. No two assets share one.
func (m composedMetrics) bind(t *testing.T, instances ...*composedMetricsInstance) {
	t.Helper()
	elements := make(map[life.Ref]map[composedMetricsElement]string, len(instances))
	for _, instance := range instances {
		elements[instance.ref] = m.readElements(t, instance.ref)[instance.ref]
	}
	m.bindFrom(t, elements, instances...)
}

func (m composedMetrics) bindFrom(t *testing.T, elements map[life.Ref]map[composedMetricsElement]string, instances ...*composedMetricsInstance) {
	t.Helper()
	owners := map[string]life.Ref{}
	for _, instance := range instances {
		instance.elements = elements[instance.ref]
		for _, id := range instance.elements {
			if owner, shared := owners[id]; shared {
				t.Fatalf("resource %s of %s is also a resource of %s", id, instance.ref.Instance, owner.Instance)
			}
			owners[id] = instance.ref
		}
	}
}

func (instance *composedMetricsInstance) lines(t *testing.T) []string {
	t.Helper()
	var lines []string
	for _, sample := range instance.samples {
		resource := instance.elements[composedMetricsElement{sample.kind, sample.slot}]
		if resource == "" {
			t.Fatalf("%s: no %s at %q in %v", instance.ref.Instance, sample.kind, sample.slot, instance.elements)
		}
		domain, _, _ := strings.Cut(sample.fact, ".")
		labels := fmt.Sprintf("dimension=%q,fact=%q,pack=%q,resource=%q,resource_kind=%q,unit=%q",
			sample.dimension, sample.fact, "helianthus.pack."+domain, resource, sample.kind, sample.unit)
		if sample.dimension == "connector" {
			labels = fmt.Sprintf("connector=%q,", resource) + labels
		}
		lines = append(lines, "helianthus_semantic_fact_value{"+labels+"} "+sample.value)
	}
	return lines
}

// series returns the label sets of the value and conflict series on the
// instance's elements: the identity of what a scraper stores for this asset.
func (instance *composedMetricsInstance) series(body string) []string {
	var series []string
	for _, name := range []string{"helianthus_semantic_fact_value", "helianthus_semantic_open_conflicts"} {
		for _, line := range composedMetricsLines(body, name) {
			for _, id := range instance.elements {
				if strings.Contains(line, fmt.Sprintf("resource=%q,", id)) {
					series = append(series, line[:strings.LastIndexByte(line, ' ')])
				}
			}
		}
	}
	slices.Sort(series)
	return series
}

// composedMetricsLines returns the sorted lines of one series.
func composedMetricsLines(body, series string) []string {
	var lines []string
	for line := range strings.SplitSeq(body, "\n") {
		if strings.HasPrefix(line, series+"{") {
			lines = append(lines, line)
		}
	}
	slices.Sort(lines)
	return lines
}

// requireComposedMetrics requires that the scrape holds exactly the value
// samples of the served instances, so an unacquired or withdrawn fact has no
// sample, not even a zero. The one domain is available, states no projection
// loss and drops no input.
func requireComposedMetrics(t *testing.T, body, domain string, served ...*composedMetricsInstance) {
	t.Helper()
	var want []string
	for _, instance := range served {
		want = append(want, instance.lines(t)...)
	}
	slices.Sort(want)
	if got := composedMetricsLines(body, "helianthus_semantic_fact_value"); !slices.Equal(got, want) {
		t.Fatalf("value samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if available := fmt.Sprintf("\nhelianthus_semantic_projection_available{domain=%q} 1\n", domain); !strings.Contains(body, available) {
		t.Fatalf("missing %q", available)
	}
	if losses := composedMetricsLines(body, "helianthus_semantic_projection_loss"); len(losses) != 0 {
		t.Fatalf("unexpected projection losses: %v", losses)
	}
	if strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
		t.Fatalf("the scrape dropped input:\n%s", body)
	}
}

// requireComposedSeries requires that the instance keeps the same series.
func requireComposedSeries(t *testing.T, body string, instance *composedMetricsInstance, want []string) {
	t.Helper()
	if got := instance.series(body); len(want) == 0 || !slices.Equal(got, want) {
		t.Fatalf("%s series:\n%s\nwant:\n%s", instance.ref.Instance, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// requireComposedState requires a state series of the instance for a fact that
// is published and carries no value.
func requireComposedState(t *testing.T, body string, instance *composedMetricsInstance, fact, label string) {
	t.Helper()
	for _, line := range composedMetricsLines(body, "helianthus_semantic_fact_state") {
		if !strings.Contains(line, fmt.Sprintf("fact=%q,", fact)) || !strings.Contains(line, label) {
			continue
		}
		for _, id := range instance.elements {
			if strings.Contains(line, fmt.Sprintf("resource=%q,", id)) {
				return
			}
		}
	}
	t.Fatalf("%s: no state of %s with %s", instance.ref.Instance, fact, label)
}

// quiet scrapes twice. Both answers carry the same value samples and the
// counters of the synthetic sources do not move.
func (m composedMetrics) quiet(t *testing.T, traffic func() any, settle func()) string {
	t.Helper()
	before := traffic()
	started := time.Now()
	first := m.scrape(t)
	between := time.Now()
	second := m.scrape(t)
	ended := time.Now()
	if settle != nil {
		settle()
	}
	if after := traffic(); !reflect.DeepEqual(before, after) {
		t.Fatalf("the scrape touched the source: %v to %v", before, after)
	}
	firstValues := composedMetricsLines(first, "helianthus_semantic_fact_value")
	secondValues := composedMetricsLines(second, "helianthus_semantic_fact_value")
	if !slices.Equal(firstValues, secondValues) {
		only := func(lines, other []string) string {
			return strings.Join(slices.DeleteFunc(slices.Clone(lines), func(line string) bool { return slices.Contains(other, line) }), "\n")
		}
		t.Fatalf("two scrapes of one state differ in their values\nonly in the first, scraped from %s to %s:\n%s\nonly in the second, scraped from %s to %s:\n%s",
			started.Format(time.RFC3339Nano), between.Format(time.RFC3339Nano), only(firstValues, secondValues),
			between.Format(time.RFC3339Nano), ended.Format(time.RFC3339Nano), only(secondValues, firstValues))
	}
	return second
}

// awaitComposedMetricsObservations separates acquisition readiness from the
// scrape assertions. Every required observation must be fresh in the same cut,
// at the real evaluation time. Exact values and labels are checked on /metrics.
func awaitComposedMetricsObservations(t *testing.T, ctx context.Context, since time.Time, instances ...*composedMetricsInstance) {
	t.Helper()
	awaitComposedMetricsCut(t, ctx, time.Now, func(cut gatewayHostCut) []string {
		return composedMetricsPending(cut, func(life.Ref) time.Time { return since }, false, instances...)
	})
}

// composedMetricsPending lists the samples of the instances that the cut does
// not hold as fresh observations received since their barrier.
func composedMetricsPending(cut gatewayHostCut, since func(life.Ref) time.Time, exactQuantity bool, instances ...*composedMetricsInstance) []string {
	var pending []string
	for _, instance := range instances {
		asset := gatewayComposedSurfaceState.Load().declarations.assets.of(instance.ref)
		for _, sample := range instance.samples {
			resource := instance.elements[composedMetricsElement{sample.kind, sample.slot}]
			if status := composedMetricsObservationStatus(cut, asset, resource, sample, since(instance.ref), exactQuantity); status != "" {
				pending = append(pending, fmt.Sprintf("%s %s: %s", instance.ref.Instance, sample.fact, status))
			}
		}
	}
	return pending
}

// awaitComposedPVObservations uses the acquired cut for both the resource
// identity and observation readiness. The scrape is checked independently. It
// returns the instant of the cut that proved every observation fresh.
func awaitComposedPVObservations(t *testing.T, ctx context.Context, since func(life.Ref) time.Time, instances ...*composedMetricsInstance) time.Time {
	t.Helper()
	declared := gatewayComposedSurfaceState.Load().declarations.assets
	assets := make(map[semreg.AssetID]life.Ref, len(instances))
	for _, instance := range instances {
		asset := declared.of(instance.ref)
		if _, repeated := assets[asset]; asset == "" || repeated {
			t.Fatalf("%s has a missing or duplicate asset ID %q", instance.ref.Instance, asset)
		}
		assets[asset] = instance.ref
	}
	return awaitComposedMetricsCut(t, ctx, time.Now, func(cut gatewayHostCut) []string {
		var pending []string
		type resolved struct {
			elements map[composedMetricsElement]string
			slot     string
		}
		results := make(map[life.Ref]resolved, len(instances))
		owners := map[string]life.Ref{}
		for _, instance := range instances {
			asset := declared.of(instance.ref)
			var snapshot *semreg.Snapshot
			for i := range cut.published {
				candidate := &cut.published[i].snapshot
				if candidate.AssetID == asset {
					if snapshot != nil {
						t.Fatalf("%s has more than one publication for %q", instance.ref.Instance, asset)
					}
					snapshot = candidate
				}
			}
			if snapshot == nil {
				pending = append(pending, fmt.Sprintf("%s: no admitted asset %q", instance.ref.Instance, asset))
				continue
			}
			sample := instance.samples[0]
			elements := map[composedMetricsElement]string{}
			var selected composedMetricsElement
			var id string
			for _, resource := range snapshot.Resources {
				key := composedMetricsElement{kind: string(resource.Kind)}
				if resource.Anchor.Slot != nil {
					key.slot = *resource.Anchor.Slot
				}
				resourceID := string(resource.ResourceID)
				if _, repeated := elements[key]; repeated || resourceID == "" {
					t.Fatalf("%s: missing or duplicate resource for %+v", instance.ref.Instance, key)
				}
				if owner, shared := owners[resourceID]; shared {
					t.Fatalf("resource %q is shared by %s and %s", resourceID, owner.Instance, instance.ref.Instance)
				}
				elements[key], owners[resourceID] = resourceID, instance.ref
				if key.kind != sample.kind || key.slot == "" || (sample.slot != "" && key.slot != sample.slot) ||
					resource.State != semreg.ResourceCurrent {
					continue
				}
				if id != "" {
					t.Fatalf("%s: multiple current resources of kind %s at slot %q", instance.ref.Instance, sample.kind, sample.slot)
				}
				selected, id = key, resourceID
			}
			if id == "" {
				pending = append(pending, fmt.Sprintf("%s: no current %s at slot %q", instance.ref.Instance, sample.kind, sample.slot))
				continue
			}
			if instance.elements != nil && instance.elements[selected] != id {
				t.Fatalf("%s: %v changed resource from %q to %q", instance.ref.Instance, selected, instance.elements[selected], id)
			}
			sample.slot = selected.slot
			if status := composedMetricsObservationStatus(cut, asset, id, sample, since(instance.ref), true); status != "" {
				pending = append(pending, fmt.Sprintf("%s %s: %s", instance.ref.Instance, sample.fact, status))
				continue
			}
			results[instance.ref] = resolved{elements, selected.slot}
		}
		if len(pending) == 0 {
			for _, instance := range instances {
				if instance.elements == nil {
					instance.elements = results[instance.ref].elements
					instance.samples[0].slot = results[instance.ref].slot
				}
			}
		}
		return pending
	})
}

func awaitComposedMetricsCut(t *testing.T, ctx context.Context, now func() time.Time, check func(gatewayHostCut) []string) time.Time {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	var pending []string
	for {
		cut, err := captureGatewayHostCut(ctx, gatewayComposedTree(), now)
		if err != nil {
			t.Fatalf("capture for observation readiness: %v (last pending observations: %v)", err, pending)
		}
		pending = check(cut)
		if len(pending) == 0 {
			return cut.at
		}
		select {
		case <-ctx.Done():
			t.Fatalf("observations never became fresh in the same cut: %v (%v)", pending, ctx.Err())
		case <-ticker.C:
		}
	}
}

func composedMetricsObservationStatus(cut gatewayHostCut, asset semreg.AssetID, resource string, sample composedMetricsSample, after time.Time, exactQuantity bool) string {
	dimensionID := sample.dimension
	if !strings.Contains(dimensionID, ".") {
		domain, _, _ := strings.Cut(sample.fact, ".")
		dimensionID = domain + ".dimension." + dimensionID
	}
	last := "no observation in the served cut"
	for _, publication := range cut.published {
		if publication.snapshot.AssetID != asset {
			continue
		}
		if !slices.ContainsFunc(publication.snapshot.Resources, func(node semreg.Resource) bool {
			return string(node.ResourceID) == resource && string(node.Kind) == sample.kind &&
				node.State == semreg.ResourceCurrent && node.Anchor.Slot != nil && *node.Anchor.Slot == sample.slot
		}) {
			last = "no current resource at the expected slot"
			continue
		}
		for _, envelope := range publication.snapshot.Facts {
			if string(envelope.Key.FactID) != sample.fact || !slices.ContainsFunc(envelope.Key.Dimensions, func(dimension semreg.Dimension) bool {
				return dimension.Value.Text != nil && *dimension.Value.Text == resource &&
					(!exactQuantity || string(dimension.ID) == dimensionID)
			}) {
				continue
			}
			for _, candidate := range envelope.Candidates {
				if candidate.Value == nil || candidate.Value.Quantity == nil {
					continue
				}
				if exactQuantity {
					quantity := candidate.Value.Quantity
					encoded := fmt.Sprintf("%se%d", quantity.Number.Coefficient, quantity.Number.Exponent10)
					number, ok := new(big.Rat).SetString(encoded)
					want, wantOK := new(big.Rat).SetString(sample.value)
					if !ok || !wantOK || number.Cmp(want) != 0 || string(quantity.Unit) != sample.unit {
						last = fmt.Sprintf("quantity %s %s, want %s %s", encoded, quantity.Unit, sample.value, sample.unit)
						continue
					}
				}
				nanos, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
				if err != nil || nanos <= 0 {
					return "invalid receipt time"
				}
				receipt := time.Unix(0, nanos)
				for _, row := range publication.evaluation.Facts {
					if row.CandidateID != candidate.CandidateID || row.CandidateRevision != candidate.Revision {
						continue
					}
					if row.Freshness == semreg.FreshnessFresh && row.EffectiveAvailability == semreg.AvailabilityAvailable &&
						!receipt.Before(after) && !receipt.After(cut.at) {
						return ""
					}
					last = fmt.Sprintf("age %s, fresh window %s ns, freshness %s, availability %s, received after barrier %t",
						cut.at.Sub(receipt), candidate.FreshnessPolicy.FreshForNS, row.Freshness, row.EffectiveAvailability, !receipt.Before(after))
				}
			}
		}
	}
	return last
}

// TestComposedSemanticMetricsFamilies scrapes the served /metrics route of each
// family after its registered driver has acquired from a synthetic source. Each
// case holds two assets of the family and then withdraws one. Every value
// sample is compared whole: fact, dimension, pack, resource, resource kind, unit
// and value.
//
// Production mutations caught: a resource label that is not the asset's
// canonical resource, or one asset's value under the other's resource; a changed
// fact, dimension, pack, kind, connector or unit label; a changed or rounded value; a zero
// sample for a candidate, unpromoted or withdrawn fact; a withdrawn asset that
// keeps its values, or takes the other asset's series with it; a scrape that
// reads the source.
func TestComposedSemanticMetricsFamilies(t *testing.T) {
	for _, family := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"wall_connector", composedMetricsWallConnector},
		{"variable_refrigerant_zones", composedMetricsZones},
		{"controller_heating", func(t *testing.T) { composedMetricsHeating(t, true) }},
		{"heat_source_only", func(t *testing.T) { composedMetricsHeating(t, false) }},
		{"solar_inverter", composedMetricsSunSpec},
		{"plant_logger", composedMetricsPlantLogger},
		{"inverter_dongle", composedMetricsInverterDongle},
		{"inverter_registers", composedMetricsInverterRegisters},
		{"battery_serial", composedMetricsBatterySerial},
		{"battery_modules", composedMetricsBatteryModules},
		{"power_conversion", composedMetricsPowerConversion},
		{"battery_link", composedMetricsBatteryLink},
		{"energy_manager", composedMetricsEnergyPeer},
	} {
		t.Run(family.name, family.run)
	}
}

func composedMetricsZoneSamples(pressure, temperature, humidity string) []composedMetricsSample {
	samples := []composedMetricsSample{
		{"resource.zone", "supply-room", "thermal.measurement.air_temperature", "thermal.dimension.zone", "unit.kelvin", temperature},
		{"resource.zone", "remote-room", "thermal.measurement.humidity", "thermal.dimension.zone", "unit.ratio", humidity},
	}
	if pressure != "" {
		samples = append(samples, composedMetricsSample{"resource.refrigerant_circuit", "declared-loop",
			"thermal.measurement.refrigerant_high_side_pressure", "thermal.dimension.refrigerant_circuit", "unit.pascal", pressure})
	}
	return samples
}

func composedMetricsZones(t *testing.T) {
	fixture := loadZonesFixture(t)
	runZones(t, func(t *testing.T, ctx context.Context) {
		h, input, _, _, _ := startPublishedZones(t, ctx, fixture, 2)
		m := mountComposedMetrics(t)
		primary := &composedMetricsInstance{ref: fixture.Primary.ref(), samples: composedMetricsZoneSamples("2500000", "296.15", "0.47")}
		sibling := &composedMetricsInstance{ref: fixture.Sibling.ref(), samples: composedMetricsZoneSamples("", "292.15", "0.35")}
		traffic := func() any { return h.traffic() }
		m.bind(t, primary, sibling)
		body := m.quiet(t, traffic, synctest.Wait)
		requireComposedMetrics(t, body, "thermal", primary, sibling)
		requireComposedState(t, body, primary, "thermal.status.terminal_unit_fault", `promotion="unpromoted"`)
		primarySeries, siblingSeries := primary.series(body), sibling.series(body)

		// Between the restart and its first records the replaced asset has no
		// value, and the other keeps its series.
		replacement := h.restart(fixture.Primary, input)
		waitForGatewayHostState(t, ctx, h.host, fixture.Primary.ref(), life.ObservedRunning)
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedMetrics(t, body, "thermal", sibling)
		requireComposedSeries(t, body, sibling, siblingSeries)

		time.Sleep(time.Second)
		h.deliver(replacement, fixture.Successor...)
		primary.samples = composedMetricsZoneSamples("2700000", "298.15", "0.63")
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedMetrics(t, body, "thermal", primary, sibling)
		requireComposedSeries(t, body, primary, primarySeries)
		requireComposedSeries(t, body, sibling, siblingSeries)

		h.decide(fixture.Primary, life.MethodStop)
		waitForGatewayHostState(t, ctx, h.host, fixture.Primary.ref(), life.ObservedStopped)
		synctest.Wait()
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedMetrics(t, body, "thermal", sibling)
		requireComposedSeries(t, body, sibling, siblingSeries)
	})
}

// composedMetricsBoiler is the samples of the boiler limits under one synthetic
// boiler serial.
func composedMetricsBoiler(serial, flowLimit string) []composedMetricsSample {
	const dimension = "thermal.dimension.heat_generator"
	return []composedMetricsSample{
		{"resource.heat_generator", serial, "thermal.limit.heat_generator_dhw_charging_flow_temperature_maximum", dimension, "unit.kelvin", "329.15"},
		{"resource.heat_generator", serial, "thermal.limit.heat_generator_heating_flow_temperature_maximum", dimension, "unit.kelvin", flowLimit},
	}
}

// composedMetricsHeatingConfigInterval spaces the configuration reads, which
// are the reads that renew a setpoint once it has aged out.
// composedMetricsHeatingProofLead is how long an asserted value must stay fresh
// when a scrape starts: it covers the wait for the held exchange, which comes
// within a state interval, and the scrapes. It stays well inside a freshness
// window, so the values of both instances are fresh that long at the same time.
const (
	composedMetricsHeatingConfigInterval = time.Minute
	composedMetricsHeatingProofLead      = 2 * composedHeatingReadInterval
)

func composedMetricsHeating(t *testing.T, controller bool) {
	part := controllerlessCatalogPart(t, "Boiler")
	primaryEndpoint := newComposedHeatingEndpoint(t, controller, false, false)
	siblingEndpoint := newComposedHeatingEndpoint(t, controller, false, true)
	serial := "000000" + part + "0000000001" + "N0"
	for _, wire := range []*pf02Wire{siblingEndpoint.initial, siblingEndpoint.next} {
		wire.identities[connectedSiteAddresses.heatSource] = controllerlessDevice{deviceID: "BAI00", serialRaw: serial}
		if controller {
			identity := wire.identities[connectedSiteAddresses.controller]
			identity.serialRaw = strings.TrimSuffix(identity.serialRaw, "0N0") + "1N0"
			wire.identities[connectedSiteAddresses.controller] = identity
			wire.site.local(0x01, 0, 0x0004, siteF32(53)) // DHW setpoint
			wire.site.local(0x03, 0, 0x0022, siteF32(24)) // first zone setpoint
			wire.site.local(0x03, 1, 0x0022, siteF32(25)) // second zone setpoint
		}
	}
	// The request timeouts outlast the reads made while an exchange is held.
	configure := func(cfg *ebusgateway.Config) {
		cfg.SemanticStateInterval = composedHeatingReadInterval
		cfg.SemanticConfigInterval = composedMetricsHeatingConfigInterval
		cfg.ScanRequestTimeout = composedHeatingHeldTimeout
		cfg.SemanticRequestTimeout = composedHeatingHeldTimeout
	}
	address := siblingEndpoint.endpoint.bound()
	var declaration map[string]any
	if controller {
		cfg, _ := parseGatewayFlagSet(t, "-semantic-cache-path="+filepath.Join(t.TempDir(), "semantic.json"))
		composedHeatingConfig(&cfg, address, controller)
		configure(&cfg)
		record := heatingHostInstance(cfg, true)
		declaration = map[string]any{
			"kind": record.Kind, "instance": composedHeatingSibling, "transport": record.Transport, "options": record.Options,
		}
	} else {
		declaration = composedHeatingDeclaration(t, address, composedHeatingSibling)
	}
	started := time.Now()
	process, h := startComposedHeating(t, primaryEndpoint, []map[string]any{declaration}, configure)
	ctx, cancel := context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
	defer cancel()
	h.waitFamily(t, ctx, controller, 1.5, 20.5)
	// The sibling's family view and the primary's semantic facts are independent
	// conditions, so neither wait hides when the other first held.
	siblingView := composedMetricsStage{name: "sibling family GraphQL publication", read: func() (error, error) {
		selection := composedHeatingSelection
		if !controller {
			selection = "boiler_status { state { water_pressure } }"
		}
		view, err := h.graph(ctx, composedHeatingSibling, selection)
		ready := composedHeatingPressure(view) == 2.75
		if controller {
			ready = composedHeatingFamilyReady(view, true, 2.75, 20.5)
		}
		if err == nil && !ready {
			return fmt.Errorf("incomplete view %v", view), nil
		}
		return nil, err
	}}
	asset := composedHeatingAssetID(t, heatingInstanceKey)
	primary := &composedMetricsInstance{ref: life.Ref{Driver: heatingRef.Driver, Instance: heatingInstanceKey}}
	sibling := &composedMetricsInstance{ref: life.Ref{Driver: heatingRef.Driver, Instance: composedHeatingSibling}}
	samples := func(serial, flowLimit, dhwSetpoint, firstZoneSetpoint, secondZoneSetpoint string) []composedMetricsSample {
		samples := composedMetricsBoiler(serial, flowLimit)
		if controller {
			samples = append(samples,
				composedMetricsSample{"resource.domestic_hot_water", "02/01/00", "thermal.setpoint.dhw_temperature_setpoint", "thermal.dimension.dhw", "unit.kelvin", dhwSetpoint},
				composedMetricsSample{"resource.zone", "02/03/00", "thermal.setpoint.temperature_setpoint", "thermal.dimension.zone", "unit.kelvin", firstZoneSetpoint},
				composedMetricsSample{"resource.zone", "02/03/01", "thermal.setpoint.temperature_setpoint", "thermal.dimension.zone", "unit.kelvin", secondZoneSetpoint})
		}
		return samples
	}
	primarySamples := func(flowLimit string) []composedMetricsSample {
		return samples(controllerlessSerial(part), flowLimit, "323.15", "294.15", "295.15")
	}
	primary.samples = primarySamples("348.15")
	sibling.samples = samples("00-00-00-"+part+"-0000-000001-N0", "338.15", "326.15", "297.15", "298.15")
	// The sibling's element identity comes from its own publication, read within
	// the same acquisition once it holds every resource and fact that is asserted.
	var siblingServed composedHeatingAsset
	siblingAsset := composedHeatingAssetID(t, composedHeatingSibling)
	siblingWant := composedMetricsSiblingFacts(t, controller, sibling.samples)
	siblingResources := composedMetricsStage{name: fmt.Sprintf("sibling semantic_mcp resources of %s", siblingAsset), read: func() (error, error) {
		served, err := h.semantic(ctx, "semantic_mcp", siblingAsset)
		if err != nil {
			return nil, err
		}
		if missing := checkComposedMetricsResources(served, controller, siblingWant); missing != nil {
			return missing, nil
		}
		siblingServed = served
		return nil, nil
	}}
	primaryServed := awaitComposedMetricsHeating(t, ctx, h, asset, controller, composedHeatingFacts(t, controller, "348.15", "293.65"), started, siblingView, siblingResources)

	m := composedMetricsProcess(t.Context(), h)
	m.bindFrom(t, map[life.Ref]map[composedMetricsElement]string{
		primary.ref: composedHeatingElements(t, primary.ref, primaryServed),
		sibling.ref: composedHeatingElements(t, sibling.ref, siblingServed),
	}, primary, sibling)

	// served scrapes once every asserted value of the instances is shown to stay
	// fresh beyond the scrape, and again until the scrape is complete: a setpoint
	// or a measurement that aged while the other instance was acquiring is absent
	// until its next read. An incomplete scrape cannot establish the reference series.
	served := func(since func(life.Ref) time.Time, scrape func() string, complete func(string) bool, instances ...*composedMetricsInstance) string {
		t.Helper()
		bounded, done := context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
		defer done()
		for {
			provedUntil := awaitComposedMetricsCut(t, bounded, func() time.Time { return time.Now().Add(composedMetricsHeatingProofLead) },
				func(cut gatewayHostCut) []string { return composedMetricsPending(cut, since, true, instances...) })
			body := scrape()
			if late := time.Since(provedUntil); late > 0 {
				t.Fatalf("the scrape ended %s after the instant its values were proved fresh for", late)
			}
			if complete(body) {
				return body
			}
			select {
			case <-bounded.Done():
				t.Fatalf("heating metrics incomplete at deadline: %v; last fact states: %v", bounded.Err(), composedMetricsLines(body, "helianthus_semantic_fact_state"))
			case <-time.After(time.Second):
			}
		}
	}
	sinceStart := func(life.Ref) time.Time { return started }

	// The series that a later scrape must keep come from one that holds every
	// measured fact of the controller.
	reference := served(sinceStart, func() string { return m.scrape(t) }, composedMetricsMeasurements(controller, primary, sibling), primary, sibling)
	requireComposedMetrics(t, reference, "thermal", primary, sibling)
	primarySeries, siblingSeries := primary.series(reference), sibling.series(reference)
	restartedMeasurements := composedMetricsMeasurements(controller, primary, sibling)
	complete := func(body string) bool {
		return restartedMeasurements(body) && slices.Equal(primary.series(body), primarySeries) && slices.Equal(sibling.series(body), siblingSeries)
	}
	survivingMeasurements := composedMetricsMeasurements(controller, sibling)
	siblingComplete := func(body string) bool {
		return survivingMeasurements(body) && slices.Equal(sibling.series(body), siblingSeries)
	}

	// Each instance has one bus with one exchange on it. With the next exchange
	// of both held, any traffic would have to come from the scrape.
	body := served(sinceStart, func() string {
		for _, endpoint := range []*composedHeatingEndpoint{primaryEndpoint, siblingEndpoint} {
			endpoint.holdNext.Store(true)
		}
		holding, held := context.WithTimeout(t.Context(), composedHeatingHeldTimeout)
		defer held()
		for _, endpoint := range []*composedHeatingEndpoint{primaryEndpoint, siblingEndpoint} {
			select {
			case <-endpoint.entered:
			case <-holding.Done():
				t.Fatalf("no scheduled exchange reached the wire: %v", holding.Err())
			}
		}
		defer primaryEndpoint.releaseReply()
		defer siblingEndpoint.releaseReply()
		return m.quiet(t, func() any { return []any{primaryEndpoint.initial.sent(), siblingEndpoint.initial.sent()} }, nil)
	}, func(string) bool { return true }, primary, sibling)
	requireComposedMetrics(t, body, "thermal", primary, sibling)
	if controller {
		// The measured values are candidates: a state, and no value sample.
		requireComposedState(t, body, primary, "thermal.measurement.air_temperature", `qualification="candidate"`)
		requireComposedState(t, body, sibling, "thermal.measurement.air_temperature", `qualification="candidate"`)
	}

	process.decide(runtimecontrol.MethodStop)
	process.waitObservedWithin(drivermanager.ObservedStopped, pf02PhaseTimeout)
	body = served(sinceStart, func() string {
		return m.quiet(t, func() any { return primaryEndpoint.initial.sent() }, nil)
	}, siblingComplete, sibling)
	requireComposedMetrics(t, body, "thermal", sibling)
	requireComposedSeries(t, body, sibling, siblingSeries)

	// The restart acquires again, under its own bound.
	restart, endRestart := context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
	defer endRestart()
	restarted := time.Now()
	process.decide(runtimecontrol.MethodStart)
	h.waitFamily(t, restart, controller, 3.25, 23.5)
	primaryServed = awaitComposedMetricsHeating(t, restart, h, asset, controller, composedHeatingFacts(t, controller, "343.15", "296.65"), restarted)
	primary.samples = primarySamples("343.15")
	requireComposedStableElements(t, primary, composedHeatingElements(t, primary.ref, primaryServed))
	body = served(func(ref life.Ref) time.Time {
		if ref == primary.ref {
			return restarted
		}
		return started
	}, func() string { return m.scrape(t) }, complete, primary, sibling)
	requireComposedMetrics(t, body, "thermal", primary, sibling)
	requireComposedSeries(t, body, primary, primarySeries)
	requireComposedSeries(t, body, sibling, siblingSeries)
}

// Each lifecycle phase needs a fresh observation of every measured candidate.
// Independent polls can age at different times. Require all state identities in
// the current scrape, but remember freshness only within this phase. Numeric
// values are always checked together on the final scrape.
func composedMetricsMeasurements(controller bool, instances ...*composedMetricsInstance) func(string) bool {
	type key struct{ resource, fact string }
	fresh := make(map[key]bool)
	return func(body string) bool {
		if !controller {
			return true
		}
		states := composedMetricsLines(body, "helianthus_semantic_fact_state")
		complete := true
		for _, instance := range instances {
			for _, measured := range []struct{ kind, slot, fact string }{
				{"resource.zone", "02/03/00", "thermal.measurement.air_temperature"},
				{"resource.zone", "02/03/01", "thermal.measurement.air_temperature"},
				{"resource.zone", "02/03/00", "thermal.measurement.humidity"},
				{"resource.zone", "02/03/01", "thermal.measurement.humidity"},
				{"resource.thermal_system", "02/00/00", "thermal.measurement.system_water_pressure"},
				{"resource.domestic_hot_water", "02/01/00", "thermal.measurement.dhw_temperature"},
			} {
				resource := instance.elements[composedMetricsElement{measured.kind, measured.slot}]
				id := key{resource, measured.fact}
				present := resource != "" && slices.ContainsFunc(states, func(line string) bool {
					if !strings.Contains(line, fmt.Sprintf("fact=%q,", measured.fact)) || !strings.Contains(line, fmt.Sprintf("resource=%q,", resource)) {
						return false
					}
					if strings.Contains(line, `freshness="fresh"`) {
						fresh[id] = true
					}
					return true
				})
				complete = complete && present && fresh[id]
			}
		}
		return complete
	}
}

// A conflict count survives without a fresh measurement. It cannot establish
// the controller reference or prove the sibling survived a restart.
func TestComposedSemanticMetricsControllerFreshness(t *testing.T) {
	instance := &composedMetricsInstance{elements: map[composedMetricsElement]string{
		{"resource.zone", "02/03/00"}:               "first",
		{"resource.zone", "02/03/01"}:               "second",
		{"resource.thermal_system", "02/00/00"}:     "system",
		{"resource.domestic_hot_water", "02/01/00"}: "water",
	}}
	var body strings.Builder
	for resource, facts := range map[string][]string{
		"first":  {"air_temperature", "humidity"},
		"second": {"air_temperature", "humidity"},
		"system": {"system_water_pressure"},
		"water":  {"dhw_temperature"},
	} {
		for _, fact := range facts {
			fmt.Fprintf(&body, "helianthus_semantic_fact_state{fact=%q,freshness=\"fresh\",resource=%q,resource_kind=\"test\"} 1\n", "thermal.measurement."+fact, resource)
		}
	}
	fresh := body.String()
	if !composedMetricsMeasurements(true, instance)(fresh) {
		t.Fatal("complete controller rejected")
	}
	first, rest, _ := strings.Cut(fresh, "\n")
	stale := func(s string) string { return strings.ReplaceAll(s, `freshness="fresh"`, `freshness="stale"`) }
	phase := composedMetricsMeasurements(true, instance)
	if phase(first+"\n"+stale(rest)) || !phase(stale(first)+"\n"+rest) {
		t.Fatal("independent refreshes must cover all measurements in this phase")
	}
	if phase(rest) || composedMetricsMeasurements(true, instance)(stale(fresh)) {
		t.Fatal("lost state or freshness inherited from another phase")
	}
	for name, invalid := range map[string]string{
		"stale":          strings.Replace(fresh, `freshness="fresh"`, `freshness="stale"`, 1),
		"other asset":    strings.Replace(fresh, `resource="second"`, `resource="other"`, 1),
		"conflicts only": strings.ReplaceAll(fresh, "helianthus_semantic_fact_state", "helianthus_semantic_open_conflicts"),
	} {
		if composedMetricsMeasurements(true, instance)(invalid) {
			t.Errorf("%s accepted", name)
		}
	}
}

// composedMetricsStage is one condition of a composed wait. A read returns what
// a successful read still misses, or why the read failed.
type composedMetricsStage struct {
	name string
	read func() (missing, failure error)
}

// observeComposedMetricsStages reads every unmet stage in turn until each has
// held once, within the one deadline of ctx. The report states for each stage
// when it held, or its last successful read and its last failed read, with the
// time of each since start. A later failed read does not replace what the last
// successful one missed.
func observeComposedMetricsStages(ctx context.Context, start time.Time, stages ...composedMetricsStage) (string, error) {
	held := make([]bool, len(stages))
	report := make([]string, len(stages))
	missed, failed := make([]string, len(stages)), make([]string, len(stages))
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		pending := 0
		for i, stage := range stages {
			if held[i] {
				continue
			}
			missing, failure := stage.read()
			at := time.Since(start)
			switch {
			case failure != nil:
				failed[i] = fmt.Sprintf("last failed read at %s: %v", at, failure)
			case missing != nil:
				missed[i] = fmt.Sprintf("last successful read at %s: %v", at, missing)
			default:
				held[i], report[i] = true, fmt.Sprintf("%s: held at %s", stage.name, at)
				continue
			}
			pending++
		}
		if pending == 0 {
			return strings.Join(report, "\n"), nil
		}
		select {
		case <-ctx.Done():
			for i, stage := range stages {
				if !held[i] {
					report[i] = fmt.Sprintf("%s: never held by %s; %s; %s", stage.name, time.Since(start), missed[i], failed[i])
				}
			}
			return strings.Join(report, "\n"), ctx.Err()
		case <-ticker.C:
		}
	}
}

// composedMetricsSiblingFacts lists what the sibling's publication must hold
// before it identifies the sibling's elements: every asserted fact and, with a
// controller, its measured facts. The scrape checks the values.
func composedMetricsSiblingFacts(t *testing.T, controller bool, samples []composedMetricsSample) []composedHeatingFact {
	t.Helper()
	want := composedHeatingFacts(t, controller, "", "293.65")
	for _, sample := range samples {
		want = append(want, composedHeatingFact{fact: sample.fact, kind: sample.kind, slot: sample.slot})
	}
	return want
}

// checkComposedMetricsResources returns what a publication still misses of one
// current source, the wanted facts on their native resources and, with a
// controller, two zones and the controller itself.
func checkComposedMetricsResources(served composedHeatingAsset, controller bool, want []composedHeatingFact) error {
	snapshot := served.Snapshot
	if served.Reason != "" || snapshot == nil {
		return fmt.Errorf("no publication: %q", served.Reason)
	}
	if len(snapshot.Sources) != 1 || snapshot.Sources[0].State != "current" {
		return fmt.Errorf("sources %+v, want one current", snapshot.Sources)
	}
	resources := map[string]composedMetricsElement{}
	zones, identified := 0, false
	for _, resource := range snapshot.Resources {
		resources[resource.ID] = composedMetricsElement{resource.Kind, resource.Anchor.Slot}
		if resource.Kind == "resource.zone" {
			zones++
		}
		// The sibling controller's synthetic serial ends in one.
		identified = identified || (resource.Kind == "resource.equipment" &&
			resource.Anchor.Slot == strings.TrimSuffix(controllerlessSerial("0000000001"), "0-N0")+"1-N0")
	}
	if controller && (zones != 2 || !identified) {
		return fmt.Errorf("controller resources missing: %d zones (identified %t)", zones, identified)
	}
	for _, expected := range want {
		held := false
		for _, fact := range snapshot.Facts {
			held = held || (fact.Key.Fact == expected.fact && len(fact.Key.Dimensions) == 1 &&
				resources[fact.Key.Dimensions[0].Value.Text] == composedMetricsElement{expected.kind, expected.slot})
		}
		if !held {
			return fmt.Errorf("%s on %s %s: absent", expected.fact, expected.kind, expected.slot)
		}
	}
	return nil
}

// composedHeatingElements indexes the resources of a validated publication by
// kind and anchor slot.
func composedHeatingElements(t *testing.T, ref life.Ref, served composedHeatingAsset) map[composedMetricsElement]string {
	t.Helper()
	if served.Reason != "" || served.Snapshot == nil {
		t.Fatalf("%s has no semantic snapshot: %q", ref.Instance, served.Reason)
	}
	elements := map[composedMetricsElement]string{}
	for _, resource := range served.Snapshot.Resources {
		key := composedMetricsElement{resource.Kind, resource.Anchor.Slot}
		if _, repeated := elements[key]; repeated {
			t.Fatalf("%s: two resources for %+v", ref.Instance, key)
		}
		elements[key] = resource.ID
	}
	return elements
}

// awaitComposedMetricsHeating waits until both semantic surfaces serve the
// expected facts of one publication, observing the other stages beside them. It
// returns the publication that semantic MCP served and that passed the check.
func awaitComposedMetricsHeating(t *testing.T, ctx context.Context, h composedHeatingHTTP, asset semreg.AssetID, controller bool,
	want []composedHeatingFact, notBefore time.Time, stages ...composedMetricsStage) (viaMCP composedHeatingAsset) {
	t.Helper()
	published := make([]composedHeatingPublished, len(composedHeatingSurfaces))
	for i, surface := range composedHeatingSurfaces {
		stages = append(stages, composedMetricsStage{name: fmt.Sprintf("%s publication of %s", surface, asset), read: func() (error, error) {
			served, err := h.semantic(ctx, surface, asset)
			if err != nil {
				return nil, err
			}
			published[i], err = checkComposedHeatingSemantic(served, controller, want, notBefore)
			if err == nil && surface == "semantic_mcp" {
				viaMCP = served
			}
			return err, nil
		}})
	}
	report, err := observeComposedMetricsStages(ctx, notBefore, stages...)
	if err != nil {
		t.Fatalf("heating acquisition: %v\n%s", err, report)
	}
	t.Logf("heating acquisition:\n%s", report)
	if published[0] != published[1] {
		t.Fatalf("semantic surfaces serve different publications: %+v", published)
	}
	return viaMCP
}

// A stage that holds only while an earlier one is still pending is observed, and
// a failed read at the deadline keeps what the last successful read missed.
func TestComposedSemanticMetricsStagesShareOneDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		reads, early := 0, false
		report, err := observeComposedMetricsStages(ctx, time.Now(),
			composedMetricsStage{name: "slow", read: func() (error, error) {
				if reads++; reads < 3 {
					return fmt.Errorf("not yet"), nil
				}
				return nil, nil
			}},
			composedMetricsStage{name: "early", read: func() (error, error) {
				if reads > 1 {
					return fmt.Errorf("window ended"), nil
				}
				early = true
				return nil, nil
			}})
		if err != nil || !early {
			t.Fatalf("early stage was not observed beside the slow one: %v\n%s", err, report)
		}

		ctx, cancel = context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		first := true
		report, err = observeComposedMetricsStages(ctx, time.Now(), composedMetricsStage{name: "facts", read: func() (error, error) {
			if first {
				first = false
				return fmt.Errorf("thermal fact: 0 facts, want one"), nil
			}
			return nil, fmt.Errorf("read canceled")
		}})
		for _, want := range []string{"facts: never held", "last successful read at 0s: thermal fact: 0 facts, want one", "read canceled"} {
			if err == nil || !strings.Contains(report, want) {
				t.Fatalf("report misses %q (%v):\n%s", want, err, report)
			}
		}
	})
}

// Two scrapes made at a proved cut agree although the freshness window of that
// cut ends between them, and the clock runs again afterwards.
func TestComposedSemanticMetricsScrapesAtTheProvedCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := &composedMetricsClock{}
		proved := clock.now()
		edge := proved.Add(30 * time.Second)
		const value = "helianthus_semantic_fact_value{fact=\"synthetic\"} 1"
		m := composedMetrics{scrape: func(*testing.T) string {
			body := ""
			if clock.now().Before(edge) {
				body = value + "\n"
			}
			time.Sleep(31 * time.Second)
			return body
		}}
		body := clock.during(proved, func() string { return m.quiet(t, func() any { return nil }, nil) })
		if !strings.Contains(body, value) {
			t.Fatalf("the second scrape lost the proved value: %q", body)
		}
		if at := clock.now(); !at.After(edge) {
			t.Fatalf("the clock stayed at %s", at)
		}
	})
}

// A publication identifies elements only once it holds every wanted fact on its
// native resource from a current source.
func TestComposedSemanticMetricsResourcesRejectPartialPublications(t *testing.T) {
	const complete = `{"snapshot":{"sources":[{"state":"current"}],
		"resources":[{"resource_id":"r1","kind":"resource.heat_generator","anchor":{"slot":"one"}}],
		"facts":[{"key":{"fact_id":"thermal.synthetic","dimensions":[{"value":{"text":"r1"}}]}}]}}`
	want := []composedHeatingFact{{fact: "thermal.synthetic", kind: "resource.heat_generator", slot: "one"}}
	for name, c := range map[string]struct {
		old, new string
		held     bool
	}{
		"complete":            {"", "", true},
		"no publication":      {`"snapshot"`, `"unavailable_reason":"synthetic","snapshot"`, false},
		"retired source":      {`"current"`, `"retired"`, false},
		"another slot":        {`"slot":"one"`, `"slot":"two"`, false},
		"fact of no resource": {`"text":"r1"`, `"text":"r2"`, false},
	} {
		var served composedHeatingAsset
		if err := json.Unmarshal([]byte(strings.Replace(complete, c.old, c.new, 1)), &served); err != nil {
			t.Fatal(err)
		}
		if missing := checkComposedMetricsResources(served, false, want); (missing == nil) != c.held {
			t.Fatalf("%s: %v", name, missing)
		}
	}
}

// composedMetricsProcess scrapes /metrics of the running gateway process over
// its own listener.
func composedMetricsProcess(ctx context.Context, h composedHeatingHTTP) composedMetrics {
	return composedMetrics{scrape: func(t *testing.T) string {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.base+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := h.client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		body, err := io.ReadAll(response.Body)
		if err != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("GET /metrics: %d, %v", response.StatusCode, err)
		}
		return string(body)
	}}
}

func composedMetricsBatteryLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := startBatteryLink(t, false, false)
		f.deliver(t, f.input, f.fixture.Initial)
		f.deliver(t, f.sibling, f.fixture.Sibling)
		synctest.Wait()
		m := mountComposedMetrics(t)
		cycles := func(pack, value string) []composedMetricsSample {
			return []composedMetricsSample{{"resource.battery_pack", pack, "storage.state.cycle_count", "storage.dimension.pack", "unit.one", value}}
		}
		pack, peerPack := f.fixture.PrimaryPack, batteryLinkPeerPack
		primary := &composedMetricsInstance{ref: f.primary, samples: cycles(pack, "2.5")}
		sibling := &composedMetricsInstance{ref: f.peer, samples: cycles(peerPack, "2.8")}
		traffic := func() any {
			f.sources.mu.Lock()
			defer f.sources.mu.Unlock()
			return fmt.Sprint(f.sources.opens, len(f.input.records), len(f.sibling.records), f.input.closes.Load(), f.sibling.closes.Load())
		}
		m.bind(t, primary, sibling)
		body := m.quiet(t, traffic, synctest.Wait)
		requireComposedMetrics(t, body, "storage", primary, sibling)
		for _, fact := range []string{"storage.capacity.full_charge", "storage.capacity.remaining"} {
			requireComposedState(t, body, primary, fact, `promotion="unpromoted"`)
		}
		primarySeries, siblingSeries := primary.series(body), sibling.series(body)

		f.change(t, life.MethodRestart, life.ObservedRunning)
		waitRecordedFieldbusEvent(t, f.ctx, f.replacement.waiting, "replacement first receive")
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedMetrics(t, body, "storage", sibling)
		requireComposedSeries(t, body, sibling, siblingSeries)

		f.deliver(t, f.replacement, f.fixture.Replacement)
		synctest.Wait()
		primary.samples = cycles(pack, "2.6")
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedMetrics(t, body, "storage", primary, sibling)
		requireComposedSeries(t, body, primary, primarySeries)
		requireComposedSeries(t, body, sibling, siblingSeries)

		f.change(t, life.MethodStop, life.ObservedStopped)
		synctest.Wait()
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedMetrics(t, body, "storage", sibling)
		requireComposedSeries(t, body, sibling, siblingSeries)
	})
}

func composedMetricsWallConnector(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	synctest.Test(t, func(t *testing.T) {
		path, siblingPath := fixture.Primary.Path, fixture.Sibling.Path
		opened, _, _, wire := startWallConnector(t, endpoint, fixture.flags(t, fixture.SiblingDeclaration),
			map[string][][]byte{path: frames, siblingPath: frames}, "")
		time.Sleep(time.Second)
		synctest.Wait()
		m := mountComposedMetrics(t)
		primary := &composedMetricsInstance{ref: life.Ref{Driver: fixture.Primary.Driver, Instance: fixture.Primary.Instance}, samples: composedMetricsCurrent("12")}
		sibling := &composedMetricsInstance{ref: life.Ref{Driver: fixture.Sibling.Driver, Instance: fixture.Sibling.Instance}, samples: composedMetricsCurrent("12")}
		all := []*composedMetricsInstance{primary, sibling}
		traffic := func() any {
			wire.mu.Lock()
			defer wire.mu.Unlock()
			var out []string
			for path, streams := range wire.streams {
				for _, stream := range streams {
					stream.mu.Lock()
					out = append(out, fmt.Sprintf("%s %v %d", path, len(stream.requests), wire.attempts[path]))
					stream.mu.Unlock()
				}
			}
			slices.Sort(out)
			return out
		}
		m.bind(t, all...)
		body := m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		requireComposedProjection(t, body, "evse")
		siblingSeries := sibling.series(body)

		successor := slices.Clone(frames)
		successor[len(successor)-1] = decodeWallConnectorFrame(t, fixture.SuccessorReply)
		wire.mu.Lock()
		wire.config[path] = successor
		wire.mu.Unlock()
		status, err := opened.site.Snapshot(primary.ref)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := opened.site.SetDesired(t.Context(), primary.ref, life.MethodRestart, status.DesiredRevision); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		primary.samples = composedMetricsCurrent("18")
		requireComposedElements(t, m, primary)
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		requireComposedProjection(t, body, "evse")
		requireComposedSeries(t, body, sibling, siblingSeries)

		status, err = opened.site.Snapshot(primary.ref)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := opened.site.SetDesired(t.Context(), primary.ref, life.MethodStop, status.DesiredRevision); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, false)
		requireComposedProjection(t, body, "evse")
		requireComposedSeries(t, body, sibling, siblingSeries)
	})
}

func composedMetricsSunSpec(t *testing.T) {
	fixture := loadInverterFixture(t)
	first, next, second := h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0"), h08ServePeer(t, "127.0.0.1:0")
	setInverterImage(first, recordedPVImage())
	setInverterImage(next, fixture.image(t, "successor"))
	setInverterImage(second, fixture.image(t, "sibling"))
	wire := observeInverterWire(t, first, fixture.MeasurementBlock)
	// A signature request starts each acquisition on this single-unit wire.
	// Record it without delaying the reply or changing the observation clock.
	scans := make(chan time.Time, 2)
	signature := fixture.ScanBlocks[0]
	siblingWire := observeInverterWireReplies(t, second, fixture.MeasurementBlock, func(request [12]byte, _ []byte) func() {
		if int(binary.BigEndian.Uint16(request[8:10])) == signature.Offset &&
			int(binary.BigEndian.Uint16(request[10:12])) == signature.Count {
			select {
			case scans <- time.Now():
			case <-t.Context().Done():
			default:
			}
		}
		return nil
	})
	// Give both endpoints the recovery fixture's polling cadence. Use the
	// observed sibling poll as the start of each later sampling phase.
	var endpoints inverterEndpointDocument
	if err := json.Unmarshal(fixture.Configurations["recovery"], &endpoints); err != nil {
		t.Fatal(err)
	}
	siblingCycle := fixture.declaredCycle(t, "recovery")
	endpoints.Endpoints[1]["pacing"] = endpoints.Endpoints[0]["pacing"]
	fixture.Configurations["recovery"] = h08Encode(t, endpoints)
	cfg := fixture.configured(t, "recovery", wire.endpoint, siblingWire.endpoint)
	bindings, _ := h08OpenBindings(t, cfg, nil)
	host := bindings.host
	newManagedReplaySurface(t, host)
	primary := &composedMetricsInstance{ref: host.declarations.refs[runtimecontrol.DriverID(fixture.Instances[0])], samples: composedMetricsPV("inverter", "", "4321.5")}
	sibling := &composedMetricsInstance{ref: host.declarations.refs[runtimecontrol.DriverID(fixture.Instances[1])], samples: composedMetricsPV("inverter", "", "812.25")}
	all := []*composedMetricsInstance{primary, sibling}
	startup, cancel := context.WithTimeout(t.Context(), 6*rctlBound)
	defer cancel()
	firstState := waitForGatewayHostState(t, startup, host, primary.ref, life.ObservedRunning)
	waitForGatewayHostState(t, startup, host, sibling.ref, life.ObservedRunning)
	clock := &composedMetricsClock{}
	m := mountComposedMetricsWithClock(t, clock.now)
	traffic := func() [2][2]int {
		var counts [2][2]int
		for i, source := range []*inverterReadWire{wire, siblingWire} {
			source.mu.Lock()
			counts[i] = [2]int{source.accepted, len(source.requests)}
			source.mu.Unlock()
		}
		return counts
	}
	readTraffic := func() any { return traffic() }
	// Both scrapes of a state evaluate at the cut that proved it fresh.
	quietAt := func(proved time.Time) string {
		t.Helper()
		t.Logf("scrapes evaluate at the proved cut %s", proved.Format(time.RFC3339Nano))
		return clock.during(proved, func() string { return m.quiet(t, readTraffic, nil) })
	}
	nextSiblingScan := func(after time.Time) time.Time {
		t.Helper()
		timer := time.NewTimer(siblingCycle + rctlBound)
		defer timer.Stop()
		for {
			select {
			case scan := <-scans:
				if scan.After(after) {
					return scan
				}
			case <-timer.C:
				t.Fatal("no scheduled sibling scan reached the wire after the lifecycle transition")
			case <-t.Context().Done():
				t.Fatal(t.Context().Err())
			}
		}
	}
	initialScan := nextSiblingScan(time.Time{})
	proved := awaitComposedPVObservations(t, startup, func(life.Ref) time.Time { return time.Time{} }, all...)
	t.Logf("initial sibling scan reached a fresh pair after %s", time.Since(initialScan))
	body := quietAt(proved)
	requireComposedSelected(t, body, primary, sibling, true)
	composedMetricsPVLosses(t, body, "symbol", "ac.current.total", "events.1", "events.2", "temperature.cabinet")
	primarySeries, siblingSeries := primary.series(body), sibling.series(body)

	wire.mu.Lock()
	wire.backend = next
	wire.mu.Unlock()
	refresh := nextSiblingScan(time.Now())
	replacement, cancel := context.WithTimeout(t.Context(), 6*rctlBound)
	defer cancel()
	requireRecoveryFixtureDecision(t, replacement, host.site, primary.ref, life.MethodRestart, firstState.DesiredRevision)
	secondState := waitInverterSuccessor(t, replacement, host, primary.ref, firstState)
	primary.samples = composedMetricsPV("inverter", primary.samples[0].slot, "765.25")
	proved = awaitComposedPVObservations(t, replacement, func(life.Ref) time.Time { return refresh }, all...)
	t.Logf("sibling refresh and replacement startup reached a fresh pair after %s", time.Since(refresh))
	body = quietAt(proved)
	requireComposedSelected(t, body, primary, sibling, true)
	composedMetricsPVLosses(t, body, "symbol", "ac.current.total", "events.1", "events.2", "temperature.cabinet")
	requireComposedSeries(t, body, primary, primarySeries)
	requireComposedSeries(t, body, sibling, siblingSeries)

	withdrawal, cancel := context.WithTimeout(t.Context(), 6*rctlBound)
	defer cancel()
	requireRecoveryFixtureDecision(t, withdrawal, host.site, primary.ref, life.MethodStop, secondState.DesiredRevision)
	waitForGatewayHostState(t, withdrawal, host, primary.ref, life.ObservedStopped)
	refresh = nextSiblingScan(time.Now())
	survivor, cancel := context.WithTimeout(t.Context(), 6*rctlBound)
	defer cancel()
	proved = awaitComposedPVObservations(t, survivor, func(life.Ref) time.Time { return refresh }, sibling)
	if connections := traffic()[1][0]; connections != 1 {
		t.Fatalf("the surviving inverter used %d connections, want 1", connections)
	}
	body = quietAt(proved)
	requireComposedSelected(t, body, primary, sibling, false)
	composedMetricsPVLosses(t, body, "symbol", "ac.current.total", "events.1", "events.2", "temperature.cabinet")
	requireComposedSeries(t, body, sibling, siblingSeries)
}

func composedMetricsPlantLogger(t *testing.T) {
	scenario := loadPlantLoggerScenario(t)
	const target, other = "recovery", "sibling"
	successor := scenario.Responses["successor"]
	peers := map[string]*plantLoggerPeer{
		target: scenario.serve(t, "127.0.0.1:0", func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
			if frame.connection == 1 && successor.matches(frame) {
				return successor.Reply
			}
			return reply
		}),
		other: scenario.serve(t, "127.0.0.1:0", nil),
	}
	r := scenario.open(t, map[string]string{target: peers[target].listener.Addr().String(), other: peers[other].listener.Addr().String()})
	m := mountComposedMetrics(t)
	refs := r.bindings.declarations().refs
	primary := &composedMetricsInstance{ref: refs[scenario.InstanceIDs[target]], samples: composedMetricsPV("system", "recovery/1", "151200000000")}
	sibling := &composedMetricsInstance{ref: refs[scenario.InstanceIDs[other]], samples: composedMetricsPV("system", "sibling/1", "151200000000")}
	all := []*composedMetricsInstance{primary, sibling}
	traffic := func() any {
		var out []int
		for _, label := range []string{target, other} {
			connections, frames := peers[label].traffic()
			out = append(out, connections, len(frames))
		}
		return out
	}
	// The sibling keeps its minute scan schedule while the primary restarts.
	// Wait for that scan to publish too, so scheduled traffic cannot enter the
	// pair of scrapes while the replacement is still using the previous scan.
	await := func(since time.Time) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), plantLoggerCycle+6*rctlBound)
		defer cancel()
		awaitComposedPVObservations(t, ctx, func(life.Ref) time.Time { return since }, all...)
	}
	await(time.Time{})
	body := m.quiet(t, traffic, nil)
	requireComposedSelected(t, body, primary, sibling, true)
	composedMetricsPVLosses(t, body, "provenance", append(composedMetricsPVPhases, "ac.frequency", "ac.power.active")...)
	siblingSeries := sibling.series(body)

	plantLoggerDecision(t, r, target, life.MethodStop, life.ObservedStopped)
	body = m.quiet(t, traffic, nil)
	requireComposedSelected(t, body, primary, sibling, false)
	composedMetricsPVLosses(t, body, "provenance", append(composedMetricsPVPhases, "ac.frequency", "ac.power.active")...)
	requireComposedSeries(t, body, sibling, siblingSeries)
	restarted := plantLoggerDecision(t, r, target, life.MethodStart, life.ObservedRunning)
	primary.samples = composedMetricsPV("system", "recovery/1", "154800000000")
	await(restarted)
	body = m.quiet(t, traffic, nil)
	requireComposedSelected(t, body, primary, sibling, true)
	composedMetricsPVLosses(t, body, "provenance", append(composedMetricsPVPhases, "ac.frequency", "ac.power.active")...)
	requireComposedSeries(t, body, sibling, siblingSeries)
}

func composedMetricsInverterDongle(t *testing.T) {
	scenario := loadInverterDongleScenario(t)
	const full, partial = "roof", "shed"
	degraded, successor := scenario.Responses["degraded"], scenario.Responses["successor"]
	// Use the lifecycle fixture's PV-only acquisition. Refusing the optional
	// battery groups keeps their publications out of the semantic read.
	pvOnly := func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
		if inverterDongleBattery(frame.key) {
			return slices.Clone(inverterDongleRefused)
		}
		return reply
	}
	// The second device reports a different lifetime energy, and
	// refuses the read that carries the unit's power.
	peers := map[string]*plantLoggerPeer{
		full: scenario.serve(t, "127.0.0.1:0", pvOnly),
		partial: scenario.serve(t, "127.0.0.1:0", func(frame plantLoggerFrame, reply []byte, done <-chan struct{}) []byte {
			switch {
			case degraded.matches(frame):
				return degraded.Reply
			case successor.matches(frame):
				return successor.Reply
			}
			return pvOnly(frame, reply, done)
		}),
	}
	h := scenario.open(t, map[string]string{full: peers[full].listener.Addr().String(), partial: peers[partial].listener.Addr().String()},
		2*scenario.acquisition())
	h.await(t, full, life.ObservedRunning)
	h.await(t, partial, life.ObservedRunning)
	m := mountComposedMetrics(t)
	refs := h.bindings.declarations().refs
	primary := &composedMetricsInstance{ref: refs[scenario.InstanceIDs[full]], samples: append(composedMetricsPV("system", "roof/1", "54000000000"), composedMetricsPV("inverter", "roof/1#1", "466")...)}
	sibling := &composedMetricsInstance{ref: refs[scenario.InstanceIDs[partial]], samples: composedMetricsPV("system", "shed/1", "57600000000")}
	all := []*composedMetricsInstance{primary, sibling}
	traffic := func() any {
		var out []int
		for _, label := range []string{full, partial} {
			connections, frames := peers[label].traffic()
			out = append(out, connections, len(frames))
		}
		return out
	}
	m.bind(t, all...)
	await := func(instances ...*composedMetricsInstance) {
		t.Helper()
		ctx, cancel := context.WithTimeout(h.ctx, rctlBound)
		defer cancel()
		awaitComposedMetricsObservations(t, ctx, time.Time{}, instances...)
	}
	await(all...)
	body := m.quiet(t, traffic, nil)
	requireComposedSelected(t, body, primary, sibling, true)
	composedMetricsPVLosses(t, body, "symbol", append(composedMetricsPVPhases, "ac.frequency")...)
	siblingSeries := sibling.series(body)

	siblingConnections, siblingFrames := peers[partial].traffic()
	plantLoggerDecision(t, h.plantLoggerReads, full, life.MethodStop, life.ObservedStopped)
	await(sibling)
	if connections, frames := peers[partial].traffic(); connections != siblingConnections || len(frames) != len(siblingFrames) {
		t.Fatal("withdrawing the complete source touched the surviving source")
	}
	body = m.quiet(t, traffic, nil)
	requireComposedSelected(t, body, primary, sibling, false)
	// With the complete source withdrawn, the partial source owns the
	// domain report. Its refused read also withholds inverter power and state.
	composedMetricsPVLosses(t, body, "provenance", append(composedMetricsPVPhases, "ac.frequency", "ac.power.active")...)
	requireComposedSeries(t, body, sibling, siblingSeries)
}

func composedMetricsInverterRegisters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := startInverterRegisters(t)
		m := mountComposedMetrics(t)
		primary := &composedMetricsInstance{ref: f.primary, samples: composedMetricsPV("inverter", "inverter", "32.5")}
		sibling := &composedMetricsInstance{ref: f.sibling, samples: composedMetricsPV("inverter", "inverter", "61.9")}
		all := []*composedMetricsInstance{primary, sibling}
		traffic := func() any {
			f.mu.Lock()
			defer f.mu.Unlock()
			return composedMetricsLineTraffic(f.lines)
		}
		m.bind(t, all...)
		body := m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		composedMetricsPVLosses(t, body, "symbol", composedMetricsPVPhases...)
		siblingSeries := sibling.series(body)

		f.decide(t, life.MethodRestart, life.ObservedRunning)
		synctest.Wait()
		primary.samples = composedMetricsPV("inverter", "inverter", "48.7")
		requireComposedElements(t, m, primary)
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		composedMetricsPVLosses(t, body, "symbol", composedMetricsPVPhases...)
		requireComposedSeries(t, body, sibling, siblingSeries)
		f.decide(t, life.MethodStop, life.ObservedStopped)
		synctest.Wait()
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, false)
		composedMetricsPVLosses(t, body, "symbol", composedMetricsPVPhases...)
		requireComposedSeries(t, body, sibling, siblingSeries)
	})
}

func composedMetricsLineTraffic(opened map[string][]*batterySerialLine) []string {
	var out []string
	for path, lines := range opened {
		for i, line := range lines {
			line.mu.Lock()
			out = append(out, fmt.Sprintf("%s/%d %d", path, i, len(line.requests)))
			line.mu.Unlock()
		}
	}
	slices.Sort(out)
	return out
}

func composedMetricsBatterySerial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := startBatterySerialFixture(t, false)
		synctest.Wait()
		m := mountComposedMetrics(t)
		primary := &composedMetricsInstance{ref: f.primary, samples: composedMetricsPack("", "-1", "52", "0.75")}
		sibling := &composedMetricsInstance{ref: f.sibling, samples: composedMetricsPack("", "-1", "52", "0.41")}
		all := []*composedMetricsInstance{primary, sibling}
		traffic := func() any {
			f.mu.Lock()
			defer f.mu.Unlock()
			return composedMetricsLineTraffic(f.lines)
		}
		m.bind(t, all...)
		for _, instance := range all {
			for i := range instance.samples {
				instance.samples[i].slot = instance.onlySlot(t, "resource.battery_pack")
			}
		}
		body := m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		requireComposedProjection(t, body, "storage", "storage.capacity.charge policy", "storage.capacity.discharge policy", "storage.pack.current provenance", "storage.status.operating symbol")
		siblingSeries := sibling.series(body)

		f.decide(t, life.MethodRestart, life.ObservedRunning)
		time.Sleep(time.Second)
		synctest.Wait()
		primary.samples = composedMetricsPack(primary.samples[0].slot, "-1", "52", "0.64")
		requireComposedElements(t, m, primary)
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		requireComposedProjection(t, body, "storage", "storage.capacity.charge policy", "storage.capacity.discharge policy", "storage.pack.current provenance", "storage.status.operating symbol")
		requireComposedSeries(t, body, sibling, siblingSeries)
		f.decide(t, life.MethodStop, life.ObservedStopped)
		synctest.Wait()
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, false)
		requireComposedProjection(t, body, "storage", "storage.capacity.charge policy", "storage.capacity.discharge policy", "storage.pack.current provenance", "storage.status.operating symbol")
		requireComposedSeries(t, body, sibling, siblingSeries)
	})
}

func composedMetricsBatteryModules(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := startBatteryModules(t, false, false)
		f.deliver(t, f.input, "initial")
		f.deliver(t, f.peer, "peer")
		synctest.Wait()
		m := mountComposedMetrics(t)
		primary := &composedMetricsInstance{ref: f.primary, samples: composedMetricsPack(f.ResourcePrefix+string(f.primary.Instance)+"/battery", "-12.5", "50", "0.8")}
		sibling := &composedMetricsInstance{ref: f.sibling, samples: composedMetricsPack(f.ResourcePrefix+string(f.sibling.Instance)+"/battery", "-12.5", "50", "0.41")}
		all := []*composedMetricsInstance{primary, sibling}
		traffic := func() any {
			f.sources.mu.Lock()
			defer f.sources.mu.Unlock()
			return fmt.Sprint(f.sources.opens, len(f.input.records), len(f.peer.records), f.input.closes.Load(), f.peer.closes.Load())
		}
		m.bind(t, all...)
		body := m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		requireComposedProjection(t, body, "storage")
		siblingSeries := sibling.series(body)

		f.decide(t, life.MethodRestart, life.ObservedRunning)
		waitRecordedFieldbusEvent(t, f.ctx, f.next.waiting, "successor receive")
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, false)
		requireComposedProjection(t, body, "storage")
		requireComposedSeries(t, body, sibling, siblingSeries)
		f.deliver(t, f.next, "successor")
		synctest.Wait()
		primary.samples = composedMetricsPack(f.ResourcePrefix+string(f.primary.Instance)+"/battery", "-12.5", "50", "0.64")
		requireComposedElements(t, m, primary)
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		requireComposedProjection(t, body, "storage")
		requireComposedSeries(t, body, sibling, siblingSeries)
		f.decide(t, life.MethodStop, life.ObservedStopped)
		synctest.Wait()
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, false)
		requireComposedProjection(t, body, "storage")
		requireComposedSeries(t, body, sibling, siblingSeries)
	})
}

func composedMetricsPowerConversion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := startPowerConversionFixture(t, powerConversionSetup{successor: true})
		f.acquire(t)
		m := mountComposedMetrics(t)
		primary := &composedMetricsInstance{ref: f.ref, samples: composedMetricsPack("can/conversion-primary/pack", "-1", "", "0.75")}
		sibling := &composedMetricsInstance{ref: f.peer, samples: composedMetricsPack("can/conversion-sibling/pack", "2.5", "48", "0.41")}
		all := []*composedMetricsInstance{primary, sibling}
		traffic := func() any {
			var out []string
			for name, inputs := range f.sources.inputs {
				for i, input := range inputs {
					out = append(out, fmt.Sprintf("%s/%d %d %d %d", name, i, input.closes.Load(), len(input.waiting), len(input.records)))
				}
			}
			slices.Sort(out)
			return fmt.Sprint(out, f.opens())
		}
		m.bind(t, all...)
		body := m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		requireComposedProjection(t, body, "storage")
		siblingSeries := sibling.series(body)

		f.decide(t, life.MethodRestart, life.ObservedRunning)
		successor := f.running(t, f.primary, 2)
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, false)
		requireComposedProjection(t, body, "storage")
		requireComposedSeries(t, body, sibling, siblingSeries)
		f.deliver(t, successor, "successor_identity_family", "successor_measurement")
		primary.samples = composedMetricsPack("can/conversion-primary/pack", "1.5", "", "0.64")
		requireComposedElements(t, m, primary)
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, true)
		requireComposedProjection(t, body, "storage")
		requireComposedSeries(t, body, sibling, siblingSeries)
		f.decide(t, life.MethodStop, life.ObservedStopped)
		body = m.quiet(t, traffic, synctest.Wait)
		requireComposedSelected(t, body, primary, sibling, false)
		requireComposedProjection(t, body, "storage")
		requireComposedSeries(t, body, sibling, siblingSeries)
	})
}

func composedMetricsCurrent(value string) []composedMetricsSample {
	return []composedMetricsSample{{"resource.connector", "1", "evse.limit.allocated_current", "connector", "unit.ampere", value}}
}

func composedMetricsPV(dimension, slot, value string) []composedMetricsSample {
	if dimension == "system" {
		return []composedMetricsSample{{"resource.pv_system", slot, "pv.energy.generated", dimension, "unit.joule", value}}
	}
	return []composedMetricsSample{{"resource.inverter", slot, "pv.ac.aggregate_active_power", dimension, "unit.watt", value}}
}

func composedMetricsPack(slot, current, voltage, soc string) []composedMetricsSample {
	samples := []composedMetricsSample{
		{"resource.battery_pack", slot, "storage.pack.current", "pack", "unit.ampere", current},
		{"resource.battery_pack", slot, "storage.state.soc", "pack", "unit.ratio", soc},
	}
	if voltage != "" {
		samples = append(samples, composedMetricsSample{"resource.battery_pack", slot, "storage.pack.voltage", "pack", "unit.volt", voltage})
	}
	return samples
}

func (instance *composedMetricsInstance) onlySlot(t *testing.T, kind string) string {
	t.Helper()
	var keys []composedMetricsElement
	for key := range instance.elements {
		if key.kind == kind {
			keys = append(keys, key)
		}
	}
	if len(keys) != 1 {
		t.Fatalf("%s: expected one %s, got %v", instance.ref.Instance, kind, keys)
	}
	return keys[0].slot
}

func requireComposedElements(t *testing.T, m composedMetrics, instance *composedMetricsInstance) {
	t.Helper()
	requireComposedStableElements(t, instance, m.readElements(t, instance.ref)[instance.ref])
}

// requireComposedStableElements requires that every asserted element keeps its
// canonical resource in a later read.
func requireComposedStableElements(t *testing.T, instance *composedMetricsInstance, current map[composedMetricsElement]string) {
	t.Helper()
	for _, sample := range instance.samples {
		key := composedMetricsElement{sample.kind, sample.slot}
		if previous := instance.elements[key]; previous == "" || current[key] != previous {
			t.Fatalf("%s: %v changed resource from %q to %q", instance.ref.Instance, key, previous, current[key])
		}
	}
}

// requireComposedSelected compares all values of the asserted fact IDs. Other
// acquired facts can coexist, but a withdrawn resource must have no value.
func requireComposedSelected(t *testing.T, body string, primary, sibling *composedMetricsInstance, primaryCurrent bool) {
	t.Helper()
	facts := map[string]bool{}
	for _, instance := range []*composedMetricsInstance{primary, sibling} {
		for _, sample := range instance.samples {
			facts[sample.fact] = true
		}
	}
	want := sibling.lines(t)
	if primaryCurrent {
		want = append(want, primary.lines(t)...)
	}
	var got []string
	for _, line := range composedMetricsLines(body, "helianthus_semantic_fact_value") {
		if !primaryCurrent {
			for _, id := range primary.elements {
				if strings.Contains(line, fmt.Sprintf("resource=%q,", id)) {
					t.Fatalf("%s still has a value: %s", primary.ref.Instance, line)
				}
			}
		}
		for fact := range facts {
			if strings.Contains(line, fmt.Sprintf("fact=%q,", fact)) {
				got = append(got, line)
				break
			}
		}
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("value samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
		t.Fatalf("the scrape dropped input:\n%s", body)
	}
}

func requireComposedProjection(t *testing.T, body, domain string, losses ...string) {
	t.Helper()
	var want, got []string
	for _, loss := range losses {
		item, kind, _ := strings.Cut(loss, " ")
		want = append(want, fmt.Sprintf("helianthus_semantic_projection_loss{domain=%q,item=%q,loss_kind=%q} 1", domain, item, kind))
	}
	for _, line := range composedMetricsLines(body, "helianthus_semantic_projection_loss") {
		if strings.Contains(line, fmt.Sprintf("domain=%q,", domain)) {
			got = append(got, line)
		}
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s projection losses:\n%s\nwant:\n%s", domain, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if available := fmt.Sprintf("\nhelianthus_semantic_projection_available{domain=%q} 1\n", domain); !strings.Contains(body, available) {
		t.Fatalf("missing %q", available)
	}
}

var composedMetricsPVPhases = []string{
	"ac.current.phase_a", "ac.current.phase_b", "ac.current.phase_c", "ac.current.total",
	"ac.voltage.phase_a", "ac.voltage.phase_b", "ac.voltage.phase_c", "events.1", "events.2", "temperature.cabinet",
}

func composedMetricsPVLosses(t *testing.T, body, stateLoss string, unavailable ...string) {
	t.Helper()
	const prefix = "projection.gateway.pv.inverter."
	losses := []string{prefix + "ac.energy_lifetime policy", prefix + "operating_state " + stateLoss}
	for _, item := range unavailable {
		losses = append(losses, prefix+item+" provenance")
	}
	requireComposedProjection(t, body, "pv", losses...)
}

func composedMetricsEnergyPeer(t *testing.T) {
	clock := &haClock{start: time.Now()}
	h := startComposedEnergyPeerFixture(t, "prometheus_semantic", clock)
	link, siblingLink := h.requireWire(0), h.sibling.requireWire(0)
	m := mountComposedMetricsWithClock(t, clock.Now)
	declared := configuredInstanceAssets(h.sidecars.hostInstances)
	power := func(peer, first, second string) []composedMetricsSample {
		var samples []composedMetricsSample
		for i, value := range []string{first, second} {
			samples = append(samples, composedMetricsSample{"resource.evse", fmt.Sprintf(h.wire.fixture.ResourceSlot, peer, i+1),
				"evse.ac.total_active_power", "evse.dimension.evse", "unit.watt", value})
		}
		return samples
	}
	primary := &composedMetricsInstance{ref: h.ref, samples: power(h.wire.name, "3711", "4857")}
	sibling := &composedMetricsInstance{ref: h.sibling.ref, samples: power(h.sibling.wire.name, "6217", "7441")}
	primaryAsset, siblingAsset := declared.of(primary.ref), declared.of(sibling.ref)
	if primaryAsset == "" || siblingAsset == "" || primaryAsset == siblingAsset {
		t.Fatalf("the peers need distinct declared assets: primary %q, sibling %q", primaryAsset, siblingAsset)
	}
	peers := []struct {
		host     *composedEnergyPeer
		instance *composedMetricsInstance
		watts    [2]int
	}{
		{h, primary, [2]int{3711, 4857}},
		{h.sibling, sibling, [2]int{6217, 7441}},
	}
	notifications := [2]func() error{<-link.refresh, <-siblingLink.refresh}
	await := func(fresh time.Time, survivorsOnly bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(h.ctx, rctlBound)
		defer cancel()
		active := peers
		if survivorsOnly {
			active = peers[1:]
		}
		awaitComposedMetricsCut(t, ctx, clock.Now, func(cut gatewayHostCut) []string {
			var pending []string
			owners := map[string]life.Ref{}
			for _, peer := range active {
				instance := peer.instance
				asset := declared.of(instance.ref)
				index := slices.IndexFunc(cut.published, func(publication metricPublication) bool {
					return publication.snapshot.AssetID == asset
				})
				if index < 0 {
					pending = append(pending, fmt.Sprintf("%s: no admitted asset in the cut", instance.ref.Instance))
					continue
				}
				ids := peer.host.powerResources(&cut.published[index].snapshot, peer.watts, fresh, cut.at)
				if instance.elements == nil {
					instance.elements = map[composedMetricsElement]string{}
				}
				for i, sample := range instance.samples {
					id := string(ids[i])
					if id == "" {
						pending = append(pending, fmt.Sprintf("%s: no acquired %s W for %s", instance.ref.Instance, sample.value, sample.slot))
						continue
					}
					if previous, shared := owners[id]; shared {
						t.Fatalf("power resource %q is shared by %s and %s", id, previous.Instance, instance.ref.Instance)
					}
					owners[id] = instance.ref
					key := composedMetricsElement{sample.kind, sample.slot}
					if previous := instance.elements[key]; previous != "" && previous != id {
						t.Fatalf("%s: %v changed resource from %q to %q", instance.ref.Instance, key, previous, id)
					}
					if status := composedMetricsObservationStatus(cut, asset, id, sample, fresh, true); status != "" {
						pending = append(pending, fmt.Sprintf("%s %s: %s", instance.ref.Instance, sample.slot, status))
						continue
					}
					instance.elements[key] = id
				}
			}
			return pending
		})
	}
	traffic := func() any {
		return [2][2]int32{
			{h.wire.connections.Load(), link.requests.Load()},
			{h.sibling.wire.connections.Load(), siblingLink.requests.Load()},
		}
	}
	// Hold installation time from wire delivery through both scrapes of the
	// acquired cut. Pairing, lifecycle operations and wire deadlines use real time.
	scrape := func(survivorsOnly bool) string {
		t.Helper()
		clock.hold(true)
		defer clock.hold(false)
		fresh := clock.Now()
		if !survivorsOnly {
			energyPeerRequire(t, notifications[0]())
		}
		energyPeerRequire(t, notifications[1]())
		await(fresh, survivorsOnly)
		return m.quiet(t, traffic, nil)
	}
	body := scrape(false)
	requireComposedMetrics(t, body, "evse", primary, sibling)
	siblingSeries := sibling.series(body)

	h.lifecycle(life.MethodStop)
	h.waitState(life.ObservedStopped)
	h.join(link)
	if h.sibling.wire.connections.Load() != 1 || h.sibling.requireWire(0) != siblingLink {
		t.Fatal("withdrawal replaced the surviving peer connection")
	}
	body = scrape(true)
	requireComposedMetrics(t, body, "evse", sibling)
	requireComposedSeries(t, body, sibling, siblingSeries)
}
