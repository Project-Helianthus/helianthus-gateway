package main

import (
	"cmp"
	"context"
	"flag"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestStorageProjectionPrefersTheSeparateBattery(t *testing.T) {
	inverter := metricPublication{snapshot: decodeRecordedCurrent(t, recordedFile(t, "m2m/pv.json")).Snapshot}
	battery := metricPublication{snapshot: decodeRecordedCurrent(t, recordedFile(t, "consumers/mcp_storage.json")).Snapshot}
	for _, tc := range []struct {
		published []metricPublication
		want      semreg.SnapshotID
	}{
		{[]metricPublication{inverter, battery}, battery.snapshot.SnapshotID},
		{[]metricPublication{battery, inverter}, battery.snapshot.SnapshotID},
		{[]metricPublication{inverter}, inverter.snapshot.SnapshotID},
	} {
		var got []semreg.SnapshotID
		for _, domain := range hostSemanticDomains(gatewayHostCut{published: tc.published}) {
			if domain.Name == "storage" && !domain.FactsOnly {
				got = append(got, domain.Projection.SnapshotID)
			}
		}
		if len(got) != 1 || got[0] != tc.want {
			t.Errorf("storage projection assets = %v, want [%s]", got, tc.want)
		}
	}
}

func TestBindFlagsPrometheusEVSEIsExplicitAndDisabledByDefault(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	if cfg.PrometheusEVSEEnabled {
		t.Fatal("EVSE Prometheus binding enabled by default")
	}
	fs := flag.NewFlagSet("gateway-test", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{"-semantic-prometheus-evse-enabled"}); err != nil || !cfg.PrometheusEVSEEnabled {
		t.Fatalf("explicit EVSE metrics configuration failed: enabled=%t err=%v", cfg.PrometheusEVSEEnabled, err)
	}
}

// siblingFact is one fact of a publisher and the labels of its series. The
// resource of a publisher is prefix and the name of the publisher. A fact
// without a dimension label has no series.
type siblingFact struct {
	prefix     string
	definition hostCutFact
	dimension  string
	unit       semreg.DefinitionID
	// tenths is the value that publisher a states.
	tenths int
}

// stated is the value in tenths that the publisher with this name states. No
// two publishers state the same value.
func (f siblingFact) stated(name string) int {
	return f.tenths + map[string]int{"a": 0, "b": 1, siblingReplacement: 2}[name]
}

const siblingReplacement = "replacement"

// siblingFamily is one pack with two publishers of the same facts.
type siblingFamily struct {
	name  string
	pack  int
	facts []siblingFact
	// battery is the publisher with the profile of the separate battery.
	battery string
	// items is the number of projection items of the pack.
	items int
}

func siblingFamilies() []siblingFamily {
	configured, allocated, power := hostCutCharger, hostCutCharger, hostCutCharger
	allocated.field, allocated.service, allocated.capability = "evse.limit.allocated_current", "evse.service.connector", "evse.capability.read.connector"
	allocated.dimension, allocated.kind = "evse.dimension.connector", "resource.connector"
	power.field = "evse.ac.total_active_power"

	energy, phase, standby := hostCutPV, hostCutPV, hostCutPV
	energy.field, energy.service, energy.capability = "pv.energy.generated", "pv.service.system", "pv.capability.read.system"
	energy.dimension, energy.kind, energy.class = "pv.dimension.system", "resource.pv_system", semreg.AnchorFunction
	phase.field, phase.service, phase.capability = "pv.ac.current", "pv.service.phase", "pv.capability.read.phase"
	phase.dimension, phase.kind = "pv.dimension.phase", "resource.phase"
	standby.field = "pv.status.operating"
	standby.value = semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: standby.field, Token: "standby", Known: true}}

	voltage, capacity := hostCutStorage, hostCutStorage
	voltage.field, capacity.field = "storage.pack.voltage", "storage.energy.nominal_capacity"
	storage := []siblingFact{
		{"resource:pack.", hostCutStorage, "pack", "unit.ratio", 5},
		{"resource:pack.", voltage, "pack", "unit.volt", 512},
		{"resource:pack.", capacity, "storage.dimension.pack", "unit.joule", 36000005},
	}
	return []siblingFamily{
		{name: "evse", pack: 3, items: 2, facts: []siblingFact{
			{"resource:evse.", configured, "evse", "unit.ampere", 325},
			{"resource:connector.", allocated, "connector", "unit.ampere", 165},
			{"resource:evse.", power, "evse.dimension.evse", "unit.watt", 72005},
		}},
		{name: "pv", pack: 1, items: len(hostPVItems), facts: []siblingFact{
			{"resource:inverter.", hostCutPV, "inverter", "unit.watt", 12005},
			{"resource:system.", energy, "system", "unit.joule", 46000005},
			{"resource:phase.", phase, "phase_l1", "unit.ampere", 15},
			// The target names the generating state alone.
			{"resource:inverter.", standby, "", "", 0},
		}},
		{name: "storage", pack: 2, items: 2, facts: storage},
		{name: "storage with a separate battery", pack: 2, items: 2, facts: storage, battery: "b"},
	}
}

// batch is the publication of one publisher: every fact of the family about
// its own resources, from one source.
func (f siblingFamily) batch(name string, battery bool) semreg.PublicationBatch {
	var batch semreg.PublicationBatch
	source, epoch := semreg.SourceID("source:"+f.name+"."+name), semreg.SourceEpochID("epoch:"+f.name+"."+name)
	stated := map[semreg.ResourceID]semreg.NativeBindingID{}
	for _, fact := range f.facts {
		resource := semreg.ResourceID(fact.prefix + name)
		if fact.dimension != "" {
			fact.definition.value = hostCutQuantity(strconv.Itoa(fact.stated(name)), -1, fact.unit)
		}
		one := hostCutBatch(hostCutDriver{runtimecontrol.DriverID(string(fact.definition.field) + "." + name), f.pack, resource, fact.definition})
		one.FactUpserts[0].SourceEpochID = &epoch
		one.FactUpserts[0].Origin.SourceID, one.FactUpserts[0].Origin.SourceEpochID = &source, &epoch
		if binding, ok := stated[resource]; ok {
			one.FactUpserts[0].BindingID, one.FactUpserts[0].Origin.BindingID = &binding, &binding
			batch.FactUpserts = append(batch.FactUpserts, one.FactUpserts...)
			continue
		}
		stated[resource] = one.BindingUpserts[0].BindingID
		if fact.definition.kind == "resource.phase" {
			slot, inverter := "L1", semreg.ResourceID("resource:inverter."+name)
			anchor := &one.ResourceUpserts[0].Anchor
			anchor.Class, anchor.Slot, anchor.Parent = semreg.AnchorComponent, &slot, &inverter
		}
		if batch.SourceUpserts == nil {
			batch.SourceUpserts = one.SourceUpserts
			if battery {
				batch.SourceUpserts[0].ProfileID = hostBatteryProfile
			}
		}
		batch.BindingUpserts = append(batch.BindingUpserts, one.BindingUpserts...)
		batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, one.IdentityLinkUpserts...)
		batch.ResourceUpserts = append(batch.ResourceUpserts, one.ResourceUpserts...)
		batch.RelationUpserts = append(batch.RelationUpserts, one.RelationUpserts...)
		batch.ServiceUpserts = append(batch.ServiceUpserts, one.ServiceUpserts...)
		batch.CapabilityUpserts = append(batch.CapabilityUpserts, one.CapabilityUpserts...)
		batch.FactUpserts = append(batch.FactUpserts, one.FactUpserts...)
	}
	slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return cmp.Compare(a.ResourceID, b.ResourceID) })
	return batch
}

// series are the complete samples of one publisher, in bytewise order. The
// evidence age is a time, so its sample has no value here.
func (f siblingFamily) series(name string) []string {
	var out []string
	for _, fact := range f.facts {
		if fact.dimension == "" {
			continue
		}
		connector := ""
		if fact.dimension == "connector" {
			connector = `connector="` + fact.prefix + name + `",`
		}
		head := `dimension="` + fact.dimension + `",fact="` + string(fact.definition.field) + `",`
		subject := `resource="` + fact.prefix + name + `",resource_kind="` + string(fact.definition.kind) + `"`
		key := connector + head + `pack="` + hostCutPacks[f.pack].ID + `",` + subject
		out = append(out,
			`helianthus_semantic_fact_state{availability="available",`+connector+head+`freshness="fresh",pack="`+hostCutPacks[f.pack].ID+`",promotion="promoted",qualification="qualified",quality="good",`+subject+`} 1`,
			`helianthus_semantic_open_conflicts{`+key+`} 0`,
			`helianthus_semantic_evidence_age{`+key+`,unit="seconds"}`,
			`helianthus_semantic_fact_value{`+key+`,unit="`+string(fact.unit)+`"} `+strconv.FormatFloat(float64(fact.stated(name))/10, 'f', -1, 64))
	}
	slices.Sort(out)
	return out
}

// siblingSeries are the per-fact samples of a scrape about the resources of
// one publisher, in the form of series.
func siblingSeries(body, name string) []string {
	var out []string
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "helianthus_semantic_") || !strings.Contains(line, "."+name+`"`) {
			continue
		}
		if strings.HasPrefix(line, "helianthus_semantic_evidence_age{") {
			line = line[:strings.LastIndexByte(line, ' ')]
		}
		out = append(out, line)
	}
	slices.Sort(out)
	return out
}

// Two publishers state the same facts of one pack. The series of one of them
// stay the same samples, with every label, unit and value, while the other
// publishes, stops, and starts again with other resources. The projection
// series of the domain stay single.
//
// Fields of the series identity, and the production mutation the case catches:
//   - name, fact, unit and value: a sibling rendered outside the schema of its
//     item, or a value taken from the other publication.
//   - dimension: the raw qualifier identifier for the publication without the
//     domain projection (evse, connector, inverter, system, phase, pack).
//   - connector: the label left out for that publication.
//   - resource and resource_kind: a series kept for a stopped publisher, or
//     the resource of one publisher on the series of the other.
//   - pack and the state labels: a fact rendered under another pack or state.
//   - the photovoltaic standby state: shown only while a sibling supplies the
//     projection.
//
// Both cut orders, both publication orders and a sibling that takes the
// projection by its battery profile are covered.
func TestScrapeKeepsASeriesWhenItsSiblingWithdraws(t *testing.T) {
	for _, family := range siblingFamilies() {
		for _, survivor := range []string{"a", "b"} {
			sibling := map[string]string{"a": "b", "b": "a"}[survivor]
			for _, order := range [][]string{{survivor, sibling}, {sibling, survivor}} {
				t.Run(family.name+"/"+survivor+" survives/"+order[0]+" first", func(t *testing.T) {
					checkSiblingWithdrawal(t, family, survivor, sibling, order)
				})
			}
		}
	}
}

func checkSiblingWithdrawal(t *testing.T, family siblingFamily, survivor, sibling string, order []string) {
	t.Helper()
	domain := hostPackDomain(hostCutPacks[family.pack])
	id := func(name string) runtimecontrol.DriverID { return runtimecontrol.DriverID(domain + "." + name) }
	reads := &atomic.Int64{}
	// states names the resources that a driver publishes.
	states := map[string]string{survivor: survivor, sibling: sibling}
	drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{}}
	for name := range states {
		drivers.silent[id(name)] = true
		drivers.methods[id(name)] = map[string]scriptedMethod{
			"publish": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
				reads.Add(1)
				return []byte(`{}`), publishHostCutBatch(ctx, session, family.batch(states[name], name == family.battery))
			},
		}
	}
	bindings := scriptedBindings(t, drivers, id("a"), id("b"))
	route, _ := startHostCutScrape(t, bindings)
	check := func(step string, present []string, absent ...string) {
		t.Helper()
		before := reads.Load()
		body := route()
		if after := reads.Load(); after != before {
			t.Errorf("%s: the scrape started %d driver reads", step, after-before)
		}
		for _, name := range present {
			if got, want := siblingSeries(body, name), family.series(name); !slices.Equal(got, want) {
				t.Errorf("%s: series of %s:\n%s\nwant:\n%s", step, name, strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		}
		for _, name := range absent {
			if got := siblingSeries(body, name); len(got) != 0 {
				t.Errorf("%s: %s keeps series:\n%s", step, name, strings.Join(got, "\n"))
			}
		}
		seen, items := map[string]bool{}, 0
		for _, line := range strings.Split(body, "\n") {
			key := prometheusSeriesKey(line)
			if key != "" && seen[key] {
				t.Errorf("%s: duplicate series %s", step, key)
			}
			seen[key] = true
			if strings.HasPrefix(line, `helianthus_semantic_projection_item{domain="`+domain+`"`) {
				items++
			}
		}
		if items != family.items {
			t.Errorf("%s: %d projection items, want %d", step, items, family.items)
		}
		if strings.Count(body, `helianthus_semantic_projection_available{domain="`+domain+`"} 1`+"\n") != 1 {
			t.Errorf("%s: the domain has no single availability", step)
		}
		if strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
			t.Errorf("%s: the scrape dropped input", step)
		}
	}

	hostCutPublish(t, bindings, id(order[0]))
	check("one publisher", order[:1], order[1])
	hostCutPublish(t, bindings, id(order[1]))
	check("two publishers", order)
	decideInstance(t, bindings, id(sibling), life.MethodStop, life.ObservedStopped)
	check("sibling stopped", []string{survivor}, sibling)
	states[sibling] = siblingReplacement
	decideInstance(t, bindings, id(sibling), life.MethodStart, life.ObservedRunning)
	hostCutPublish(t, bindings, id(sibling))
	check("sibling replaced", []string{survivor, siblingReplacement}, sibling)
}

// Two hosted batteries state the voltage of one shared resource, and one of the
// statements is stale. The scrape shows the value and age of the fresh one,
// whichever asset comes first in the cut. The state of the stale one has its own
// labels, so its series is there before and after the fresh asset stops.
//
// Production mutations caught: the stale state withheld while the fresh asset
// publishes, which makes the series appear when that asset stops; the first
// asset kept whatever it states, which hides the fresh value.
func TestScrapeStatesASharedFactFromOnePublication(t *testing.T) {
	for _, stale := range []string{"a", "b"} {
		t.Run(stale+" is stale", func(t *testing.T) {
			drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{}}
			var ids []runtimecontrol.DriverID
			for _, name := range []string{"a", "b"} {
				voltage := hostCutStorage
				voltage.field, voltage.value = "storage.pack.voltage", hostCutQuantity("52", 0, "unit.volt")
				if name == stale {
					voltage.value = hostCutQuantity("48", 0, "unit.volt")
				}
				id := runtimecontrol.DriverID("storage." + name)
				batch := hostCutBatch(hostCutDriver{id, 2, "resource:pack.shared", voltage})
				if name == stale {
					batch.FactUpserts[0].FreshnessPolicy.FreshForNS = "1"
				}
				ids = append(ids, id)
				drivers.silent[id] = true
				drivers.methods[id] = map[string]scriptedMethod{
					"publish": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
						return []byte(`{}`), publishHostCutBatch(ctx, session, batch)
					},
				}
			}
			bindings := scriptedBindings(t, drivers, ids...)
			for _, id := range ids {
				hostCutPublish(t, bindings, id)
			}
			if published := len(hostDomainsForStorage(t, bindings)); published != 2 {
				t.Fatalf("%d storage publications in the cut, want 2", published)
			}
			route, _ := startHostCutScrape(t, bindings)
			const head = `dimension="pack",fact="storage.pack.voltage",`
			const subject = `resource="resource:pack.shared",resource_kind="resource.battery_pack"`
			const key = head + `pack="helianthus.pack.storage",` + subject
			const age = `helianthus_semantic_evidence_age{` + key + `,unit="seconds"}`
			const noConflict = `helianthus_semantic_open_conflicts{` + key + `} 0`
			state := func(availability, freshness string) string {
				return `helianthus_semantic_fact_state{availability="` + availability + `",` + head + `freshness="` + freshness + `",pack="helianthus.pack.storage",promotion="promoted",qualification="qualified",quality="good",` + subject + `} 1`
			}
			check := func(step string, want ...string) {
				t.Helper()
				if got := siblingSeries(route(), "shared"); !slices.Equal(got, want) {
					t.Fatalf("%s: series of the shared resource:\n%s\nwant:\n%s", step, strings.Join(got, "\n"), strings.Join(want, "\n"))
				}
			}
			check("both publish", age, state("available", "fresh"), state("degraded", "stale"), `helianthus_semantic_fact_value{`+key+`,unit="unit.volt"} 52`, noConflict)
			fresh := map[string]runtimecontrol.DriverID{"a": ids[1], "b": ids[0]}[stale]
			decideInstance(t, bindings, fresh, life.MethodStop, life.ObservedStopped)
			check("fresh one stopped", age, state("degraded", "stale"), noConflict)
		})
	}
}

// Two publications state the operating state of one inverter, and one of them has
// an open conflict. The target names the generating state alone, so the fact of
// the conflicted one is selected only when a candidate states it. In both cases
// the domains of the host cut render the conflict, in either order. The healthy
// publication keeps its state and evidence age, and after the withdrawal its
// conflict count is 0 again.
//
// Production mutations caught: the conflict lost with a standby candidate that is
// presented; the conflict lost with the withheld item. Each leaves the 0 of the
// healthy publication on the scrape. A third is the age of the healthy publication
// dropped because the conflicted one has none.
func TestHostCutStatesTheConflictOfAnUnnamedOperatingState(t *testing.T) {
	const fact, resource = semreg.DefinitionID("pv.status.operating"), "resource:inverter.shared"
	now := time.Unix(101, 0)
	publication := func(id semreg.SnapshotID, tokens ...string) metricPublication {
		text := resource
		key := semreg.FactKey{PackID: semreg.DefinitionID(hostPVPack.ID), PackVersion: semreg.SemanticVersion(hostPVPack.Version), FactID: fact,
			Dimensions: []semreg.Dimension{{ID: "pv.dimension.inverter", Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}}}
		envelope := semreg.FactEnvelope{Key: key}
		evaluation := semreg.EvaluationView{SnapshotID: id, EvaluationDigest: semreg.Digest("sha256:" + strings.Repeat("0", 64))}
		var stated []semreg.CandidateID
		for index, token := range tokens {
			candidate := semreg.FactCandidate{CandidateID: semreg.CandidateID("candidate:" + token), Key: key,
				Value:   &semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: fact, Token: token, Known: true}},
				Quality: semreg.Quality{Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted, Validity: semreg.ValidityGood},
				Times:   semreg.Times{ReceivedAt: semreg.TimePoint{UnixNanoseconds: "100000000000", ClockID: "clock.utc"}}}
			// The last candidate alone is fresh, so the policy selects it.
			freshness := semreg.FreshnessStale
			if index == len(tokens)-1 {
				freshness = semreg.FreshnessFresh
			}
			envelope.Candidates, stated = append(envelope.Candidates, candidate), append(stated, candidate.CandidateID)
			evaluation.Facts = append(evaluation.Facts, semreg.EvaluatedFact{CandidateID: candidate.CandidateID, Freshness: freshness, EffectiveAvailability: semreg.AvailabilityAvailable})
		}
		if len(tokens) > 1 {
			envelope.Conflicts = []semreg.Conflict{{ConflictID: "conflict:operating", Kind: semreg.ConflictValue, Candidates: stated, State: semreg.ConflictOpen}}
		}
		return metricPublication{evaluation: evaluation, snapshot: semreg.Snapshot{SnapshotID: id, Facts: []semreg.FactEnvelope{envelope},
			Resources: []semreg.Resource{{ResourceID: resource, Kind: "resource.inverter", State: semreg.ResourceCurrent, Revision: "1"}}}}
	}
	const key = `dimension="inverter",fact="pv.status.operating",pack="helianthus.pack.pv",resource="resource:inverter.shared",resource_kind="resource.inverter"`
	const state = `helianthus_semantic_fact_state{availability="available",dimension="inverter",fact="pv.status.operating",freshness="fresh",pack="helianthus.pack.pv",promotion="promoted",qualification="qualified",quality="good",resource="resource:inverter.shared",resource_kind="resource.inverter"} 1`
	const conflict = `helianthus_semantic_open_conflicts{` + key + `} 1`
	alone := []string{`helianthus_semantic_evidence_age{` + key + `,unit="seconds"} 1`, state, `helianthus_semantic_open_conflicts{` + key + `} 0`}
	healthy := publication("snapshot:healthy", "generating")
	for _, tokens := range [][]string{{"generating", "standby"}, {"idle", "standby"}} {
		conflicted := publication("snapshot:conflicted", tokens...)
		for _, step := range []struct {
			name      string
			published []metricPublication
			want      []string
		}{
			{"healthy first", []metricPublication{healthy, conflicted}, []string{alone[0], state, conflict, "helianthus_semantic_render_overflow 1"}},
			{"conflicted first", []metricPublication{conflicted, healthy}, []string{alone[0], state, conflict, "helianthus_semantic_render_overflow 1"}},
			{"conflicted withdrawn", []metricPublication{healthy}, alone},
			{"healthy withdrawn", []metricPublication{conflicted}, []string{conflict}},
		} {
			t.Run(strings.Join(tokens, " and ")+"/"+step.name, func(t *testing.T) {
				var got []string
				for _, line := range strings.Split(ebusgateway.RenderSemanticPrometheus(hostSemanticDomains(gatewayHostCut{published: step.published}), now), "\n") {
					if line != "" && !strings.HasPrefix(line, "#") && !strings.HasPrefix(line, "helianthus_semantic_projection_") {
						got = append(got, line)
					}
				}
				slices.Sort(got)
				if !slices.Equal(got, step.want) {
					t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(step.want, "\n"))
				}
			})
		}
	}
}

// Two hosted inverters publish the current of one shared phase resource. One
// anchors it in the slot L1, for which the target has a label. The other uses the
// slot phase-a, which SemReg admits and for which the target has none, and has an
// open conflict about the fact. Both publications pass the host's own validation.
// The scrape withholds the value and counts the conflict under the labels of the
// first one, whichever asset comes first in the cut, until the conflicted asset
// stops. A conflict about another phase resource changes nothing.
//
// Production mutations caught: the conflict dropped because its publication has no
// label for the slot, which exports the value beside a count of 0; a label made up
// for that slot; the conflict kept after its publication stopped; the conflict
// applied to every phase.
func TestScrapeCountsTheConflictOfAPhaseSlotWithoutALabel(t *testing.T) {
	phase := hostCutPV
	phase.field, phase.service, phase.capability = "pv.ac.current", "pv.service.phase", "pv.capability.read.phase"
	phase.dimension, phase.kind = "pv.dimension.phase", "resource.phase"
	batch := func(name, slot string, resource semreg.ResourceID, amperes ...string) semreg.PublicationBatch {
		id, inverter := runtimecontrol.DriverID("pv."+name), semreg.ResourceID("resource:inverter."+name)
		phase.value = hostCutQuantity(amperes[0], 0, "unit.ampere")
		out := hostCutBatch(hostCutDriver{id, 1, resource, phase})
		anchor := &out.ResourceUpserts[0].Anchor
		anchor.Class, anchor.Slot, anchor.Parent = semreg.AnchorComponent, &slot, &inverter
		out.ResourceUpserts = append(hostCutBatch(hostCutDriver{id, 1, inverter, hostCutPV}).ResourceUpserts, out.ResourceUpserts...)
		for _, other := range amperes[1:] {
			candidate, value := out.FactUpserts[0], hostCutQuantity(other, 0, "unit.ampere")
			candidate.CandidateID, candidate.Value = candidate.CandidateID+semreg.CandidateID("."+other), &value
			out.FactUpserts = append(out.FactUpserts, candidate)
		}
		return out
	}
	const head = `dimension="phase_l1",fact="pv.ac.current",`
	const subject = `resource="resource:phase.shared",resource_kind="resource.phase"`
	const key = head + `pack="helianthus.pack.pv",` + subject
	const age = `helianthus_semantic_evidence_age{` + key + `,unit="seconds"}`
	const state = `helianthus_semantic_fact_state{availability="available",` + head + `freshness="fresh",pack="helianthus.pack.pv",promotion="promoted",qualification="qualified",quality="good",` + subject + `} 1`
	const conflict = `helianthus_semantic_open_conflicts{` + key + `} `
	alone := []string{age, state, `helianthus_semantic_fact_value{` + key + `,unit="unit.ampere"} 7`, conflict + "0"}
	for _, tc := range []struct {
		name     string
		resource semreg.ResourceID
		want     []string
	}{
		{"same phase", "resource:phase.shared", []string{age, state, conflict + "1"}},
		{"another phase", "resource:phase.other", alone},
	} {
		for _, healthy := range []string{"a", "b"} {
			t.Run(tc.name+"/"+healthy+" is healthy", func(t *testing.T) {
				conflicted := map[string]string{"a": "b", "b": "a"}[healthy]
				batches := map[string]semreg.PublicationBatch{
					healthy:    batch(healthy, "L1", "resource:phase.shared", "7"),
					conflicted: batch(conflicted, "phase-a", tc.resource, "8", "9"),
				}
				drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{}}
				ids := []runtimecontrol.DriverID{"pv.a", "pv.b"}
				for name, stated := range batches {
					id := runtimecontrol.DriverID("pv." + name)
					drivers.silent[id] = true
					drivers.methods[id] = map[string]scriptedMethod{
						"publish": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
							return []byte(`{}`), publishHostCutBatch(ctx, session, stated)
						},
					}
				}
				bindings := scriptedBindings(t, drivers, ids...)
				for _, id := range ids {
					hostCutPublish(t, bindings, id)
				}
				open := 0
				for _, domain := range hostDomainsForTest(t, bindings.hostTree()) {
					if err := domain.Snapshot.Validate(); domain.Name == "pv" && err != nil {
						t.Fatal(err)
					}
					for _, fact := range domain.Snapshot.Facts {
						open += len(fact.Conflicts)
					}
				}
				if open != 1 {
					t.Fatalf("%d open conflicts in the cut, want 1", open)
				}
				route, _ := startHostCutScrape(t, bindings)
				check := func(step string, want []string) {
					t.Helper()
					body := route()
					if got := siblingSeries(body, "shared"); !slices.Equal(got, want) {
						t.Fatalf("%s: series of the shared phase:\n%s\nwant:\n%s", step, strings.Join(got, "\n"), strings.Join(want, "\n"))
					}
					if strings.Contains(body, "phase-a") || strings.Contains(body, "\nhelianthus_semantic_render_overflow ") {
						t.Fatalf("%s: a label of the other slot or omitted input:\n%s", step, body)
					}
				}
				check("both publish", tc.want)
				decideInstance(t, bindings, runtimecontrol.DriverID("pv."+conflicted), life.MethodStop, life.ObservedStopped)
				check("conflicted one stopped", alone)
			})
		}
	}
}

func hostDomainsForStorage(t *testing.T, bindings *managedSidecarBindings) []ebusgateway.SemanticMetricsDomain {
	t.Helper()
	return slices.DeleteFunc(hostDomainsForTest(t, bindings.hostTree()), func(domain ebusgateway.SemanticMetricsDomain) bool {
		return domain.Name != "storage" || !domain.Available
	})
}
