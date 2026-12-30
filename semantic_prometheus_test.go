package ebusgateway

import (
	"bytes"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

func TestSemanticPrometheusRendersOnlyFreshQualifiedNumericFacts(t *testing.T) {
	domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	if !strings.Contains(metrics, `helianthus_semantic_fact_value{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter",unit="unit.watt"} 42`) {
		t.Fatalf("missing accepted value:\n%s", metrics)
	}
	if strings.Contains(metrics, "asset:") {
		t.Fatalf("forbidden asset identifier leaked:\n%s", metrics)
	}
	for _, line := range strings.Split(metrics, "\n") {
		if strings.HasPrefix(line, "helianthus_semantic_fact_") || strings.HasPrefix(line, "helianthus_semantic_evidence_age{") || strings.HasPrefix(line, "helianthus_semantic_open_conflicts{") {
			if strings.Contains(line, "domain=") || strings.Contains(line, "fact_id=") {
				t.Fatalf("per-fact series kept a domain or fact_id label:\n%s", line)
			}
		}
	}
	if !strings.Contains(metrics, `helianthus_semantic_projection_available{domain="pv"} 1`) {
		t.Fatalf("projection family lost its domain label:\n%s", metrics)
	}
	if !strings.Contains(metrics, `helianthus_semantic_evidence_age{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter",unit="seconds"} 1`) {
		t.Fatalf("missing evidence age:\n%s", metrics)
	}
}

func TestSemanticPrometheusWithholdsStaleAndConflictedValues(t *testing.T) {
	for _, tc := range []struct {
		name      string
		freshness semreg.Freshness
		conflicts int
	}{{"stale", semreg.FreshnessStale, 0}, {"conflict", semreg.FreshnessFresh, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{semanticMetricsFixture("storage", true, tc.freshness, semreg.AvailabilityAvailable, semreg.ValidityGood, tc.conflicts)}, time.Unix(101, 0))
			metrics := out.String()
			if strings.Contains(metrics, "\nhelianthus_semantic_fact_value{") {
				t.Fatalf("unsafe value leakage:\n%s", metrics)
			}
			if !strings.Contains(metrics, "helianthus_semantic_fact_state") || !strings.Contains(metrics, "helianthus_semantic_open_conflicts") {
				t.Fatalf("missing truthful state:\n%s", metrics)
			}
		})
	}
}

func TestSemanticPrometheusRejectsIncoherentTuple(t *testing.T) {
	domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	domain.Projection.SnapshotID = "snapshot:other"
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	if strings.Contains(out.String(), "\nhelianthus_semantic_fact_value{") || !strings.Contains(out.String(), `helianthus_semantic_projection_available{domain="pv"} 0`) || !strings.Contains(out.String(), "helianthus_semantic_render_overflow 1") {
		t.Fatalf("incoherent tuple was rendered:\n%s", out.String())
	}
}

func TestSemanticPrometheusRejectsUnknownPVProjectionItems(t *testing.T) {
	domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	for _, suffix := range []string{"attacker-unique-suffix-a", "attacker-unique-suffix-b", "attacker-unique-suffix-c"} {
		domain.Projection.Dispositions = append(domain.Projection.Dispositions, projection.ProjectionDisposition{
			ItemID:     semreg.DefinitionID("projection.gateway.pv.inverter." + suffix),
			Outcome:    projection.ProjectionExact,
			SourceKeys: domain.Projection.Dispositions[0].SourceKeys,
		})
	}
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	if strings.Contains(metrics, "attacker-unique-suffix") {
		t.Fatalf("unbounded PV item label leaked:\n%s", metrics)
	}
	if !strings.Contains(metrics, "helianthus_semantic_render_overflow 3") {
		t.Fatalf("rejected item was not counted:\n%s", metrics)
	}
}

func TestSemanticPrometheusRejectsInvalidStateLabels(t *testing.T) {
	domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	domain.Evaluation.Facts[0].Freshness = semreg.Freshness("asset:private")
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	if strings.Contains(metrics, "asset:private") || strings.Contains(metrics, "\nhelianthus_semantic_fact_state{") {
		t.Fatalf("invalid semantic state leaked:\n%s", metrics)
	}
	if !strings.Contains(metrics, "helianthus_semantic_render_overflow 1") {
		t.Fatalf("invalid state was not counted:\n%s", metrics)
	}
}

func TestSemanticFactKeyRejectsInvalidKeys(t *testing.T) {
	invalid := semreg.FactKey{PackID: "not a definition id"}
	if key, ok := semanticFactKey(invalid); ok || key != "" {
		t.Fatalf("invalid fact key was canonicalized: %q, %t", key, ok)
	}
}

func TestSemanticPrometheusRejectsDimensionlessFacts(t *testing.T) {
	for _, domainName := range []string{"pv", "storage"} {
		t.Run(domainName, func(t *testing.T) {
			domain := semanticMetricsFixture(domainName, true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
			key := domain.Snapshot.Facts[0].Key
			key.Dimensions = nil
			domain.Snapshot.Facts[0].Key = key
			domain.Snapshot.Facts[0].Candidates[0].Key = key
			domain.Projection.Dispositions[0].SourceKeys[0] = key
			var out bytes.Buffer
			writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
			metrics := out.String()
			if strings.Contains(metrics, `dimension=""`) || strings.Contains(metrics, "\nhelianthus_semantic_fact_state{") || strings.Contains(metrics, "\nhelianthus_semantic_fact_value{") {
				t.Fatalf("dimensionless fact leaked:\n%s", metrics)
			}
			if !strings.Contains(metrics, "helianthus_semantic_render_overflow 1") {
				t.Fatalf("dimensionless fact was not counted:\n%s", metrics)
			}
		})
	}
}

func TestSemanticPrometheusRejectsCrossSchemaValues(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*SemanticMetricsDomain)
	}{
		{"boolean-power", func(domain *SemanticMetricsDomain) {
			value := true
			domain.Snapshot.Facts[0].Candidates[0].Value = &semreg.Value{Kind: semreg.ValueBoolean, Boolean: &value}
		}},
		{"wrong-unit", func(domain *SemanticMetricsDomain) {
			domain.Snapshot.Facts[0].Candidates[0].Value.Quantity.Unit = "unit.volt"
		}},
		{"future-pack", func(domain *SemanticMetricsDomain) {
			key := domain.Snapshot.Facts[0].Key
			key.PackVersion = "2.0.0"
			domain.Snapshot.Facts[0].Key = key
			domain.Snapshot.Facts[0].Candidates[0].Key = key
			domain.Projection.Dispositions[0].SourceKeys[0] = key
		}},
		{"fact-item-mismatch", func(domain *SemanticMetricsDomain) {
			key := domain.Snapshot.Facts[0].Key
			key.FactID = "pv.ac.frequency"
			domain.Snapshot.Facts[0].Key = key
			domain.Snapshot.Facts[0].Candidates[0].Key = key
			domain.Projection.Dispositions[0].SourceKeys[0] = key
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
			tc.mutate(&domain)
			var out bytes.Buffer
			writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
			metrics := out.String()
			if strings.Contains(metrics, "\nhelianthus_semantic_fact_state{") || strings.Contains(metrics, "\nhelianthus_semantic_fact_value{") || strings.Contains(metrics, "unit=\"boolean\"") {
				t.Fatalf("cross-schema input leaked:\n%s", metrics)
			}
			if !strings.Contains(metrics, "helianthus_semantic_render_overflow 1") {
				t.Fatalf("cross-schema input was not counted:\n%s", metrics)
			}
		})
	}
}

func TestSemanticPrometheusEVSEExportsBoundedConfiguredAndConnectorFacts(t *testing.T) {
	domain := semanticMetricsFixture("evse", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	domain.Snapshot.Resources = []semreg.Resource{
		semanticResourceFixture("resource:evse.synthetic", "resource.evse", ""),
		semanticResourceFixture("resource:connector.a", "resource.connector", ""),
		semanticResourceFixture("resource:connector.b", "resource.connector", ""),
	}
	addEVSEAllocatedFixture(&domain, "resource:connector.a", "candidate:allocated-a")
	addEVSEAllocatedFixture(&domain, "resource:connector.b", "candidate:allocated-b")
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	for _, want := range []string{
		`fact="evse.limit.configured_current"`,
		`resource="resource:evse.synthetic"`,
		`connector="resource:connector.a"`,
		`connector="resource:connector.b"`,
		`fact="evse.limit.allocated_current"`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("missing EVSE metric %q:\n%s", want, metrics)
		}
	}
	if strings.Contains(metrics, "connector_1") || strings.Contains(metrics, "connector_2") || strings.Contains(metrics, "asset:") {
		t.Fatalf("EVSE ordinal or asset leaked through labels:\n%s", metrics)
	}
}

func TestSemanticPrometheusEVSEWithheldAllocationDoesNotSuppressConfiguredCurrent(t *testing.T) {
	domain := semanticMetricsFixture("evse", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	reason := semreg.DefinitionID("withheld_provisional_missing")
	domain.Projection.Dispositions = append(domain.Projection.Dispositions, projection.ProjectionDisposition{ItemID: "evse.limit.allocated_current", Outcome: projection.ProjectionWithheld, Reason: &reason, Loss: []projection.LossDetail{{Kind: projection.LossPolicy}}})
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	if !strings.Contains(metrics, `helianthus_semantic_fact_value{dimension="evse",fact="evse.limit.configured_current",pack="helianthus.pack.evse",resource="resource:evse.synthetic",resource_kind="resource.evse",unit="unit.ampere"} 42`) || !strings.Contains(metrics, `item="evse.limit.allocated_current",loss_kind="policy"`) {
		t.Fatalf("withheld allocation changed configured current:\n%s", metrics)
	}
}

func TestSemanticPrometheusEVSERejectsHostileSchemaAndConnectorOverflow(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*SemanticMetricsDomain)
	}{
		{"future-pack", func(domain *SemanticMetricsDomain) {
			key := domain.Snapshot.Facts[0].Key
			key.PackVersion = "2.0.0"
			domain.Snapshot.Facts[0].Key, domain.Snapshot.Facts[0].Candidates[0].Key, domain.Projection.Dispositions[0].SourceKeys[0] = key, key, key
		}},
		{"wrong-dimension", func(domain *SemanticMetricsDomain) {
			key := domain.Snapshot.Facts[0].Key
			key.Dimensions[0].ID = "evse.dimension.connector"
			domain.Snapshot.Facts[0].Key, domain.Snapshot.Facts[0].Candidates[0].Key, domain.Projection.Dispositions[0].SourceKeys[0] = key, key, key
		}},
		{"wrong-unit", func(domain *SemanticMetricsDomain) {
			domain.Snapshot.Facts[0].Candidates[0].Value.Quantity.Unit = "unit.volt"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain := semanticMetricsFixture("evse", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
			tc.mutate(&domain)
			var out bytes.Buffer
			writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
			metrics := out.String()
			if strings.Contains(metrics, "\nhelianthus_semantic_fact_state{") || strings.Contains(metrics, "\nhelianthus_semantic_fact_value{") || !strings.Contains(metrics, "helianthus_semantic_render_overflow 1") {
				t.Fatalf("hostile EVSE input was rendered:\n%s", metrics)
			}
		})
	}
	domain := semanticMetricsFixture("evse", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture("resource:evse.synthetic", "resource.evse", "")}
	addEVSEAllocatedFixture(&domain, "resource:connector.absent", "candidate:allocated-absent")
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	if strings.Contains(metrics, "resource:connector.absent") || !strings.Contains(metrics, "helianthus_semantic_render_overflow") {
		t.Fatalf("absent connector was exported:\n%s", metrics)
	}
}

func TestSemanticPrometheusEVSEConnectorSlotsIgnoreUnrenderableCandidates(t *testing.T) {
	domain := semanticMetricsFixture("evse", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture("resource:connector.promoted", "resource.connector", "")}
	addEVSEAllocatedFixture(&domain, "resource:connector.absent", "candidate:rejected")
	addEVSEAllocatedFixture(&domain, "resource:connector.promoted", "candidate:promoted")
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	if !strings.Contains(metrics, `helianthus_semantic_fact_value{connector="resource:connector.promoted",dimension="connector",fact="evse.limit.allocated_current",pack="helianthus.pack.evse",resource="resource:connector.promoted",resource_kind="resource.connector",unit="unit.ampere"} 16`) {
		t.Fatalf("renderable connector was dropped:\n%s", metrics)
	}
	if strings.Contains(metrics, "resource:connector.absent") {
		t.Fatalf("absent connector was exported:\n%s", metrics)
	}
}

func semanticMetricsFixture(domain string, available bool, freshness semreg.Freshness, availability semreg.Availability, validity semreg.Validity, conflicts int) SemanticMetricsDomain {
	dimensionID, dimensionValue, factID := semreg.DefinitionID("pv.dimension.inverter"), "resource:inverter.synthetic", semreg.DefinitionID("pv.ac.aggregate_active_power")
	unit := semreg.DefinitionID("unit.watt")
	if domain == "storage" {
		dimensionID, dimensionValue, factID, unit = "storage.dimension.pack", "resource:pack.synthetic", "storage.pack.voltage", "unit.volt"
	}
	if domain == "evse" {
		dimensionID, dimensionValue, factID, unit = "evse.dimension.evse", "resource:evse.synthetic", "evse.limit.configured_current", "unit.ampere"
	}
	version := semreg.SemanticVersion("1.0.0")
	if domain == "storage" {
		version = "1.1.0"
	}
	key := semreg.FactKey{PackID: "helianthus.pack." + semreg.DefinitionID(domain), PackVersion: version, FactID: factID, Dimensions: []semreg.Dimension{{ID: dimensionID, Value: semreg.Value{Kind: semreg.ValueText, Text: &dimensionValue}}}}
	value := semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: "42"}, Unit: unit}}
	candidate := semreg.FactCandidate{CandidateID: "candidate:test", Key: key, Value: &value, Quality: semreg.Quality{Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted, Validity: validity}, Times: semreg.Times{ReceivedAt: semreg.TimePoint{UnixNanoseconds: "100000000000", ClockID: "clock.utc"}}}
	envelope := semreg.FactEnvelope{Key: key, Candidates: []semreg.FactCandidate{candidate}}
	for i := 0; i < conflicts; i++ {
		envelope.Conflicts = append(envelope.Conflicts, semreg.Conflict{ConflictID: "conflict:test", Kind: semreg.ConflictValue, Candidates: []semreg.CandidateID{candidate.CandidateID}, State: semreg.ConflictOpen})
	}
	snapshot := semreg.Snapshot{SnapshotID: "snapshot:test", Facts: []semreg.FactEnvelope{envelope}}
	if domain == "pv" {
		// The PV fixture is graphed: its dimension value is the identifier of
		// the fact's subject resource.
		snapshot.Resources = []semreg.Resource{semanticResourceFixture(semreg.ResourceID(dimensionValue), "resource.inverter", "")}
	}
	if domain == "storage" {
		// So is the storage fixture: its pack value names a battery pack.
		snapshot.Resources = []semreg.Resource{semanticResourceFixture(semreg.ResourceID(dimensionValue), "resource.battery_pack", "")}
	}
	evaluation := semreg.EvaluationView{SnapshotID: snapshot.SnapshotID, Facts: []semreg.EvaluatedFact{{CandidateID: candidate.CandidateID, Freshness: freshness, EffectiveAvailability: availability}}, EvaluationDigest: semreg.Digest("sha256:" + strings.Repeat("0", 64))}
	item := semreg.DefinitionID("storage.pack.voltage")
	if domain == "pv" {
		item = "projection.gateway.pv.inverter.ac.power.active"
	}
	if domain == "evse" {
		item = "evse.limit.configured_current"
	}
	report := projection.ProjectionReport{SnapshotID: snapshot.SnapshotID, Dispositions: []projection.ProjectionDisposition{{ItemID: item, Outcome: projection.ProjectionExact, SourceKeys: []semreg.FactKey{key}}}}
	return SemanticMetricsDomain{Name: domain, Snapshot: snapshot, Evaluation: evaluation, Projection: report, Available: available}
}

// semanticResourceFixture is one current resource; a phase carries its slot.
func semanticResourceFixture(id semreg.ResourceID, kind semreg.DefinitionID, slot string) semreg.Resource {
	resource := semreg.Resource{ResourceID: id, Kind: kind, Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot}, State: semreg.ResourceCurrent, Revision: "1"}
	if slot != "" {
		resource.Anchor.Class, resource.Anchor.Basis, resource.Anchor.Slot = semreg.AnchorComponent, semreg.AnchorNativeSlot, &slot
	}
	return resource
}

// semanticPVFixtureAs rekeys the PV fixture's one fact as fact, dimension and
// value under item.
func semanticPVFixtureAs(domain *SemanticMetricsDomain, item, fact, dimension, value string, unit semreg.DefinitionID) {
	key := domain.Snapshot.Facts[0].Key
	key.FactID, key.Dimensions = semreg.DefinitionID(fact), []semreg.Dimension{{ID: semreg.DefinitionID(dimension), Value: semreg.Value{Kind: semreg.ValueText, Text: &value}}}
	domain.Snapshot.Facts[0].Key = key
	domain.Snapshot.Facts[0].Candidates[0].Key = key
	domain.Snapshot.Facts[0].Candidates[0].Value.Quantity.Unit = unit
	domain.Projection.Dispositions[0].ItemID = semreg.DefinitionID(item)
	domain.Projection.Dispositions[0].SourceKeys[0] = key
}

// TestSemanticPrometheusPVLabelsFollowResourceKindAndSlot: in a graphed
// snapshot the dimension label is derived from the subject resource's kind
// and, for a phase, its slot, and the identifier never leaves the renderer. A
// value naming no current resource, or one of another kind, renders no fact,
// and role text is not read in a graphed snapshot. A snapshot without
// resources keeps today's reading of its publisher's role text.
func TestSemanticPrometheusPVLabelsFollowResourceKindAndSlot(t *testing.T) {
	type rendered struct {
		label string
		ok    bool
	}
	for _, tc := range []struct {
		name, item, fact, dimension, value string
		unit                               semreg.DefinitionID
		resources                          []semreg.Resource
		want                               rendered
	}{
		{"inverter", "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "resource:test-inverter", "unit.watt", []semreg.Resource{semanticResourceFixture("resource:test-inverter", "resource.inverter", "")}, rendered{"inverter", true}},
		{"system", "projection.gateway.pv.inverter.ac.energy_lifetime", "pv.energy.generated", "pv.dimension.system", "resource:test-system", "unit.joule", []semreg.Resource{semanticResourceFixture("resource:test-system", "resource.pv_system", "")}, rendered{"system", true}},
		{"phase slot", "projection.gateway.pv.inverter.ac.current.phase_b", "pv.ac.current", "pv.dimension.phase", "resource:test-phase", "unit.ampere", []semreg.Resource{semanticResourceFixture("resource:test-phase", "resource.phase", "L2")}, rendered{"phase_l2", true}},
		{"phase of another slot", "projection.gateway.pv.inverter.ac.current.phase_b", "pv.ac.current", "pv.dimension.phase", "resource:test-phase", "unit.ampere", []semreg.Resource{semanticResourceFixture("resource:test-phase", "resource.phase", "L3")}, rendered{}},
		{"names no resource", "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "resource:test-missing", "unit.watt", []semreg.Resource{semanticResourceFixture("resource:test-inverter", "resource.inverter", "")}, rendered{}},
		{"resource of another kind", "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "resource:test-input", "unit.watt", []semreg.Resource{semanticResourceFixture("resource:test-input", "resource.dc_input", "1")}, rendered{}},
		{"ungraphed literal text", "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "inverter", "unit.watt", nil, rendered{"inverter", true}},
		{"ungraphed role text", "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "inverter:subject.private", "unit.watt", nil, rendered{"inverter", true}},
		{"ungraphed published subject", "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "system:subject.private", "unit.watt", nil, rendered{"inverter", true}},
		{"graphed role text", "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "inverter:asset:private", "unit.watt", []semreg.Resource{semanticResourceFixture("resource:test-inverter", "resource.inverter", "")}, rendered{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
			semanticPVFixtureAs(&domain, tc.item, tc.fact, tc.dimension, tc.value, tc.unit)
			domain.Snapshot.Resources = tc.resources
			var out bytes.Buffer
			writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
			metrics := out.String()
			if len(tc.resources) > 0 && strings.Contains(metrics, "asset:") {
				t.Fatalf("an asset identifier leaked into a label:\n%s", metrics)
			}
			if !tc.want.ok && strings.Contains(metrics, tc.value) {
				t.Fatalf("an unresolved subject was labeled:\n%s", metrics)
			}
			kind := ""
			resource := ""
			if tc.want.ok {
				resource = `,resource="` + tc.value + `"`
				if len(tc.resources) > 0 {
					kind = string(tc.resources[0].Kind)
				} else {
					kind = semanticUngraphedKind(tc.want.label)
					if tc.want.label == "phase_l1" || tc.want.label == "phase_l2" || tc.want.label == "phase_l3" {
						kind = "resource.phase"
					}
				}
			}
			tail := ""
			if tc.want.ok {
				tail = resource + `,resource_kind="` + kind + `"`
			}
			want := `helianthus_semantic_fact_value{dimension="` + tc.want.label + `",fact="` + tc.fact + `",pack="helianthus.pack.pv"` + tail + `,unit="` + string(tc.unit) + `"} 42`
			if tc.want.ok != strings.Contains(metrics, want) {
				t.Fatalf("rendered=%v, want %v (%s):\n%s", !tc.want.ok, tc.want.ok, want, metrics)
			}
			if !tc.want.ok && (strings.Contains(metrics, "\nhelianthus_semantic_fact_value{") || !strings.Contains(metrics, "helianthus_semantic_render_overflow 1")) {
				t.Fatalf("an unresolved subject was rendered or not counted:\n%s", metrics)
			}
		})
	}
	t.Run("withdrawn resource", func(t *testing.T) {
		domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		domain.Snapshot.Resources[0].State = semreg.ResourceWithdrawn
		var out bytes.Buffer
		writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
		if strings.Contains(out.String(), "helianthus_semantic_fact_value{") {
			t.Fatalf("a fact about a withdrawn resource was rendered:\n%s", out.String())
		}
	})
}

// TestSemanticPrometheusStorageLabelFollowsResourceKind: the storage pack
// label is taken from the subject resource's kind, never from the pack value,
// which is an identifier. A pack value naming a current battery pack renders
// the label "pack"; one naming no resource, a resource of another kind or a
// withdrawn pack renders no fact, and so does a pack value in a snapshot
// without resources. No identifier reaches a label.
func TestSemanticPrometheusStorageLabelFollowsResourceKind(t *testing.T) {
	const value = `helianthus_semantic_fact_value{dimension="pack",fact="storage.pack.voltage",pack="helianthus.pack.storage",resource="resource:pack.synthetic",resource_kind="resource.battery_pack",unit="unit.volt"} 42`
	pack := semanticResourceFixture("resource:pack.synthetic", "resource.battery_pack", "")
	withdrawn := pack
	withdrawn.State = semreg.ResourceWithdrawn
	for _, tc := range []struct {
		name      string
		resources []semreg.Resource
		rendered  bool
	}{
		{"battery pack", []semreg.Resource{pack}, true},
		{"names no resource", []semreg.Resource{semanticResourceFixture("resource:other", "resource.battery_pack", "")}, false},
		{"resource of another kind", []semreg.Resource{semanticResourceFixture("resource:pack.synthetic", "resource.inverter", "")}, false},
		{"withdrawn pack", []semreg.Resource{withdrawn}, false},
		{"asset-valued text without resources", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
			domain.Snapshot.Resources = tc.resources
			var out bytes.Buffer
			writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
			metrics := out.String()
			if strings.Contains(metrics, "asset:") || (!tc.rendered && strings.Contains(metrics, "resource:")) {
				t.Fatalf("an identifier leaked into a label:\n%s", metrics)
			}
			if tc.rendered != strings.Contains(metrics, value) {
				t.Fatalf("rendered=%v, want %v:\n%s", !tc.rendered, tc.rendered, metrics)
			}
			if !tc.rendered && (strings.Contains(metrics, "\nhelianthus_semantic_fact_value{") || !strings.Contains(metrics, "helianthus_semantic_render_overflow 1")) {
				t.Fatalf("an unresolved pack was rendered or not counted:\n%s", metrics)
			}
		})
	}
}

func addEVSEAllocatedFixture(domain *SemanticMetricsDomain, connector string, candidateID semreg.CandidateID) {
	value := semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: "16"}, Unit: "unit.ampere"}}
	key := semreg.FactKey{PackID: "helianthus.pack.evse", PackVersion: "1.0.0", FactID: "evse.limit.allocated_current", Dimensions: []semreg.Dimension{{ID: "evse.dimension.connector", Value: semreg.Value{Kind: semreg.ValueText, Text: &connector}}}}
	candidate := semreg.FactCandidate{CandidateID: candidateID, Key: key, Value: &value, Quality: semreg.Quality{Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted, Validity: semreg.ValidityGood}, Times: semreg.Times{ReceivedAt: semreg.TimePoint{UnixNanoseconds: "100000000000", ClockID: "clock.utc"}}}
	domain.Snapshot.Facts = append(domain.Snapshot.Facts, semreg.FactEnvelope{Key: key, Candidates: []semreg.FactCandidate{candidate}})
	domain.Evaluation.Facts = append(domain.Evaluation.Facts, semreg.EvaluatedFact{CandidateID: candidateID, Freshness: semreg.FreshnessFresh, EffectiveAvailability: semreg.AvailabilityAvailable})
	domain.Projection.Dispositions = append(domain.Projection.Dispositions, projection.ProjectionDisposition{ItemID: "evse.limit.allocated_current", Outcome: projection.ProjectionExact, SourceKeys: []semreg.FactKey{key}})
}

// addSemanticSourceCandidate attributes the fixture's candidate to first and
// adds a second candidate of the same key observed by second. It sets the
// envelope's conflict when the coefficients differ.
func addSemanticSourceCandidate(domain *SemanticMetricsDomain, first, second semreg.SourceID, coefficient string, receivedSeconds int, freshness semreg.Freshness) {
	envelope := &domain.Snapshot.Facts[0]
	original := &envelope.Candidates[0]
	original.Origin = semreg.OriginRef{OriginID: "origin:first", Kind: semreg.OriginNativeObservation, SourceID: &first}
	candidate := *original
	candidate.CandidateID = "candidate:test-second"
	value := semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: coefficient}, Unit: original.Value.Quantity.Unit}}
	candidate.Value = &value
	candidate.Origin = semreg.OriginRef{OriginID: "origin:second", Kind: semreg.OriginNativeObservation, SourceID: &second}
	candidate.Times.ReceivedAt = semreg.TimePoint{UnixNanoseconds: semreg.Int64(strconv.Itoa(receivedSeconds) + "000000000"), ClockID: "clock.utc"}
	envelope.Candidates = append(envelope.Candidates, candidate)
	if coefficient != original.Value.Quantity.Number.Coefficient {
		envelope.Conflicts = append(envelope.Conflicts, semreg.Conflict{ConflictID: "conflict:test", Kind: semreg.ConflictValue, Candidates: []semreg.CandidateID{original.CandidateID, candidate.CandidateID}, State: semreg.ConflictOpen})
	}
	domain.Evaluation.Facts = append(domain.Evaluation.Facts, semreg.EvaluatedFact{CandidateID: candidate.CandidateID, Freshness: freshness, EffectiveAvailability: semreg.AvailabilityAvailable})
}

// TestSemanticPrometheusTwoCandidatesExportSelected: a key with candidates of
// two sources exports the candidate the presentation policy selects instead of
// dropping the fact; a conflict still withholds the value.
func TestSemanticPrometheusTwoCandidatesExportSelected(t *testing.T) {
	const value = `helianthus_semantic_fact_value{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter",unit="unit.watt"} `
	const age = `helianthus_semantic_evidence_age{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter",unit="seconds"} `
	const conflicts = `helianthus_semantic_open_conflicts{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter"} `
	for _, tc := range []struct {
		name        string
		owner       semreg.SourceID
		coefficient string
		freshness   semreg.Freshness
		value       string // empty: no value is exported
		age         string // empty: no evidence age is exported
		conflicts   string // empty: no conflict gauge is exported
	}{
		// The second candidate is stale, so the first is the single qualified one.
		{name: "single qualified", coefficient: "42", freshness: semreg.FreshnessStale, value: "42", age: "1", conflicts: "0"},
		// Two qualified candidates and no owner: nothing is selected.
		{name: "two qualified without owner", coefficient: "42", freshness: semreg.FreshnessFresh, conflicts: "0"},
		// The owner's candidate is selected, whichever identifier sorts first:
		// the evidence age tells the two candidates apart.
		{name: "owner first", owner: "source:first", coefficient: "42", freshness: semreg.FreshnessFresh, value: "42", age: "1", conflicts: "0"},
		{name: "owner second", owner: "source:second", coefficient: "42", freshness: semreg.FreshnessFresh, value: "42", age: "10", conflicts: "0"},
		// An owner that observed neither candidate selects nothing.
		{name: "owner absent", owner: "source:third", coefficient: "42", freshness: semreg.FreshnessFresh, conflicts: "0"},
		// The owner's candidate is stale: its state and age stand for the key,
		// no value is exported and the fresh contributor never replaces it.
		{name: "owner stale", owner: "source:second", coefficient: "42", freshness: semreg.FreshnessStale, age: "10", conflicts: "0"},
		// A conflict keeps the owner's state and age but never a value.
		{name: "owner under conflict", owner: "source:second", coefficient: "43", freshness: semreg.FreshnessFresh, age: "10", conflicts: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for run := 0; run < 16; run++ {
				domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
				addSemanticSourceCandidate(&domain, "source:first", "source:second", tc.coefficient, 91, tc.freshness)
				domain.Owner = tc.owner
				var out bytes.Buffer
				writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
				metrics := out.String()
				for _, expect := range []struct{ prefix, want string }{{value, tc.value}, {age, tc.age}, {conflicts, tc.conflicts}} {
					if expect.want == "" {
						if strings.Contains(metrics, expect.prefix) {
							t.Fatalf("unexpected %q:\n%s", expect.prefix, metrics)
						}
						continue
					}
					if !strings.Contains(metrics, expect.prefix+expect.want+"\n") {
						t.Fatalf("missing %q%s:\n%s", expect.prefix, expect.want, metrics)
					}
				}
				if strings.Contains(metrics, "\nhelianthus_semantic_render_overflow ") {
					t.Fatalf("two candidates overflowed:\n%s", metrics)
				}
			}
		})
	}
}

// TestSemanticPrometheusOwnerStateIsNeverReplaced varies the state of the
// owner's candidate and of the contributor's on a conflict-free key. The owner
// is source:second (received at 91 s, age 10) and the contributor is
// source:first (age 1). Production mutations caught per case:
//   - owner fresh, contributor fresh: dropping the owner preference leaves no
//     selection and loses the owner's value.
//   - owner stale, contributor fresh: reverting to the qualified-only selection
//     presents the contributor's value and age 1.
//   - owner unavailable, contributor fresh: the same revert, or presenting the
//     owner only when available, shows the contributor's reading.
//   - owner fresh, contributor stale/unavailable: ignoring the owner and
//     showing the first candidate would show age 1 instead of the owner's.
func TestSemanticPrometheusOwnerStateIsNeverReplaced(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		ownerFresh, contribFresh    semreg.Freshness
		ownerAvail, contribAvail    semreg.Availability
		wantValue                   bool
		wantAvailability, wantFresh string
	}{
		{"owner fresh contributor fresh", semreg.FreshnessFresh, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.AvailabilityAvailable, true, "available", "fresh"},
		{"owner stale contributor fresh", semreg.FreshnessStale, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.AvailabilityAvailable, false, "available", "stale"},
		{"owner unavailable contributor fresh", semreg.FreshnessFresh, semreg.FreshnessFresh, semreg.AvailabilityUnavailable, semreg.AvailabilityAvailable, false, "unavailable", "fresh"},
		{"owner fresh contributor stale", semreg.FreshnessFresh, semreg.FreshnessStale, semreg.AvailabilityAvailable, semreg.AvailabilityAvailable, true, "available", "fresh"},
		{"owner fresh contributor unavailable", semreg.FreshnessFresh, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.AvailabilityUnavailable, true, "available", "fresh"},
		{"owner stale contributor stale", semreg.FreshnessStale, semreg.FreshnessStale, semreg.AvailabilityAvailable, semreg.AvailabilityAvailable, false, "available", "stale"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
			addSemanticSourceCandidate(&domain, "source:first", "source:second", "42", 91, tc.ownerFresh)
			for i := range domain.Evaluation.Facts {
				f := &domain.Evaluation.Facts[i]
				if f.CandidateID == "candidate:test-second" {
					f.Freshness, f.EffectiveAvailability = tc.ownerFresh, tc.ownerAvail
				} else {
					f.Freshness, f.EffectiveAvailability = tc.contribFresh, tc.contribAvail
				}
			}
			domain.Owner = "source:second"
			var out bytes.Buffer
			writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
			metrics := out.String()
			if !strings.Contains(metrics, `availability="`+tc.wantAvailability+`"`) || !strings.Contains(metrics, `freshness="`+tc.wantFresh+`"`) {
				t.Fatalf("state is not the owner's:\n%s", metrics)
			}
			if !strings.Contains(metrics, `unit="seconds"} 10`+"\n") || strings.Contains(metrics, `unit="seconds"} 1`+"\n") {
				t.Fatalf("age is not the owner's:\n%s", metrics)
			}
			if has := strings.Contains(metrics, "\nhelianthus_semantic_fact_value{"); has != tc.wantValue {
				t.Fatalf("value exported=%v want %v:\n%s", has, tc.wantValue, metrics)
			}
		})
	}
}

// TestSemanticPrometheusEVSEConnectorSlotTwoCandidates: a connector whose
// allocated current has candidates of two sources receives a slot and exports
// the owner's candidate; without an owner neither candidate is selected, so
// the connector receives no slot and nothing is exported.
func TestSemanticPrometheusEVSEConnectorSlotTwoCandidates(t *testing.T) {
	const value = `helianthus_semantic_fact_value{connector="resource:connector.shared",dimension="connector",fact="evse.limit.allocated_current",pack="helianthus.pack.evse",resource="resource:connector.shared",resource_kind="resource.connector",unit="unit.ampere"} 16`
	for _, tc := range []struct {
		owner  semreg.SourceID
		export bool
	}{{"source:owner", true}, {"", false}} {
		domain := semanticMetricsFixture("evse", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture("resource:connector.shared", "resource.connector", "")}
		addEVSEAllocatedFixture(&domain, "resource:connector.shared", "candidate:allocated")
		envelope := &domain.Snapshot.Facts[len(domain.Snapshot.Facts)-1]
		owner, contributor := semreg.SourceID("source:owner"), semreg.SourceID("source:contributor")
		envelope.Candidates[0].Origin = semreg.OriginRef{OriginID: "origin:owner", Kind: semreg.OriginNativeObservation, SourceID: &owner}
		second := envelope.Candidates[0]
		second.CandidateID = "candidate:allocated-contributor"
		second.Origin = semreg.OriginRef{OriginID: "origin:contributor", Kind: semreg.OriginNativeObservation, SourceID: &contributor}
		envelope.Candidates = append(envelope.Candidates, second)
		domain.Evaluation.Facts = append(domain.Evaluation.Facts, semreg.EvaluatedFact{CandidateID: second.CandidateID, Freshness: semreg.FreshnessFresh, EffectiveAvailability: semreg.AvailabilityAvailable})
		domain.Owner = tc.owner
		var out bytes.Buffer
		writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
		metrics := out.String()
		if strings.Contains(metrics, value) != tc.export {
			t.Fatalf("owner %q: connector value exported %v want %v:\n%s", tc.owner, !tc.export, tc.export, metrics)
		}
	}
}

// semanticStorageSeries appends one storage fact. The resource identifier,
// the fact definition and the qualifier text are the value key. A later call
// does not alias an earlier qualifier: each text has its own variable.
func semanticStorageSeries(domain *SemanticMetricsDomain, resource, fact, coefficient string, unit semreg.DefinitionID, candidate semreg.CandidateID) {
	text := resource
	key := semreg.FactKey{PackID: "helianthus.pack.storage", PackVersion: "1.1.0", FactID: semreg.DefinitionID(fact), Dimensions: []semreg.Dimension{{ID: "storage.dimension.pack", Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}}}
	value := semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: coefficient}, Unit: unit}}
	candidateValue := semreg.FactCandidate{CandidateID: candidate, Key: key, Value: &value, Quality: semreg.Quality{Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted, Validity: semreg.ValidityGood}, Times: semreg.Times{ReceivedAt: semreg.TimePoint{UnixNanoseconds: "100000000000", ClockID: "clock.utc"}}}
	domain.Snapshot.Facts = append(domain.Snapshot.Facts, semreg.FactEnvelope{Key: key, Candidates: []semreg.FactCandidate{candidateValue}})
	domain.Evaluation.Facts = append(domain.Evaluation.Facts, semreg.EvaluatedFact{CandidateID: candidate, Freshness: semreg.FreshnessFresh, EffectiveAvailability: semreg.AvailabilityAvailable})
	domain.Projection.Dispositions = append(domain.Projection.Dispositions, projection.ProjectionDisposition{ItemID: semreg.DefinitionID(fact), Outcome: projection.ProjectionExact, SourceKeys: []semreg.FactKey{key}})
}

// TestSemanticPrometheusTwoAssetsOfOnePack varies every field of the value
// key. Swapping the resource identifier moves 11 onto the other series.
// Using the soc fact on the voltage series, or the voltage fact on the ratio
// series, removes the line this test requires. A percent is exported as a
// ratio; an ampere-hour is not rewritten as a coulomb.
func TestSemanticPrometheusTwoAssetsOfOnePack(t *testing.T) {
	domain := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	domain.Snapshot.Facts = nil
	domain.Evaluation.Facts = nil
	domain.Projection.Dispositions = nil
	domain.Snapshot.Resources = []semreg.Resource{
		semanticResourceFixture("resource:pack.alpha", "resource.battery_pack", ""),
		semanticResourceFixture("resource:pack.beta", "resource.battery_pack", ""),
	}
	semanticStorageSeries(&domain, "resource:pack.alpha", "storage.pack.voltage", "11", "unit.volt", "candidate:alpha-voltage")
	semanticStorageSeries(&domain, "resource:pack.beta", "storage.pack.voltage", "22", "unit.volt", "candidate:beta-voltage")
	semanticStorageSeries(&domain, "resource:pack.alpha", "storage.state.soc", "75", "unit.percent", "candidate:alpha-soc")
	semanticStorageSeries(&domain, "resource:pack.alpha", "storage.capacity.charge", "40", "unit.ampere_hour", "candidate:alpha-capacity")
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	for _, line := range []string{
		`helianthus_semantic_fact_value{dimension="pack",fact="storage.pack.voltage",pack="helianthus.pack.storage",resource="resource:pack.alpha",resource_kind="resource.battery_pack",unit="unit.volt"} 11`,
		`helianthus_semantic_fact_value{dimension="pack",fact="storage.pack.voltage",pack="helianthus.pack.storage",resource="resource:pack.beta",resource_kind="resource.battery_pack",unit="unit.volt"} 22`,
		`helianthus_semantic_fact_value{dimension="pack",fact="storage.state.soc",pack="helianthus.pack.storage",resource="resource:pack.alpha",resource_kind="resource.battery_pack",unit="ratio"} 0.75`,
		`helianthus_semantic_fact_value{dimension="pack",fact="storage.capacity.charge",pack="helianthus.pack.storage",resource="resource:pack.alpha",resource_kind="resource.battery_pack",unit="unit.ampere_hour"} 40`,
		`helianthus_semantic_projection_available{domain="storage"} 1`,
	} {
		if !strings.Contains(metrics, line) {
			t.Fatalf("missing %s\n%s", line, metrics)
		}
	}
	if strings.Contains(metrics, "unit.percent") || strings.Contains(metrics, "coulomb") || strings.Contains(metrics, "fact_id=") || strings.Contains(metrics, "domain=\"storage\",fact=") {
		t.Fatalf("unit or key drifted:\n%s", metrics)
	}
}

// TestSemanticPrometheusReplacementAndSupersession: an anchor change on the
// same resource keeps the series bytes. Replacing the equipment resource
// withdraws the old series and exports the new resource.
func TestSemanticPrometheusReplacementAndSupersession(t *testing.T) {
	domain := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	render := func() string {
		t.Helper()
		var out bytes.Buffer
		writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
		return out.String()
	}
	before := render()
	const kept = `helianthus_semantic_fact_value{dimension="pack",fact="storage.pack.voltage",pack="helianthus.pack.storage",resource="resource:pack.synthetic",resource_kind="resource.battery_pack",unit="unit.volt"} 42`
	if !strings.Contains(before, kept) {
		t.Fatal(before)
	}
	slot := "successor"
	domain.Snapshot.Resources[0].Revision = "2"
	domain.Snapshot.Resources[0].Anchor.Slot = &slot
	if render() != before {
		t.Fatal("anchor supersession changed the series")
	}
	domain.Snapshot.Resources[0].State = semreg.ResourceWithdrawn
	domain.Snapshot.Resources = append(domain.Snapshot.Resources, semanticResourceFixture("resource:pack.replacement", "resource.battery_pack", ""))
	text := "resource:pack.replacement"
	domain.Snapshot.Facts[0].Key.Dimensions[0].Value.Text = &text
	domain.Snapshot.Facts[0].Candidates[0].Key = domain.Snapshot.Facts[0].Key
	domain.Projection.Dispositions[0].SourceKeys[0] = domain.Snapshot.Facts[0].Key
	replaced := render()
	if strings.Contains(replaced, "resource:pack.synthetic") || !strings.Contains(replaced, `helianthus_semantic_fact_value{dimension="pack",fact="storage.pack.voltage",pack="helianthus.pack.storage",resource="resource:pack.replacement",resource_kind="resource.battery_pack",unit="unit.volt"} 42`) {
		t.Fatalf("replacement series:\n%s", replaced)
	}
}

// TestSemanticPrometheusRekeyKeepsProjectionSeries: on one fixture the
// projection series keeps its domain label and the per-fact value keeps its
// magnitude under the resource key. The old domain and fact_id labels are
// not emitted.
func TestSemanticPrometheusRekeyKeepsProjectionSeries(t *testing.T) {
	domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{domain}, time.Unix(101, 0))
	metrics := out.String()
	const projection = `helianthus_semantic_projection_available{domain="pv"} 1`
	const value = `helianthus_semantic_fact_value{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter",unit="unit.watt"} 42`
	if !strings.Contains(metrics, projection) || !strings.Contains(metrics, value) {
		t.Fatal(metrics)
	}
	for _, line := range strings.Split(metrics, "\n") {
		if strings.HasPrefix(line, "helianthus_semantic_fact_") || strings.HasPrefix(line, "helianthus_semantic_evidence_age{") || strings.HasPrefix(line, "helianthus_semantic_open_conflicts{") {
			if strings.Contains(line, "domain=") || strings.Contains(line, "fact_id=") {
				t.Fatal(line)
			}
		}
	}
}

// TestSemanticPrometheusUngraphedPublishedSubjectsStayDistinct: two assets of
// one fact keep both values, distinguished by the published subject.
func TestSemanticPrometheusUngraphedPublishedSubjectsStayDistinct(t *testing.T) {
	first := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	second := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	first.Snapshot.Resources, second.Snapshot.Resources = nil, nil
	semanticPVFixtureAs(&first, "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "inverter:subject-a", "unit.watt")
	semanticPVFixtureAs(&second, "projection.gateway.pv.inverter.ac.power.active", "pv.ac.aggregate_active_power", "pv.dimension.inverter", "inverter:subject-b", "unit.watt")
	first.Snapshot.Facts[0].Candidates[0].Value.Quantity.Number.Coefficient = "11"
	second.Snapshot.Facts[0].Candidates[0].Value.Quantity.Number.Coefficient = "22"
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), []SemanticMetricsDomain{first, second}, time.Unix(101, 0))
	metrics := out.String()
	for _, line := range []string{
		`helianthus_semantic_fact_value{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="inverter:subject-a",resource_kind="resource.inverter",unit="unit.watt"} 11`,
		`helianthus_semantic_fact_value{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="inverter:subject-b",resource_kind="resource.inverter",unit="unit.watt"} 22`,
		`helianthus_semantic_projection_item{domain="pv",item="projection.gateway.pv.inverter.ac.power.active",outcome="exact"} 1`,
	} {
		if !strings.Contains(metrics, line) {
			t.Fatalf("missing %s\n%s", line, metrics)
		}
	}
	if strings.Count(metrics, "\nhelianthus_semantic_fact_value{") != 2 {
		t.Fatalf("subjects collapsed:\n%s", metrics)
	}
}

// TestSemanticPrometheusExportsEveryAcceptedPublication: a publication outside
// the former domain list is exported, and a series past the former ceiling is
// exported with it.
func TestSemanticPrometheusExportsEveryAcceptedPublication(t *testing.T) {
	domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	text := "meter-a"
	key := domain.Snapshot.Facts[0].Key
	key.PackID = "helianthus.pack.infrastructure"
	key.FactID = "infrastructure.energy.import"
	key.Dimensions = []semreg.Dimension{{ID: "infrastructure.dimension.meter", Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}}
	domain.Name = "infrastructure"
	domain.Snapshot.Resources = nil
	domain.Snapshot.Facts[0].Key = key
	domain.Snapshot.Facts[0].Candidates[0].Key = key
	domain.Snapshot.Facts[0].Candidates[0].Value.Quantity.Unit = "unit.joule"
	domain.Projection = projection.ProjectionReport{}
	domains := []SemanticMetricsDomain{domain}
	for i := 0; i < 193; i++ {
		domains = append(domains, SemanticMetricsDomain{Name: "plant-" + strconv.Itoa(i)})
	}
	var out bytes.Buffer
	writeSemanticMetrics(newPrometheusWriter(&out), domains, time.Unix(101, 0))
	metrics := out.String()
	const value = `helianthus_semantic_fact_value{dimension="infrastructure.dimension.meter",fact="infrastructure.energy.import",pack="helianthus.pack.infrastructure",resource="meter-a",unit="unit.joule"} 42`
	if !strings.Contains(metrics, value) {
		t.Fatalf("infrastructure value withheld:\n%s", metrics)
	}
	if strings.Count(metrics, "helianthus_semantic_projection_available{") != 193 {
		t.Fatalf("projection series = %d\n%s", strings.Count(metrics, "helianthus_semantic_projection_available{"), metrics)
	}
	if strings.Contains(metrics, "\nhelianthus_semantic_render_overflow ") || strings.Contains(metrics, `domain="infrastructure"`) {
		t.Fatalf("a series was withheld or a missing projection was marked available:\n%s", metrics)
	}
	if !strings.Contains(metrics, `helianthus_semantic_projection_available{domain="plant-192"} 0`) {
		t.Fatalf("domain withheld:\n%s", metrics)
	}
}

func semanticPublishedFixture() SemanticMetricsDomain {
	domain := semanticMetricsFixture("cut", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	domain.Snapshot.Facts, domain.Evaluation.Facts = nil, nil
	domain.Projection = projection.ProjectionReport{}
	return domain
}

func semanticTextQualifier(id semreg.DefinitionID, text string) semreg.Dimension {
	return semreg.Dimension{ID: id, Value: semreg.Value{Kind: semreg.ValueText, Text: &text}}
}

func addSemanticPublishedQuantity(domain *SemanticMetricsDomain, pack, fact, unit semreg.DefinitionID, number semreg.Decimal, dimensions ...semreg.Dimension) {
	key := semreg.FactKey{PackID: pack, PackVersion: "1.0.0", FactID: fact, Dimensions: dimensions}
	id := semreg.CandidateID("candidate:synthetic-" + strconv.Itoa(len(domain.Snapshot.Facts)))
	candidate := semreg.FactCandidate{
		CandidateID: id, Key: key,
		Value:   &semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: number, Unit: unit}},
		Quality: semreg.Quality{Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted, Validity: semreg.ValidityGood},
		Times:   semreg.Times{ReceivedAt: semreg.TimePoint{UnixNanoseconds: "100000000000", ClockID: "clock.utc"}},
	}
	domain.Snapshot.Facts = append(domain.Snapshot.Facts, semreg.FactEnvelope{Key: key, Candidates: []semreg.FactCandidate{candidate}})
	domain.Evaluation.Facts = append(domain.Evaluation.Facts, semreg.EvaluatedFact{CandidateID: id, Freshness: semreg.FreshnessFresh, EffectiveAvailability: semreg.AvailabilityAvailable})
}

func TestSemanticPrometheusRegistryFlowRate(t *testing.T) {
	domain := semanticPublishedFixture()
	domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture("resource:circuit.synthetic", "resource.thermal_circuit", "")}
	addSemanticPublishedQuantity(&domain, "helianthus.pack.thermal", "thermal.measurement.flow_rate", "unit.cubic_metre_per_second", semreg.Decimal{Coefficient: "25", Exponent10: -4}, semanticTextQualifier("thermal.dimension.circuit", "resource:circuit.synthetic"))
	got := RenderSemanticPrometheus([]SemanticMetricsDomain{domain}, time.Unix(101, 0))
	want := `helianthus_semantic_fact_state{availability="available",dimension="thermal.dimension.circuit",fact="thermal.measurement.flow_rate",freshness="fresh",pack="helianthus.pack.thermal",promotion="promoted",qualification="qualified",quality="good",resource="resource:circuit.synthetic",resource_kind="resource.thermal_circuit"} 1
helianthus_semantic_open_conflicts{dimension="thermal.dimension.circuit",fact="thermal.measurement.flow_rate",pack="helianthus.pack.thermal",resource="resource:circuit.synthetic",resource_kind="resource.thermal_circuit"} 0
helianthus_semantic_evidence_age{dimension="thermal.dimension.circuit",fact="thermal.measurement.flow_rate",pack="helianthus.pack.thermal",resource="resource:circuit.synthetic",resource_kind="resource.thermal_circuit",unit="seconds"} 1
helianthus_semantic_fact_value{dimension="thermal.dimension.circuit",fact="thermal.measurement.flow_rate",pack="helianthus.pack.thermal",resource="resource:circuit.synthetic",resource_kind="resource.thermal_circuit",unit="unit.cubic_metre_per_second"} 0.0025
`
	if got != semanticPrometheusFixtureMetadata+want {
		t.Fatalf("flow rate exposition:\n%s\nwant samples:\n%s", got, want)
	}
}

func TestSemanticPrometheusRegistryPowerUnits(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fact, unit  semreg.DefinitionID
		coefficient string
		pack        semreg.DefinitionID
		version     semreg.SemanticVersion
		want        bool
	}{
		{"apparent", "infrastructure.ac.apparent_power", "unit.volt_ampere", "120", "helianthus.pack.infrastructure", "1.0.0", true},
		{"reactive", "infrastructure.ac.reactive_power", "unit.volt_ampere_reactive", "-35", "helianthus.pack.infrastructure", "1.0.0", true},
		{"wrong unit", "infrastructure.ac.apparent_power", "unit.watt", "120", "helianthus.pack.infrastructure", "1.0.0", false},
		{"percent on non-ratio fact", "infrastructure.ac.apparent_power", "unit.percent", "75", "helianthus.pack.infrastructure", "1.0.0", false},
		{"wrong pack", "infrastructure.ac.apparent_power", "unit.volt_ampere", "120", "helianthus.pack.thermal", "1.0.0", false},
		{"wrong version", "infrastructure.ac.apparent_power", "unit.volt_ampere", "120", "helianthus.pack.infrastructure", "2.0.0", false},
		{"unknown fact", "infrastructure.ac.synthetic", "unit.watt", "120", "helianthus.pack.infrastructure", "1.0.0", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain := semanticPublishedFixture()
			domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture("resource:phase.synthetic", "resource.phase", "L1")}
			addSemanticPublishedQuantity(&domain, tc.pack, tc.fact, tc.unit, semreg.Decimal{Coefficient: tc.coefficient}, semanticTextQualifier("infrastructure.dimension.phase", "resource:phase.synthetic"))
			env := &domain.Snapshot.Facts[0]
			env.Key.PackVersion = tc.version
			env.Candidates[0].Key = env.Key
			got := RenderSemanticPrometheus([]SemanticMetricsDomain{domain}, time.Unix(101, 0))
			for _, family := range []string{"fact_state", "open_conflicts", "evidence_age"} {
				if strings.Count(got, "\nhelianthus_semantic_"+family+"{") != 1 {
					t.Fatalf("missing %s:\n%s", family, got)
				}
			}
			const value = "\nhelianthus_semantic_fact_value{"
			if !tc.want {
				if strings.Contains(got, value) {
					t.Fatalf("noncanonical value emitted:\n%s", got)
				}
				return
			}
			want := value + `dimension="infrastructure.dimension.phase",fact="` + string(tc.fact) + `",pack="helianthus.pack.infrastructure",resource="resource:phase.synthetic",resource_kind="resource.phase",unit="` + string(tc.unit) + `"} ` + tc.coefficient + "\n"
			if strings.Count(got, value) != 1 || !strings.Contains(got, want) {
				t.Fatalf("power exposition:\n%s\nmissing %s", got, want)
			}
		})
	}
}

const semanticPrometheusFixtureMetadata = `# HELP helianthus_semantic_projection_available Detached SemReg projection availability for this Prometheus target.
# TYPE helianthus_semantic_projection_available gauge
# HELP helianthus_semantic_projection_item Current requested SemReg projection outcome.
# TYPE helianthus_semantic_projection_item gauge
# HELP helianthus_semantic_fact_state Current SemReg fact quality, effective availability, and freshness state.
# TYPE helianthus_semantic_fact_state gauge
# HELP helianthus_semantic_fact_value Current fresh qualified numeric or boolean SemReg fact value.
# TYPE helianthus_semantic_fact_value gauge
# HELP helianthus_semantic_evidence_age Age of selected SemReg evidence when wall clocks are comparable.
# TYPE helianthus_semantic_evidence_age gauge
# HELP helianthus_semantic_open_conflicts Open conflicts on the detached SemReg fact envelope.
# TYPE helianthus_semantic_open_conflicts gauge
# HELP helianthus_semantic_projection_loss Loss kinds declared by the detached SemReg projection.
# TYPE helianthus_semantic_projection_loss gauge
# HELP helianthus_semantic_render_overflow Semantic metrics omitted because input was invalid or a duplicate series was withheld.
# TYPE helianthus_semantic_render_overflow gauge
`

func TestSemanticPrometheusCompleteQualifierExposition(t *testing.T) {
	domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	domain.Projection.Dispositions[0].Outcome = projection.ProjectionTransformed
	domain.Projection.Dispositions[0].Loss = []projection.LossDetail{{Kind: projection.LossPrecision}}
	domain.Snapshot.Resources = append(domain.Snapshot.Resources, semanticResourceFixture("resource:meter.synthetic", "resource.meter", ""))
	meter := semanticTextQualifier("infrastructure.dimension.meter", "resource:meter.synthetic")
	addSemanticPublishedQuantity(&domain, "helianthus.pack.infrastructure", "infrastructure.energy.import", "unit.joule", semreg.Decimal{Coefficient: "10"}, meter)
	addSemanticPublishedQuantity(&domain, "helianthus.pack.infrastructure", "infrastructure.energy.import", "unit.joule", semreg.Decimal{Coefficient: "11"}, meter, semanticTextQualifier("synthetic.dimension.tariff", "day"))
	addSemanticPublishedQuantity(&domain, "helianthus.pack.infrastructure", "infrastructure.energy.import", "unit.joule", semreg.Decimal{Coefficient: "12"}, meter, semanticTextQualifier("synthetic.dimension.tariff", "night"))

	// Complete old exposition, declared independently of the writer.
	const projected = semanticPrometheusFixtureMetadata +
		`helianthus_semantic_projection_available{domain="pv"} 1
helianthus_semantic_projection_item{domain="pv",item="projection.gateway.pv.inverter.ac.power.active",outcome="transformed"} 1
helianthus_semantic_projection_loss{domain="pv",item="projection.gateway.pv.inverter.ac.power.active",loss_kind="precision"} 1
helianthus_semantic_fact_state{availability="available",dimension="inverter",fact="pv.ac.aggregate_active_power",freshness="fresh",pack="helianthus.pack.pv",promotion="promoted",qualification="qualified",quality="good",resource="resource:inverter.synthetic",resource_kind="resource.inverter"} 1
helianthus_semantic_open_conflicts{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter"} 0
helianthus_semantic_evidence_age{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter",unit="seconds"} 1
helianthus_semantic_fact_value{dimension="inverter",fact="pv.ac.aggregate_active_power",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter",unit="unit.watt"} 42
`
	const single = `helianthus_semantic_fact_state{availability="available",dimension="infrastructure.dimension.meter",fact="infrastructure.energy.import",freshness="fresh",pack="helianthus.pack.infrastructure",promotion="promoted",qualification="qualified",quality="good",resource="resource:meter.synthetic",resource_kind="resource.meter"} 1
helianthus_semantic_open_conflicts{dimension="infrastructure.dimension.meter",fact="infrastructure.energy.import",pack="helianthus.pack.infrastructure",resource="resource:meter.synthetic",resource_kind="resource.meter"} 0
helianthus_semantic_evidence_age{dimension="infrastructure.dimension.meter",fact="infrastructure.energy.import",pack="helianthus.pack.infrastructure",resource="resource:meter.synthetic",resource_kind="resource.meter",unit="seconds"} 1
helianthus_semantic_fact_value{dimension="infrastructure.dimension.meter",fact="infrastructure.energy.import",pack="helianthus.pack.infrastructure",resource="resource:meter.synthetic",resource_kind="resource.meter",unit="unit.joule"} 10
`
	const before = projected + single + "helianthus_semantic_render_overflow 2\n"
	const day = `dimension="[{\"id\":\"infrastructure.dimension.meter\",\"value\":{\"kind\":\"text\",\"text\":\"resource:meter.synthetic\"}},{\"id\":\"synthetic.dimension.tariff\",\"value\":{\"kind\":\"text\",\"text\":\"day\"}}]",`
	const night = `dimension="[{\"id\":\"infrastructure.dimension.meter\",\"value\":{\"kind\":\"text\",\"text\":\"resource:meter.synthetic\"}},{\"id\":\"synthetic.dimension.tariff\",\"value\":{\"kind\":\"text\",\"text\":\"night\"}}]",`
	const state = `fact="infrastructure.energy.import",freshness="fresh",pack="helianthus.pack.infrastructure",promotion="promoted",qualification="qualified",quality="good",resource="resource:meter.synthetic",resource_kind="resource.meter"} 1`
	const common = `fact="infrastructure.energy.import",pack="helianthus.pack.infrastructure",resource="resource:meter.synthetic",resource_kind="resource.meter"`

	// Old sample -> new sample. Blank means absent. Everything else is
	// identical, including metadata, domain projections and single qualifiers.
	changes := [][2]string{
		{"helianthus_semantic_render_overflow 2", ""},
		{"", `helianthus_semantic_fact_state{availability="available",` + day + state},
		{"", `helianthus_semantic_open_conflicts{` + day + common + `} 0`},
		{"", `helianthus_semantic_evidence_age{` + day + common + `,unit="seconds"} 1`},
		{"", `helianthus_semantic_fact_value{` + day + common + `,unit="unit.joule"} 11`},
		{"", `helianthus_semantic_fact_state{availability="available",` + night + state},
		{"", `helianthus_semantic_open_conflicts{` + night + common + `} 0`},
		{"", `helianthus_semantic_evidence_age{` + night + common + `,unit="seconds"} 1`},
		{"", `helianthus_semantic_fact_value{` + night + common + `,unit="unit.joule"} 12`},
	}
	want, additions := before, ""
	for _, change := range changes {
		if old := change[0]; old != "" {
			if strings.Count(want, old+"\n") != 1 {
				t.Fatalf("invalid history map entry: %q", old)
			}
			want = strings.Replace(want, old+"\n", "", 1)
		}
		if change[1] != "" {
			additions += change[1] + "\n"
		}
	}
	// In canonical key order the two multikeys precede the single key.
	want = strings.Replace(want, single, additions+single, 1)
	if got := RenderSemanticPrometheus([]SemanticMetricsDomain{domain}, time.Unix(101, 0)); got != want {
		t.Fatalf("complete exposition:\n%s\nwant:\n%s", got, want)
	}
}

func TestSemanticPrometheusQualifierKeyFields(t *testing.T) {
	const (
		measurement = semreg.DefinitionID("infrastructure.dimension.measurement_type")
		meter       = semreg.DefinitionID("infrastructure.dimension.meter")
		primary     = "resource:meter.synthetic"
		other       = "resource:meter.other"
		ratioFact   = semreg.DefinitionID("infrastructure.accuracy.ratio_maximum")
		measured    = semreg.DefinitionID("infrastructure.accuracy.measured")
	)
	// The registry declares the symbol qualifier before the meter in key order.
	// Change each member without relying on candidate IDs to distinguish samples.
	for _, tc := range []struct {
		name          string
		fact          semreg.DefinitionID
		qualifier     semreg.DefinitionID
		value         semreg.Value
		subjectID     semreg.DefinitionID
		resource      string
		qualifierJSON string
		wantValue     string
	}{
		{"base", ratioFact, measurement, semanticSymbolQualifier(measurement, "active_power", true), meter, primary, `{"kind":"symbol","symbol":{"namespace":"infrastructure.dimension.measurement_type","token":"active_power","known":true}}`, `,unit="unit.ratio"} 0.01`},
		{"symbol token", ratioFact, measurement, semanticSymbolQualifier(measurement, "rms_voltage", true), meter, primary, `{"kind":"symbol","symbol":{"namespace":"infrastructure.dimension.measurement_type","token":"rms_voltage","known":true}}`, `,unit="unit.ratio"} 0.01`},
		{"symbol namespace", ratioFact, measurement, semanticSymbolQualifier("synthetic.dimension.type", "active_power", true), meter, primary, `{"kind":"symbol","symbol":{"namespace":"synthetic.dimension.type","token":"active_power","known":true}}`, `,unit="unit.ratio"} 0.01`},
		{"unknown symbol", ratioFact, measurement, semanticSymbolQualifier("native.synthetic", "active_power", false), meter, primary, `{"kind":"symbol","symbol":{"namespace":"native.synthetic","token":"active_power","known":false}}`, `,unit="unit.ratio"} 0.01`},
		{"text kind and decoy resource", ratioFact, measurement, semanticTextQualifier(measurement, other).Value, meter, primary, `{"kind":"text","text":"resource:meter.other"}`, `,unit="unit.ratio"} 0.01`},
		{"qualifier ID", ratioFact, "infrastructure.dimension.measurement_other", semanticSymbolQualifier(measurement, "active_power", true), meter, primary, `{"kind":"symbol","symbol":{"namespace":"infrastructure.dimension.measurement_type","token":"active_power","known":true}}`, `,unit="unit.ratio"} 0.01`},
		{"resource ID", ratioFact, measurement, semanticSymbolQualifier(measurement, "active_power", true), meter, other, `{"kind":"symbol","symbol":{"namespace":"infrastructure.dimension.measurement_type","token":"active_power","known":true}}`, `,unit="unit.ratio"} 0.01`},
		{"fact ID", measured, measurement, semanticSymbolQualifier(measurement, "active_power", true), meter, primary, `{"kind":"symbol","symbol":{"namespace":"infrastructure.dimension.measurement_type","token":"active_power","known":true}}`, `,unit="boolean"} 1`},
		{"missing catalog subject", ratioFact, measurement, semanticSymbolQualifier(measurement, "active_power", true), "infrastructure.dimension.site", primary, "", ""},
		{"missing current resource", ratioFact, measurement, semanticSymbolQualifier(measurement, "active_power", true), meter, "resource:meter.missing", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			domain := semanticPublishedFixture()
			domain.Snapshot.Resources = []semreg.Resource{
				semanticResourceFixture(primary, "resource.meter", ""),
				semanticResourceFixture(other, "resource.meter", ""),
			}
			addSemanticPublishedQuantity(&domain, "helianthus.pack.infrastructure", tc.fact, "unit.ratio", semreg.Decimal{Coefficient: "1", Exponent10: -2},
				semreg.Dimension{ID: tc.qualifier, Value: tc.value}, semanticTextQualifier(tc.subjectID, tc.resource))
			if tc.fact == measured {
				bit := true
				domain.Snapshot.Facts[0].Candidates[0].Value = &semreg.Value{Kind: semreg.ValueBoolean, Boolean: &bit}
			}
			got := RenderSemanticPrometheus([]SemanticMetricsDomain{domain}, time.Unix(101, 0))
			const value = "\nhelianthus_semantic_fact_value{"
			if tc.wantValue == "" {
				if got != semanticPrometheusFixtureMetadata+"helianthus_semantic_render_overflow 1\n" {
					t.Fatalf("missing subject admitted:\n%s", got)
				}
				return
			}
			label := `[{"id":"` + string(tc.qualifier) + `","value":` + tc.qualifierJSON + `},{"id":"infrastructure.dimension.meter","value":{"kind":"text","text":"` + tc.resource + `"}}]`
			want := value + `dimension=` + strconv.Quote(label) + `,fact="` + string(tc.fact) + `",pack="helianthus.pack.infrastructure",resource="` + tc.resource + `",resource_kind="resource.meter"` + tc.wantValue + "\n"
			if strings.Count(got, value) != 1 || !strings.Contains(got, want) {
				t.Fatalf("qualifier exposition:\n%s\nmissing %s", got, want)
			}
		})
	}
}

func semanticSymbolQualifier(namespace semreg.DefinitionID, token string, known bool) semreg.Value {
	return semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: namespace, Token: token, Known: known}}
}

// TestSemanticPrometheusFactsOnlyKeepsTheFactSeries: a tuple beside the one
// that supplies the projection series renders the same per-fact samples and no
// projection sample. Production mutations caught: the report of such a tuple
// ignored, which changes dimension and drops connector; an availability, item
// or loss sample of it; an incoherent one that marks the domain unavailable.
func TestSemanticPrometheusFactsOnlyKeepsTheFactSeries(t *testing.T) {
	samples := func(domain SemanticMetricsDomain) (facts, projections []string) {
		for _, line := range strings.Split(RenderSemanticPrometheus([]SemanticMetricsDomain{domain}, time.Unix(101, 0)), "\n") {
			switch {
			case line == "" || strings.HasPrefix(line, "#"):
			case strings.HasPrefix(line, "helianthus_semantic_projection_"):
				projections = append(projections, line)
			default:
				facts = append(facts, line)
			}
		}
		return facts, projections
	}
	for _, tc := range []struct {
		name  string
		facts int
	}{{"pv", 4}, {"storage", 4}, {"evse", 8}} {
		t.Run(tc.name, func(t *testing.T) {
			domain := semanticMetricsFixture(tc.name, true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
			domain.Projection.Dispositions[0].Loss = []projection.LossDetail{{Kind: projection.LossPrecision}}
			if tc.name == "evse" {
				domain.Snapshot.Resources = []semreg.Resource{
					semanticResourceFixture("resource:evse.synthetic", "resource.evse", ""),
					semanticResourceFixture("resource:connector.a", "resource.connector", ""),
				}
				addEVSEAllocatedFixture(&domain, "resource:connector.a", "candidate:allocated-a")
			}
			want, projected := samples(domain)
			if len(want) != tc.facts || len(projected) == 0 {
				t.Fatalf("%d fact and %d projection samples", len(want), len(projected))
			}
			domain.FactsOnly = true
			got, projections := samples(domain)
			if strings.Join(got, "\n") != strings.Join(want, "\n") || len(projections) != 0 {
				t.Fatalf("facts:\n%s\nwant:\n%s\nprojections: %v", strings.Join(got, "\n"), strings.Join(want, "\n"), projections)
			}
			domain.Projection.SnapshotID = "snapshot:other"
			got, projections = samples(domain)
			if len(got) != 1 || got[0] != "helianthus_semantic_render_overflow 1" || len(projections) != 0 {
				t.Fatalf("incoherent tuple: %v %v", got, projections)
			}
		})
	}
}

// TestSemanticPrometheusSharedFactHasOnePublication: two publications state one
// fact of a shared resource. The series that both have come from one of them in
// either order, and a state with other labels keeps its own series. Production
// mutations caught: the age of the stale one beside the value of the other; the
// state series of the stale one dropped while the fresh one publishes; the first
// publication kept whatever it states, which hides a fresh value; a value
// exported beside an open conflict of another publication; a repeated series
// that is not counted; a value that only the conflict withholds counted as one.
func TestSemanticPrometheusSharedFactHasOnePublication(t *testing.T) {
	const key = `dimension="pack",fact="storage.pack.voltage",pack="helianthus.pack.storage",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"`
	const head = `dimension="pack",fact="storage.pack.voltage",freshness="fresh",pack="helianthus.pack.storage",promotion="promoted",qualification="qualified",quality="good",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"`
	state := `helianthus_semantic_fact_state{availability="available",` + head + `} 1`
	staleState := strings.Replace(state, `freshness="fresh"`, `freshness="stale"`, 1)
	publication := func(id semreg.SnapshotID, freshness semreg.Freshness, conflicts int, received semreg.Int64, volts string) SemanticMetricsDomain {
		domain := semanticMetricsFixture("storage", true, freshness, semreg.AvailabilityAvailable, semreg.ValidityGood, conflicts)
		domain.Snapshot.SnapshotID, domain.Evaluation.SnapshotID, domain.Projection.SnapshotID = id, id, id
		domain.Snapshot.Facts[0].Candidates[0].Times.ReceivedAt.UnixNanoseconds = received
		domain.Snapshot.Facts[0].Candidates[0].Value.Quantity.Number.Coefficient = volts
		return domain
	}
	fresh := publication("snapshot:fresh", semreg.FreshnessFresh, 0, "100000000000", "52")
	stale := publication("snapshot:stale", semreg.FreshnessStale, 0, "41000000000", "48")
	conflicted := publication("snapshot:conflicted", semreg.FreshnessFresh, 1, "41000000000", "48")
	for _, tc := range []struct {
		name   string
		others []SemanticMetricsDomain
		want   []string
	}{
		{"stale", []SemanticMetricsDomain{stale}, []string{
			`helianthus_semantic_evidence_age{` + key + `,unit="seconds"} 1`,
			state,
			staleState,
			`helianthus_semantic_fact_value{` + key + `,unit="unit.volt"} 52`,
			`helianthus_semantic_open_conflicts{` + key + `} 0`,
			`helianthus_semantic_render_overflow 2`,
		}},
		{"stale and conflicted", []SemanticMetricsDomain{stale, conflicted}, []string{
			`helianthus_semantic_evidence_age{` + key + `,unit="seconds"} 60`,
			state,
			staleState,
			`helianthus_semantic_open_conflicts{` + key + `} 1`,
			`helianthus_semantic_render_overflow 5`,
		}},
		{"conflicted", []SemanticMetricsDomain{conflicted}, []string{
			`helianthus_semantic_evidence_age{` + key + `,unit="seconds"} 60`,
			state,
			`helianthus_semantic_open_conflicts{` + key + `} 1`,
			`helianthus_semantic_render_overflow 3`,
		}},
	} {
		for order, domains := range map[string][]SemanticMetricsDomain{"fresh first": append([]SemanticMetricsDomain{fresh}, tc.others...), "fresh last": append(slices.Clone(tc.others), fresh)} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				if got := semanticFactLines(domains); !slices.Equal(got, tc.want) {
					t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
				}
			})
		}
	}
}

// TestSemanticPrometheusSharedSymbolIsTheCurrentOne: two publications state the
// operating state of one inverter, a symbol without a value sample. The current
// statement gives the age in either order, and each state keeps its series.
// Production mutations caught: the presence of a value sample taken as currency,
// which keeps the age of the first statement, here a stale one; the state series
// of either statement dropped.
func TestSemanticPrometheusSharedSymbolIsTheCurrentOne(t *testing.T) {
	const key = `dimension="inverter",fact="pv.status.operating",pack="helianthus.pack.pv",resource="resource:inverter.synthetic",resource_kind="resource.inverter"`
	publication := func(id semreg.SnapshotID, freshness semreg.Freshness, received semreg.Int64) SemanticMetricsDomain {
		domain := semanticMetricsFixture("pv", true, freshness, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		semanticPVFixtureAs(&domain, "projection.gateway.pv.inverter.operating_state", "pv.status.operating", "pv.dimension.inverter", "resource:inverter.synthetic", "unit.watt")
		value := semanticSymbolQualifier("pv.status.operating", "generating", true)
		domain.Snapshot.Facts[0].Candidates[0].Value = &value
		domain.Snapshot.Facts[0].Candidates[0].Times.ReceivedAt.UnixNanoseconds = received
		domain.Snapshot.SnapshotID, domain.Evaluation.SnapshotID, domain.Projection.SnapshotID = id, id, id
		return domain
	}
	fresh, stale := publication("snapshot:fresh", semreg.FreshnessFresh, "100000000000"), publication("snapshot:stale", semreg.FreshnessStale, "41000000000")
	want := []string{
		`helianthus_semantic_evidence_age{` + key + `,unit="seconds"} 1`,
		`helianthus_semantic_fact_state{availability="available",dimension="inverter",fact="pv.status.operating",freshness="fresh",pack="helianthus.pack.pv",promotion="promoted",qualification="qualified",quality="good",resource="resource:inverter.synthetic",resource_kind="resource.inverter"} 1`,
		`helianthus_semantic_fact_state{availability="available",dimension="inverter",fact="pv.status.operating",freshness="stale",pack="helianthus.pack.pv",promotion="promoted",qualification="qualified",quality="good",resource="resource:inverter.synthetic",resource_kind="resource.inverter"} 1`,
		`helianthus_semantic_open_conflicts{` + key + `} 0`,
		`helianthus_semantic_render_overflow 2`,
	}
	for order, domains := range map[string][]SemanticMetricsDomain{"fresh first": {fresh, stale}, "stale first": {stale, fresh}} {
		t.Run(order, func(t *testing.T) {
			if got := semanticFactLines(domains); !slices.Equal(got, want) {
				t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

// TestSemanticPrometheusSharedFactKeepsTheValueOfEachUnit: two publications
// state the charge of one battery, one as a ratio and one as a percent. The unit
// labels make the values two series, and both stay while both are current. A
// statement that is stale has no value, and an open conflict withholds both. When
// only one of two current statements has a comparable receipt time, its age stays
// in either order, and a value of the same unit comes from that statement too.
// Production mutations caught: the value of the other unit dropped with its
// publication; a value taken over beside a conflict; a series written twice; a
// value taken over that still counts as withheld; the only evidence age dropped
// because the statement without one came first; that age put beside the value of
// the other publication; a value that is absent because of a conflict counted as
// a repeated series, in one order or in both; the age of the healthy statement
// dropped beside a conflicted one without an age; the age of a stale statement
// added by a conflict although the current statement has none.
func TestSemanticPrometheusSharedFactKeepsTheValueOfEachUnit(t *testing.T) {
	const key = `dimension="pack",fact="storage.state.soc",pack="helianthus.pack.storage",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"`
	const state = `helianthus_semantic_fact_state{availability="available",dimension="pack",fact="storage.state.soc",freshness="fresh",pack="helianthus.pack.storage",promotion="promoted",qualification="qualified",quality="good",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"} 1`
	const age = `helianthus_semantic_evidence_age{` + key + `,unit="seconds"} 1`
	staleState := strings.Replace(state, `freshness="fresh"`, `freshness="stale"`, 1)
	const noConflict = `helianthus_semantic_open_conflicts{` + key + `} 0`
	const ratioValue = `helianthus_semantic_fact_value{` + key + `,unit="unit.ratio"} 0.5`
	const percentValue = `helianthus_semantic_fact_value{` + key + `,unit="ratio"} 0.75`
	publication := func(id semreg.SnapshotID, freshness semreg.Freshness, conflicts int, number semreg.Decimal, unit semreg.DefinitionID) SemanticMetricsDomain {
		domain := semanticMetricsFixture("storage", true, freshness, semreg.AvailabilityAvailable, semreg.ValidityGood, conflicts)
		domain.Snapshot.Facts[0].Key.FactID = "storage.state.soc"
		domain.Snapshot.Facts[0].Candidates[0].Key.FactID = "storage.state.soc"
		domain.Snapshot.Facts[0].Candidates[0].Value.Quantity = &semreg.Quantity{Number: number, Unit: unit}
		domain.Projection.Dispositions[0].ItemID = "storage.state.soc"
		domain.Projection.Dispositions[0].SourceKeys[0].FactID = "storage.state.soc"
		domain.Snapshot.SnapshotID, domain.Evaluation.SnapshotID, domain.Projection.SnapshotID = id, id, id
		return domain
	}
	half, percent := semreg.Decimal{Coefficient: "5", Exponent10: -1}, semreg.Decimal{Coefficient: "75"}
	ratio := publication("snapshot:ratio", semreg.FreshnessFresh, 0, half, "unit.ratio")
	repeated := publication("snapshot:repeated", semreg.FreshnessFresh, 0, half, "unit.ratio")
	fresh := publication("snapshot:percent", semreg.FreshnessFresh, 0, percent, "unit.percent")
	stale := publication("snapshot:stale", semreg.FreshnessStale, 0, percent, "unit.percent")
	conflicted := publication("snapshot:conflicted", semreg.FreshnessFresh, 1, percent, "unit.percent")
	conflictedUnaged := publication("snapshot:conflicted-unaged", semreg.FreshnessFresh, 1, percent, "unit.percent")
	conflictedUnaged.Snapshot.Facts[0].Candidates[0].Times.ReceivedAt.ClockID = "clock.monotonic"
	unaged := publication("snapshot:unaged", semreg.FreshnessFresh, 0, half, "unit.ratio")
	unaged.Snapshot.Facts[0].Candidates[0].Times.ReceivedAt.ClockID = "clock.monotonic"
	unagedOther := publication("snapshot:unaged-other", semreg.FreshnessFresh, 0, semreg.Decimal{Coefficient: "25", Exponent10: -2}, "unit.ratio")
	unagedOther.Snapshot.Facts[0].Candidates[0].Times.ReceivedAt.ClockID = "clock.monotonic"
	for _, tc := range []struct {
		name    string
		domains []SemanticMetricsDomain
		want    []string
	}{
		{"both current", []SemanticMetricsDomain{ratio, fresh}, []string{age, state, percentValue, ratioValue, noConflict, "helianthus_semantic_render_overflow 3"}},
		{"a third repeats a unit", []SemanticMetricsDomain{ratio, fresh, repeated}, []string{age, state, percentValue, ratioValue, noConflict, "helianthus_semantic_render_overflow 7"}},
		{"one stale", []SemanticMetricsDomain{ratio, stale}, []string{age, state, staleState, ratioValue, noConflict, "helianthus_semantic_render_overflow 2"}},
		{"one without an age", []SemanticMetricsDomain{unaged, fresh}, []string{age, state, percentValue, ratioValue, noConflict, "helianthus_semantic_render_overflow 2"}},
		{"one without an age and the same unit", []SemanticMetricsDomain{unagedOther, ratio}, []string{age, state, ratioValue, noConflict, "helianthus_semantic_render_overflow 3"}},
		{"one conflicted", []SemanticMetricsDomain{ratio, conflicted}, []string{age, state, `helianthus_semantic_open_conflicts{` + key + `} 1`, "helianthus_semantic_render_overflow 3"}},
		{"two of a unit and one conflicted", []SemanticMetricsDomain{ratio, repeated, conflicted}, []string{age, state, `helianthus_semantic_open_conflicts{` + key + `} 1`, "helianthus_semantic_render_overflow 6"}},
		{"one conflicted without an age", []SemanticMetricsDomain{ratio, conflictedUnaged}, []string{age, state, `helianthus_semantic_open_conflicts{` + key + `} 1`, "helianthus_semantic_render_overflow 2"}},
		{"the current one without an age", []SemanticMetricsDomain{unaged, stale}, []string{state, staleState, ratioValue, noConflict, "helianthus_semantic_render_overflow 1"}},
		{"the current one and the conflicted one without an age", []SemanticMetricsDomain{unaged, stale, conflictedUnaged}, []string{state, staleState, `helianthus_semantic_open_conflicts{` + key + `} 1`, "helianthus_semantic_render_overflow 3"}},
	} {
		for _, order := range []string{"forward", "reverse"} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				domains := slices.Clone(tc.domains)
				if order == "reverse" {
					slices.Reverse(domains)
				}
				if got := semanticFactLines(domains); !slices.Equal(got, tc.want) {
					t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
				}
			})
		}
	}
}

// TestSemanticPrometheusConflictStaysWithItsFact: the scope of an open conflict
// is the canonical fact. A publication that states a conflict about another
// resource, another fact, or a key that differs from the healthy one only in its
// pack version or qualifier leaves every sample of the healthy publication as it
// is, in either order and after either publication is withdrawn. A conflict about
// the same key withholds the healthy value until it is withdrawn. Production
// mutations caught: the rows of two resources or two facts taken for one; a key
// that the schema of its item does not own rendered as a conflict of the fact
// that has the same labels; the conflict kept after its publication is gone.
func TestSemanticPrometheusConflictStaysWithItsFact(t *testing.T) {
	labels := func(fact, resource string) string {
		return `dimension="pack",fact="` + fact + `",pack="helianthus.pack.storage",resource="` + resource + `",resource_kind="resource.battery_pack"`
	}
	stated := func(fact, resource, age string) []string {
		return []string{
			`helianthus_semantic_evidence_age{` + labels(fact, resource) + `,unit="seconds"} ` + age,
			`helianthus_semantic_fact_state{availability="available",dimension="pack",fact="` + fact + `",freshness="fresh",pack="helianthus.pack.storage",promotion="promoted",qualification="qualified",quality="good",resource="` + resource + `",resource_kind="resource.battery_pack"} 1`,
		}
	}
	const voltage, soc, pack, other = "storage.pack.voltage", "storage.state.soc", "resource:pack.synthetic", "resource:pack.other"
	const dimension = semreg.DefinitionID("storage.dimension.pack")
	conflict := func(fact, resource string) string {
		return `helianthus_semantic_open_conflicts{` + labels(fact, resource) + `} 1`
	}
	const rejected = "helianthus_semantic_render_overflow 1"
	healthy := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	alone := append(stated(voltage, pack, "1"),
		`helianthus_semantic_fact_value{`+labels(voltage, pack)+`,unit="unit.volt"} 42`,
		`helianthus_semantic_open_conflicts{`+labels(voltage, pack)+`} 0`)
	// conflicted has two candidates with different values. Its owner selects one
	// of them; without an owner none is presented.
	conflicted := func(version semreg.SemanticVersion, fact semreg.DefinitionID, qualifier semreg.DefinitionID, resource string, owner semreg.SourceID) SemanticMetricsDomain {
		domain := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		key := semreg.FactKey{PackID: "helianthus.pack.storage", PackVersion: version, FactID: fact, Dimensions: []semreg.Dimension{semanticTextQualifier(qualifier, resource)}}
		domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture(semreg.ResourceID(resource), "resource.battery_pack", "")}
		if fact == soc {
			domain.Snapshot.Facts[0].Candidates[0].Value.Quantity.Unit = "unit.ratio"
		}
		domain.Snapshot.Facts[0].Key, domain.Snapshot.Facts[0].Candidates[0].Key = key, key
		domain.Projection.Dispositions[0].ItemID, domain.Projection.Dispositions[0].SourceKeys[0] = fact, key
		addSemanticSourceCandidate(&domain, "source:first", "source:second", "43", 91, semreg.FreshnessFresh)
		domain.Owner = owner
		return domain
	}
	check := func(t *testing.T, step string, want []string, domains ...SemanticMetricsDomain) {
		t.Helper()
		want = slices.Clone(want)
		slices.Sort(want)
		if got := semanticFactLines(domains); !slices.Equal(got, want) {
			t.Fatalf("%s:\n%s\nwant:\n%s", step, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
	for _, tc := range []struct {
		name      string
		version   semreg.SemanticVersion
		fact      semreg.DefinitionID
		qualifier semreg.DefinitionID
		resource  string
		// presented and unpresented are the samples of the conflicted
		// publication with and without a selected candidate.
		presented, unpresented []string
	}{
		{"another resource", "1.1.0", voltage, dimension, other, append(stated(voltage, other, "10"), conflict(voltage, other)), []string{conflict(voltage, other)}},
		{"another fact", "1.1.0", soc, dimension, pack, append(stated(soc, pack, "10"), conflict(soc, pack)), []string{conflict(soc, pack)}},
		{"another pack version", "2.0.0", voltage, dimension, pack, []string{rejected}, []string{rejected}},
		{"another qualifier", "1.1.0", voltage, "storage.dimension.module", pack, []string{rejected}, []string{rejected}},
	} {
		for _, owner := range []semreg.SourceID{"source:second", ""} {
			own, shape := tc.presented, "presented"
			if owner == "" {
				own, shape = tc.unpresented, "unpresented"
			}
			t.Run(tc.name+"/"+shape, func(t *testing.T) {
				beside := conflicted(tc.version, tc.fact, tc.qualifier, tc.resource, owner)
				both := append(slices.Clone(alone), own...)
				check(t, "healthy first", both, healthy, beside)
				check(t, "conflicted first", both, beside, healthy)
				check(t, "conflicted withdrawn", alone, healthy)
				check(t, "healthy withdrawn", own, beside)
			})
		}
	}
	t.Run("same key", func(t *testing.T) {
		beside := conflicted("1.1.0", voltage, dimension, pack, "source:second")
		own := append(stated(voltage, pack, "10"), conflict(voltage, pack))
		both := append(slices.Clone(own), "helianthus_semantic_render_overflow 3")
		check(t, "healthy first", both, healthy, beside)
		check(t, "conflicted first", both, beside, healthy)
		check(t, "conflicted withdrawn", alone, healthy)
		check(t, "healthy withdrawn", own, beside)
	})
	t.Run("same key/unpresented", func(t *testing.T) {
		beside := conflicted("1.1.0", voltage, dimension, pack, "")
		both := append(stated(voltage, pack, "1"), conflict(voltage, pack), rejected)
		check(t, "healthy first", both, healthy, beside)
		check(t, "conflicted first", both, beside, healthy)
		check(t, "conflicted withdrawn", alone, healthy)
		check(t, "healthy withdrawn", []string{conflict(voltage, pack)}, beside)
	})
}

// TestSemanticPrometheusSharedFactIsIndependentOfTheOrder: three current
// publications state the charge of one battery: a percent with an evidence age, a
// ratio without one and a ratio with one. Each value series comes from the best
// statement of its unit, so the ratio with an age stands in every order, as it
// does when the percent is withdrawn. Production mutation caught: the ratio
// without an age added to the percent before the other ratio is seen, which then
// counts as already present.
func TestSemanticPrometheusSharedFactIsIndependentOfTheOrder(t *testing.T) {
	const key = `dimension="pack",fact="storage.state.soc",pack="helianthus.pack.storage",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"`
	const ratioValue = `helianthus_semantic_fact_value{` + key + `,unit="unit.ratio"} 0.5`
	const percentValue = `helianthus_semantic_fact_value{` + key + `,unit="ratio"} 0.75`
	shared := []string{
		`helianthus_semantic_evidence_age{` + key + `,unit="seconds"} 1`,
		`helianthus_semantic_fact_state{availability="available",dimension="pack",fact="storage.state.soc",freshness="fresh",pack="helianthus.pack.storage",promotion="promoted",qualification="qualified",quality="good",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"} 1`,
		`helianthus_semantic_open_conflicts{` + key + `} 0`,
	}
	publication := func(id semreg.SnapshotID, number semreg.Decimal, unit, clock semreg.DefinitionID) SemanticMetricsDomain {
		domain := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		semanticPVFixtureAs(&domain, "storage.state.soc", "storage.state.soc", "storage.dimension.pack", "resource:pack.synthetic", unit)
		domain.Snapshot.Facts[0].Candidates[0].Value.Quantity.Number = number
		domain.Snapshot.Facts[0].Candidates[0].Times.ReceivedAt.ClockID = clock
		domain.Snapshot.SnapshotID, domain.Evaluation.SnapshotID, domain.Projection.SnapshotID = id, id, id
		return domain
	}
	percent := publication("snapshot:percent", semreg.Decimal{Coefficient: "75"}, "unit.percent", "clock.utc")
	unaged := publication("snapshot:unaged", semreg.Decimal{Coefficient: "25", Exponent10: -2}, "unit.ratio", "clock.monotonic")
	ratio := publication("snapshot:ratio", semreg.Decimal{Coefficient: "5", Exponent10: -1}, "unit.ratio", "clock.utc")
	three := append(slices.Clone(shared), percentValue, ratioValue, "helianthus_semantic_render_overflow 6")
	two := append(slices.Clone(shared), ratioValue, "helianthus_semantic_render_overflow 3")
	for _, tc := range []struct {
		name    string
		domains []SemanticMetricsDomain
		want    []string
	}{
		{"percent, unaged, ratio", []SemanticMetricsDomain{percent, unaged, ratio}, three},
		{"percent, ratio, unaged", []SemanticMetricsDomain{percent, ratio, unaged}, three},
		{"unaged, percent, ratio", []SemanticMetricsDomain{unaged, percent, ratio}, three},
		{"unaged, ratio, percent", []SemanticMetricsDomain{unaged, ratio, percent}, three},
		{"ratio, percent, unaged", []SemanticMetricsDomain{ratio, percent, unaged}, three},
		{"ratio, unaged, percent", []SemanticMetricsDomain{ratio, unaged, percent}, three},
		{"percent withdrawn", []SemanticMetricsDomain{unaged, ratio}, two},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := slices.Clone(tc.want)
			slices.Sort(want)
			if got := semanticFactLines(tc.domains); !slices.Equal(got, want) {
				t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

// TestSemanticPrometheusConflictCoversEveryLabelOfItsFact: two publications give
// one phase resource different slots, so the same canonical fact key has two
// dimension labels. An open conflict that either states, with or without a
// presented candidate, withholds the value under both labels and is counted under
// both, in either order. Without a conflict both values stay, and a conflict
// about another phase resource changes nothing. Production mutations caught: the
// scope of a conflict taken from the labels, which exports the value of the other
// slot; a count of 0 beside a value that the conflict withholds; the state or age
// of the other slot dropped with its value.
func TestSemanticPrometheusConflictCoversEveryLabelOfItsFact(t *testing.T) {
	const phase, other = "resource:phase.synthetic", "resource:phase.other"
	labels := func(slot, resource string) string {
		return `dimension="phase_` + strings.ToLower(slot) + `",fact="pv.ac.current",pack="helianthus.pack.pv",resource="` + resource + `",resource_kind="resource.phase"`
	}
	conflict := func(slot, resource, count string) string {
		return `helianthus_semantic_open_conflicts{` + labels(slot, resource) + `} ` + count
	}
	value := func(slot, resource, amperes string) string {
		return `helianthus_semantic_fact_value{` + labels(slot, resource) + `,unit="unit.ampere"} ` + amperes
	}
	stated := func(slot, resource, age string) []string {
		return []string{
			`helianthus_semantic_evidence_age{` + labels(slot, resource) + `,unit="seconds"} ` + age,
			`helianthus_semantic_fact_state{availability="available",dimension="phase_` + strings.ToLower(slot) + `",fact="pv.ac.current",freshness="fresh",pack="helianthus.pack.pv",promotion="promoted",qualification="qualified",quality="good",resource="` + resource + `",resource_kind="resource.phase"} 1`,
		}
	}
	publication := func(slot, resource, amperes string) SemanticMetricsDomain {
		domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		item := map[string]string{"L1": "phase_a", "L2": "phase_b"}[slot]
		semanticPVFixtureAs(&domain, "projection.gateway.pv.inverter.ac.current."+item, "pv.ac.current", "pv.dimension.phase", resource, "unit.ampere")
		domain.Snapshot.Facts[0].Candidates[0].Value.Quantity.Number.Coefficient = amperes
		domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture(semreg.ResourceID(resource), "resource.phase", slot)}
		return domain
	}
	conflicted := func(slot, resource string, owner semreg.SourceID) SemanticMetricsDomain {
		domain := publication(slot, resource, "8")
		addSemanticSourceCandidate(&domain, "source:first", "source:second", "9", 91, semreg.FreshnessFresh)
		domain.Owner = owner
		return domain
	}
	join := func(parts ...[]string) []string {
		lines := slices.Concat(parts...)
		slices.Sort(lines)
		return lines
	}
	for _, slots := range [][2]string{{"L1", "L2"}, {"L2", "L1"}} {
		own, sibling := slots[0], slots[1]
		healthy := publication(own, phase, "7")
		alone := join(stated(own, phase, "1"), []string{value(own, phase, "7"), conflict(own, phase, "0")})
		withheld := append(stated(own, phase, "1"), conflict(own, phase, "1"))
		for _, tc := range []struct {
			name   string
			beside SemanticMetricsDomain
			want   []string
		}{
			{"presented", conflicted(sibling, phase, "source:second"), join(withheld, stated(sibling, phase, "10"), []string{conflict(sibling, phase, "1")})},
			{"unpresented", conflicted(sibling, phase, ""), join(withheld, []string{conflict(sibling, phase, "1")})},
			{"no conflict", publication(sibling, phase, "8"), join(alone, stated(sibling, phase, "1"), []string{value(sibling, phase, "8"), conflict(sibling, phase, "0")})},
			{"another phase", conflicted(sibling, other, "source:second"), join(alone, stated(sibling, other, "10"), []string{conflict(sibling, other, "1")})},
		} {
			for _, step := range []struct {
				name    string
				domains []SemanticMetricsDomain
				want    []string
			}{
				{"healthy first", []SemanticMetricsDomain{healthy, tc.beside}, tc.want},
				{"healthy last", []SemanticMetricsDomain{tc.beside, healthy}, tc.want},
				{"sibling withdrawn", []SemanticMetricsDomain{healthy}, alone},
			} {
				t.Run(own+"/"+tc.name+"/"+step.name, func(t *testing.T) {
					if got := semanticFactLines(step.domains); !slices.Equal(got, step.want) {
						t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(step.want, "\n"))
					}
				})
			}
		}
	}
}

// TestSemanticPrometheusConflictNeedsNoRenderableCandidate: one publication has
// an open conflict about the operating state of an inverter and presents a state
// that the target does not name, or none. The conflict is a property of the fact
// key, so it is on the scrape beside a healthy publication in either order and
// alone, and it is gone after its publication is withdrawn. The healthy one keeps
// its state and age throughout. A state that the pack
// declares is not invalid input; one that it does not declare still counts, and
// neither has a state, age or value series. A key that the item does not own
// states no conflict. Production mutations caught: the conflict dropped with the
// candidate, which leaves the 0 of the healthy publication; the age of the healthy
// publication dropped while the conflict is open; a withheld item that
// drops the conflict; a declared state counted, or an undeclared one not counted;
// the conflict stated for the fact with the same labels in another pack version.
func TestSemanticPrometheusConflictNeedsNoRenderableCandidate(t *testing.T) {
	const item, fact, inverter, other = "projection.gateway.pv.inverter.operating_state", "pv.status.operating", "resource:inverter.synthetic", "resource:inverter.other"
	labels := func(resource string) string {
		return `dimension="inverter",fact="pv.status.operating",pack="helianthus.pack.pv",resource="` + resource + `",resource_kind="resource.inverter"`
	}
	conflict := func(resource string) string { return `helianthus_semantic_open_conflicts{` + labels(resource) + `} 1` }
	overflow := func(count int) string { return "helianthus_semantic_render_overflow " + strconv.Itoa(count) }
	const state = `helianthus_semantic_fact_state{availability="available",dimension="inverter",fact="pv.status.operating",freshness="fresh",pack="helianthus.pack.pv",promotion="promoted",qualification="qualified",quality="good",resource="resource:inverter.synthetic",resource_kind="resource.inverter"} 1`
	alone := []string{`helianthus_semantic_evidence_age{` + labels(inverter) + `,unit="seconds"} 1`, state, `helianthus_semantic_open_conflicts{` + labels(inverter) + `} 0`}
	publication := func(resource string, version semreg.SemanticVersion, tokens ...string) SemanticMetricsDomain {
		domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		semanticPVFixtureAs(&domain, item, fact, "pv.dimension.inverter", resource, "unit.watt")
		domain.Snapshot.Resources[0].ResourceID = semreg.ResourceID(resource)
		if len(tokens) > 1 {
			// The second candidate states another quantity, which opens the conflict.
			addSemanticSourceCandidate(&domain, "source:first", "source:second", "43", 91, semreg.FreshnessFresh)
		}
		envelope := &domain.Snapshot.Facts[0]
		envelope.Key.PackVersion, domain.Projection.Dispositions[0].SourceKeys[0].PackVersion = version, version
		for index, token := range tokens {
			value := semanticSymbolQualifier(fact, token, true)
			envelope.Candidates[index].Key.PackVersion, envelope.Candidates[index].Value = version, &value
		}
		return domain
	}
	conflicted := func(owner semreg.SourceID, resource string, version semreg.SemanticVersion, tokens ...string) SemanticMetricsDomain {
		domain := publication(resource, version, tokens...)
		domain.Owner = owner
		return domain
	}
	// The generating candidate is stale, so the policy selects the other one.
	selected := conflicted("", inverter, "1.0.0", "generating", "standby")
	selected.Evaluation.Facts[0].Freshness = semreg.FreshnessStale
	// No candidate states the generating state, so the item is withheld and
	// names no source key.
	withheld := conflicted("source:second", inverter, "1.0.0", "idle", "standby")
	withheld.Projection.Dispositions[0].Outcome, withheld.Projection.Dispositions[0].SourceKeys = projection.ProjectionWithheld, nil
	unevaluated := conflicted("source:second", inverter, "1.0.0", "standby", "generating")
	unevaluated.Evaluation.Facts = unevaluated.Evaluation.Facts[:1]

	healthy := publication(inverter, "1.0.0", "generating")
	shared := []string{alone[0], state, conflict(inverter)}
	for _, tc := range []struct {
		name      string
		beside    SemanticMetricsDomain
		own, both []string
	}{
		{"owned standby", conflicted("source:second", inverter, "1.0.0", "generating", "standby"), []string{conflict(inverter)}, append(slices.Clone(shared), overflow(1))},
		{"selected standby", selected, []string{conflict(inverter)}, append(slices.Clone(shared), overflow(1))},
		{"withheld item", withheld, []string{conflict(inverter)}, append(slices.Clone(shared), overflow(1))},
		{"undeclared state", conflicted("source:second", inverter, "1.0.0", "generating", "asset:private"), []string{conflict(inverter), overflow(1)}, append(slices.Clone(shared), overflow(2))},
		{"no evaluation", unevaluated, []string{conflict(inverter), overflow(1)}, append(slices.Clone(shared), overflow(2))},
		{"another inverter", conflicted("source:second", other, "1.0.0", "generating", "standby"), []string{conflict(other)}, append(slices.Clone(alone), conflict(other))},
		{"another pack version", conflicted("source:second", inverter, "2.0.0", "generating", "standby"), []string{overflow(1)}, append(slices.Clone(alone), overflow(1))},
	} {
		for _, step := range []struct {
			name    string
			domains []SemanticMetricsDomain
			want    []string
		}{
			{"healthy first", []SemanticMetricsDomain{healthy, tc.beside}, tc.both},
			{"conflicted first", []SemanticMetricsDomain{tc.beside, healthy}, tc.both},
			{"conflicted withdrawn", []SemanticMetricsDomain{healthy}, alone},
			{"healthy withdrawn", []SemanticMetricsDomain{tc.beside}, tc.own},
		} {
			t.Run(tc.name+"/"+step.name, func(t *testing.T) {
				want := slices.Clone(step.want)
				slices.Sort(want)
				if got := semanticFactLines(step.domains); !slices.Equal(got, want) {
					t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
				}
			})
		}
	}
}

// TestSemanticPrometheusConflictNeedsNoLabelOfItsPublication: a publication has an
// open conflict about a phase fact and anchors the phase in a slot that the target
// does not name. The canonical fact key names the resource and not its slot, so the
// conflict withholds the value of another publication of the same key and is counted
// under the labels of that one, for each phase and fact of the target and in either
// order. A conflict about another key, or one of a publication that is not admitted,
// changes nothing. The slot never becomes a label. Production mutations caught: the
// conflict dropped without a label; the slot read as a phase; a conflict matched by
// less than the complete key; a withdrawn subject, one of another kind, or a
// publication that is unavailable or incoherent accepted.
func TestSemanticPrometheusConflictNeedsNoLabelOfItsPublication(t *testing.T) {
	const phase, other = "resource:phase.synthetic", "resource:phase.other"
	const phaseQualifier = "pv.dimension.phase"
	type publisher struct {
		item, fact string
		unit       semreg.DefinitionID
	}
	current := publisher{"projection.gateway.pv.inverter.ac.current.", "pv.ac.current", "unit.ampere"}
	voltage := publisher{"projection.gateway.pv.inverter.ac.voltage.", "pv.ac.voltage", "unit.volt"}
	publication := func(p publisher, item, qualifier, resource, slot string) SemanticMetricsDomain {
		domain := semanticMetricsFixture("pv", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		semanticPVFixtureAs(&domain, p.item+item, p.fact, qualifier, resource, p.unit)
		domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture(semreg.ResourceID(resource), "resource.phase", slot)}
		return domain
	}
	// conflicted has no item for its phase, as the projection of the host has none.
	conflicted := func(p publisher, qualifier, resource, slot string, owner semreg.SourceID) SemanticMetricsDomain {
		domain := publication(p, "phase_a", qualifier, resource, slot)
		addSemanticSourceCandidate(&domain, "source:first", "source:second", "43", 91, semreg.FreshnessFresh)
		domain.Owner = owner
		domain.Projection.Dispositions[0].Outcome, domain.Projection.Dispositions[0].SourceKeys = projection.ProjectionWithheld, nil
		return domain
	}
	changed := func(change func(*SemanticMetricsDomain)) SemanticMetricsDomain {
		domain := conflicted(current, phaseQualifier, phase, "phase-a", "source:second")
		change(&domain)
		return domain
	}
	const rejected = "helianthus_semantic_render_overflow 1"
	check := func(t *testing.T, step string, want []string, domains ...SemanticMetricsDomain) {
		t.Helper()
		want = slices.Clone(want)
		slices.Sort(want)
		if got := semanticFactLines(domains); !slices.Equal(got, want) {
			t.Fatalf("%s:\n%s\nwant:\n%s", step, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
	for _, p := range []publisher{current, voltage} {
		for _, slot := range [][3]string{{"L1", "phase_a", "phase_l1"}, {"L2", "phase_b", "phase_l2"}, {"L3", "phase_c", "phase_l3"}} {
			labels := `dimension="` + slot[2] + `",fact="` + p.fact + `",pack="helianthus.pack.pv",resource="` + phase + `",resource_kind="resource.phase"`
			stated := []string{
				`helianthus_semantic_evidence_age{` + labels + `,unit="seconds"} 1`,
				`helianthus_semantic_fact_state{availability="available",dimension="` + slot[2] + `",fact="` + p.fact + `",freshness="fresh",pack="helianthus.pack.pv",promotion="promoted",qualification="qualified",quality="good",resource="` + phase + `",resource_kind="resource.phase"} 1`,
			}
			conflict := `helianthus_semantic_open_conflicts{` + labels + `} `
			healthy := publication(p, slot[1], phaseQualifier, phase, slot[0])
			alone := append(slices.Clone(stated), `helianthus_semantic_fact_value{`+labels+`,unit="`+string(p.unit)+`"} 42`, conflict+"0")
			withheld := append(slices.Clone(stated), conflict+"1")
			sibling := map[string]publisher{current.fact: voltage, voltage.fact: current}[p.fact]
			another := func(version semreg.SemanticVersion) SemanticMetricsDomain {
				domain := conflicted(p, phaseQualifier, phase, "phase-a", "source:second")
				domain.Snapshot.Facts[0].Key.PackVersion = version
				for index := range domain.Snapshot.Facts[0].Candidates {
					domain.Snapshot.Facts[0].Candidates[index].Key.PackVersion = version
				}
				return domain
			}
			for _, tc := range []struct {
				name   string
				beside SemanticMetricsDomain
				want   []string
			}{
				{"presented", conflicted(p, phaseQualifier, phase, "phase-a", "source:second"), withheld},
				{"unpresented", conflicted(p, phaseQualifier, phase, "phase-a", ""), withheld},
				{"slot in another case", conflicted(p, phaseQualifier, phase, strings.ToLower(slot[0]), "source:second"), withheld},
				{"another resource", conflicted(p, phaseQualifier, other, "phase-a", "source:second"), alone},
				{"another fact", conflicted(sibling, phaseQualifier, phase, "phase-a", "source:second"), alone},
				{"another qualifier", conflicted(p, "pv.dimension.input", phase, "phase-a", "source:second"), alone},
				{"another pack version", another("2.0.0"), alone},
			} {
				t.Run(p.fact+"/"+slot[0]+"/"+tc.name, func(t *testing.T) {
					check(t, "healthy first", tc.want, healthy, tc.beside)
					check(t, "conflicted first", tc.want, tc.beside, healthy)
					check(t, "conflicted withdrawn", alone, healthy)
					check(t, "healthy withdrawn", nil, tc.beside)
				})
			}
			if p != current {
				continue
			}
			for _, tc := range []struct {
				name   string
				beside SemanticMetricsDomain
				extra  []string
			}{
				{"withdrawn resource", changed(func(d *SemanticMetricsDomain) { d.Snapshot.Resources[0].State = semreg.ResourceWithdrawn }), nil},
				{"resource of another kind", changed(func(d *SemanticMetricsDomain) { d.Snapshot.Resources[0].Kind = "resource.inverter" }), nil},
				{"unavailable", changed(func(d *SemanticMetricsDomain) { d.Available = false }), nil},
				{"incoherent", changed(func(d *SemanticMetricsDomain) { d.Evaluation.SnapshotID = "snapshot:other" }), []string{rejected}},
			} {
				t.Run(p.fact+"/"+slot[0]+"/"+tc.name, func(t *testing.T) {
					want := append(slices.Clone(alone), tc.extra...)
					check(t, "healthy first", want, healthy, tc.beside)
					check(t, "conflicted first", want, tc.beside, healthy)
				})
			}
		}
	}
}

func TestSemanticPrometheusConflictWithholdsFactWithoutItem(t *testing.T) {
	const labels = `dimension="storage.dimension.pack",fact="storage.energy.nominal_capacity",pack="helianthus.pack.storage",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"`
	const value = `helianthus_semantic_fact_value{` + labels + `,unit="unit.joule"} 42`
	const conflict = `helianthus_semantic_open_conflicts{` + labels + `} `
	publication := func(id semreg.SnapshotID) SemanticMetricsDomain {
		domain := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		envelope := &domain.Snapshot.Facts[0]
		envelope.Key.FactID = "storage.energy.nominal_capacity"
		envelope.Candidates[0].Key = envelope.Key
		envelope.Candidates[0].Value.Quantity.Unit = "unit.joule"
		domain.Snapshot.SnapshotID, domain.Evaluation.SnapshotID = id, id
		domain.Projection = projection.ProjectionReport{SnapshotID: id}
		return domain
	}
	healthy, conflicted := publication("snapshot:healthy"), publication("snapshot:conflicted")
	addSemanticSourceCandidate(&conflicted, "source:first", "source:second", "43", 91, semreg.FreshnessFresh)
	for _, tc := range []struct {
		name    string
		domains []SemanticMetricsDomain
		want    []string
	}{
		{"healthy first", []SemanticMetricsDomain{healthy, conflicted}, []string{conflict + "1"}},
		{"conflicted first", []SemanticMetricsDomain{conflicted, healthy}, []string{conflict + "1"}},
		{"conflicted withdrawn", []SemanticMetricsDomain{healthy}, []string{value, conflict + "0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []string
			for _, line := range semanticFactLines(tc.domains) {
				if strings.HasPrefix(line, "helianthus_semantic_fact_value{") || strings.HasPrefix(line, "helianthus_semantic_open_conflicts{") {
					got = append(got, line)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("value and conflict samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

func TestSemanticPrometheusDetachedStorageConflictDoesNotAffectHealthyPublisher(t *testing.T) {
	const labels = `dimension="pack",fact="storage.pack.voltage",pack="helianthus.pack.storage",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"`
	want := []string{
		`helianthus_semantic_evidence_age{` + labels + `,unit="seconds"} 1`,
		`helianthus_semantic_fact_state{availability="available",dimension="pack",fact="storage.pack.voltage",freshness="fresh",pack="helianthus.pack.storage",promotion="promoted",qualification="qualified",quality="good",resource="resource:pack.synthetic",resource_kind="resource.battery_pack"} 1`,
		`helianthus_semantic_fact_value{` + labels + `,unit="unit.volt"} 42`,
		`helianthus_semantic_open_conflicts{` + labels + `} 0`,
		"helianthus_semantic_render_overflow 1",
	}
	healthy := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	rejected := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	rejected.Snapshot.SnapshotID, rejected.Evaluation.SnapshotID, rejected.Projection.SnapshotID = "snapshot:detached", "snapshot:detached", "snapshot:detached"
	rejected.Snapshot.Resources = nil
	addSemanticSourceCandidate(&rejected, "source:first", "source:second", "43", 91, semreg.FreshnessFresh)
	for order, domains := range map[string][]SemanticMetricsDomain{"healthy first": {healthy, rejected}, "detached first": {rejected, healthy}} {
		t.Run(order, func(t *testing.T) {
			if got := semanticFactLines(domains); !slices.Equal(got, want) {
				t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

// TestSemanticPrometheusInvalidLossCountsForEachPublication: a loss kind outside
// the contract counts once for each publication that states it, whether or not
// that publication supplies the projection series, and only the supplier has
// projection samples. Production mutations caught: the losses of a FactsOnly
// tuple not read; a projection sample written for one.
func TestSemanticPrometheusInvalidLossCountsForEachPublication(t *testing.T) {
	const overflow = "helianthus_semantic_render_overflow "
	projected := []string{
		`helianthus_semantic_projection_available{domain="storage"} 1`,
		`helianthus_semantic_projection_item{domain="storage",item="storage.pack.voltage",outcome="exact"} 1`,
		`helianthus_semantic_projection_loss{domain="storage",item="storage.pack.voltage",loss_kind="precision"} 1`,
	}
	publication := func(resource string, malformed, factsOnly bool) SemanticMetricsDomain {
		domain := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
		semanticPVFixtureAs(&domain, "storage.pack.voltage", "storage.pack.voltage", "storage.dimension.pack", resource, "unit.volt")
		domain.Snapshot.Resources[0].ResourceID = semreg.ResourceID(resource)
		domain.Projection.Dispositions[0].Loss = []projection.LossDetail{{Kind: projection.LossPrecision}}
		if malformed {
			domain.Projection.Dispositions[0].Loss = append(domain.Projection.Dispositions[0].Loss, projection.LossDetail{Kind: "asset:private"})
		}
		domain.FactsOnly = factsOnly
		return domain
	}
	for _, tc := range []struct {
		name              string
		supplier, sibling bool
		want              []string
	}{
		{"neither", false, false, projected},
		{"supplier", true, false, append(slices.Clone(projected), overflow+"1")},
		{"sibling", false, true, append(slices.Clone(projected), overflow+"1")},
		{"both", true, true, append(slices.Clone(projected), overflow+"2")},
	} {
		supplier, sibling := publication("resource:pack.a", tc.supplier, false), publication("resource:pack.b", tc.sibling, true)
		for order, domains := range map[string][]SemanticMetricsDomain{"supplier first": {supplier, sibling}, "sibling first": {sibling, supplier}} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				metrics := RenderSemanticPrometheus(domains, time.Unix(101, 0))
				var got []string
				for _, line := range strings.Split(metrics, "\n") {
					if strings.HasPrefix(line, "helianthus_semantic_projection_") || strings.HasPrefix(line, overflow) {
						got = append(got, line)
					}
				}
				if !slices.Equal(got, tc.want) || strings.Count(metrics, "\nhelianthus_semantic_fact_value{") != 2 || strings.Contains(metrics, "asset:") {
					t.Fatalf("samples:\n%s\nwant:\n%s\nin:\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"), metrics)
				}
			})
		}
	}
}

// semanticFactLines renders domains, of which the first supplies the projection
// series, and returns the other samples in order.
func semanticFactLines(domains []SemanticMetricsDomain) []string {
	for index := 1; index < len(domains); index++ {
		domains[index].FactsOnly = true
	}
	var lines []string
	for _, line := range strings.Split(RenderSemanticPrometheus(domains, time.Unix(101, 0)), "\n") {
		if line != "" && !strings.HasPrefix(line, "#") && !strings.HasPrefix(line, "helianthus_semantic_projection_") {
			lines = append(lines, line)
		}
	}
	slices.Sort(lines)
	return lines
}

// TestSemanticPrometheusSharedFactWithoutItemKeepsEveryState: two publications
// state the flow rate of one shared circuit, a fact without a projection item.
// The state series of a stale reading has its own labels and stands beside the
// fresh one in either order; only the repeated conflict and age series are
// withheld. Production mutation caught: one publication selected for such a
// fact, which drops the stale state series.
func TestSemanticPrometheusSharedFactWithoutItemKeepsEveryState(t *testing.T) {
	const head = `dimension="thermal.dimension.circuit",fact="thermal.measurement.flow_rate",`
	const subject = `resource="resource:circuit.synthetic",resource_kind="resource.thermal_circuit"`
	const key = head + `pack="helianthus.pack.thermal",` + subject
	state := func(freshness string) string {
		return `helianthus_semantic_fact_state{availability="available",` + head + `freshness="` + freshness + `",pack="helianthus.pack.thermal",promotion="promoted",qualification="qualified",quality="good",` + subject + `} 1`
	}
	publication := func(id semreg.SnapshotID, freshness semreg.Freshness, coefficient string) SemanticMetricsDomain {
		domain := semanticPublishedFixture()
		domain.Name = "thermal"
		domain.Snapshot.Resources = []semreg.Resource{semanticResourceFixture("resource:circuit.synthetic", "resource.thermal_circuit", "")}
		addSemanticPublishedQuantity(&domain, "helianthus.pack.thermal", "thermal.measurement.flow_rate", "unit.cubic_metre_per_second", semreg.Decimal{Coefficient: coefficient, Exponent10: -4}, semanticTextQualifier("thermal.dimension.circuit", "resource:circuit.synthetic"))
		domain.Evaluation.Facts[0].Freshness = freshness
		domain.Snapshot.SnapshotID, domain.Evaluation.SnapshotID = id, id
		domain.Projection = projection.ProjectionReport{SnapshotID: id, Revisions: domain.Snapshot.Revisions}
		return domain
	}
	fresh, stale := publication("snapshot:fresh", semreg.FreshnessFresh, "25"), publication("snapshot:stale", semreg.FreshnessStale, "30")
	want := []string{
		`helianthus_semantic_evidence_age{` + key + `,unit="seconds"} 1`,
		state("fresh"),
		state("stale"),
		`helianthus_semantic_fact_value{` + key + `,unit="unit.cubic_metre_per_second"} 0.0025`,
		`helianthus_semantic_open_conflicts{` + key + `} 0`,
		`helianthus_semantic_projection_available{domain="thermal"} 1`,
		`helianthus_semantic_render_overflow 2`,
	}
	for order, domains := range map[string][]SemanticMetricsDomain{"fresh first": {fresh, stale}, "stale first": {stale, fresh}} {
		t.Run(order, func(t *testing.T) {
			domains[1].FactsOnly = true
			var got []string
			for _, line := range strings.Split(RenderSemanticPrometheus(domains, time.Unix(101, 0)), "\n") {
				if line != "" && !strings.HasPrefix(line, "#") {
					got = append(got, line)
				}
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("samples:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

// TestSemanticPrometheusFactsOnlyNeverStatesTheDomainAvailability: the supplier
// alone states the availability of its domain. Production mutation caught: an
// unavailable FactsOnly tuple that reports 0 before the supplier reports 1.
func TestSemanticPrometheusFactsOnlyNeverStatesTheDomainAvailability(t *testing.T) {
	supplier := semanticMetricsFixture("storage", true, semreg.FreshnessFresh, semreg.AvailabilityAvailable, semreg.ValidityGood, 0)
	beside := SemanticMetricsDomain{Name: "storage", FactsOnly: true}
	for name, domains := range map[string][]SemanticMetricsDomain{"before": {beside, supplier}, "after": {supplier, beside}} {
		t.Run(name, func(t *testing.T) {
			metrics := RenderSemanticPrometheus(domains, time.Unix(101, 0))
			if strings.Count(metrics, "\nhelianthus_semantic_projection_available{") != 1 || !strings.Contains(metrics, "\n"+`helianthus_semantic_projection_available{domain="storage"} 1`+"\n") || strings.Contains(metrics, "\nhelianthus_semantic_render_overflow ") {
				t.Fatalf("availability of the supplier:\n%s", metrics)
			}
		})
	}
}
