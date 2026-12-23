package catalogv1

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs"
	"math/rand"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type sourceFake struct {
	calls     atomic.Int32
	resources []Resource
	fields    []Field
	domains   []contributionv1.PackRef
	members   map[string][]LensMember
}
type fencedSourceFake struct {
	sourceFake
	fence string
}

type volatileEvaluationSource struct{ captures int }

func (s *volatileEvaluationSource) Capture(time.Time) (Capture, error) {
	s.captures++
	evaluation := json.RawMessage(`{"context":{"evaluated_at":"2026-09-11T00:00:0` + string(rune('0'+s.captures)) + `Z","evaluate_monotonic":{"nanoseconds":"` + string(rune('0'+s.captures)) + `"}},"facts":[{"freshness":"fresh"}],"evaluation_digest":"digest-` + string(rune('0'+s.captures)) + `"}`)
	resource := actionResource()
	resource.Source = Source{AssetID: "asset", SnapshotID: "snapshot", Revision: "revision", EvaluationDigest: "digest-" + string(rune('0'+s.captures)), BindingID: "binding", SourceEpoch: "epoch", DriverGeneration: 1, Evaluation: evaluation}
	resource.State = "CURRENT"
	return (&sourceFake{resources: []Resource{resource}}).Capture(time.Time{})
}

func (s *fencedSourceFake) Fence() string { return s.fence }

func (s *sourceFake) Capture(time.Time) (Capture, error) {
	s.calls.Add(1)
	domains := s.domains
	if domains == nil {
		domains = []contributionv1.PackRef{{ID: "test.pack", Version: "1.0.0"}, {ID: "helianthus.pack.pv", Version: "1.0.0"}}
	}
	members := s.members
	if members == nil {
		members = map[string][]LensMember{}
		for _, resource := range s.resources {
			members["fixture.lens"] = append(members["fixture.lens"], LensMember{ResourceID: resource.ID, AssetID: resource.Source.AssetID})
		}
	}
	return Capture{Domains: domains, LensMembers: members, Resources: s.resources, Fields: s.fields}, nil
}

type invokeFake struct{ calls atomic.Int32 }

func (i *invokeFake) Invoke(Action, Claims) (json.RawMessage, error) {
	i.calls.Add(1)
	return json.RawMessage(`{"outcome":"ACK"}`), nil
}

type revalidateFake struct{ calls atomic.Int32 }

func (r *revalidateFake) Revalidate(Action, Claims) error { r.calls.Add(1); return nil }

type rejectRevalidate struct{ calls atomic.Int32 }

func (r *rejectRevalidate) Revalidate(Action, Claims) error {
	r.calls.Add(1)
	return errors.New("source generation changed")
}

func actionManifestAndIndex() (contributionv1.Manifest, *contributionv1.StaticIndex) {
	return actionManifestAndIndexForPack(contributionv1.PackRef{ID: "test.pack", Version: "1.0.0"})
}

func actionManifestAndIndexForPack(p contributionv1.PackRef) (contributionv1.Manifest, *contributionv1.StaticIndex) {
	ref := func(id string) contributionv1.DefinitionRef {
		return contributionv1.DefinitionRef{Pack: p, ID: id, Version: "1.0.0"}
	}
	service, capability, operation, argument, effect := ref("test.service"), ref("test.capability"), ref("test.operation"), ref("test.argument"), ref("test.effect")
	fieldRef, unit := ref("test.field"), ref("unit.test")
	idx := contributionv1.NewStaticIndex()
	idx.AddLens("fixture.lens")
	idx.AddPack(p)
	for _, r := range []contributionv1.DefinitionRef{service, capability, operation, argument, effect, fieldRef, unit} {
		idx.AddDefinition(r)
	}
	idx.AddServiceCapability(service, capability)
	idx.AddFieldRelation(fieldRef, service, capability)
	idx.AddCanonicalUnit(fieldRef, unit)
	idx.AddOperation(operation, capability, service, argument, effect)
	m := contributionv1.Manifest{Contract: contributionv1.Contract, ManifestID: "test.manifest", ManifestVersion: "1.0.0", Contributor: contributionv1.Contributor{DriverID: "test.driver", NativeContract: contributionv1.NativeContractRef{Owner: "test", Contract: "test-contract", Version: "1.0.0"}}, Requires: contributionv1.Requirements{SemanticKernel: contributionv1.SemanticKernel, Packs: []contributionv1.PackRef{p}}, Groups: []contributionv1.Group{{ID: "group", Label: contributionv1.Label{Key: "test.group", Default: "Group"}, ResourceContext: "presentation-only", Order: 0}}, Fields: []contributionv1.Field{{ID: "field", Group: "group", Label: contributionv1.Label{Key: "test.field", Default: "Field"}, Ref: fieldRef, ServiceRef: service, CapabilityRef: capability, UnitRef: unit, Order: 0}}, Views: []contributionv1.View{{ID: "view", Group: "group", Label: contributionv1.Label{Key: "fixture.view", Default: "View"}, Renderer: "summary", Slot: "lens", Lens: "fixture.lens", FieldIDs: []string{"field"}, DiagnosticIDs: []string{}}}, Actions: []contributionv1.Action{{ID: "action", Group: "group", Label: contributionv1.Label{Key: "test.action", Default: "Action"}, OperationRef: &operation, CapabilityRef: capability, ServiceRef: service, ArgumentRef: &argument, EffectRef: &effect, Order: 0}}, Diagnostics: []contributionv1.Diagnostic{}}
	return m, idx
}

func actionResource() Resource {
	return Resource{
		ID:                          "asset",
		Domain:                      "test.pack",
		ServiceID:                   "test.service",
		CapabilityID:                "test.capability",
		ContributionDriverID:        "test.driver",
		ContributionManifestID:      "test.manifest",
		ContributionManifestVersion: "1.0.0",
	}
}

func actionField() Field {
	resource := actionResource()
	return Field{ID: "field", ResourceID: resource.ID, DefinitionID: "test.field", UnitID: "unit.test", ContributionDriverID: resource.ContributionDriverID, ContributionManifestID: resource.ContributionManifestID, ContributionManifestVersion: resource.ContributionManifestVersion, Value: json.RawMessage(`1`)}
}

func TestInvokeDoesNotReachNativeOwnerAfterFailedRevalidation(t *testing.T) {
	m, idx := actionManifestAndIndex()
	invoker, reject := &invokeFake{}, &rejectRevalidate{}
	c := New(idx, &sourceFake{resources: []Resource{actionResource()}}, invoker)
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	c.SetRevalidator(reject)
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	catalog, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	claim := Claims{CatalogRevision: catalog.CatalogRevision, Digest: catalog.Contributions[0].Digest, DriverID: "test.driver", ManifestID: "test.manifest", ManifestVersion: "1.0.0", ActionID: "action", ResourceID: "asset", CapabilityID: "test.capability", IdempotencyKey: "once", Deadline: time.Unix(20, 0)}
	if _, err := c.Invoke(claim); err == nil {
		t.Fatal("stale source revalidation invoked native owner")
	}
	if reject.calls.Load() != 1 || invoker.calls.Load() != 0 {
		t.Fatalf("revalidation/native calls = %d/%d", reject.calls.Load(), invoker.calls.Load())
	}
}

func TestPublishDetachesCanonicalManifestAndNoopsOnIdenticalDigest(t *testing.T) {
	m, idx := actionManifestAndIndex()
	c := New(idx, nil, nil)
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	first, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := contributionv1.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(replayed); err != nil {
		t.Fatal(err)
	}
	second, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if first.CatalogRevision != second.CatalogRevision {
		t.Fatalf("identical publication changed revision: %s != %s", first.CatalogRevision, second.CatalogRevision)
	}
	m.Actions[0].Label.Default = "caller mutation"
	key := identity{driver: "test.driver", manifest: "test.manifest", version: "1.0.0"}
	if got := c.descriptors[key].Manifest.Actions[0].Label.Default; got == "caller mutation" {
		t.Fatal("composer retained caller-owned manifest slice")
	}
}

func TestWithdrawAbsentOrRepeatedIdentityIsRevisionNoop(t *testing.T) {
	m, idx := actionManifestAndIndex()
	c := New(idx, nil, nil)
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	first, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	c.Withdraw("missing.driver", "missing.manifest", "1.0.0")
	afterMissing, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if first.CatalogRevision != afterMissing.CatalogRevision {
		t.Fatal("absent withdrawal changed catalog revision")
	}
	c.Withdraw("test.driver", "test.manifest", "1.0.0")
	afterPresent, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if first.CatalogRevision == afterPresent.CatalogRevision {
		t.Fatal("present withdrawal did not change catalog revision")
	}
	c.Withdraw("test.driver", "test.manifest", "1.0.0")
	afterRepeated, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if afterPresent.CatalogRevision != afterRepeated.CatalogRevision {
		t.Fatal("repeated withdrawal changed catalog revision")
	}
}

// registryDomains is every value group of the shared registry.
func registryDomains(t *testing.T) []contributionv1.PackRef {
	t.Helper()
	registry, err := packs.NewMetadataRegistry()
	if err != nil {
		t.Fatal(err)
	}
	domains := []contributionv1.PackRef{}
	for _, pack := range registry.Packs() {
		domains = append(domains, contributionv1.PackRef{ID: string(pack.ID), Version: string(pack.Version)})
	}
	return domains
}
func TestCatalogDomainsAbsentAndDeterministic(t *testing.T) {
	domains := registryDomains(t)
	s := &sourceFake{domains: domains}
	c := New(contributionv1.NewStaticIndex(), s, nil)
	c.now = func() time.Time { return time.Unix(1, 0).UTC() }
	a, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if len(a.Domains) != len(domains) || a.CatalogDigest != b.CatalogDigest || s.calls.Load() != 2 {
		t.Fatalf("catalog=%+v calls=%d", a, s.calls.Load())
	}
	for _, d := range a.Domains {
		if d.SourceState != "ABSENT" {
			t.Fatal(d)
		}
	}
}
func TestCatalogMakesSourcePresenceTruthful(t *testing.T) {
	p := contributionv1.PackRef{ID: "helianthus.pack.pv", Version: "1.0.0"}
	m, idx := actionManifestAndIndexForPack(p)
	resource := actionResource()
	resource.Domain = p.ID
	s := &sourceFake{resources: []Resource{resource}}
	c := New(idx, s, nil)
	c.now = func() time.Time { return time.Unix(1, 0).UTC() }
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	got, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	for _, domain := range got.Domains {
		if domain.Pack.ID == "helianthus.pack.pv" && domain.SourceState != "PRESENT" {
			t.Fatalf("pv domain=%+v", domain)
		}
		if domain.Pack.ID != "helianthus.pack.pv" && domain.SourceState != "ABSENT" {
			t.Fatalf("absent domain=%+v", domain)
		}
	}
}

func TestConflictQuarantinesBothAndInvocationIsExactlyOnce(t *testing.T) {
	m, idx := actionManifestAndIndex()
	invoker := &invokeFake{}
	c := New(idx, &sourceFake{resources: []Resource{actionResource()}}, invoker)
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	revalidator := &revalidateFake{}
	c.SetRevalidator(revalidator)
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	catalog, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if len(catalog.Actions) != 1 || catalog.Actions[0].ResourceID != "asset" {
		t.Fatalf("action mapping=%+v", catalog.Actions)
	}
	claim := Claims{CatalogRevision: catalog.CatalogRevision, Digest: catalog.Contributions[0].Digest, DriverID: "test.driver", ManifestID: "test.manifest", ManifestVersion: "1.0.0", ActionID: "action", ResourceID: "asset", CapabilityID: "test.capability", IdempotencyKey: "once", Deadline: time.Unix(20, 0)}
	if _, err := c.Invoke(claim); err != nil {
		t.Fatal(err)
	}
	if invoker.calls.Load() != 1 {
		t.Fatalf("calls=%d", invoker.calls.Load())
	}
	if revalidator.calls.Load() != 1 {
		t.Fatalf("revalidations=%d", revalidator.calls.Load())
	}
	m.Groups[0].Label.Default = "Changed"
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	after, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Contributions) != 0 || len(after.Quarantines) != 1 {
		t.Fatalf("after=%+v", after)
	}
}

func TestInvokeCatalogRevisionIgnoresResponseEvaluationInstant(t *testing.T) {
	m, idx := actionManifestAndIndex()
	invoker, revalidator := &invokeFake{}, &revalidateFake{}
	c := New(idx, &sourceFake{resources: []Resource{actionResource()}}, invoker)
	now := time.Unix(10, 0).UTC()
	c.now = func() time.Time { now = now.Add(time.Second); return now }
	c.SetRevalidator(revalidator)
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	first, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	claim := Claims{CatalogRevision: first.CatalogRevision, Digest: first.Contributions[0].Digest, DriverID: "test.driver", ManifestID: "test.manifest", ManifestVersion: "1.0.0", ActionID: "action", ResourceID: "asset", CapabilityID: "test.capability", IdempotencyKey: "once", Deadline: time.Unix(100, 0)}
	if _, err := c.Invoke(claim); err != nil {
		t.Fatalf("response evaluation time made action stale: %v", err)
	}
	if invoker.calls.Load() != 1 || revalidator.calls.Load() != 1 {
		t.Fatalf("calls=%d revalidations=%d", invoker.calls.Load(), revalidator.calls.Load())
	}
}

func TestInvokeCatalogRevisionNormalizesProductionSourceEvaluationClock(t *testing.T) {
	m, idx := actionManifestAndIndex()
	invoker, revalidator := &invokeFake{}, &revalidateFake{}
	source := &volatileEvaluationSource{}
	c := New(idx, source, invoker)
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	c.SetRevalidator(revalidator)
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	first, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	claim := Claims{CatalogRevision: first.CatalogRevision, Digest: first.Contributions[0].Digest, DriverID: "test.driver", ManifestID: "test.manifest", ManifestVersion: "1.0.0", ActionID: "action", ResourceID: "asset", CapabilityID: "test.capability", SnapshotID: "snapshot", Revision: "revision", BindingID: "binding", SourceEpoch: "epoch", DriverGeneration: 1, IdempotencyKey: "once", Deadline: time.Unix(100, 0)}
	if _, err := c.Invoke(claim); err != nil {
		t.Fatalf("volatile production-source evaluation clock made action stale: %v", err)
	}
	if source.captures != 2 || invoker.calls.Load() != 1 {
		t.Fatalf("captures/native=%d/%d", source.captures, invoker.calls.Load())
	}
}

func TestCatalogRevisionPreservesLargeNonClockEvaluationIntegers(t *testing.T) {
	m, idx := actionManifestAndIndex()
	resource := actionResource()
	resource.Source = Source{SnapshotID: "snapshot", Revision: "revision", BindingID: "binding", SourceEpoch: "epoch", DriverGeneration: 1, EvaluationDigest: "volatile", Evaluation: json.RawMessage(`{"context":{"evaluated_at":"2026-09-13T00:00:00Z"},"facts":[{"counter":9007199254740992}]}`)}
	source := &sourceFake{resources: []Resource{resource}}
	c := New(idx, source, &invokeFake{})
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	first, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	source.resources[0].Source.Evaluation = json.RawMessage(`{"context":{"evaluated_at":"2026-09-13T00:00:01Z"},"facts":[{"counter":9007199254740993}]}`)
	second, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if first.CatalogRevision == second.CatalogRevision {
		t.Fatal("adjacent large non-clock integers collapsed into one action revision")
	}
}

func TestCatalogRevisionPreservesSameNamedNonContextEvidence(t *testing.T) {
	m, idx := actionManifestAndIndex()
	resource := actionResource()
	resource.Source = Source{SnapshotID: "snapshot", Revision: "revision", BindingID: "binding", SourceEpoch: "epoch", DriverGeneration: 1, EvaluationDigest: "outer-1", Evaluation: json.RawMessage(`{"context":{"evaluated_at":"2026-09-13T00:00:00Z","evaluate_monotonic":{"nanoseconds":"1"}},"facts":[{"evaluated_at":"native-evidence-1","evaluate_monotonic":{"counter":"1"}}],"evaluation_digest":"inner-1"}`)}
	source := &sourceFake{resources: []Resource{resource}}
	c := New(idx, source, &invokeFake{})
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	first, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	source.resources[0].Source.EvaluationDigest = "outer-2"
	source.resources[0].Source.Evaluation = json.RawMessage(`{"context":{"evaluated_at":"2026-09-13T00:00:01Z","evaluate_monotonic":{"nanoseconds":"2"}},"facts":[{"evaluated_at":"native-evidence-2","evaluate_monotonic":{"counter":"2"}}],"evaluation_digest":"inner-2"}`)
	second, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if first.CatalogRevision == second.CatalogRevision {
		t.Fatal("same-named non-context evidence was stripped from action revision")
	}
}

func TestCatalogActionRequiresExactContributionAndSemanticContext(t *testing.T) {
	m, idx := actionManifestAndIndex()
	valid := actionResource()
	cases := []struct {
		name   string
		mutate func(*Resource)
	}{
		{"driver", func(r *Resource) { r.ContributionDriverID = "other.driver" }},
		{"manifest", func(r *Resource) { r.ContributionManifestID = "other.manifest" }},
		{"version", func(r *Resource) { r.ContributionManifestVersion = "2.0.0" }},
		{"missing-service", func(r *Resource) { r.ServiceID = "" }},
		{"service", func(r *Resource) { r.ServiceID = "other.service" }},
		{"missing-capability", func(r *Resource) { r.CapabilityID = "" }},
		{"capability", func(r *Resource) { r.CapabilityID = "other.capability" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resource := valid
			tc.mutate(&resource)
			c := New(idx, &sourceFake{resources: []Resource{resource}}, &invokeFake{})
			c.now = func() time.Time { return time.Unix(10, 0).UTC() }
			if err := c.Publish(m); err != nil {
				t.Fatal(err)
			}
			catalog, err := c.Catalog()
			if err != nil {
				t.Fatal(err)
			}
			if len(catalog.Actions) != 0 {
				t.Fatalf("mismatched source exposed action: %+v", catalog.Actions)
			}
		})
	}
}

func TestCatalogRefusesCollidingResourceIDsAcrossContributions(t *testing.T) {
	first, idx := actionManifestAndIndex()
	second := first
	second.Contributor.DriverID = "other.driver"
	second.ManifestID = "other.manifest"
	firstResource := actionResource()
	secondResource := firstResource
	secondResource.ContributionDriverID = second.Contributor.DriverID
	secondResource.ContributionManifestID = second.ManifestID
	c := New(idx, &sourceFake{resources: []Resource{firstResource, secondResource}}, &invokeFake{})
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	if err := c.Publish(first); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(second); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Catalog(); err == nil || !strings.Contains(err.Error(), "ambiguous detached resource_id") {
		t.Fatalf("duplicate ResourceID was not rejected: %v", err)
	}
}

func TestCatalogFiltersAcceptedOwnerWithUndeclaredResourceSemantics(t *testing.T) {
	m, idx := actionManifestAndIndex()
	valid := actionResource()
	cases := []struct {
		name   string
		mutate func(*Resource)
	}{
		{"domain", func(r *Resource) { r.Domain = "fixture.unknown" }},
		{"service", func(r *Resource) { r.ServiceID = "undeclared.service" }},
		{"capability", func(r *Resource) { r.CapabilityID = "undeclared.capability" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resource := valid
			tc.mutate(&resource)
			c := New(idx, &sourceFake{resources: []Resource{resource}}, nil)
			c.now = func() time.Time { return time.Unix(10, 0).UTC() }
			if err := c.Publish(m); err != nil {
				t.Fatal(err)
			}
			catalog, err := c.Catalog()
			if tc.name == "domain" {
				if err == nil || !strings.Contains(err.Error(), "invalid detached resource domain") {
					t.Fatalf("unknown domain: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(catalog.Resources) != 0 || len(catalog.Actions) != 0 {
				t.Fatalf("undeclared source semantics exposed: %+v", catalog)
			}
		})
	}
}

func TestCatalogFiltersWithdrawnRowsAndRejectsDanglingAcceptedFields(t *testing.T) {
	m, idx := actionManifestAndIndex()
	resource := actionResource()
	field := actionField()
	source := &sourceFake{resources: []Resource{resource}, fields: []Field{field}}
	c := New(idx, source, nil)
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	before, err := c.Catalog()
	if err != nil || len(before.Resources) != 1 || len(before.Fields) != 1 {
		t.Fatalf("accepted rows missing: catalog=%+v err=%v", before, err)
	}
	c.Withdraw(m.Contributor.DriverID, m.ManifestID, m.ManifestVersion)
	after, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Resources) != 0 || len(after.Fields) != 0 {
		t.Fatalf("withdrawn source rows remained visible: %+v", after)
	}
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	source.resources = nil
	if _, err := c.Catalog(); err == nil || !strings.Contains(err.Error(), "field has no exact") {
		t.Fatalf("dangling accepted field err=%v", err)
	}
}

func TestCatalogRejectsDuplicateAcceptedFieldIdentity(t *testing.T) {
	m, idx := actionManifestAndIndex()
	resource := actionResource()
	first := actionField()
	second := first
	second.Value = json.RawMessage(`2`)
	source := &sourceFake{resources: []Resource{resource}, fields: []Field{second, first}}
	c := New(idx, source, nil)
	c.now = func() time.Time { return time.Unix(10, 0).UTC() }
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Catalog(); err == nil || !strings.Contains(err.Error(), "ambiguous detached field identity") {
		t.Fatalf("duplicate field identity err=%v", err)
	}
}

func TestCatalogFieldsRequireExactManifestDeclaration(t *testing.T) {
	m, idx := actionManifestAndIndex()
	resource := actionResource()
	valid := actionField()
	cases := []struct {
		name   string
		mutate func(*Field)
	}{
		{"field-id", func(f *Field) { f.ID = "undeclared" }},
		{"definition", func(f *Field) { f.DefinitionID = "undeclared.definition" }},
		{"unit", func(f *Field) { f.UnitID = "undeclared.unit" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			field := valid
			tc.mutate(&field)
			c := New(idx, &sourceFake{resources: []Resource{resource}, fields: []Field{field}}, nil)
			c.now = func() time.Time { return time.Unix(10, 0).UTC() }
			if err := c.Publish(m); err != nil {
				t.Fatal(err)
			}
			catalog, err := c.Catalog()
			if err != nil {
				t.Fatal(err)
			}
			if len(catalog.Fields) != 0 {
				t.Fatalf("undeclared field exposed: %+v", catalog.Fields)
			}
		})
	}
}

func TestCanonicalOrderUsesCompleteTuplesAndRevisionBindsFields(t *testing.T) {
	base := Catalog{Contract: Contract, Domains: []Domain{}, Contributions: []Identity{{DriverID: "a", ManifestID: "bc", ManifestVersion: "1"}, {DriverID: "ab", ManifestID: "c", ManifestVersion: "1"}}, Resources: []Resource{{ID: "same", ContributionDriverID: "a", ContributionManifestID: "bc", ContributionManifestVersion: "1"}, {ID: "same", ContributionDriverID: "ab", ContributionManifestID: "c", ContributionManifestVersion: "1"}}, Fields: []Field{{ID: "same", ResourceID: "r", ContributionDriverID: "a", ContributionManifestID: "bc", ContributionManifestVersion: "1"}, {ID: "same", ResourceID: "r", ContributionDriverID: "ab", ContributionManifestID: "c", ContributionManifestVersion: "1"}}, Actions: []Action{}, Quarantines: []Quarantine{{DriverID: "a", ManifestID: "bc", ManifestVersion: "1"}, {DriverID: "ab", ManifestID: "c", ManifestVersion: "1"}}}
	want, _ := CanonicalJSON(base)
	for i := 0; i < 50; i++ {
		got := clone(base)
		rand.New(rand.NewSource(int64(i))).Shuffle(len(got.Contributions), func(i, j int) {
			got.Contributions[i], got.Contributions[j] = got.Contributions[j], got.Contributions[i]
		})
		rand.New(rand.NewSource(int64(i+100))).Shuffle(len(got.Resources), func(i, j int) { got.Resources[i], got.Resources[j] = got.Resources[j], got.Resources[i] })
		b, _ := CanonicalJSON(got)
		if string(b) != string(want) {
			t.Fatalf("noncanonical iteration %d", i)
		}
	}
	m, idx := actionManifestAndIndex()
	resource := actionResource()
	field := actionField()
	s := &fencedSourceFake{sourceFake: sourceFake{resources: []Resource{resource}, fields: []Field{field}}, fence: "one"}
	c := New(idx, s, nil)
	c.now = func() time.Time { return time.Unix(1, 0) }
	if err := c.Publish(m); err != nil {
		t.Fatal(err)
	}
	first, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	s.fields[0].Value = json.RawMessage(`2`)
	s.fence = "two"
	second, err := c.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if first.CatalogRevision == second.CatalogRevision {
		t.Fatal("field/fence change did not revise catalog")
	}
}

func TestWireMembersUseClosedSnakeCaseNames(t *testing.T) {
	b, err := json.Marshal(Catalog{Contract: Contract, Contributions: []Identity{{DriverID: "driver", ManifestID: "manifest", ManifestVersion: "1", Digest: "digest"}}, Resources: []Resource{{ID: "resource", Source: Source{SnapshotID: "snapshot"}}}, Fields: []Field{{ID: "field", ResourceID: "resource"}}, Actions: []Action{{ID: "action", ResourceID: "resource"}}, Quarantines: []Quarantine{{DriverID: "driver", ManifestID: "manifest", ManifestVersion: "1", Reason: "conflict"}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"driver_id"`, `"manifest_id"`, `"manifest_version"`, `"snapshot_id"`, `"resource_id"`} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("missing %s in %s", want, b)
		}
	}
}

func TestSetClockAndInvokeDoNotRace(t *testing.T) {
	c := New(nil, nil, nil)
	at := time.Unix(1_800_000_000, 0).UTC()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			c.SetClock(func() time.Time { return at })
		}
	}()
	for i := 0; i < 200; i++ {
		_, _ = c.Invoke(Claims{})
		_, _ = c.Invoke(Claims{Deadline: at.Add(time.Second), IdempotencyKey: "k"})
	}
	<-done
}

func TestM22DescriptorDiagnosticsAndLossAreDetached(t *testing.T) {
	m, index := actionManifestAndIndex()
	diagnostic := contributionv1.Diagnostic{ID: "diagnostic", Group: "group", Label: contributionv1.Label{Key: "fixture.diagnostic", Default: "Synthetic diagnostic"}, MemberID: "fixture.member", Kind: "field", Order: 7}
	index.AddNativeMember(m.Contributor.NativeContract, diagnostic.Kind, diagnostic.MemberID)
	m.Diagnostics = append(m.Diagnostics, diagnostic)
	m.Views = []contributionv1.View{{ID: "summary", Group: "group", Label: contributionv1.Label{Key: "fixture.summary", Default: "Summary"}, Renderer: "summary", Slot: "lens", Lens: "fixture.lens", FieldIDs: []string{"field"}, DiagnosticIDs: []string{diagnostic.ID}}}
	resource := actionResource()
	resource.Source.Projection = json.RawMessage(`{"dispositions":[{"outcome":"withheld","reason":"fixture.unavailable","loss":[{"kind":"omission","description":"Synthetic loss","source_items":["test.field"],"reversible":false}]}]}`)
	resource.Source.DriverGeneration = 9007199254740993
	source := &sourceFake{resources: []Resource{resource}}
	composer := New(index, source, nil)
	if err := composer.Publish(m); err != nil {
		t.Fatal(err)
	}
	result, err := composer.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Descriptors) != 1 || !reflect.DeepEqual(result.Descriptors[0].Diagnostics, []contributionv1.Diagnostic{diagnostic}) || result.Descriptors[0].Views[0].DiagnosticIDs[0] != diagnostic.ID {
		t.Fatalf("diagnostic metadata lost: %+v", result.Descriptors)
	}
	if !bytes.Equal(result.Resources[0].Source.Projection, resource.Source.Projection) {
		t.Fatal("projection loss or unavailable disposition changed")
	}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(`"driver_generation":"9007199254740993"`)) {
		t.Fatal("generation lost decimal-string identity")
	}
	result.Descriptors[0].Diagnostics[0].MemberID = "changed"
	result.Resources[0].Source.Projection[0] = 'x'
	next, err := composer.Catalog()
	if err != nil || next.Descriptors[0].Diagnostics[0].MemberID != diagnostic.MemberID || !bytes.Equal(next.Resources[0].Source.Projection, resource.Source.Projection) {
		t.Fatal("result aliases source or descriptor")
	}
}

func TestM22DetachedRegistryIdentityIsComplete(t *testing.T) {
	for _, member := range []string{"driver_id", "manifest_id", "manifest_version"} {
		t.Run(member, func(t *testing.T) {
			m, index := actionManifestAndIndex()
			digest, err := contributionv1.CanonicalDigest(m, index)
			if err != nil {
				t.Fatal(err)
			}
			key := contributionv1.DescriptorKey{DriverID: m.Contributor.DriverID, ManifestID: m.ManifestID, ManifestVersion: m.ManifestVersion}
			switch member {
			case "driver_id":
				key.DriverID = "other.driver"
			case "manifest_id":
				key.ManifestID = "other.manifest"
			case "manifest_version":
				key.ManifestVersion = "1.0.1"
			}
			composer := New(index, nil, nil)
			if composer.InstallDetachedRegistrySnapshot([]contributionv1.AcceptedDescriptor{{Key: key, Manifest: m, Digest: digest}}, nil) == nil {
				t.Fatal("mismatched descriptor key admitted")
			}
			result, err := composer.Catalog()
			if err != nil || len(result.Descriptors) != 0 {
				t.Fatal("rejected installation changed catalog")
			}
		})
	}
}

func TestM22InstalledRegistrySnapshotIsDetached(t *testing.T) {
	m, index := actionManifestAndIndex()
	registry := contributionv1.NewRegistry(index)
	if err := registry.ReplaceGeneration(contributionv1.DriverGeneration{DriverID: m.Contributor.DriverID, Generation: 1}, []contributionv1.Manifest{m}); err != nil {
		t.Fatal(err)
	}
	snapshot := registry.Snapshot()
	composer := New(index, nil, nil)
	if err := composer.InstallDetachedRegistrySnapshot(snapshot.Accepted, snapshot.Quarantined); err != nil {
		t.Fatal(err)
	}
	snapshot.Accepted[0].Manifest.Groups[0].Label.Default = "changed after install"
	result, err := composer.Catalog()
	if err != nil || result.Descriptors[0].Groups[0].Label.Default != m.Groups[0].Label.Default {
		t.Fatal("installed descriptor aliases caller snapshot")
	}
}

func TestCatalogActionBridgeRemainsFailClosedWithoutRevalidation(t *testing.T) {
	m, idx := actionManifestAndIndex()
	for _, withInvoker := range []bool{false, true} {
		t.Run(fmt.Sprint(withInvoker), func(t *testing.T) {
			var bridge Invoker
			invoker := &invokeFake{}
			if withInvoker {
				bridge = invoker
			}
			c := New(idx, &sourceFake{resources: []Resource{actionResource()}}, bridge)
			c.SetClock(func() time.Time { return time.Unix(10, 0).UTC() })
			if err := c.Publish(m); err != nil {
				t.Fatal(err)
			}
			catalog, err := c.Catalog()
			if err != nil {
				t.Fatal(err)
			}
			if !withInvoker && len(catalog.Actions) != 0 {
				t.Fatal("read-only composition exposed actions")
			}
			if withInvoker && (len(catalog.Actions) != 1 || catalog.Actions[0].Enabled) {
				t.Fatal("action enabled without native revalidator")
			}
			claim := Claims{CatalogRevision: catalog.CatalogRevision, Digest: catalog.Contributions[0].Digest, DriverID: "test.driver", ManifestID: "test.manifest", ManifestVersion: "1.0.0", ActionID: "action", ResourceID: "asset", CapabilityID: "test.capability", IdempotencyKey: "once", Deadline: time.Unix(20, 0)}
			if _, err := c.Invoke(claim); err == nil {
				t.Fatal("missing native bridge admitted invocation")
			}
			if invoker.calls.Load() != 0 {
				t.Fatal("native owner called without revalidation")
			}
		})
	}
}

func TestUnnamedLensViewSelectsResourceContext(t *testing.T) {
	manifest, index := actionManifestAndIndex()
	manifest.Views[0].Lens = ""
	manifest.Groups[0].ResourceContext = "asset"
	source := &sourceFake{domains: []contributionv1.PackRef{{ID: "test.pack", Version: "1.0.0"}}, members: map[string][]LensMember{}, resources: []Resource{actionResource()}}
	composer := New(index, source, nil)
	if err := composer.Publish(manifest); err != nil {
		t.Fatal(err)
	}
	catalog, err := composer.Catalog()
	if err != nil || len(catalog.Resources) != 1 || catalog.Resources[0].ID != "asset" {
		t.Fatalf("resource context: %v %+v", err, catalog.Resources)
	}
	source.resources[0].ID = "other"
	catalog, err = composer.Catalog()
	if err != nil || len(catalog.Resources) != 0 {
		t.Fatalf("unmatched resource context: %v %+v", err, catalog.Resources)
	}
	source.resources[0].ID = "asset"
	composer.Withdraw(manifest.Contributor.DriverID, manifest.ManifestID, manifest.ManifestVersion)
	manifest.Views[0].Lens = "fixture.lens"
	if err := composer.Publish(manifest); err != nil {
		t.Fatal(err)
	}
	if _, err := composer.Catalog(); err == nil || !strings.Contains(err.Error(), "invalid detached resource_id") {
		t.Fatalf("named lens admitted a non-member: %v", err)
	}
}
