package semanticview

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/evse"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/infrastructure"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/pv"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/storage"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/thermal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
)

func m08JSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func m08Base(t *testing.T) (semreg.Snapshot, projection.ProjectionReport) {
	t.Helper()
	// Entirely synthetic: one source, binding, candidate and referenced fact.
	digest := sha256.Sum256([]byte("synthetic projection revision axes evidence"))
	evidence := semreg.EvidenceRef{
		Owner: "owner.test", Kind: "evidence.test", Digest: semreg.Digest(fmt.Sprintf("sha256:%x", digest)),
		Contract: "test.contract/v1", Access: semreg.EvidenceAccessPublic, Redaction: semreg.RedactionNone,
	}
	source := semreg.SourceID("source:test")
	epoch := semreg.SourceEpochID("epoch:test")
	binding := semreg.NativeBindingID("binding:test")
	generation := semreg.Uint64("1")
	point := semreg.TimePoint{UnixNanoseconds: "1", ClockID: "clock.test", UncertaintyNS: "0"}
	monotonic := semreg.MonotonicPoint{ClockEpochID: "clock-epoch:test", Nanoseconds: "1"}
	key := semreg.FactKey{PackID: "pack.test", PackVersion: "1.0.0", FactID: "fact.test", Dimensions: []semreg.Dimension{}}
	value := true
	snapshot := semreg.Snapshot{
		Contract: semreg.ContractKernelV1, AssetID: "asset:test",
		Revisions:   semreg.RevisionVector{Semantic: "2", Identity: "3", Facts: "4", Services: "5", Capabilities: "6"},
		EvaluatedAt: point, EvaluateMonotonic: monotonic,
		Sources: []semreg.SourceDescriptor{{
			SourceID: source, SourceEpochID: epoch, ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "test-1",
			RegistryEvidence: evidence, StartedAt: point, State: semreg.SourceCurrent, Revision: "1",
		}},
		Bindings: []semreg.NativeBinding{{
			BindingID: binding, AssetID: "asset:test", SourceID: source, SourceEpochID: epoch, DriverGeneration: generation,
			NativeResource: evidence, State: semreg.BindingCurrent, Revision: "1",
		}},
		IdentityLinks: []semreg.IdentityLink{},
		Facts: []semreg.FactEnvelope{{
			AssetID: "asset:test", Key: key, Revision: "1", Conflicts: []semreg.Conflict{},
			Candidates: []semreg.FactCandidate{{
				CandidateID: "candidate:test", Key: key, Value: &semreg.Value{Kind: semreg.ValueBoolean, Boolean: &value},
				Quality: semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified,
					Promotion: semreg.PromotionPromoted, Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable,
					Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
				Times:           semreg.Times{ReceivedAt: point, ReceiptMonotonic: monotonic, EvaluatedAt: point, EvaluateMonotonic: monotonic},
				FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy:test", Version: "1.0.0", FreshForNS: "1", RetainForNS: "2", MaxWallUncertaintyNS: "0"},
				BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
				Origin: semreg.OriginRef{OriginID: "origin:test", Kind: semreg.OriginNativeObservation,
					SourceID: &source, SourceEpochID: &epoch, BindingID: &binding, Evidence: []semreg.EvidenceRef{evidence}},
				Evidence: []semreg.EvidenceRef{evidence}, Revision: "1",
			}},
		}},
		Services: []semreg.ServiceInstance{}, Capabilities: []semreg.CapabilityInstance{}, Fences: []semreg.GenerationFence{},
		Cursors: []semreg.PublicationCursor{{SourceID: source, SourceEpochID: epoch, DriverGeneration: generation,
			LastSequence: "1", LastBatchDigest: evidence.Digest}},
	}
	var document map[string]any
	if err := json.Unmarshal(m08JSON(t, snapshot), &document); err != nil {
		t.Fatal(err)
	}
	delete(document, "snapshot_id")
	snapshotDigest := sha256.Sum256(m08JSON(t, document))
	snapshot.SnapshotID = semreg.SnapshotID(fmt.Sprintf("sha256:%x", snapshotDigest))
	if err := snapshot.Validate(); err != nil {
		t.Fatalf("synthetic snapshot: %v", err)
	}
	report := projection.ProjectionReport{
		Contract: projection.ContractProjectionV1, SnapshotID: snapshot.SnapshotID, Revisions: snapshot.Revisions,
		Manifest: projection.ProjectionManifest{TargetID: "target:test", TargetVersion: "test-1", KernelVersion: semreg.ContractKernelV1,
			PackVersions: []semreg.PackRef{{ID: "pack.test", Version: "1.0.0"}}, MappingRevision: "1"},
		Requested: []projection.RequestedItem{{Kind: projection.ItemFact, ItemID: "fact.test"}},
		Dispositions: []projection.ProjectionDisposition{{Kind: projection.ItemFact, ItemID: "fact.test", Outcome: projection.ProjectionExact,
			SourceKeys: []semreg.FactKey{key}, Loss: []projection.LossDetail{}}},
	}
	return snapshot, report
}

func m08Validators() []semreg.PackValidator {
	return []semreg.PackValidator{evse.New(), infrastructure.New(), pv.New(), storage.New(), thermal.New()}
}

func m08Evaluate(t *testing.T, s semreg.Snapshot) semreg.EvaluationView {
	t.Helper()
	v, err := semreg.EvaluateSnapshot(s, semreg.EvaluationContext{EvaluatedAt: s.EvaluatedAt, EvaluateMonotonic: s.EvaluateMonotonic})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func m08Fixture(t *testing.T) semreg.Snapshot {
	t.Helper()
	return m08FixtureOf(t, m08Validators(), m08FirstPair)
}

// m08FirstPair is the first quantity field and the first read capability.
func m08FirstPair(t *testing.T, metadata semreg.PackMetadata) (semreg.FieldMetadata, semreg.CapabilityMetadata) {
	t.Helper()
	var field semreg.FieldMetadata
	for _, f := range metadata.Fields {
		if f.CanonicalUnit != nil {
			field = f
			break
		}
	}
	var capability semreg.CapabilityMetadata
	for _, item := range metadata.Capabilities {
		if bytes.Contains([]byte(item.Ref.ID), []byte(".read.")) {
			capability = item
			break
		}
	}
	return field, capability
}

// m08FixtureOf is one fact, service and capability for each given pack, with
// the field and capability that pick names.
func m08FixtureOf(t *testing.T, validators []semreg.PackValidator, pick func(*testing.T, semreg.PackMetadata) (semreg.FieldMetadata, semreg.CapabilityMetadata)) semreg.Snapshot {
	t.Helper()
	s, _ := m08Base(t)
	candidate := s.Facts[0].Candidates[0]
	s.Facts = []semreg.FactEnvelope{}
	s.Services = []semreg.ServiceInstance{}
	s.Capabilities = []semreg.CapabilityInstance{}
	for _, validator := range validators {
		metadata := validator.(semreg.PackMetadataProvider).Metadata()
		field, cap := pick(t, metadata)
		label := "synthetic"
		key := semreg.FactKey{PackID: metadata.Pack.ID, PackVersion: metadata.Pack.Version, FactID: field.Ref.ID, Dimensions: []semreg.Dimension{{ID: field.Dimension.ID, Value: semreg.Value{Kind: semreg.ValueText, Text: &label}}}}
		c := candidate
		c.CandidateID = semreg.CandidateID("candidate:" + string(metadata.Pack.ID))
		c.Key = key
		c.Value = &semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: "0"}, Unit: field.CanonicalUnit.ID}}
		c.Quality.Reasons = []semreg.DefinitionID{"reason.synthetic"}
		s.Facts = append(s.Facts, semreg.FactEnvelope{AssetID: s.AssetID, Key: key, Candidates: []semreg.FactCandidate{c}, Conflicts: []semreg.Conflict{}, Revision: "1"})
		id := string(metadata.Pack.ID)
		service := semreg.ServiceInstance{InstanceID: semreg.ServiceInstanceID("service:" + id), AssetID: s.AssetID, Definition: cap.Service, BindingID: s.Bindings[0].BindingID, SourceEpochID: s.Bindings[0].SourceEpochID, DriverGeneration: s.Bindings[0].DriverGeneration, Qualification: semreg.QualificationQualified, Availability: semreg.AvailabilityAvailable, Revision: "1"}
		s.Services = append(s.Services, service)
		s.Capabilities = append(s.Capabilities, semreg.CapabilityInstance{InstanceID: semreg.CapabilityInstanceID("capability:" + id), AssetID: s.AssetID, ServiceInstance: service.InstanceID, Definition: cap.Ref, BindingID: service.BindingID, SourceEpochID: service.SourceEpochID, DriverGeneration: service.DriverGeneration, Qualification: service.Qualification, Availability: service.Availability, Constraints: []semreg.TypedField{}, ActivationEvidence: []semreg.EvidenceRef{s.Bindings[0].NativeResource}, Revision: "1"})
	}
	sort.Slice(s.Facts, func(i, j int) bool {
		a, _ := semreg.CanonicalJSON(s.Facts[i].Key)
		b, _ := semreg.CanonicalJSON(s.Facts[j].Key)
		return bytes.Compare(a, b) < 0
	})
	m08Seal(t, &s)
	return s
}

func m08Registry(t *testing.T) *semreg.PackMetadataRegistry {
	t.Helper()
	r, err := packs.NewMetadataRegistry()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func m08Seal(t *testing.T, snapshot *semreg.Snapshot) {
	t.Helper()
	snapshot.SnapshotID = m08SnapshotID(t, *snapshot)
	if err := snapshot.Validate(); err != nil {
		t.Fatalf("expanded projection snapshot: %v", err)
	}
}

// m08SnapshotID is the identity of the snapshot's content, valid or not.
func m08SnapshotID(t *testing.T, snapshot semreg.Snapshot) semreg.SnapshotID {
	t.Helper()
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	delete(document, "snapshot_id")
	raw, err = json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return semreg.SnapshotID(fmt.Sprintf("sha256:%x", sha256.Sum256(raw)))
}

func m08Input(t *testing.T) Input {
	t.Helper()
	s := m08Fixture(t)
	e := m08Evaluate(t, s)
	return Input{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e}
}
func m08Build(t *testing.T, in Input) View {
	t.Helper()
	v, err := Build(m08Registry(t), []Input{in})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestM08FivePacks(t *testing.T) {
	for _, state := range []string{"fresh", "stale", "expired", "unknown", "unqualified", "absent_value", "withdrawn"} {
		t.Run(state, func(t *testing.T) {
			in := m08Input(t)
			switch state {
			case "unqualified":
				for i := range in.Snapshot.Capabilities {
					in.Snapshot.Capabilities[i].Qualification = semreg.QualificationCandidate
				}
			case "absent_value":
				for i := range in.Snapshot.Facts {
					in.Snapshot.Facts[i].Candidates[0].Value = nil
					in.Snapshot.Facts[i].Candidates[0].Quality.Qualification = semreg.QualificationUnsupported
					in.Snapshot.Facts[i].Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
				}
			case "withdrawn":
				for i := range in.Snapshot.Capabilities {
					in.Snapshot.Capabilities[i].Availability = semreg.AvailabilityWithdrawn
				}
			}
			m08Seal(t, in.Snapshot)
			context := in.Evaluation.Context
			switch state {
			case "stale":
				context.EvaluateMonotonic.Nanoseconds = "2"
			case "expired":
				context.EvaluateMonotonic.Nanoseconds = "3"
			case "unknown":
				context.EvaluateMonotonic.ClockEpochID = "clock-epoch:other"
			}
			e, err := semreg.EvaluateSnapshot(*in.Snapshot, context)
			if err != nil {
				t.Fatal(err)
			}
			in.Evaluation = &e
			before := m08JSON(t, in)
			v := m08Build(t, in)
			a := v.Assets[0]
			if !bytes.Equal(m08JSON(t, *a.Snapshot), m08JSON(t, *in.Snapshot)) || !bytes.Equal(m08JSON(t, *a.Evaluation), m08JSON(t, e)) {
				t.Fatalf("source changed snapshot=%v evaluation=%v", bytes.Equal(m08JSON(t, *a.Snapshot), m08JSON(t, *in.Snapshot)), bytes.Equal(m08JSON(t, *a.Evaluation), m08JSON(t, e)))
			}
			if len(a.Snapshot.Facts) != 5 || len(a.Snapshot.Capabilities) != 5 || len(a.Snapshot.Services) != 5 {
				t.Fatal("lost pack records")
			}
			if a.Projection.SnapshotID != in.Snapshot.SnapshotID || a.Projection.Revisions != in.Snapshot.Revisions {
				t.Fatal("projection identity changed")
			}
			missing := 0
			for _, d := range a.Projection.Dispositions {
				if len(d.Loss) != 0 {
					t.Fatal("invented transformation")
				}
				if len(d.SourceKeys) == 0 && d.Kind == projection.ItemFact {
					missing++
					if d.Outcome != projection.ProjectionUnknown || d.Reason == nil {
						t.Fatal("absent item erased")
					}
				}
				if d.Kind == projection.ItemCapability && hasCapability(in.Snapshot.Capabilities, d.ItemID) && (state == "unqualified" || state == "withdrawn") && d.Outcome != projection.ProjectionWithheld {
					t.Fatal("unsafe capability admitted")
				}
				if d.Kind == projection.ItemFact && len(d.SourceKeys) > 0 {
					want := projection.ProjectionExact
					if state == "expired" {
						want = projection.ProjectionWithheld
					}
					if state == "absent_value" {
						want = projection.ProjectionUnsupported
					}
					if d.Outcome != want {
						t.Fatalf("fact disposition %s want %s", d.Outcome, want)
					}
				}
			}
			if missing == 0 {
				t.Fatal("fixture must exercise absent definitions")
			}
			if !bytes.Equal(before, m08JSON(t, in)) {
				t.Fatal("input changed")
			}
		})
	}
}
func indexOfFact(facts []semreg.FactEnvelope, id semreg.DefinitionID) int {
	for i, f := range facts {
		if f.Key.FactID == id {
			return i
		}
	}
	return -1
}
func hasCapability(caps []semreg.CapabilityInstance, id semreg.DefinitionID) bool {
	for _, c := range caps {
		if c.Definition.ID == id {
			return true
		}
	}
	return false
}

func TestM08Detached(t *testing.T) {
	in := m08Input(t)
	a := m08Build(t, in)
	b := m08Build(t, in)
	baseline := m08JSON(t, b)
	in.Snapshot.Facts[0].Candidates[0].Value.Quantity.Number.Coefficient = "99"
	in.Snapshot.Facts[0].Candidates[0].Quality.Reasons[0] = "reason.changed"
	*in.Snapshot.Facts[0].Key.Dimensions[0].Value.Text = "changed"
	in.Evaluation.Facts[0].Freshness = semreg.FreshnessExpired
	if !bytes.Equal(baseline, m08JSON(t, a)) {
		t.Fatal("caller mutation reached capture")
	}
	a.Assets[0].Snapshot.Facts[0].Candidates[0].Value.Quantity.Number.Coefficient = "88"
	a.Assets[0].Evaluation.Facts[0].Freshness = semreg.FreshnessUnknown
	*a.Assets[0].Projection.Dispositions[len(a.Assets[0].Projection.Dispositions)-1].Reason = "reason.changed"
	if !bytes.Equal(baseline, m08JSON(t, b)) {
		t.Fatal("responses alias")
	}
	if a.Assets[0].Snapshot.Facts[0].Candidates[0].Value.Quantity.Number.Coefficient != "88" {
		t.Fatal("snapshot aliases its candidate")
	}
}

// m08Mutations is every mutation of one member of a record: each member that
// the fixture holds is cleared, and each text also gets a byte that is not
// UTF-8. The elements of a list are represented by the first.
func m08Mutations(record reflect.Type, path string, at func(reflect.Value) reflect.Value, sample reflect.Value) map[string]func(reflect.Value) {
	out := map[string]func(reflect.Value){}
	add := func(name string, value func(reflect.Value) reflect.Value) {
		out[path+name] = func(root reflect.Value) { target := at(root); target.Set(value(target)) }
	}
	merge := func(next map[string]func(reflect.Value)) {
		for name, mutation := range next {
			out[name] = mutation
		}
	}
	if path != "" {
		add("=zero", func(v reflect.Value) reflect.Value { return reflect.Zero(v.Type()) })
	}
	switch sample.Kind() {
	case reflect.String:
		add("=bytes", func(v reflect.Value) reflect.Value {
			return reflect.ValueOf(v.String() + "\xff").Convert(v.Type())
		})
	case reflect.Pointer:
		if !sample.IsNil() {
			merge(m08Mutations(record.Elem(), path, func(root reflect.Value) reflect.Value { return at(root).Elem() }, sample.Elem()))
		}
	case reflect.Slice:
		add("=empty", func(v reflect.Value) reflect.Value { return reflect.MakeSlice(v.Type(), 0, 0) })
		if sample.Len() != 0 {
			merge(m08Mutations(record.Elem(), path+"[0]", func(root reflect.Value) reflect.Value { return at(root).Index(0) }, sample.Index(0)))
		}
	case reflect.Struct:
		for i := range record.NumField() {
			if field := record.Field(i); field.IsExported() {
				merge(m08Mutations(field.Type, path+"."+field.Name, func(root reflect.Value) reflect.Value { return at(root).Field(i) }, sample.Field(i)))
			}
		}
	}
	return out
}

// The view copies a snapshot once and lets the kernel evaluation validate it.
// It refuses every snapshot that the strict canonical round trip refuses, with
// the same error, and serves the same content for every other one.
func TestBuildRefusesWhatTheStrictRoundTripRefuses(t *testing.T) {
	base := *lensInput(t, lensFamilies()["storage"], "one").Snapshot
	fixture := m08JSON(t, base)
	identity := func(v reflect.Value) reflect.Value { return v }
	metadata, original := m08Registry(t), m08Evaluate(t, base)
	refused, served := 0, 0
	for name, mutate := range m08Mutations(reflect.TypeOf(base), "", identity, reflect.ValueOf(base)) {
		var snapshot semreg.Snapshot
		if err := json.Unmarshal(fixture, &snapshot); err != nil {
			t.Fatal(err)
		}
		mutate(reflect.ValueOf(&snapshot).Elem())
		if !strings.HasPrefix(name, ".SnapshotID") {
			// The digest must not be the only reason of a refusal.
			snapshot.SnapshotID = m08SnapshotID(t, snapshot)
		}
		strict, strictErr := clone(snapshot)
		evaluation := original
		if strictErr == nil {
			evaluation = m08Evaluate(t, snapshot)
		}
		view, err := Build(metadata, []Input{{AssetID: base.AssetID, Snapshot: &snapshot, Evaluation: &evaluation}})
		if strictErr != nil {
			refused++
			if semreg.ErrorIdentifier(err) != semreg.InvalidValue || len(view.Assets) != 0 {
				t.Errorf("%s: the strict round trip refuses it (%v), the view answers %v", name, strictErr, err)
			}
			continue
		}
		served++
		if err != nil {
			t.Errorf("%s: refused: %v", name, err)
		} else if !bytes.Equal(m08JSON(t, strict), m08JSON(t, view.Assets[0].Snapshot)) {
			t.Errorf("%s: the served snapshot differs from the strict round trip", name)
		}
	}
	if refused == 0 || served == 0 {
		t.Fatalf("%d refused, %d served", refused, served)
	}
	t.Logf("%d refused, %d served", refused, served)
}

// m08Memory records every pointer target and list of a record.
func m08Memory(v reflect.Value, path string, out map[uintptr]string) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			out[v.Pointer()] = path
			m08Memory(v.Elem(), path, out)
		}
	case reflect.Slice:
		if v.Len() != 0 {
			out[v.Pointer()] = path
		}
		for i := range v.Len() {
			m08Memory(v.Index(i), path, out)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			m08Memory(v.Field(i), path+"."+v.Type().Field(i).Name, out)
		}
	}
}

// A served snapshot shares no memory with the capture or with another read.
func TestBuildSharesNoSnapshotMemory(t *testing.T) {
	in := lensInput(t, lensFamilies()["storage"], "one")
	first, second := m08Build(t, in), m08Build(t, in)
	memory := func(s *semreg.Snapshot) map[uintptr]string {
		out := map[uintptr]string{}
		m08Memory(reflect.ValueOf(s), "snapshot", out)
		return out
	}
	captured, other := memory(in.Snapshot), memory(second.Assets[0].Snapshot)
	served := memory(first.Assets[0].Snapshot)
	if len(served) < 10 {
		t.Fatalf("only %d references in the fixture", len(served))
	}
	for address, path := range served {
		if captured[address] != "" || other[address] != "" {
			t.Errorf("%s is shared", path)
		}
	}
}

func TestM08IdentityRejection(t *testing.T) {
	tests := []struct {
		name string
		edit func(*Input)
	}{
		{"asset_id", func(i *Input) { i.AssetID = "asset:other" }},
		{"snapshot_id", func(i *Input) { i.Evaluation.SnapshotID = "snapshot:other" }},
		{"semantic", func(i *Input) { i.Evaluation.Revisions.Semantic = "9" }},
		{"identity", func(i *Input) { i.Evaluation.Revisions.Identity = "9" }},
		{"facts", func(i *Input) { i.Evaluation.Revisions.Facts = "9" }},
		{"services", func(i *Input) { i.Evaluation.Revisions.Services = "9" }},
		{"capabilities", func(i *Input) { i.Evaluation.Revisions.Capabilities = "9" }},
		{"candidate_id", func(i *Input) { i.Evaluation.Facts[0].CandidateID = "candidate:aaa-other" }},
		{"candidate_revision", func(i *Input) { i.Evaluation.Facts[0].CandidateRevision = "9" }},
		{"missing_snapshot", func(i *Input) { i.Snapshot = nil }},
		{"missing_evaluation", func(i *Input) { i.Evaluation = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := m08Input(t)
			tt.edit(&in)
			if in.Evaluation != nil {
				d, err := in.Evaluation.EvaluationDigestValue()
				if err != nil {
					t.Fatal(err)
				}
				in.Evaluation.EvaluationDigest = d
			}
			out, err := Build(m08Registry(t), []Input{in})
			if err == nil || len(err.Error()) > 256 || !reflect.DeepEqual(out, View{}) {
				t.Fatalf("invalid input accepted: %v", err)
			}
		})
	}
}

func TestM08OrderingAndUnavailable(t *testing.T) {
	in := m08Input(t)
	other := m08Input(t)
	other.AssetID = "asset:other"
	s := other.Snapshot
	s.AssetID = other.AssetID
	for i := range s.Bindings {
		s.Bindings[i].AssetID = s.AssetID
	}
	for i := range s.Facts {
		s.Facts[i].AssetID = s.AssetID
	}
	for i := range s.Services {
		s.Services[i].AssetID = s.AssetID
	}
	for i := range s.Capabilities {
		s.Capabilities[i].AssetID = s.AssetID
	}
	s.Revisions.Identity = "8"
	m08Seal(t, s)
	e := m08Evaluate(t, *s)
	other.Evaluation = &e
	missing := Input{AssetID: "asset:missing", UnavailableReason: reasonPrefix + "asset_unknown"}
	a, err := Build(m08Registry(t), []Input{in, missing, other})
	if err != nil {
		t.Fatal(err)
	}
	b, err := Build(m08Registry(t), []Input{other, in, missing})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m08JSON(t, a), m08JSON(t, b)) {
		t.Fatal("input order changed output")
	}
	if a.Assets[0].UnavailableReason == "" || a.Assets[0].Snapshot != nil || len(a.Assets[0].Selections) != 0 {
		t.Fatal("missing asset erased")
	}
	for _, inputs := range [][]Input{nil, {in, in}, {{AssetID: in.AssetID}}, {{AssetID: "asset:missing", UnavailableReason: "raw error"}}} {
		out, err := Build(m08Registry(t), inputs)
		if err == nil || !reflect.DeepEqual(out, View{}) {
			t.Fatal("invalid selection succeeded")
		}
	}
	if _, err := Build(nil, []Input{in}); err == nil {
		t.Fatal("unwired provider succeeded")
	}
}

func TestSnapshotProjectionBoundsSourceKeys(t *testing.T) {
	registry := m08Registry(t)
	s := m08FixtureOf(t, []semreg.PackValidator{pv.New()}, func(t *testing.T, metadata semreg.PackMetadata) (semreg.FieldMetadata, semreg.CapabilityMetadata) {
		return m08Pair(t, registry, metadata)
	})
	other, err := clone(s)
	if err != nil {
		t.Fatal(err)
	}
	other.AssetID = "asset:other"
	other.Bindings[0].AssetID = other.AssetID
	other.Facts[0].AssetID = other.AssetID
	other.Services[0].AssetID = other.AssetID
	other.Capabilities[0].AssetID = other.AssetID
	m08Seal(t, &other)
	otherEvaluation := m08Evaluate(t, other)
	template := s.Facts[0]
	s.Facts = nil
	for i := range 48 {
		label := fmt.Sprintf("source-%02d", i)
		fact := template
		fact.Key.Dimensions = append([]semreg.Dimension(nil), template.Key.Dimensions...)
		fact.Key.Dimensions[0].Value.Text = &label
		candidate := template.Candidates[0]
		candidate.Key = fact.Key
		candidate.CandidateID = semreg.CandidateID("candidate:" + label)
		fact.Candidates = []semreg.FactCandidate{candidate}
		s.Facts = append(s.Facts, fact)
	}
	m08Seal(t, &s)
	e := m08Evaluate(t, s)
	view, err := Build(registry, []Input{
		{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e},
		{AssetID: other.AssetID, Snapshot: &other, Evaluation: &otherEvaluation},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Assets) != 2 || view.Assets[0].AssetID != "asset:other" ||
		!bytes.Equal(m08JSON(t, view.Assets[0].Snapshot), m08JSON(t, &other)) || view.Assets[1].AssetID != s.AssetID {
		t.Fatalf("unexpected asset coverage: %+v", view.Assets)
	}
	asset := view.Assets[1]
	if !bytes.Equal(m08JSON(t, asset.Snapshot), m08JSON(t, &s)) {
		t.Fatal("snapshot lost source facts")
	}
	if !bytes.Equal(m08JSON(t, asset.Evaluation), m08JSON(t, &e)) {
		t.Fatal("evaluation lost source facts")
	}
	capability := projection.RequestedItem{Kind: projection.ItemCapability, ItemID: s.Capabilities[0].Definition.ID}
	fact := projection.RequestedItem{Kind: projection.ItemFact, ItemID: template.Key.FactID}
	dispositions := map[projection.RequestedItem]projection.ProjectionDisposition{}
	for _, row := range asset.Projection.Dispositions {
		dispositions[projection.RequestedItem{Kind: row.Kind, ItemID: row.ItemID}] = row
	}
	for _, item := range []projection.RequestedItem{capability, fact} {
		row := dispositions[item]
		if row.Outcome != projection.ProjectionTransformed || row.Reason != nil || len(row.SourceKeys) != 32 ||
			len(row.Loss) != 1 || row.Loss[0].Kind != projection.LossProvenance {
			t.Fatalf("unexpected bounded disposition for %s: %+v", item.ItemID, row)
		}
		for i, key := range row.SourceKeys {
			if !reflect.DeepEqual(key, s.Facts[i].Key) {
				t.Fatalf("source key %d for %s is out of canonical order: %+v", i, item.ItemID, key)
			}
		}
	}
}

func TestM08FactKeyFields(t *testing.T) {
	for _, tt := range []struct {
		name     string
		edit     func(*semreg.FactKey)
		sameItem bool
	}{
		{"pack_id", func(k *semreg.FactKey) { k.PackID = "pack.synthetic.other" }, true},
		{"pack_version", func(k *semreg.FactKey) { k.PackVersion = "9.0.0" }, true},
		{"fact_id", func(k *semreg.FactKey) { k.FactID = "fact.synthetic.other" }, false},
		{"dimension_id", func(k *semreg.FactKey) { k.Dimensions[0].ID = "dimension.synthetic.other" }, true},
		{"dimension_value", func(k *semreg.FactKey) { *k.Dimensions[0].Value.Text = "another" }, true},
		{"dimension_value_kind", func(k *semreg.FactKey) {
			value := false
			k.Dimensions[0].Value = semreg.Value{Kind: semreg.ValueBoolean, Boolean: &value}
		}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			in := m08Input(t)
			original := in.Snapshot.Facts[0]
			extra, err := clone(original)
			if err != nil {
				t.Fatal(err)
			}
			tt.edit(&extra.Key)
			extra.Candidates[0].Key, err = clone(extra.Key)
			if err != nil {
				t.Fatal(err)
			}
			extra.Candidates[0].CandidateID = "candidate:zz-extra"
			in.Snapshot.Facts = append(in.Snapshot.Facts, extra)
			sort.Slice(in.Snapshot.Facts, func(i, j int) bool {
				a, _ := semreg.CanonicalJSON(in.Snapshot.Facts[i].Key)
				b, _ := semreg.CanonicalJSON(in.Snapshot.Facts[j].Key)
				return bytes.Compare(a, b) < 0
			})
			m08Seal(t, in.Snapshot)
			e := m08Evaluate(t, *in.Snapshot)
			in.Evaluation = &e
			out, err := Build(m08Registry(t), []Input{in})
			if err != nil {
				t.Fatal(err)
			}
			// The retired pack view refused a key outside its field index.
			// A key the snapshot accepts stays its own source key.
			seen := map[semreg.DefinitionID]projection.ProjectionDisposition{}
			for _, d := range out.Assets[0].Projection.Dispositions {
				if d.Kind == projection.ItemFact {
					seen[d.ItemID] = d
				}
			}
			originalDisposition, ok := seen[original.Key.FactID]
			if !ok {
				t.Fatal("original fact disposition missing")
			}
			extraDisposition, ok := seen[extra.Key.FactID]
			if !ok {
				t.Fatal("extra fact disposition missing")
			}
			keysOf := func(d projection.ProjectionDisposition) (bool, bool) {
				foundOriginal, foundExtra := false, false
				for _, key := range d.SourceKeys {
					foundOriginal = foundOriginal || reflect.DeepEqual(key, original.Key)
					foundExtra = foundExtra || reflect.DeepEqual(key, extra.Key)
				}
				return foundOriginal, foundExtra
			}
			if tt.sameItem {
				if original.Key.FactID != extra.Key.FactID || len(originalDisposition.SourceKeys) != 2 {
					t.Fatalf("source keys %d", len(originalDisposition.SourceKeys))
				}
				foundOriginal, foundExtra := keysOf(originalDisposition)
				if !foundOriginal || !foundExtra {
					t.Fatal("projection collapsed a full key")
				}
				return
			}
			if len(originalDisposition.SourceKeys) != 1 || len(extraDisposition.SourceKeys) != 1 {
				t.Fatal("projection joined a different fact id")
			}
			foundOriginal, foundExtra := keysOf(originalDisposition)
			if !foundOriginal || foundExtra {
				t.Fatal("original disposition lost its key")
			}
			foundOriginal, foundExtra = keysOf(extraDisposition)
			if foundOriginal || !foundExtra {
				t.Fatal("extra disposition lost its key")
			}
		})
	}
}

func TestM08PendingNormativeSourceAndExactNumbers(t *testing.T) {
	in := m08Input(t)
	for i := range in.Snapshot.Facts {
		c := &in.Snapshot.Facts[i].Candidates[0]
		c.Value.Quantity.Number = semreg.Decimal{Coefficient: fmt.Sprint(i + 1), Exponent10: -9}
		c.Quality.Reasons = []semreg.DefinitionID{"unknown_pending_normative_source"}
		c.Quality.Qualification = semreg.QualificationCandidate
		c.Quality.Promotion = semreg.PromotionUnpromoted
	}
	m08Seal(t, in.Snapshot)
	e := m08Evaluate(t, *in.Snapshot)
	in.Evaluation = &e
	out := m08Build(t, in)
	for _, fact := range out.Assets[0].Snapshot.Facts {
		original := in.Snapshot.Facts[indexOfFact(in.Snapshot.Facts, fact.Key.FactID)]
		if !reflect.DeepEqual(fact, original) {
			t.Fatal("decimal, qualification or source evidence changed")
		}
	}
	for _, d := range out.Assets[0].Projection.Dispositions {
		if len(d.SourceKeys) > 0 && (d.Outcome != projection.ProjectionUnknown || d.Reason == nil || *d.Reason != "unknown_pending_normative_source") {
			t.Fatal("support inferred while the normative source is pending")
		}
	}
}

func TestM08EvaluationContextIdentity(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*semreg.EvaluationContext)
	}{
		{"wall_point", func(c *semreg.EvaluationContext) { c.EvaluatedAt.UnixNanoseconds = "2" }},
		{"wall_clock", func(c *semreg.EvaluationContext) { c.EvaluatedAt.ClockID = "clock.other" }},
		{"wall_uncertainty", func(c *semreg.EvaluationContext) { c.EvaluatedAt.UncertaintyNS = "1" }},
		{"monotonic_epoch", func(c *semreg.EvaluationContext) { c.EvaluateMonotonic.ClockEpochID = "clock-epoch:other" }},
		{"monotonic_point", func(c *semreg.EvaluationContext) { c.EvaluateMonotonic.Nanoseconds = "2" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			in := m08Input(t)
			original := in.Evaluation.EvaluationDigest
			tt.edit(&in.Evaluation.Context)
			if out, err := Build(m08Registry(t), []Input{in}); err == nil || !reflect.DeepEqual(out, View{}) {
				t.Fatal("context tampering accepted")
			}
			e, err := semreg.EvaluateSnapshot(*in.Snapshot, in.Evaluation.Context)
			if err != nil {
				t.Fatal(err)
			}
			in.Evaluation = &e
			out := m08Build(t, in)
			if !reflect.DeepEqual(out.Assets[0].Evaluation.Context, e.Context) || out.Assets[0].Evaluation.EvaluationDigest == original {
				t.Fatal("context identity collapsed")
			}
		})
	}
}

// m08Selection builds a valid presentation selection for the fact at index.
func m08Selection(in Input, index int, policy semreg.PolicyID, version semreg.SemanticVersion) semreg.Selection {
	candidate := in.Snapshot.Facts[index].Candidates[0]
	return semreg.Selection{
		Contract: semreg.ContractSelectionV1, SnapshotID: in.Snapshot.SnapshotID, Revisions: in.Snapshot.Revisions,
		EvaluationDigest: in.Evaluation.EvaluationDigest, Context: in.Evaluation.Context,
		Key: in.Snapshot.Facts[index].Key, PolicyID: policy, PolicyVersion: version,
		SelectedCandidate: candidate.CandidateID, CandidateRevision: candidate.Revision, PresentationOnly: true,
	}
}

func TestM08ContextMismatchAcrossAssets(t *testing.T) {
	first := m08Input(t)
	second := m08Input(t)
	second.AssetID = "asset:other"
	s := second.Snapshot
	s.AssetID = second.AssetID
	for i := range s.Bindings {
		s.Bindings[i].AssetID = s.AssetID
	}
	for i := range s.Facts {
		s.Facts[i].AssetID = s.AssetID
	}
	for i := range s.Services {
		s.Services[i].AssetID = s.AssetID
	}
	for i := range s.Capabilities {
		s.Capabilities[i].AssetID = s.AssetID
	}
	m08Seal(t, s)
	later := semreg.EvaluationContext{EvaluatedAt: s.EvaluatedAt, EvaluateMonotonic: s.EvaluateMonotonic}
	later.EvaluatedAt.UnixNanoseconds = "2"
	later.EvaluateMonotonic.Nanoseconds = "2"
	e, err := semreg.EvaluateSnapshot(*s, later)
	if err != nil {
		t.Fatal(err)
	}
	second.Evaluation = &e
	if _, err := Build(m08Registry(t), []Input{second}); err != nil {
		t.Fatalf("second asset alone must be valid: %v", err)
	}
	for _, inputs := range [][]Input{{first, second}, {second, first}} {
		out, err := Build(m08Registry(t), inputs)
		if err == nil || !reflect.DeepEqual(out, View{}) {
			t.Fatalf("differing evaluation contexts accepted: %v", err)
		}
	}
}

func TestM11CandidateCoordinatesAtSharedInstant(t *testing.T) {
	first := m08Input(t)
	second := m08Input(t)
	second.AssetID = "asset:other"
	s := second.Snapshot
	s.AssetID = second.AssetID
	for i := range s.Bindings {
		s.Bindings[i].AssetID = s.AssetID
	}
	for i := range s.Facts {
		s.Facts[i].AssetID = s.AssetID
	}
	for i := range s.Services {
		s.Services[i].AssetID = s.AssetID
	}
	for i := range s.Capabilities {
		s.Capabilities[i].AssetID = s.AssetID
	}
	s.EvaluateMonotonic.ClockEpochID = "clock-epoch:other"
	for i := range s.Facts {
		for j := range s.Facts[i].Candidates {
			c := &s.Facts[i].Candidates[j]
			c.Times.ReceiptMonotonic.ClockEpochID = s.EvaluateMonotonic.ClockEpochID
			c.Times.EvaluateMonotonic.ClockEpochID = s.EvaluateMonotonic.ClockEpochID
		}
	}
	m08Seal(t, s)
	coordinate := first.Evaluation.Context
	coordinate.EvaluateMonotonic = semreg.MonotonicPoint{ClockEpochID: "clock-epoch:other", Nanoseconds: "42"}
	e, err := semreg.EvaluateSnapshot(*s, coordinate)
	if err != nil {
		t.Fatal(err)
	}
	second.Evaluation = &e
	for _, inputs := range [][]Input{{first, second}, {second, first}} {
		out, err := Build(m08Registry(t), inputs)
		if err != nil {
			t.Fatalf("same instant with distinct coordinates rejected: %v", err)
		}
		if len(out.Assets) != 2 || !reflect.DeepEqual(out.Assets[0].Evaluation.Context, coordinate) {
			t.Fatalf("lost candidate coordinate: %+v", out)
		}
	}
}

func TestM08SelectionsDetached(t *testing.T) {
	in := m08Input(t)
	in.Selections = []semreg.Selection{m08Selection(in, 0, "policy:a", "1.0.0")}
	view := m08Build(t, in)
	other := m08Build(t, in)
	baseline := m08JSON(t, view)
	if len(view.Assets[0].Selections) != 1 {
		t.Fatal("selection not published")
	}
	in.Selections[0].PolicyID = "policy:changed"
	in.Selections[0].Key.Dimensions[0].ID = "dimension.changed"
	*in.Selections[0].Key.Dimensions[0].Value.Text = "changed"
	in.Selections[0].Key.Dimensions = append(in.Selections[0].Key.Dimensions[:0], semreg.Dimension{})
	if !bytes.Equal(baseline, m08JSON(t, view)) {
		t.Fatal("input selection mutation reached the view")
	}
	other.Assets[0].Selections[0].Key.Dimensions[0].Value.Text = nil
	other.Assets[0].Selections[0].PolicyID = "policy:mutated"
	if !bytes.Equal(baseline, m08JSON(t, view)) {
		t.Fatal("views alias")
	}
}

func m08SelectionInput(t *testing.T) Input {
	in := m08Input(t)
	in.Selections = []semreg.Selection{m08Selection(in, 0, "policy:a", "1.0.0")}
	return in
}

func TestM08SelectionRevisionMismatchRejected(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*semreg.Selection)
	}{
		{"semantic_revision", func(s *semreg.Selection) { s.Revisions.Semantic = "9" }},
		{"facts_revision", func(s *semreg.Selection) { s.Revisions.Facts = "9" }},
		{"candidate_revision", func(s *semreg.Selection) { s.CandidateRevision = "9" }},
		{"snapshot_id", func(s *semreg.Selection) {
			s.SnapshotID = semreg.SnapshotID("sha256:" + string(bytes.Repeat([]byte("0"), 64)))
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			in := m08SelectionInput(t)
			tt.edit(&in.Selections[0])
			out, err := Build(m08Registry(t), []Input{in})
			if err == nil || !reflect.DeepEqual(out, View{}) {
				t.Fatalf("mismatched selection accepted: %v", err)
			}
		})
	}
}

func TestM08SelectionDuplicateKeyRejected(t *testing.T) {
	in := m08SelectionInput(t)
	in.Selections = append(in.Selections, in.Selections[0])
	out, err := Build(m08Registry(t), []Input{in})
	if err == nil || !reflect.DeepEqual(out, View{}) {
		t.Fatalf("duplicate selection accepted: %v", err)
	}
	// Same fact key under a different policy is a distinct selection.
	in.Selections[1].PolicyID = "policy:b"
	if _, err := Build(m08Registry(t), []Input{in}); err != nil {
		t.Fatalf("distinct policy rejected: %v", err)
	}
}

func TestM08SelectionOrdering(t *testing.T) {
	in := m08Input(t)
	ordered := []semreg.Selection{
		m08Selection(in, 0, "policy:a", "1.0.0"),
		m08Selection(in, 0, "policy:a", "1.0.1"),
		m08Selection(in, 0, "policy:b", "1.0.0"),
		m08Selection(in, 1, "policy:a", "1.0.0"),
		m08Selection(in, 2, "policy:a", "1.0.0"),
	}
	sort.Slice(ordered, func(i, j int) bool { return selectionKey(ordered[i]) < selectionKey(ordered[j]) })
	var want [][]byte
	for _, s := range ordered {
		want = append(want, m08JSON(t, s))
	}
	// Feed in reverse of the expected order and in a rotated order.
	reversed := make([]semreg.Selection, len(ordered))
	for i := range ordered {
		reversed[len(ordered)-1-i] = ordered[i]
	}
	rotated := append(append([]semreg.Selection{}, ordered[2:]...), ordered[:2]...)
	for _, input := range [][]semreg.Selection{reversed, rotated} {
		in.Selections = input
		got := m08Build(t, in).Assets[0].Selections
		if len(got) != len(want) {
			t.Fatalf("selection count %d", len(got))
		}
		for i := range got {
			if !bytes.Equal(m08JSON(t, got[i]), want[i]) {
				t.Fatalf("selection %d out of order", i)
			}
		}
	}
	// The order is by key first, then policy id, then policy version.
	for i := 1; i < len(ordered); i++ {
		a, b := ordered[i-1], ordered[i]
		ka, _ := semreg.CanonicalJSON(a.Key)
		kb, _ := semreg.CanonicalJSON(b.Key)
		if c := bytes.Compare(ka, kb); c > 0 || (c == 0 && (a.PolicyID > b.PolicyID || (a.PolicyID == b.PolicyID && a.PolicyVersion > b.PolicyVersion))) {
			t.Fatalf("expected order violates key, policy id, version at %d", i)
		}
	}
}

func TestM08IdentityFieldMutations(t *testing.T) {
	generation := semreg.Uint64("2")
	for _, tt := range []struct {
		name string
		edit func(*semreg.Snapshot)
	}{
		{"driver_generation", func(s *semreg.Snapshot) {
			for i := range s.Bindings {
				s.Bindings[i].DriverGeneration = generation
			}
			for i := range s.Facts {
				for j := range s.Facts[i].Candidates {
					s.Facts[i].Candidates[j].DriverGeneration = &generation
				}
			}
			for i := range s.Cursors {
				s.Cursors[i].DriverGeneration = generation
			}
			for i := range s.Services {
				s.Services[i].DriverGeneration = generation
			}
			for i := range s.Capabilities {
				s.Capabilities[i].DriverGeneration = generation
			}
		}},
		{"source_epoch_id", func(s *semreg.Snapshot) {
			epoch := semreg.SourceEpochID("epoch:other")
			for i := range s.Sources {
				s.Sources[i].SourceEpochID = epoch
			}
			for i := range s.Bindings {
				s.Bindings[i].SourceEpochID = epoch
			}
			for i := range s.Cursors {
				s.Cursors[i].SourceEpochID = epoch
			}
			for i := range s.Services {
				s.Services[i].SourceEpochID = epoch
			}
			for i := range s.Capabilities {
				s.Capabilities[i].SourceEpochID = epoch
			}
			for i := range s.Facts {
				for j := range s.Facts[i].Candidates {
					s.Facts[i].Candidates[j].SourceEpochID = &epoch
					s.Facts[i].Candidates[j].Origin.SourceEpochID = &epoch
				}
			}
		}},
		{"binding_id", func(s *semreg.Snapshot) {
			binding := semreg.NativeBindingID("binding:other")
			for i := range s.Bindings {
				s.Bindings[i].BindingID = binding
			}
			for i := range s.Services {
				s.Services[i].BindingID = binding
			}
			for i := range s.Capabilities {
				s.Capabilities[i].BindingID = binding
			}
			for i := range s.Facts {
				for j := range s.Facts[i].Candidates {
					s.Facts[i].Candidates[j].BindingID = &binding
					s.Facts[i].Candidates[j].Origin.BindingID = &binding
				}
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			baseline := m08JSON(t, m08Build(t, m08Input(t)))
			// Editing identity without resealing must be rejected.
			raw := m08Input(t)
			tt.edit(raw.Snapshot)
			if out, err := Build(m08Registry(t), []Input{raw}); err == nil || !reflect.DeepEqual(out, View{}) {
				t.Fatalf("unsealed identity edit accepted: %v", err)
			}
			// A coherent edit is a different capture and must change the view.
			in := m08Input(t)
			tt.edit(in.Snapshot)
			m08Seal(t, in.Snapshot)
			e := m08Evaluate(t, *in.Snapshot)
			in.Evaluation = &e
			out, err := Build(m08Registry(t), []Input{in})
			if err != nil {
				t.Fatalf("coherent identity edit rejected: %v", err)
			}
			if bytes.Equal(baseline, m08JSON(t, out)) {
				t.Fatal("identity field did not change the view")
			}
		})
	}
}

// m08FactDisposition returns the projection disposition for a fact ID.
func m08FactDisposition(t *testing.T, v View, id semreg.DefinitionID) projection.ProjectionDisposition {
	t.Helper()
	for _, d := range v.Assets[0].Projection.Dispositions {
		if d.Kind == projection.ItemFact && d.ItemID == id {
			return d
		}
	}
	t.Fatalf("no disposition for %s", id)
	return projection.ProjectionDisposition{}
}

// TestM08CandidateStateDisposition catches the mutation that ignores
// qualification, promotion and validity when choosing ProjectionExact: a valued
// candidate is exact only when qualified, promoted and valid; the
// unknown_pending_normative_source reason keeps its special unknown outcome.
func TestM08CandidateStateDisposition(t *testing.T) {
	pendingNormativeSource := semreg.DefinitionID("unknown_pending_normative_source")
	retiredPendingToken := semreg.DefinitionID("unknown_pending_std_01")
	cases := []struct {
		name    string
		mutate  func(q *semreg.Quality)
		outcome projection.ProjectionOutcome
		reason  string // empty means no reason expected
	}{
		{"qualified_promoted_valid", func(q *semreg.Quality) {}, projection.ProjectionExact, ""},
		{"candidate_unpromoted", func(q *semreg.Quality) {
			q.Qualification, q.Promotion = semreg.QualificationCandidate, semreg.PromotionUnpromoted
		}, projection.ProjectionWithheld, reasonPrefix + "capability_unqualified"},
		{"candidate_unpromoted_owner_reason", func(q *semreg.Quality) {
			q.Qualification, q.Promotion = semreg.QualificationCandidate, semreg.PromotionUnpromoted
			q.Reasons = []semreg.DefinitionID{"reason.owner"}
		}, projection.ProjectionWithheld, "reason.owner"},
		{"promoted_suspect_is_exact", func(q *semreg.Quality) { q.Validity = semreg.ValiditySuspect }, projection.ProjectionExact, ""},
		{"bad_validity", func(q *semreg.Quality) {
			q.Promotion, q.Validity = semreg.PromotionUnpromoted, semreg.ValidityBad
		}, projection.ProjectionWithheld, reasonPrefix + "capability_unqualified"},
		{"qualified_but_unpromoted", func(q *semreg.Quality) { q.Promotion = semreg.PromotionUnpromoted }, projection.ProjectionWithheld, reasonPrefix + "capability_unqualified"},
		{"unknown_qualification", func(q *semreg.Quality) {
			q.Qualification, q.Promotion = semreg.QualificationUnknown, semreg.PromotionUnpromoted
		}, projection.ProjectionUnknown, reasonPrefix + "value_unknown"},
		{"pending_normative_source_candidate", func(q *semreg.Quality) {
			q.Qualification, q.Promotion = semreg.QualificationCandidate, semreg.PromotionUnpromoted
			q.Reasons = []semreg.DefinitionID{pendingNormativeSource}
		}, projection.ProjectionUnknown, string(pendingNormativeSource)},
		// The retired token has no alias: it is an unrelated owner reason.
		{"retired_pending_token_is_ordinary", func(q *semreg.Quality) {
			q.Qualification, q.Promotion = semreg.QualificationCandidate, semreg.PromotionUnpromoted
			q.Reasons = []semreg.DefinitionID{retiredPendingToken}
		}, projection.ProjectionWithheld, string(retiredPendingToken)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := m08Input(t)
			for i := range in.Snapshot.Facts {
				q := &in.Snapshot.Facts[i].Candidates[0].Quality
				q.Reasons = []semreg.DefinitionID{}
				tc.mutate(q)
			}
			m08Seal(t, in.Snapshot)
			e := m08Evaluate(t, *in.Snapshot)
			in.Evaluation = &e
			v := m08Build(t, in)
			for _, f := range in.Snapshot.Facts {
				d := m08FactDisposition(t, v, f.Key.FactID)
				if d.Outcome != tc.outcome {
					t.Fatalf("outcome %s want %s", d.Outcome, tc.outcome)
				}
				switch {
				case tc.reason == "" && d.Reason != nil:
					t.Fatalf("unexpected reason %s", *d.Reason)
				case tc.reason != "" && (d.Reason == nil || string(*d.Reason) != tc.reason):
					t.Fatalf("reason %v want %s", d.Reason, tc.reason)
				}
			}
		})
	}
}

// TestM08PerSourceKeyAvailability catches the mutation that ORs availability
// across the source keys of one fact: with two dimensioned envelopes sharing a
// fact ID, one unavailable or withdrawn key withholds the whole disposition,
// which still names both keys; an exact disposition never includes it.
func TestM08PerSourceKeyAvailability(t *testing.T) {
	for _, tc := range []struct {
		name         string
		second       semreg.Availability
		firstBlocked bool
		outcome      projection.ProjectionOutcome
	}{
		{"both_available", semreg.AvailabilityAvailable, false, projection.ProjectionExact},
		{"second_unavailable", semreg.AvailabilityUnavailable, false, projection.ProjectionWithheld},
		{"second_withdrawn", semreg.AvailabilityWithdrawn, false, projection.ProjectionWithheld},
		{"first_unavailable_second_available", semreg.AvailabilityAvailable, true, projection.ProjectionWithheld},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := m08Input(t)
			base := in.Snapshot.Facts[0]
			label := "synthetic-second"
			clone := base
			clone.Key.Dimensions = append([]semreg.Dimension{}, base.Key.Dimensions...)
			clone.Key.Dimensions[0].Value = semreg.Value{Kind: semreg.ValueText, Text: &label}
			clone.Candidates = append([]semreg.FactCandidate{}, base.Candidates...)
			clone.Candidates[0].CandidateID = "candidate:second"
			clone.Candidates[0].Key = clone.Key
			clone.Candidates[0].Quality.Availability = tc.second
			if tc.second != semreg.AvailabilityAvailable {
				clone.Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
			}
			if tc.second == semreg.AvailabilityWithdrawn {
				clone.Candidates[0].Value = nil // the validator forbids values on withdrawn candidates
			}
			if tc.firstBlocked {
				in.Snapshot.Facts[0].Candidates = append([]semreg.FactCandidate{}, base.Candidates...)
				in.Snapshot.Facts[0].Candidates[0].Quality.Availability = semreg.AvailabilityUnavailable
				in.Snapshot.Facts[0].Candidates[0].Quality.Promotion = semreg.PromotionUnpromoted
				clone.Candidates[0].Quality.Availability = semreg.AvailabilityAvailable
				clone.Candidates[0].Quality.Promotion = semreg.PromotionPromoted
			}
			// Drop the fixture's owner reason so the surface-owned code is visible.
			in.Snapshot.Facts[0].Candidates = append([]semreg.FactCandidate{}, in.Snapshot.Facts[0].Candidates...)
			in.Snapshot.Facts[0].Candidates[0].Quality.Reasons = []semreg.DefinitionID{}
			clone.Candidates[0].Quality.Reasons = []semreg.DefinitionID{}
			in.Snapshot.Facts = append(in.Snapshot.Facts, clone)
			sort.Slice(in.Snapshot.Facts, func(i, j int) bool {
				a, _ := semreg.CanonicalJSON(in.Snapshot.Facts[i].Key)
				b, _ := semreg.CanonicalJSON(in.Snapshot.Facts[j].Key)
				return bytes.Compare(a, b) < 0
			})
			m08Seal(t, in.Snapshot)
			e := m08Evaluate(t, *in.Snapshot)
			in.Evaluation = &e
			v := m08Build(t, in)
			d := m08FactDisposition(t, v, base.Key.FactID)
			if len(d.SourceKeys) != 2 {
				t.Fatalf("source keys %d want 2", len(d.SourceKeys))
			}
			if d.Outcome != tc.outcome {
				t.Fatalf("outcome %s want %s", d.Outcome, tc.outcome)
			}
			if tc.outcome == projection.ProjectionWithheld && (d.Reason == nil || *d.Reason != reasonPrefix+"fact_unavailable") {
				t.Fatalf("reason %v", d.Reason)
			}
		})
	}
}

// m08ConflictIdentity is the record whose digest names a value conflict.
type m08ConflictIdentity struct {
	Contract   semreg.ContractVersion `json:"contract"`
	AssetID    semreg.AssetID         `json:"asset_id"`
	Key        semreg.FactKey         `json:"key"`
	Kind       semreg.ConflictKind    `json:"kind"`
	Candidates []semreg.CandidateID   `json:"candidates"`
}

func (m08ConflictIdentity) Validate() error { return nil }

// m08WithSecondSource adds a second current source, binding and cursor to the
// snapshot and returns a copy of the envelope's candidate observed through it.
func m08WithSecondSource(t *testing.T, s *semreg.Snapshot, envelope semreg.FactEnvelope, value semreg.Value) semreg.FactCandidate {
	t.Helper()
	source, epoch, binding := semreg.SourceID("source:contributor"), semreg.SourceEpochID("epoch:contributor"), semreg.NativeBindingID("binding:contributor")
	if len(s.Sources) == 1 {
		descriptor := s.Sources[0]
		descriptor.SourceID, descriptor.SourceEpochID = source, epoch
		// Each collection is ordered by identifier; the contributor sorts first.
		s.Sources = append([]semreg.SourceDescriptor{descriptor}, s.Sources...)
		nativeBinding := s.Bindings[0]
		nativeBinding.BindingID, nativeBinding.SourceID, nativeBinding.SourceEpochID = binding, source, epoch
		s.Bindings = append([]semreg.NativeBinding{nativeBinding}, s.Bindings...)
		cursor := s.Cursors[0]
		cursor.SourceID, cursor.SourceEpochID = source, epoch
		s.Cursors = append([]semreg.PublicationCursor{cursor}, s.Cursors...)
	}
	c := envelope.Candidates[0]
	c.CandidateID = c.CandidateID + "-contributor"
	c.Value = &value
	c.BindingID, c.SourceEpochID = &binding, &epoch
	c.Origin.OriginID = "origin:contributor"
	c.Origin.SourceID, c.Origin.SourceEpochID, c.Origin.BindingID = &source, &epoch, &binding
	return c
}

// m08DeriveConflicts computes the conflicts the kernel derives for an
// envelope: promoted, qualified, valued candidates with differing values.
func m08DeriveConflicts(t *testing.T, envelope semreg.FactEnvelope) []semreg.Conflict {
	t.Helper()
	values := map[string]bool{}
	ids := []semreg.CandidateID{}
	evidence := []semreg.EvidenceRef{}
	for _, c := range envelope.Candidates {
		if c.Value == nil || c.Quality.Qualification != semreg.QualificationQualified || c.Quality.Promotion != semreg.PromotionPromoted {
			continue
		}
		raw, err := semreg.CanonicalJSON(*c.Value)
		if err != nil {
			t.Fatal(err)
		}
		values[string(raw)] = true
		ids = append(ids, c.CandidateID)
		for _, e := range c.Evidence {
			if len(evidence) == 0 || !reflect.DeepEqual(evidence[len(evidence)-1], e) {
				evidence = append(evidence, e)
			}
		}
	}
	if len(values) < 2 {
		return []semreg.Conflict{}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	id, err := semreg.DigestRecord(m08ConflictIdentity{"helianthus.semantic.conflict-id/v1", envelope.AssetID, envelope.Key, semreg.ConflictValue, ids})
	if err != nil {
		t.Fatal(err)
	}
	return []semreg.Conflict{{ConflictID: semreg.ConflictID(id), Kind: semreg.ConflictValue, Candidates: ids, Evidence: evidence, State: semreg.ConflictOpen}}
}

// TestM08TwoSourceConflictNeverExact: with candidates of two sources on one
// key, agreeing values keep today's exact outcome and disagreeing values,
// which the kernel marks as an open conflict, are never exact.
func TestM08TwoSourceConflictNeverExact(t *testing.T) {
	for _, tc := range []struct {
		name        string
		coefficient string
		conflicts   int
		outcome     projection.ProjectionOutcome
		reason      string
	}{
		{"agreeing_values", "0", 0, projection.ProjectionExact, ""},
		{"conflicting_values", "1", 1, projection.ProjectionUnknown, reasonPrefix + "value_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := m08Input(t)
			envelope := &in.Snapshot.Facts[0]
			first := envelope.Candidates[0]
			first.Quality.Reasons = []semreg.DefinitionID{}
			value := semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: tc.coefficient}, Unit: first.Value.Quantity.Unit}}
			second := m08WithSecondSource(t, in.Snapshot, *envelope, value)
			// Drop the fixture's owner reason so the surface-owned code is visible.
			second.Quality.Reasons = []semreg.DefinitionID{}
			envelope.Candidates = []semreg.FactCandidate{first, second}
			sort.Slice(envelope.Candidates, func(i, j int) bool { return envelope.Candidates[i].CandidateID < envelope.Candidates[j].CandidateID })
			envelope.Conflicts = m08DeriveConflicts(t, *envelope)
			if len(envelope.Conflicts) != tc.conflicts {
				t.Fatalf("conflicts %d want %d", len(envelope.Conflicts), tc.conflicts)
			}
			m08Seal(t, in.Snapshot)
			e := m08Evaluate(t, *in.Snapshot)
			in.Evaluation = &e
			v := m08Build(t, in)
			d := m08FactDisposition(t, v, envelope.Key.FactID)
			if d.Outcome != tc.outcome {
				t.Fatalf("outcome %s want %s", d.Outcome, tc.outcome)
			}
			switch {
			case tc.reason == "" && d.Reason != nil:
				t.Fatalf("unexpected reason %s", *d.Reason)
			case tc.reason != "" && (d.Reason == nil || string(*d.Reason) != tc.reason):
				t.Fatalf("reason %v want %s", d.Reason, tc.reason)
			}
		})
	}
}

// TestM08ConflictKeepsValueUnknownWithNativeReasons: native candidate reasons
// must not replace the conflict-owned value_unknown reason.
func TestM08ConflictKeepsValueUnknownWithNativeReasons(t *testing.T) {
	in := m08Input(t)
	envelope := &in.Snapshot.Facts[0]
	first := envelope.Candidates[0]
	first.Quality.Reasons = []semreg.DefinitionID{"a_native_reason"}
	value := semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: "1"}, Unit: first.Value.Quantity.Unit}}
	second := m08WithSecondSource(t, in.Snapshot, *envelope, value)
	second.Quality.Reasons = []semreg.DefinitionID{"a_native_reason"}
	envelope.Candidates = []semreg.FactCandidate{first, second}
	sort.Slice(envelope.Candidates, func(i, j int) bool { return envelope.Candidates[i].CandidateID < envelope.Candidates[j].CandidateID })
	envelope.Conflicts = m08DeriveConflicts(t, *envelope)
	if len(envelope.Conflicts) != 1 {
		t.Fatalf("conflicts %d want 1", len(envelope.Conflicts))
	}
	m08Seal(t, in.Snapshot)
	e := m08Evaluate(t, *in.Snapshot)
	in.Evaluation = &e
	d := m08FactDisposition(t, m08Build(t, in), envelope.Key.FactID)
	if d.Outcome != projection.ProjectionUnknown || d.Reason == nil || string(*d.Reason) != reasonPrefix+"value_unknown" {
		t.Fatalf("outcome %s reason %v", d.Outcome, d.Reason)
	}
}

// m08Pair is the first read capability of a pack that one of its quantity
// fields supports, with that field.
func m08Pair(t *testing.T, registry *semreg.PackMetadataRegistry, metadata semreg.PackMetadata) (semreg.FieldMetadata, semreg.CapabilityMetadata) {
	t.Helper()
	for _, capability := range metadata.Capabilities {
		if !bytes.Contains([]byte(capability.Ref.ID), []byte(".read.")) {
			continue
		}
		for _, field := range metadata.Fields {
			if field.CanonicalUnit != nil && registry.FieldMatches(field.Ref, capability.Service, capability.Ref) {
				return field, capability
			}
		}
	}
	t.Fatalf("%s: no read capability with a quantity field", metadata.Pack.ID)
	return semreg.FieldMetadata{}, semreg.CapabilityMetadata{}
}

// The served groups are the groups of the shared registry, so a group added
// there is read without an edit here.
func TestServedPacksAreTheRegistryPacks(t *testing.T) {
	registry := m08Registry(t)
	want := registry.Packs()
	sources := PackSources()
	served := []semreg.PackRef{}
	validators := []semreg.PackValidator{}
	for _, source := range sources {
		if source.Validator.Pack() != source.Metadata.Pack {
			t.Fatalf("%s: validator of %s", source.Metadata.Pack.ID, source.Validator.Pack().ID)
		}
		served = append(served, source.Metadata.Pack)
		validators = append(validators, source.Validator)
	}
	if !reflect.DeepEqual(served, want) {
		t.Fatalf("served packs %v, registry packs %v", served, want)
	}

	pick := func(t *testing.T, metadata semreg.PackMetadata) (semreg.FieldMetadata, semreg.CapabilityMetadata) {
		t.Helper()
		return m08Pair(t, registry, metadata)
	}
	s := m08FixtureOf(t, validators, pick)
	e := m08Evaluate(t, s)
	report := m08Build(t, Input{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e}).Assets[0].Projection
	if !reflect.DeepEqual(report.Manifest.PackVersions, want) {
		t.Fatalf("projected packs %v, registry packs %v", report.Manifest.PackVersions, want)
	}
	dispositions := map[projection.RequestedItem]projection.ProjectionDisposition{}
	for _, d := range report.Dispositions {
		dispositions[projection.RequestedItem{Kind: d.Kind, ItemID: d.ItemID}] = d
	}
	for _, source := range sources {
		pack := source.Metadata.Pack.ID
		for _, field := range source.Metadata.Fields {
			if _, ok := dispositions[projection.RequestedItem{Kind: projection.ItemFact, ItemID: field.Ref.ID}]; !ok {
				t.Errorf("%s: field %s is not read", pack, field.Ref.ID)
			}
		}
		for _, capability := range source.Metadata.Capabilities {
			if _, ok := dispositions[projection.RequestedItem{Kind: projection.ItemCapability, ItemID: capability.Ref.ID}]; !ok {
				t.Errorf("%s: capability %s is not read", pack, capability.Ref.ID)
			}
		}
		field, capability := pick(t, source.Metadata)
		d := dispositions[projection.RequestedItem{Kind: projection.ItemCapability, ItemID: capability.Ref.ID}]
		if d.Outcome != projection.ProjectionExact {
			t.Errorf("%s: qualified capability %s is %s", pack, capability.Ref.ID, d.Outcome)
		}
		if len(d.SourceKeys) != 1 || d.SourceKeys[0].FactID != field.Ref.ID {
			t.Errorf("%s: capability %s supporting keys %v, want %s", pack, capability.Ref.ID, d.SourceKeys, field.Ref.ID)
		}
	}
}

func TestBuildSharesDefinitionsAcrossDifferentPacks(t *testing.T) {
	families := lensFamilies()
	inputs := []Input{lensInput(t, families["storage"], "storage"), lensInput(t, families["charging"], "charging")}
	for i, resource := range []semreg.ResourceID{lensResourceID("storage"), lensResourceID("charging")} {
		lens := ownerLens(t, reportLensID, resource, inputs...)
		inputs[i].ReportLens = &lens
	}

	metadata := m08Registry(t)
	batched, err := Build(metadata, inputs)
	if err != nil || len(batched.Assets) != len(inputs) {
		t.Fatalf("built %d assets: %v", len(batched.Assets), err)
	}
	for _, input := range inputs {
		single, err := Build(metadata, []Input{input})
		if err != nil {
			t.Fatal(err)
		}
		at := slices.IndexFunc(batched.Assets, func(a Asset) bool { return a.AssetID == input.AssetID })
		if at < 0 || !reflect.DeepEqual(batched.Assets[at], single.Assets[0]) {
			t.Fatalf("%s changed when built beside another pack", input.AssetID)
		}
	}
}

// m08OldInstance adds, for the first capability of the fixture, the withdrawn
// instance that an earlier source left on a binding in the given state, and
// returns the definition the two instances share.
func m08OldInstance(t *testing.T, s *semreg.Snapshot, state semreg.BindingState) semreg.DefinitionID {
	t.Helper()
	source, epoch, id := semreg.SourceID("source:history"), semreg.SourceEpochID("epoch:history"), semreg.NativeBindingID("binding:history")
	descriptor := s.Sources[0]
	descriptor.SourceID, descriptor.SourceEpochID = source, epoch
	cursor := s.Cursors[0]
	cursor.SourceID, cursor.SourceEpochID = source, epoch
	switch state {
	case semreg.BindingRetired:
		descriptor.State = semreg.SourceRetired
	case semreg.BindingFenced:
		cursor.Fenced = true
		s.Fences = append(s.Fences, semreg.GenerationFence{SourceID: source, SourceEpochID: epoch, DriverGeneration: cursor.DriverGeneration,
			Reason: "lifecycle.generation_replaced", Evidence: []semreg.EvidenceRef{s.Bindings[0].NativeResource}, Revision: "1"})
	}
	binding := s.Bindings[0]
	binding.BindingID, binding.SourceID, binding.SourceEpochID, binding.State = id, source, epoch, state
	s.Sources = append([]semreg.SourceDescriptor{descriptor}, s.Sources...)
	s.Bindings = append([]semreg.NativeBinding{binding}, s.Bindings...)
	s.Cursors = append([]semreg.PublicationCursor{cursor}, s.Cursors...)
	service, capability := m08Sibling(s, "history", semreg.AvailabilityWithdrawn)
	service.BindingID, service.SourceEpochID = id, epoch
	capability.BindingID, capability.SourceEpochID = id, epoch
	s.Services = append(s.Services, service)
	s.Capabilities = append(s.Capabilities, capability)
	return capability.Definition.ID
}

// m08Sibling copies the first capability and its service under a new name.
func m08Sibling(s *semreg.Snapshot, name string, availability semreg.Availability) (semreg.ServiceInstance, semreg.CapabilityInstance) {
	capability := s.Capabilities[0]
	service := s.Services[slices.IndexFunc(s.Services, func(v semreg.ServiceInstance) bool { return v.InstanceID == capability.ServiceInstance })]
	service.InstanceID, service.Availability = semreg.ServiceInstanceID("service:"+name), availability
	capability.InstanceID, capability.ServiceInstance, capability.Availability = semreg.CapabilityInstanceID("capability:"+name), service.InstanceID, availability
	return service, capability
}

// TestRetiredInstanceDoesNotWithholdTheCurrentCapability: the withdrawn
// instance of a retired binding is history and is not judged beside a current
// instance. Without a current instance, or with another sibling that is not
// admitted, the capability is not exact.
func TestRetiredInstanceDoesNotWithholdTheCurrentCapability(t *testing.T) {
	const unavailable, unqualified = reasonPrefix + "capability_unavailable", reasonPrefix + "capability_unqualified"
	current := func(s *semreg.Snapshot) int {
		return slices.IndexFunc(s.Capabilities, func(c semreg.CapabilityInstance) bool {
			return c.InstanceID == "capability:helianthus.pack.evse"
		})
	}
	sibling := func(availability semreg.Availability) func(*semreg.Snapshot) {
		return func(s *semreg.Snapshot) {
			service, capability := m08Sibling(s, "sibling", availability)
			// The service of an unavailable instance stays usable.
			service.Availability = semreg.AvailabilityAvailable
			s.Services = append(s.Services, service)
			s.Capabilities = append(s.Capabilities, capability)
		}
	}
	for name, tc := range map[string]struct {
		state   semreg.BindingState
		change  func(*semreg.Snapshot)
		outcome projection.ProjectionOutcome
		reason  semreg.DefinitionID
	}{
		"current beside history":          {state: semreg.BindingRetired, outcome: projection.ProjectionExact},
		"history on a fenced binding":     {state: semreg.BindingFenced, outcome: projection.ProjectionWithheld, reason: unavailable},
		"unavailable current sibling":     {state: semreg.BindingRetired, change: sibling(semreg.AvailabilityUnavailable), outcome: projection.ProjectionWithheld, reason: unavailable},
		"withdrawn current sibling":       {state: semreg.BindingRetired, change: sibling(semreg.AvailabilityWithdrawn), outcome: projection.ProjectionWithheld, reason: unavailable},
		"unqualified current instance":    {state: semreg.BindingRetired, change: func(s *semreg.Snapshot) { s.Capabilities[current(s)].Qualification = semreg.QualificationCandidate }, outcome: projection.ProjectionWithheld, reason: unqualified},
		"no live instance beside history": {state: semreg.BindingRetired, change: func(s *semreg.Snapshot) { i := current(s); s.Capabilities = slices.Delete(s.Capabilities, i, i+1) }, outcome: projection.ProjectionWithheld, reason: unavailable},
	} {
		t.Run(name, func(t *testing.T) {
			s := m08Fixture(t)
			definition := m08OldInstance(t, &s, tc.state)
			if tc.change != nil {
				tc.change(&s)
			}
			sort.Slice(s.Services, func(i, j int) bool { return s.Services[i].InstanceID < s.Services[j].InstanceID })
			sort.Slice(s.Capabilities, func(i, j int) bool { return s.Capabilities[i].InstanceID < s.Capabilities[j].InstanceID })
			m08Seal(t, &s)
			e := m08Evaluate(t, s)
			asset := m08Build(t, Input{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e}).Assets[0]
			at := slices.IndexFunc(asset.Projection.Dispositions, func(d projection.ProjectionDisposition) bool {
				return d.Kind == projection.ItemCapability && d.ItemID == definition
			})
			d := asset.Projection.Dispositions[at]
			if d.Outcome != tc.outcome || (tc.reason == "") != (d.Reason == nil) || tc.reason != "" && *d.Reason != tc.reason {
				t.Fatalf("disposition %+v reason %v", d, d.Reason)
			}
			if !reflect.DeepEqual(asset.Snapshot.Capabilities, s.Capabilities) {
				t.Fatal("the view changed the capability records")
			}
		})
	}
}

// TestRetiredInstanceAndTheLens: the same rule reads the instances of a lens.
// An instance of a binding that the snapshot does not hold is not current.
func TestRetiredInstanceAndTheLens(t *testing.T) {
	s := m08Fixture(t)
	definition := m08OldInstance(t, &s, semreg.BindingRetired)
	m08Seal(t, &s)
	e := m08Evaluate(t, s)
	in := Input{AssetID: s.AssetID, Snapshot: &s, Evaluation: &e}
	var live, old semreg.CapabilityInstance
	for _, c := range s.Capabilities {
		switch {
		case c.InstanceID == "capability:history":
			old = c
		case c.Definition.ID == definition:
			live = c
		}
	}
	unknown := live
	unknown.InstanceID, unknown.BindingID = "capability:unknown", "binding:unknown"
	for name, tc := range map[string]struct {
		held    []semreg.CapabilityInstance
		outcome projection.ProjectionOutcome
	}{
		"current beside history": {[]semreg.CapabilityInstance{live, old}, projection.ProjectionExact},
		"history only":           {[]semreg.CapabilityInstance{old}, projection.ProjectionWithheld},
		"unknown binding":        {[]semreg.CapabilityInstance{old, unknown}, projection.ProjectionWithheld},
	} {
		t.Run(name, func(t *testing.T) {
			v := m08Build(t, withLens(t, in, lensWith(t, in, tc.held, []graph.LensFact{}, nil)))
			if got := itemOutcome(t, v, projection.ItemCapability, definition); got != tc.outcome {
				t.Fatalf("outcome %s want %s", got, tc.outcome)
			}
		})
	}
}
