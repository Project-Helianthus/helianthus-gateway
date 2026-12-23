package graphql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	gql "github.com/graphql-go/graphql"
)

type viewFixture struct {
	runtime *tree.Tree
	ctx     context.Context
	reads   int
}

type viewBinding struct {
	namespace driver.NamespaceID
	instance  driver.InstanceKey
	reg       *tree.InstanceRegistry
}

func (b viewBinding) member(local string) driver.MemberKey {
	return driver.MemberKey{Namespace: b.namespace, Instance: b.instance, Node: driver.NodeID(b.reg.Root().ID), Local: driver.MemberID(local)}
}

// publish registers a readable member on the instance root and returns the
// key that binds a view field to it.
func (f *viewFixture) publish(t *testing.T, b viewBinding, local, encoded string) driver.MemberKey {
	t.Helper()
	namespaceMust(t, b.reg.ReadMember(b.reg.Root(), driver.MemberSpec{Local: driver.MemberID(local), Schema: "schema.view", Units: "unit.view", Mode: "retained", Scope: "diagnostics"}, func(context.Context) ([]byte, error) {
		f.reads++
		return []byte(encoded), nil
	}))
	return b.member(local)
}

func newViewFixture(t *testing.T, namespaces map[driver.NamespaceID][]driver.InstanceKey, declare func(f *viewFixture, bind map[string]viewBinding)) *viewFixture {
	t.Helper()
	catalog, err := graph.Embedded()
	namespaceMust(t, err)
	cut, err := graph.AssembleCut(nil, catalog, graph.CutComplete)
	namespaceMust(t, err)
	store := graph.NewCutStore(nil)
	namespaceMust(t, store.Retain(cut, nil, catalog))
	runtime, err := tree.New(tree.Config{
		Registry:   tree.RegistryConfig{Installation: "synthetic", Bridge: "bridge.synthetic", Incarnation: "incarnation.synthetic", Lifecycle: namespaceLifecycle{}},
		Cuts:       namespaceCutSource{view: tree.CutView{Ref: graph.CutRef{CutID: cut.ID(), Completeness: cut.Completeness(), Members: cut.Members()}, Cut: cut, Store: store, Catalog: catalog}},
		Operations: struct{ tree.OperationPort }{},
	})
	namespaceMust(t, err)
	t.Cleanup(runtime.Registry.Close)
	f := &viewFixture{runtime: runtime, ctx: context.Background()}
	bind := map[string]viewBinding{}
	for namespace, instances := range namespaces {
		namespaceMust(t, runtime.Registry.Reserve(driver.Namespace{Owner: driver.DriverKind("owner_" + string(namespace)), Key: namespace}, instances))
		for _, instance := range instances {
			reg, err := runtime.Registry.Bind(namespace, instance, 1)
			namespaceMust(t, err)
			bind[string(namespace)+"/"+string(instance)] = viewBinding{namespace, instance, reg}
		}
	}
	declare(f, bind)
	return f
}

func (f *viewFixture) fields(t *testing.T) (gql.Fields, error) {
	t.Helper()
	query, _, err := f.fieldSets(t)
	return query, err
}

func (f *viewFixture) fieldSets(t *testing.T) (gql.Fields, gql.Fields, error) {
	t.Helper()
	cut, err := f.runtime.Capture(f.ctx, tree.CutOptions{})
	namespaceMust(t, err)
	t.Cleanup(func() { namespaceMust(t, cut.Close()) })
	return NamespaceFields(f.ctx, f.runtime, cut, tree.NodeRef{ID: semreg.ResourceID(namespaceRootPath[1:]), Bridge: "bridge.synthetic"}, semanticOperationField(NewBuilder(nil, nil)))
}

func (f *viewFixture) schema(t *testing.T) gql.Schema {
	t.Helper()
	query, err := f.fields(t)
	namespaceMust(t, err)
	schema, err := gql.NewSchema(gql.SchemaConfig{Query: gql.NewObject(gql.ObjectConfig{Name: "query", Fields: query})})
	namespaceMust(t, err)
	return schema
}

func viewScalar(name string, nullable bool) driver.ViewType {
	return driver.ViewType{Name: name, Nullable: nullable}
}

func viewRecordOf(name string, list, nullable bool) driver.ViewType {
	return driver.ViewType{Name: name, Record: true, List: list, Nullable: nullable}
}

func viewFixtureOnlyNamespace(namespace driver.NamespaceID, instances ...driver.InstanceKey) map[driver.NamespaceID][]driver.InstanceKey {
	return map[driver.NamespaceID][]driver.InstanceKey{namespace: instances}
}

func viewJSON(t *testing.T, result *gql.Result) string {
	t.Helper()
	if len(result.Errors) != 0 {
		t.Fatalf("unexpected GraphQL errors: %+v", result.Errors)
	}
	out, err := json.Marshal(result.Data)
	namespaceMust(t, err)
	return string(out)
}

func TestNamespaceViewDeclaredInputs(t *testing.T) {
	f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
		b := bind["sample/one"]
		inputField := func(name, local, label string) driver.ViewField {
			return driver.ViewField{
				Name: name, Type: viewScalar("String", false), Member: f.publish(t, b, local, label),
				Inputs: []driver.ViewInput{{Name: "limit", Type: driver.ViewInputInt32}},
				Project: func(retained []byte, inputs driver.ViewInputs) ([]byte, error) {
					limit, present := inputs["limit"]
					if !present {
						limit = 2
					}
					return json.Marshal(fmt.Sprintf("%s:%d", retained, limit))
				},
			}
		}
		details := f.publish(t, b, "details", `{"label":"embedded","amount":"unprojected","other":"unprojected"}`)
		nested := driver.ViewRecord{Name: "details", Fields: []driver.ViewField{
			{Name: "label", Type: viewScalar("String", false), Member: details},
			inputField("amount", "nested_amount", "4"),
			inputField("other", "nested_other", "7"),
		}}
		root := driver.ViewRecord{Name: "reading", Fields: []driver.ViewField{
			{Name: "details", Type: viewRecordOf("details", false, false), Member: details},
			inputField("amount", "root_amount", "9"),
		}}
		namespaceMust(t, b.reg.View(driver.ViewSpec{Root: root.Name, Records: []driver.ViewRecord{root, nested}}))
	})
	schema := f.schema(t)
	introspection := namespaceExecute(f.ctx, schema, `{
		__type(name:"details") {
			fields { name args { name defaultValue type { kind name } } }
		}
	}`, nil)
	if len(introspection.Errors) != 0 {
		t.Fatalf("introspection errors: %+v", introspection.Errors)
	}
	fields := introspection.Data.(map[string]any)["__type"].(map[string]any)["fields"].([]any)
	wantArgs := map[string]string{
		"amount": `[{"defaultValue":null,"name":"limit","type":{"kind":"SCALAR","name":"Int"}}]`,
		"label":  `[]`,
		"other":  `[{"defaultValue":null,"name":"limit","type":{"kind":"SCALAR","name":"Int"}}]`,
	}
	if len(fields) != len(wantArgs) {
		t.Fatalf("introspection fields = %+v", fields)
	}
	for _, field := range fields {
		record := field.(map[string]any)
		name := record["name"].(string)
		encoded, err := json.Marshal(record["args"])
		namespaceMust(t, err)
		if got, want := string(encoded), wantArgs[name]; got != want {
			t.Fatalf("details.%s args = %s; want %s", name, got, want)
		}
		if got := schema.Type("details").(*gql.Object).Fields()[name].Type.String(); got != "String!" {
			t.Fatalf("details.%s type = %s; want String!", name, got)
		}
	}

	got := viewJSON(t, namespaceExecute(f.ctx, schema, `query($empty:Int,$ten:Int!) {
		sample_view_reading(instance:"one") {
			amount(limit:-2147483648)
			details {
				label
				omitted:amount
				nullInput:amount(limit:$empty)
				zero:amount(limit:0)
				one:amount(limit:1)
				ten:amount(limit:$ten)
				other(limit:1)
			}
		}
	}`, map[string]any{"empty": nil, "ten": 10}))
	const want = `{"sample_view_reading":{"amount":"9:-2147483648","details":{"label":"embedded","nullInput":"4:2","omitted":"4:2","one":"4:1","other":"7:1","ten":"4:10","zero":"4:0"}}}`
	if got != want {
		t.Fatalf("view = %s; want %s", got, want)
	}

	reads := f.reads
	for _, tc := range []struct{ field, message string }{
		{`amount(limit:"1")`, `Expected type "Int"`},
		{`label(limit:1)`, `Unknown argument "limit"`},
	} {
		result := namespaceExecute(f.ctx, schema, `{ sample_view_reading(instance:"one") { details { `+tc.field+` } } }`, nil)
		if len(result.Errors) != 1 || !strings.Contains(result.Errors[0].Message, tc.message) || f.reads != reads {
			t.Fatalf("%s = %+v after %d reads; want validation error %q and %d reads", tc.field, result.Errors, f.reads, tc.message, reads)
		}
	}
	namespaceAssertCode(t, namespaceExecute(f.ctx, schema,
		`{ sample_view_reading(instance:"one") { amount(limit:2147483648) } }`, nil),
		"sample_view_reading", "invalid_value")
	if f.reads != reads {
		t.Fatalf("out-of-range argument read a member: %d reads, want %d", f.reads, reads)
	}
}

func TestNamespaceViewInputShapeConflict(t *testing.T) {
	f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one", "two"), func(f *viewFixture, bind map[string]viewBinding) {
		for instance, input := range map[string]string{"sample/one": "limit", "sample/two": "maximum"} {
			b := bind[instance]
			member := f.publish(t, b, "amount", "1")
			field := driver.ViewField{
				Name: "amount", Type: viewScalar("Int", false), Member: member,
				Inputs:  []driver.ViewInput{{Name: input, Type: driver.ViewInputInt32}},
				Project: func(retained []byte, _ driver.ViewInputs) ([]byte, error) { return retained, nil },
			}
			namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "reading", Records: []driver.ViewRecord{
				{Name: "reading", Fields: []driver.ViewField{field}},
			}}))
		}
	})
	namespaceAssertCode(t, namespaceExecute(f.ctx, f.schema(t), `{ sample_view_reading }`, nil), "sample_view_reading", "invalid_value")
}

// A view that declares a small part of the existing dhw type answers exactly
// as the existing resolver does for the same values, and carries the same
// field names, types and unit.
func TestNamespaceViewMatchesExistingTypedResolver(t *testing.T) {
	temperature, setpoint := 48.5, 52.0
	for _, tc := range []struct {
		name   string
		status *DhwStatus
		state  string
		config string
	}{
		{"values", &DhwStatus{State: DhwState{CurrentTempC: &temperature}, Config: DhwConfig{OperatingMode: "auto", TargetTempC: &setpoint}},
			`{"dhw_temperature":48.5}`, `{"dhw_operating_mode":"auto","dhw_temperature_setpoint":52}`},
		{"unset", &DhwStatus{}, `{"dhw_temperature":null}`, `{"dhw_operating_mode":null,"dhw_temperature_setpoint":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			builder := NewBuilder(nil, nil)
			provider := NewLiveSemanticProvider()
			provider.SetDHW(tc.status)
			builder.SetSemanticProvider(provider)
			old, err := NewQuerySchema(builder)
			namespaceMust(t, err)
			want := gql.Do(gql.Params{Schema: old, RequestString: `{ dhw { state { dhw_temperature } config { dhw_operating_mode dhw_temperature_setpoint } } }`})

			f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
				b := bind["sample/one"]
				state, config := f.publish(t, b, "state", tc.state), f.publish(t, b, "config", tc.config)
				namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "dhw_status", Records: []driver.ViewRecord{
					{Name: "dhw_status", Fields: []driver.ViewField{
						{Name: "state", Type: viewRecordOf("dhw_state", false, false), Member: state},
						{Name: "config", Type: viewRecordOf("dhw_config", false, false), Member: config},
					}},
					{Name: "dhw_state", Fields: []driver.ViewField{{Name: "dhw_temperature", Type: viewScalar("Float", true), Unit: "celsius", Member: state}}},
					{Name: "dhw_config", Fields: []driver.ViewField{
						{Name: "dhw_operating_mode", Type: viewScalar("String", true), Member: config},
						{Name: "dhw_temperature_setpoint", Type: viewScalar("Float", true), Unit: "celsius", Member: config},
					}},
				}}))
			})
			schema := f.schema(t)
			got := namespaceExecute(f.ctx, schema, `{ sample_view_dhw_status(instance:"one") { state { dhw_temperature } config { dhw_operating_mode dhw_temperature_setpoint } } }`, nil)
			oldJSON := strings.Replace(viewJSON(t, want), `"dhw"`, `"sample_view_dhw_status"`, 1)
			if newJSON := viewJSON(t, got); newJSON != oldJSON {
				t.Fatalf("view answer %s differs from the existing resolver %s", newJSON, oldJSON)
			}
			for _, field := range []struct{ typ, name string }{{"dhw_state", "dhw_temperature"}, {"dhw_config", "dhw_operating_mode"}, {"dhw_config", "dhw_temperature_setpoint"}} {
				oldField := old.Type(field.typ).(*gql.Object).Fields()[field.name]
				newField := schema.Type(field.typ).(*gql.Object).Fields()[field.name]
				if oldField.Type.String() != newField.Type.String() {
					t.Fatalf("%s.%s: type %s, existing %s", field.typ, field.name, newField.Type, oldField.Type)
				}
			}
			if got := schema.Type("dhw_state").(*gql.Object).Fields()["dhw_temperature"].Description; got != "unit: celsius" {
				t.Fatalf("declared unit not served: %q", got)
			}
			if f.reads == 0 {
				t.Fatal("view did not read its bound members")
			}
		})
	}
}

// Documented field names and offsets of the public B555 forms fixture: the
// availability bits, the positive counts and the positive slot. Raw values are
// decoded here from the synthetic reply bytes by those offsets, not by the
// engine.
func TestNamespaceViewServesEveryDocumentedFieldWithNoPriorType(t *testing.T) {
	const grade = "Hypothesis"
	availability := []byte{0x15, 0x00, 0x21, 0x43, 0x65, 0x87, 0xA9, 0xCB}
	counts := []byte{0x00, 1, 2, 3, 4, 5, 6, 7, 8}
	slot := []byte{0x00, 7, 30, 17, 0, 0x02, 0x01}
	bits := []string{"dhw", "circulation", "noise_reduction", "ventilation", "high_tariff"}
	days := []string{"status", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday", "count_24_hour"}
	slotFields := []string{"status", "start_hour", "start_minute", "end_hour", "end_minute"}

	cell := func(raw int, interpretation string) string {
		return fmt.Sprintf(`{"raw":%d,"interpretation":%q,"grade":%q}`, raw, interpretation, grade)
	}
	object := func(names []string, value func(i int) string) string {
		var parts []string
		for i, n := range names {
			parts = append(parts, fmt.Sprintf("%q:%s", n, value(i)))
		}
		return strings.Join(parts, ",")
	}
	var channels []string
	for n := 1; n <= 12; n++ {
		value := int(availability[2+(n-1)/2] >> (4 * ((n - 1) % 2)) & 0xF)
		channels = append(channels, fmt.Sprintf(`{"channel":%d,"value":%d}`, n, value))
	}
	availabilityJSON := "{" + object(bits, func(i int) string { return cell(int(availability[0]>>i&1), "bit") }) + `,"channels":[` + strings.Join(channels, ",") + "]}"
	countsJSON := "{" + object(days, func(i int) string { return cell(int(counts[i]), "u8") }) + "}"
	// setpoint_raw is u16 little endian; its unit is documented as unknown, so none is declared.
	slotJSON := "{" + object(slotFields, func(i int) string { return cell(int(slot[i]), "u8") }) + `,"setpoint_raw":` + cell(int(slot[5])|int(slot[6])<<8, "u16_le") + "}"

	f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
		b := bind["sample/one"]
		forms := map[string]driver.MemberKey{
			"availability":    f.publish(t, b, "availability", availabilityJSON),
			"positive_counts": f.publish(t, b, "positive_counts", countsJSON),
			"positive_slot":   f.publish(t, b, "positive_slot", slotJSON),
		}
		cellField := func(form, name string) driver.ViewField {
			return driver.ViewField{Name: name, Type: viewRecordOf("b555_field", false, false), Member: forms[form]}
		}
		record := func(form string, names ...string) driver.ViewRecord {
			r := driver.ViewRecord{Name: "b555_" + form}
			for _, n := range names {
				r.Fields = append(r.Fields, cellField(form, n))
			}
			return r
		}
		availabilityRecord := record("availability", bits...)
		availabilityRecord.Fields = append(availabilityRecord.Fields, driver.ViewField{Name: "channels", Type: viewRecordOf("b555_channel", true, false), Member: forms["availability"]})
		root := driver.ViewRecord{Name: "b555_forms"}
		for _, form := range []string{"availability", "positive_counts", "positive_slot"} {
			root.Fields = append(root.Fields, driver.ViewField{Name: form, Type: viewRecordOf("b555_"+form, false, false), Member: forms[form]})
		}
		namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "b555_forms", Records: []driver.ViewRecord{
			root, availabilityRecord, record("positive_counts", days...), record("positive_slot", append(slotFields, "setpoint_raw")...),
			{Name: "b555_field", Fields: []driver.ViewField{
				{Name: "raw", Type: viewScalar("Int", false), Member: forms["availability"]},
				{Name: "interpretation", Type: viewScalar("String", true), Member: forms["availability"]},
				{Name: "grade", Type: viewScalar("String", false), Member: forms["availability"]},
			}},
			{Name: "b555_channel", Fields: []driver.ViewField{
				{Name: "channel", Type: viewScalar("Int", false), Member: forms["availability"]},
				{Name: "value", Type: viewScalar("Int", false), Member: forms["availability"]},
			}},
		}}))
	})
	schema := f.schema(t)

	sub := func(names []string) string {
		var parts []string
		for _, n := range names {
			parts = append(parts, n+"{raw interpretation grade}")
		}
		return strings.Join(parts, " ")
	}
	query := fmt.Sprintf(`{ sample_view_b555_forms(instance:"one") {
 a:availability{ %s channels{channel value} }
 c:positive_counts{ %s }
 s:positive_slot{ %s setpoint_raw{raw interpretation grade} }
} }`, sub(bits), sub(days), sub(slotFields))
	var got map[string]map[string]any
	raw, err := json.Marshal(namespaceExecute(f.ctx, schema, query, nil).Data.(map[string]any)["sample_view_b555_forms"])
	namespaceMust(t, err)
	namespaceMust(t, json.Unmarshal(raw, &got))
	check := func(root string, names []string, wantRaw func(i int) int, wantInterp string) {
		for i, n := range names {
			cell, _ := got[root][n].(map[string]any)
			if cell == nil || cell["raw"] != float64(wantRaw(i)) || cell["interpretation"] != wantInterp || cell["grade"] != grade {
				t.Fatalf("%s.%s = %v; want raw %d, %s, %s", root, n, got[root][n], wantRaw(i), wantInterp, grade)
			}
		}
	}
	check("a", bits, func(i int) int { return int(availability[0] >> i & 1) }, "bit")
	check("c", days, func(i int) int { return int(counts[i]) }, "u8")
	check("s", slotFields, func(i int) int { return int(slot[i]) }, "u8")
	if cell := got["s"]["setpoint_raw"].(map[string]any); cell["raw"] != float64(0x0102) || cell["interpretation"] != "u16_le" {
		t.Fatalf("setpoint_raw = %v", cell)
	}
	served, _ := got["a"]["channels"].([]any)
	if len(served) != 12 {
		t.Fatalf("channels = %v", served)
	}
	for i, c := range served {
		cell := c.(map[string]any)
		want := int(availability[2+i/2] >> (4 * (i % 2)) & 0xF)
		if cell["channel"] != float64(i+1) || cell["value"] != float64(want) {
			t.Fatalf("channel %d = %v; want value %d", i+1, cell, want)
		}
	}
	if d := schema.Type("b555_positive_slot").(*gql.Object).Fields()["setpoint_raw"].Description; d != "" {
		t.Fatalf("unknown unit was declared: %q", d)
	}
}

// Each projected read must use the descriptor reference of its namespace,
// instance and root record, even when the fields have the same shape.
func TestNamespaceViewKeyVariesNamespaceInstanceAndRoot(t *testing.T) {
	declare := func(f *viewFixture, b viewBinding, root, value string) {
		member := f.publish(t, b, root+"_amount", value)
		namespaceMust(t, b.reg.View(driver.ViewSpec{Root: root, Records: []driver.ViewRecord{{Name: root, Fields: []driver.ViewField{
			{
				Name: "amount", Type: viewScalar("Int", false), Unit: "count", Member: member,
				Inputs: []driver.ViewInput{{Name: "offset", Type: driver.ViewInputInt32}},
				Project: func(retained []byte, inputs driver.ViewInputs) ([]byte, error) {
					var amount int32
					if err := json.Unmarshal(retained, &amount); err != nil {
						return nil, err
					}
					return json.Marshal(amount + inputs["offset"])
				},
			},
		}}}}))
	}
	f := newViewFixture(t, map[driver.NamespaceID][]driver.InstanceKey{"sample": {"one", "two"}, "aux": {"one"}}, func(f *viewFixture, bind map[string]viewBinding) {
		declare(f, bind["sample/one"], "reading", "1")
		declare(f, bind["sample/two"], "reading", "2")
		declare(f, bind["aux/one"], "reading", "3")
		declare(f, bind["sample/one"], "second", "4")
	})
	schema := f.schema(t)
	for _, tc := range []struct{ field, instance, want string }{
		{"sample_view_reading", "one", "11"},
		{"sample_view_reading", "two", "12"},
		{"aux_view_reading", "one", "13"},
		{"sample_view_second", "one", "14"},
	} {
		got := viewJSON(t, namespaceExecute(f.ctx, schema, fmt.Sprintf(`{ %s(instance:%q){ amount(offset:10) } }`, tc.field, tc.instance), nil))
		if want := fmt.Sprintf(`{%q:{"amount":%s}}`, tc.field, tc.want); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	namespaceAssertCode(t, namespaceExecute(f.ctx, schema, `{ aux_view_reading(instance:"two"){ amount } }`, nil), "aux_view_reading", "dangling_reference")
}

func TestNamespaceViewRejectsWhatItCannotServe(t *testing.T) {
	one := func(f *viewFixture, b viewBinding, name string, typ driver.ViewType, encoded string) {
		member := f.publish(t, b, "amount", encoded)
		namespaceMust(t, b.reg.View(driver.ViewSpec{Root: name, Records: []driver.ViewRecord{{Name: name, Fields: []driver.ViewField{{Name: "amount", Type: typ, Member: member}}}}}))
	}
	t.Run("a value that is not the declared type", func(t *testing.T) {
		f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
			one(f, bind["sample/one"], "reading", viewScalar("Int", false), `"text"`)
		})
		namespaceAssertCode(t, namespaceExecute(f.ctx, f.schema(t), `{ sample_view_reading(instance:"one"){ amount } }`, nil), "sample_view_reading", "invalid_value")
	})
	t.Run("a scalar the engine does not serve", func(t *testing.T) {
		f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
			one(f, bind["sample/one"], "reading", viewScalar("Decimal", false), `1`)
		})
		query, err := f.fields(t)
		namespaceMust(t, err)
		namespaceAssertCode(t, namespaceExecute(f.ctx, viewSchemaOf(t, query), `{ sample_view_reading }`, nil), "sample_view_reading", "invalid_value")
	})
	t.Run("one record name with two shapes", func(t *testing.T) {
		f := newViewFixture(t, map[driver.NamespaceID][]driver.InstanceKey{"sample": {"one"}, "aux": {"one"}}, func(f *viewFixture, bind map[string]viewBinding) {
			one(f, bind["sample/one"], "reading", viewScalar("Int", false), `1`)
			one(f, bind["aux/one"], "reading", viewScalar("String", false), `"1"`)
		})
		query, err := f.fields(t)
		namespaceMust(t, err)
		schema := viewSchemaOf(t, query)
		if got := viewJSON(t, namespaceExecute(f.ctx, schema, `{ aux_view_reading(instance:"one"){ amount } }`, nil)); got != `{"aux_view_reading":{"amount":"1"}}` {
			t.Fatalf("first declaration lost: %s", got)
		}
		namespaceAssertCode(t, namespaceExecute(f.ctx, schema, `{ sample_view_reading }`, nil), "sample_view_reading", "invalid_value")
	})
}

func viewSchemaOf(t *testing.T, query gql.Fields) gql.Schema {
	t.Helper()
	schema, err := gql.NewSchema(gql.SchemaConfig{Query: gql.NewObject(gql.ObjectConfig{Name: "query", Fields: query})})
	namespaceMust(t, err)
	return schema
}

// A record that names itself is served, and does not recurse without end.
func TestNamespaceViewServesRecursiveRecord(t *testing.T) {
	f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
		b := bind["sample/one"]
		member := f.publish(t, b, "node", `{"value":2,"child":null}`)
		value := f.publish(t, b, "value", `1`)
		namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "node", Records: []driver.ViewRecord{{Name: "node", Fields: []driver.ViewField{
			{Name: "value", Type: viewScalar("Int", false), Member: value},
			{Name: "child", Type: viewRecordOf("node", false, true), Member: member},
		}}}}))
	})
	got := viewJSON(t, namespaceExecute(f.ctx, f.schema(t), `{ sample_view_node(instance:"one"){ value child { value child { value } } } }`, nil))
	if want := `{"sample_view_node":{"child":{"child":null,"value":2},"value":1}}`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// A declaration SemReg accepts never removes the other fields of the engine.
func TestNamespaceViewConflictLeavesOtherFieldsServed(t *testing.T) {
	f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one", "two"), func(f *viewFixture, bind map[string]viewBinding) {
		for instance, extra := range map[string]bool{"sample/one": false, "sample/two": true} {
			b := bind[instance]
			member := f.publish(t, b, "amount", `1`)
			fields := []driver.ViewField{{Name: "amount", Type: viewScalar("Int", false), Member: member}}
			if extra {
				fields = append(fields, driver.ViewField{Name: "more", Type: viewScalar("Int", true), Member: member})
			}
			namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "reading", Records: []driver.ViewRecord{{Name: "reading", Fields: fields}}}))
		}
	})
	query, err := f.fields(t)
	namespaceMust(t, err)
	if query["tree_list"] == nil || query["sample_describe"] == nil && query["sample_read"] == nil && len(query) < 3 {
		t.Fatalf("other fields were lost: %d fields", len(query))
	}
	namespaceAssertCode(t, namespaceExecute(f.ctx, viewSchemaOf(t, query), `{ sample_view_reading }`, nil), "sample_view_reading", "invalid_value")
}

// Two distinct declarations never share a field name silently.
func TestNamespaceViewNameCollisionIsRefused(t *testing.T) {
	f := newViewFixture(t, map[driver.NamespaceID][]driver.InstanceKey{"a": {"one"}, "a_view_b": {"one"}}, func(f *viewFixture, bind map[string]viewBinding) {
		for key, root := range map[string]string{"a/one": "b_view_c", "a_view_b/one": "c"} {
			b := bind[key]
			member := f.publish(t, b, "amount", `1`)
			namespaceMust(t, b.reg.View(driver.ViewSpec{Root: root, Records: []driver.ViewRecord{{Name: root, Fields: []driver.ViewField{{Name: "amount", Type: viewScalar("Int", false), Member: member}}}}}))
		}
	})
	query, err := f.fields(t)
	namespaceMust(t, err)
	namespaceAssertCode(t, namespaceExecute(f.ctx, viewSchemaOf(t, query), `{ a_view_b_view_c }`, nil), "a_view_b_view_c", "invalid_value")
}

// A node that holds a view still lists its attribute entries.
func TestNamespaceViewBearingNodeStillListsItsMembers(t *testing.T) {
	var root string
	f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
		b := bind["sample/one"]
		member := f.publish(t, b, "amount", `1`)
		root = string(b.reg.Root().ID)
		namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "reading", Records: []driver.ViewRecord{{Name: "reading", Fields: []driver.ViewField{{Name: "amount", Type: viewScalar("Int", false), Member: member}}}}}))
	})
	result := namespaceExecute(f.ctx, f.schema(t), `query($node:String!){ tree_list(node:$node,page_size:100){ entries{ attribute{ descriptor{ local } } } } }`, map[string]any{"node": "/" + root})
	got := viewJSON(t, result)
	if want := `{"tree_list":{"entries":[{"attribute":{"descriptor":{"local":"amount"}}}]}}`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// A declaration SemReg accepts but the schema cannot hold (a record named like
// a type of the engine, or one with no fields) is answered by its own field and
// the schema still builds.
func TestNamespaceViewUnbuildableDeclarationLeavesSchemaBuildable(t *testing.T) {
	for name, record := range map[string]string{"engine_type": "method", "engine_attribute": "attribute", "empty": "blank"} {
		t.Run(name, func(t *testing.T) {
			f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
				b := bind["sample/one"]
				member := f.publish(t, b, "amount", `1`)
				fields := []driver.ViewField{{Name: "amount", Type: viewScalar("Int", false), Member: member}}
				if name == "empty" {
					fields = nil
				}
				namespaceMust(t, b.reg.View(driver.ViewSpec{Root: record, Records: []driver.ViewRecord{{Name: record, Fields: fields}}}))
			})
			query, err := f.fields(t)
			namespaceMust(t, err)
			if query["tree_list"] == nil {
				t.Fatal("other fields were lost")
			}
			namespaceAssertCode(t, namespaceExecute(f.ctx, viewSchemaOf(t, query), `{ sample_view_`+record+` }`, nil), "sample_view_"+record, "invalid_value")
		})
	}
}

// A record named like a type of the mutation fields, a served scalar or a root
// object is refused by its own field, and the query-plus-mutation schema builds.
func TestNamespaceViewRecordNamedLikeMutationOrBuiltInTypeKeepsSchemaBuildable(t *testing.T) {
	for _, record := range []string{"tree_method_result", "semantic_compound_step", "Float", "Query", "Mutation"} {
		t.Run(record, func(t *testing.T) {
			f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
				b := bind["sample/one"]
				member := f.publish(t, b, "amount", `1.5`)
				namespaceMust(t, b.reg.View(driver.ViewSpec{Root: record, Records: []driver.ViewRecord{{Name: record, Fields: []driver.ViewField{{Name: "amount", Type: viewScalar("Float", false), Member: member}}}}}))
			})
			query, mutation, err := f.fieldSets(t)
			namespaceMust(t, err)
			if len(mutation) == 0 {
				t.Fatal("no mutation fields to compose with")
			}
			schema, err := gql.NewSchema(gql.SchemaConfig{
				Query:    gql.NewObject(gql.ObjectConfig{Name: "query", Fields: query}),
				Mutation: gql.NewObject(gql.ObjectConfig{Name: "mutation", Fields: mutation}),
			})
			namespaceMust(t, err)
			namespaceAssertCode(t, namespaceExecute(f.ctx, schema, `{ sample_view_`+record+` }`, nil), "sample_view_"+record, "invalid_value")
		})
	}
}

// viewGauge declares one record whose fields cover both resolver paths (a
// member read directly and a member read through a projector with inputs), a
// nullable and a required declaration of each, and a valid sibling of each.
type viewGauge struct {
	reg     *tree.InstanceRegistry
	binding viewBinding
	reads   int
	// projections counts projector calls by field; an unavailable member never reaches it.
	projections map[string]int
}

var viewGaugeSubjects = []string{"direct_optional", "direct_required", "input_optional", "input_required"}

// declare registers the members and the view at the binding's generation. The
// subject members use subject, the siblings always hold valid data.
func (g *viewGauge) declare(t *testing.T, subject driver.ObservedReader, sibling string) {
	t.Helper()
	observe := func(local string, read driver.ObservedReader) driver.MemberKey {
		namespaceMust(t, g.reg.ObserveMember(g.reg.Root(), driver.MemberSpec{Local: driver.MemberID(local), Schema: "schema.view", Units: "unit.view", Mode: "retained", Scope: "diagnostics"},
			func(ctx context.Context) (driver.NativeObservation, error) {
				g.reads++
				return read(ctx)
			}))
		return g.binding.member(local)
	}
	valid := func(text string) driver.ObservedReader {
		return func(context.Context) (driver.NativeObservation, error) {
			return driver.NativeObservation{Encoded: []byte(strconv.Quote(text))}, nil
		}
	}
	g.projections = map[string]int{}
	project := func(field string) driver.ViewProjector {
		return func(retained []byte, _ driver.ViewInputs) ([]byte, error) {
			g.projections[field]++
			return retained, nil
		}
	}
	inputs := []driver.ViewInput{{Name: "limit", Type: driver.ViewInputInt32}}
	fields := []driver.ViewField{
		{Name: "direct_optional", Type: viewScalar("String", true), Member: observe("direct_optional", subject)},
		{Name: "direct_required", Type: viewScalar("String", false), Member: observe("direct_required", subject)},
		{Name: "direct_sibling", Type: viewScalar("String", true), Member: observe("direct_sibling", valid(sibling))},
		{Name: "input_optional", Type: viewScalar("String", true), Member: observe("input_optional", subject), Inputs: inputs, Project: project("input_optional")},
		{Name: "input_required", Type: viewScalar("String", false), Member: observe("input_required", subject), Inputs: inputs, Project: project("input_required")},
		{Name: "input_sibling", Type: viewScalar("String", true), Member: observe("input_sibling", valid(sibling)), Inputs: inputs, Project: project("input_sibling")},
	}
	root := driver.ViewRecord{Name: "gauge", Fields: fields}
	namespaceMust(t, g.reg.View(driver.ViewSpec{Root: root.Name, Records: []driver.ViewRecord{root}}))
}

func viewGaugeQuery(selection string) string {
	return `{ sample_view_gauge(instance:"one") { ` + selection + ` } }`
}

func viewGaugeFixture(t *testing.T, subject driver.ObservedReader, sibling string) (*viewFixture, *viewGauge) {
	t.Helper()
	g := &viewGauge{}
	f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
		b := bind["sample/one"]
		g.reg, g.binding = b.reg, b
		g.declare(t, subject, sibling)
	})
	return f, g
}

func viewFence(f *viewFixture, generation uint64) {
	f.runtime.Registry.Fence(tree.Fence{Instance: tree.InstanceRef{Driver: "owner_sample", Instance: "one"}, Generation: generation})
}

// viewAvailability checks one withdrawn or unobserved subject against both
// resolver paths, nullable and required, with a valid sibling beside it.
func viewAvailability(t *testing.T, f *viewFixture, g *viewGauge, schema gql.Schema, status, sibling string, secrets ...string) {
	t.Helper()
	for _, path := range []string{"direct", "input"} {
		optional, required, neighbour := path+"_optional", path+"_required", path+"_sibling"
		// A nullable member is null and does not disturb its sibling: a sibling
		// with valid data is served, one withdrawn with it is null.
		result := namespaceExecute(f.ctx, schema, viewGaugeQuery(optional+" "+neighbour), nil)
		got := viewJSON(t, result)
		served := "null"
		if sibling != "" {
			served = strconv.Quote(sibling)
		}
		if want := `{"sample_view_gauge":{"` + optional + `":null,"` + neighbour + `":` + served + `}}`; got != want {
			t.Fatalf("%s nullable = %s; want %s", path, got, want)
		}
		// A required member keeps GraphQL null propagation and reports why.
		result = namespaceExecute(f.ctx, schema, viewGaugeQuery(required), nil)
		data, _ := result.Data.(map[string]any)
		if len(result.Errors) != 1 || data["sample_view_gauge"] != nil {
			t.Fatalf("%s required = %+v; want a null root and one error", path, result)
		}
		issue := result.Errors[0]
		if issue.Extensions["code"] != "unavailable" ||
			!strings.Contains(issue.Message, required) || !strings.Contains(issue.Message, status) ||
			strings.Contains(issue.Message, "not JSON") || strings.Contains(issue.Message, "invalid_value") {
			t.Fatalf("%s required error = %q (%v); want an availability error naming %s and %s", path, issue.Message, issue.Extensions, required, status)
		}
		// Asked beside a sibling, the required member still yields one error
		// and the sibling is lost to propagation.
		result = namespaceExecute(f.ctx, schema, viewGaugeQuery(required+" "+neighbour), nil)
		if len(result.Errors) != 1 {
			t.Fatalf("%s required with sibling errors = %+v", path, result.Errors)
		}
	}
	if g.projections["input_optional"] != 0 || g.projections["input_required"] != 0 {
		t.Fatalf("a projector ran for an unavailable member: %v", g.projections)
	}
	for _, query := range []string{viewGaugeQuery(strings.Join(viewGaugeSubjects, " ")), viewGaugeQuery("direct_optional input_optional")} {
		out, _ := json.Marshal(namespaceExecute(f.ctx, schema, query, nil))
		for _, secret := range secrets {
			if strings.Contains(string(out), secret) {
				t.Fatalf("%s served %q", query, secret)
			}
		}
	}
}

func TestNamespaceViewUnavailableMembersAreNotMalformedJSON(t *testing.T) {
	stale := driver.NativeObservation{Encoded: []byte(`"stale-value"`), Freshness: semreg.FreshnessStale}
	absent := driver.NativeObservation{Absent: true}
	for _, tc := range []struct {
		name, status string
		observation  driver.NativeObservation
	}{
		{"absent", "absent", absent},
		{"stale", "stale", stale},
		{"expired", "stale", driver.NativeObservation{Encoded: []byte(`"expired-value"`), Freshness: semreg.FreshnessExpired}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, g := viewGaugeFixture(t, func(context.Context) (driver.NativeObservation, error) { return tc.observation, nil }, "sibling")
			viewAvailability(t, f, g, f.schema(t), tc.status, "sibling", "stale-value", "expired-value")
		})
	}
}

func TestNamespaceViewWithdrawnInstanceIsUnavailableNotMalformedJSON(t *testing.T) {
	f, g := viewGaugeFixture(t, func(context.Context) (driver.NativeObservation, error) {
		return driver.NativeObservation{Encoded: []byte(`"withdrawn-value"`)}, nil
	}, "sibling")
	schema := f.schema(t)
	served := viewJSON(t, namespaceExecute(f.ctx, schema, viewGaugeQuery("direct_optional direct_required input_optional input_required direct_sibling input_sibling"), nil))
	const want = `{"sample_view_gauge":{"direct_optional":"withdrawn-value","direct_required":"withdrawn-value","direct_sibling":"sibling","input_optional":"withdrawn-value","input_required":"withdrawn-value","input_sibling":"sibling"}}`
	if served != want {
		t.Fatalf("before withdrawal = %s; want %s", served, want)
	}

	clear(g.projections)
	viewFence(f, 1)
	reads := g.reads
	viewAvailability(t, f, g, schema, "unavailable", "", "withdrawn-value")
	if g.reads != reads {
		t.Fatalf("a withdrawn member was read %d more times", g.reads-reads)
	}

	// The tree still describes the view after the withdrawal; a request on a new
	// cut sees the same description and the same unavailable members.
	viewAvailability(t, f, g, f.schema(t), "unavailable", "", "withdrawn-value")

	// After re-registration a new request serves the new registration, and the
	// request built before it still serves nothing from the withdrawn one.
	reg, err := f.runtime.Registry.Bind("sample", "one", 2)
	namespaceMust(t, err)
	g.reg, g.binding = reg, viewBinding{"sample", "one", reg}
	g.declare(t, func(context.Context) (driver.NativeObservation, error) {
		return driver.NativeObservation{Encoded: []byte(`"fresh-value"`)}, nil
	}, "sibling")
	got := viewJSON(t, namespaceExecute(f.ctx, f.schema(t), viewGaugeQuery("direct_optional direct_required input_optional input_required direct_sibling input_sibling"), nil))
	if want := strings.ReplaceAll(want, "withdrawn-value", "fresh-value"); got != want {
		t.Fatalf("after re-registration = %s; want %s", got, want)
	}
	clear(g.projections)
	viewAvailability(t, f, g, schema, "unavailable", "", "withdrawn-value", "fresh-value")
}

func TestNamespaceViewMalformedCurrentValueStaysAnError(t *testing.T) {
	f, g := viewGaugeFixture(t, func(context.Context) (driver.NativeObservation, error) {
		return driver.NativeObservation{Encoded: []byte(`{"broken"`)}, nil
	}, "sibling")
	schema := f.schema(t)
	for _, path := range []string{"direct", "input"} {
		// A nullable member with a malformed current value is still an error,
		// and its valid sibling is still served.
		result := namespaceExecute(f.ctx, schema, viewGaugeQuery(path+"_optional "+path+"_sibling"), nil)
		data, _ := result.Data.(map[string]any)["sample_view_gauge"].(map[string]any)
		if len(result.Errors) != 1 || result.Errors[0].Extensions["code"] != "invalid_value" ||
			!strings.Contains(result.Errors[0].Message, "view member is not JSON for "+path+"_optional") ||
			data[path+"_optional"] != nil || data[path+"_sibling"] != "sibling" {
			t.Fatalf("%s nullable malformed = %+v", path, result)
		}
		result = namespaceExecute(f.ctx, schema, viewGaugeQuery(path+"_required"), nil)
		namespaceAssertCode(t, result, "sample_view_gauge", "invalid_value")
		if !strings.Contains(result.Errors[0].Message, "view member is not JSON for "+path+"_required") {
			t.Fatalf("%s required malformed message = %q", path, result.Errors[0].Message)
		}
	}
	if g.projections["input_optional"] == 0 || g.projections["input_required"] == 0 {
		t.Fatalf("a malformed current value did not reach its projector: %v", g.projections)
	}
}

func TestNamespaceViewNullCurrentValueKeepsNullability(t *testing.T) {
	f, _ := viewGaugeFixture(t, func(context.Context) (driver.NativeObservation, error) {
		return driver.NativeObservation{Encoded: []byte(`null`)}, nil
	}, "sibling")
	schema := f.schema(t)
	for _, path := range []string{"direct", "input"} {
		if got, want := viewJSON(t, namespaceExecute(f.ctx, schema, viewGaugeQuery(path+"_optional "+path+"_sibling"), nil)),
			`{"sample_view_gauge":{"`+path+`_optional":null,"`+path+`_sibling":"sibling"}}`; got != want {
			t.Fatalf("%s nullable = %s; want %s", path, got, want)
		}
		result := namespaceExecute(f.ctx, schema, viewGaugeQuery(path+"_required"), nil)
		namespaceAssertCode(t, result, "sample_view_gauge", "invalid_value")
		if !strings.Contains(result.Errors[0].Message, "view field is null: "+path+"_required") {
			t.Fatalf("%s required null message = %q", path, result.Errors[0].Message)
		}
	}
}

func TestNamespaceViewUnavailableMemberStillChecksArguments(t *testing.T) {
	f, g := viewGaugeFixture(t, func(context.Context) (driver.NativeObservation, error) {
		return driver.NativeObservation{Absent: true}, nil
	}, "sibling")
	schema := f.schema(t)
	namespaceAssertCode(t, namespaceExecute(f.ctx, schema, viewGaugeQuery("input_required(limit:2147483648)"), nil), "sample_view_gauge", "invalid_value")
	result := namespaceExecute(f.ctx, schema, viewGaugeQuery(`input_optional(limit:"1")`), nil)
	if len(result.Errors) != 1 || !strings.Contains(result.Errors[0].Message, `Expected type "Int"`) {
		t.Fatalf("argument type check = %+v", result.Errors)
	}
	if g.projections["input_optional"] != 0 || g.projections["input_required"] != 0 {
		t.Fatalf("a projector ran for an unavailable member: %v", g.projections)
	}
}

func TestNamespaceViewMemberStatusEnvelope(t *testing.T) {
	nullable := tree.ViewField{Name: "reading", Type: viewScalar("String", true)}
	required := tree.ViewField{Name: "reading", Type: viewScalar("String", false)}
	for _, tc := range []struct {
		status   tree.Status
		sampled  bool
		instance *tree.InstanceState
	}{
		{tree.StatusCurrent, true, nil}, {tree.StatusLiveOnly, true, nil}, {tree.StatusChanged, true, nil},
		{tree.StatusAbsent, false, nil}, {tree.StatusStale, false, nil},
		{tree.StatusUnavailable, false, &tree.InstanceState{Name: "stopped", Generation: 1}},
		{tree.Status("future_status"), false, nil}, {"", false, nil},
	} {
		value := tree.Value{Status: tc.status, Encoded: []byte(`"x"`), Instance: tc.instance}
		got, err := namespaceViewSource{}.member(nullable, value)
		if err != nil || (tc.sampled && got != "x") || (!tc.sampled && got != nil) {
			t.Fatalf("%q nullable = %v, %v", tc.status, got, err)
		}
		got, err = namespaceViewSource{}.member(required, value)
		if tc.sampled {
			if err != nil || got != "x" {
				t.Fatalf("%q required = %v, %v", tc.status, got, err)
			}
			continue
		}
		var coded namespaceError
		if !errors.As(err, &coded) || coded.code != "unavailable" || got != nil ||
			!strings.Contains(err.Error(), "reading") || !strings.Contains(err.Error(), string(tc.status)) {
			t.Fatalf("%q required = %v, %v; want an availability error", tc.status, got, err)
		}
		if tc.instance != nil && !strings.Contains(err.Error(), "instance stopped") {
			t.Fatalf("%q required error %q omits the instance state", tc.status, err)
		}
	}
}

// steppedBusSource answers the typed providers and the view members from the
// same two counters. One counter advances right after the access numbered
// after, so a request can meet a new observation between any two reads.
type steppedBusSource struct {
	bus, identification int
	accesses, after     int
	advance             *int
	// always makes every access meet a new observation of both counters.
	always bool
	// transport marks the status block of the typed providers.
	transport string
}

func (s *steppedBusSource) take(counter *int) int {
	value := *counter
	s.accesses++
	if s.accesses == s.after {
		*s.advance++
	}
	if s.always {
		s.bus++
		s.identification++
	}
	return value
}

func (s *steppedBusSource) Snapshot() BusObservabilitySnapshot {
	count := s.take(&s.bus)
	return BusObservabilitySnapshot{
		Summary:  &BusSummary{Status: &BusObservabilityStatus{TransportClass: s.transport}, Messages: BusBoundedListSummary{Count: count}},
		Messages: make([]BusMessage, count),
	}
}

func (s *steppedBusSource) IdentificationEvidence() IdentificationEvidenceSnapshot {
	return IdentificationEvidenceSnapshot{Exchanges: make([]IdentificationEvidenceExchange, s.take(&s.identification))}
}

// busViewCutReads is the number of members that busViewHandler declares. The
// tree reads each of them once from the source when a request captures its cut.
const busViewCutReads = 2 * 4

// busViewHandler serves the typed bus roots and a view with native and
// projected members of the same source for the instances "one" and "two". The
// second instance adds 10 to every value and the nested record adds 100, so an
// answer names the instance and record that it came from.
func busViewHandler(t *testing.T, source *steppedBusSource) func(query string, variables map[string]any) map[string]any {
	t.Helper()
	serve := busViewResponse(t, source)
	return func(query string, variables map[string]any) map[string]any {
		t.Helper()
		response := serve(query, variables)
		var result struct {
			Data   map[string]any
			Errors []any
		}
		if err := json.Unmarshal(response, &result); err != nil || len(result.Errors) != 0 {
			t.Fatalf("GraphQL response %s: %v", response, err)
		}
		return result.Data
	}
}

// busViewResponse serves the view of busViewHandler with the response body.
func busViewResponse(t *testing.T, source *steppedBusSource) func(query string, variables map[string]any) []byte {
	t.Helper()
	f := newViewFixture(t, viewFixtureOnlyNamespace("ebusreg", "one", "two"), func(f *viewFixture, bind map[string]viewBinding) {
		for _, b := range bind {
			base := 0
			if b.instance == "two" {
				base = 10
			}
			member := func(local string, counter *int, add int) driver.MemberKey {
				namespaceMust(t, b.reg.ReadMember(b.reg.Root(), driver.MemberSpec{Local: driver.MemberID(local), Schema: "schema.view", Units: "unit.view", Mode: "retained", Scope: "diagnostics"}, func(context.Context) ([]byte, error) {
					return json.Marshal(source.take(counter) + base + add)
				}))
				return b.member(local)
			}
			messages := func(local string, add int) driver.ViewField {
				return driver.ViewField{
					Name: "bus_messages", Type: viewScalar("String", false), Member: member(local, &source.bus, add),
					Inputs: []driver.ViewInput{{Name: "limit", Type: driver.ViewInputInt32}, {Name: "skip", Type: driver.ViewInputInt32}},
					Project: func(retained []byte, inputs driver.ViewInputs) ([]byte, error) {
						return json.Marshal(fmt.Sprintf("%s:%d", retained, inputs["limit"]+1000*inputs["skip"]))
					},
				}
			}
			namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "ebusreg_query", Records: []driver.ViewRecord{
				{Name: "ebusreg_query", Fields: []driver.ViewField{
					{Name: "bus_summary", Type: viewScalar("Int", false), Member: member("summary", &source.bus, 0)},
					messages("messages", 0),
					{Name: "bus_identification_evidence", Type: viewScalar("Int", false), Member: member("identification", &source.identification, 0)},
					{Name: "nested", Type: viewRecordOf("nested_bus", false, false), Member: f.publish(t, b, "nested", `{}`)},
				}},
				{Name: "nested_bus", Fields: []driver.ViewField{messages("nested_messages", 100)}},
			}}))
		}
	})
	return serveBusView(t, f, source)
}

// serveBusView answers requests from the fixture's view and the typed roots of
// source with the response body.
func serveBusView(t *testing.T, f *viewFixture, source *steppedBusSource) func(query string, variables map[string]any) []byte {
	t.Helper()
	builder := NewBuilder(nil, nil)
	builder.SetBusObservabilityProvider(source)
	builder.SetIdentificationEvidenceProvider(source)
	handler, err := NewInvokeHandler(builder, nil, nil)
	namespaceMust(t, err)
	return func(query string, variables map[string]any) []byte {
		body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
		if err != nil {
			return []byte(err.Error())
		}
		request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body)).WithContext(WithSemanticGraph(f.ctx, f.runtime))
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response.Body.Bytes()
	}
}

func TestBusViewRequestAnswersTypedAndNamespacedFieldsFromOneObservation(t *testing.T) {
	const typed = `
		bus_summary { messages { count } }
		bus_messages { count }
		bus_identification_evidence { count }`
	for name, query := range map[string]string{
		"typed first": `query($two:Int,$instance:String!) {` + typed + `
			ebusreg_view_ebusreg_query(instance:$instance) {
				bus_summary one:bus_messages(limit:1) two:bus_messages(limit:$two) bus_identification_evidence
			} }`,
		"view first": `query($two:Int,$instance:String!) {
			ebusreg_view_ebusreg_query(instance:$instance) {
				... on ebusreg_query { bus_summary one:bus_messages(limit:1) }
				...rest
			}` + typed + ` }
			fragment rest on ebusreg_query { two:bus_messages(limit:$two) bus_identification_evidence }`,
	} {
		for _, instance := range []string{"one", "two"} {
			for _, changed := range []string{"none", "bus", "identification"} {
				t.Run(name+"/"+instance+"/"+changed, func(t *testing.T) {
					check := func(data map[string]any, bus, identification int) {
						t.Helper()
						base := map[string]int{"two": 10}[instance]
						got, err := json.Marshal(data)
						namespaceMust(t, err)
						want := fmt.Sprintf(`{"bus_identification_evidence":{"count":%[2]d},"bus_messages":{"count":%[1]d},"bus_summary":{"messages":{"count":%[1]d}},`+
							`"ebusreg_view_ebusreg_query":{"bus_identification_evidence":%[4]d,"bus_summary":%[3]d,"one":"%[3]d:1","two":"%[3]d:2"}}`, bus, identification, bus+base, identification+base)
						if string(got) != want {
							t.Fatalf("mixed request = %s; want %s", got, want)
						}
					}
					source := &steppedBusSource{bus: 3, identification: 5}
					request := busViewHandler(t, source)
					ask := func() map[string]any { return request(query, map[string]any{"two": 2, "instance": instance}) }
					check(ask(), 3, 5)
					steady := source.accesses
					if changed == "none" {
						// One read of both providers opens and one closes the
						// observation; each selected member and limit is read
						// once between them.
						if want := busViewCutReads + 2*2 + 4; steady != want {
							t.Fatalf("steady request made %d provider and member reads, want %d", steady, want)
						}
						return
					}
					for after := 1; after <= steady; after++ {
						source.accesses, source.after, source.bus, source.identification = 0, after, 3, 5
						source.advance = map[string]*int{"bus": &source.bus, "identification": &source.identification}[changed]
						bus, identification := 3, 5
						data := ask()
						// An event after the closing read of its provider belongs
						// to the next request.
						closing := map[string]int{"bus": steady - 1, "identification": steady}[changed]
						if after < closing {
							bus, identification = source.bus, source.identification
						}
						check(data, bus, identification)
						source.after = 0
						check(ask(), source.bus, source.identification)
						if source.bus+source.identification != 3+5+1 {
							t.Fatalf("event after access %d did not occur once", after)
						}
					}
				})
			}
		}
	}
}

// A request that selects no bus member of the view reads each provider once at
// most.
func TestBusViewRequestReadsOnlyWhatItSelects(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		reads       int
	}{
		{"typed", `{ bus_summary { messages { count } } bus_messages { count } }`, 2},
		{"typed beside another view field", `{ bus_messages { count } ebusreg_view_ebusreg_query(instance:"one") { __typename } }`, 2},
		{"introspection", `{ __typename }`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &steppedBusSource{bus: 3, identification: 5}
			busViewHandler(t, source)(tc.query, nil)
			if got := source.accesses - busViewCutReads; got != tc.reads {
				t.Fatalf("request made %d reads after its cut, want %d", got, tc.reads)
			}
		})
	}
}

// One request can select several instances, records, members and inputs. Each
// answer must be the one that belongs to its selection.
func TestBusViewRequestKeepsInstancesRecordsFieldsAndArgumentsApart(t *testing.T) {
	request := busViewHandler(t, &steppedBusSource{bus: 3, identification: 5})
	const members = `{ bus_summary one:bus_messages(limit:1) two:bus_messages(limit:2) skip:bus_messages(skip:1) bus_identification_evidence nested { bus_messages(limit:1) } }`
	got, err := json.Marshal(request(`{
		bus_messages { count }
		first:ebusreg_view_ebusreg_query(instance:"one") `+members+`
		second:ebusreg_view_ebusreg_query(instance:"two") `+members+`
	}`, nil))
	namespaceMust(t, err)
	const want = `{"bus_messages":{"count":3},` +
		`"first":{"bus_identification_evidence":5,"bus_summary":3,"nested":{"bus_messages":"103:1"},"one":"3:1","skip":"3:1000","two":"3:2"},` +
		`"second":{"bus_identification_evidence":15,"bus_summary":13,"nested":{"bus_messages":"113:1"},"one":"13:1","skip":"13:1000","two":"13:2"}}`
	if string(got) != want {
		t.Fatalf("combined request = %s; want %s", got, want)
	}
}

// Every read of the source meets a new observation, so no two reads agree. The
// request must still end after a fixed number of reads, with the typed roots
// and the view members describing one observation.
func TestBusViewRequestFinishesWhileTheBusNeverPauses(t *testing.T) {
	source := &steppedBusSource{bus: 3, identification: 5, always: true}
	f := newViewFixture(t, viewFixtureOnlyNamespace("ebusreg", "one"), func(_ *viewFixture, bind map[string]viewBinding) {
		b := bind["ebusreg/one"]
		member := func(local string, read func() any) driver.MemberKey {
			namespaceMust(t, b.reg.ReadMember(b.reg.Root(), driver.MemberSpec{Local: driver.MemberID(local), Schema: "schema.view", Units: "unit.view", Mode: "retained", Scope: "diagnostics"}, func(context.Context) ([]byte, error) {
				return json.Marshal(read())
			}))
			return b.member(local)
		}
		type list struct {
			Count int                 `json:"count"`
			Items []map[string]string `json:"items"`
		}
		listOf := func(count int) list {
			items := make([]map[string]string, count)
			for i := range items {
				items[i] = map[string]string{"family": ""}
			}
			return list{count, items}
		}
		project := func(retained []byte, inputs driver.ViewInputs) ([]byte, error) {
			var held list
			if err := json.Unmarshal(retained, &held); err != nil {
				return nil, err
			}
			if limit, ok := inputs["limit"]; ok {
				held.Items = held.Items[:limit]
			}
			return json.Marshal(held)
		}
		limit := []driver.ViewInput{{Name: "limit", Type: driver.ViewInputInt32}}
		summary := member("summary", func() any {
			return map[string]any{"messages": listOf(source.take(&source.bus))}
		})
		// The fields of an embedded record are taken from the record, not from
		// the member they name.
		count := driver.ViewField{Name: "count", Type: viewScalar("Int", false), Member: summary}
		namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "ebusreg_query", Records: []driver.ViewRecord{
			{Name: "ebusreg_query", Fields: []driver.ViewField{
				{Name: "bus_summary", Type: viewRecordOf("view_summary", false, true), Member: summary},
				{Name: "bus_messages", Type: viewRecordOf("view_list", false, true), Inputs: limit, Project: project, Member: member("messages", func() any {
					return listOf(source.take(&source.bus))
				})},
				{Name: "bus_identification_evidence", Type: viewRecordOf("view_count", false, false), Member: member("identification", func() any {
					return listOf(source.take(&source.identification))
				})},
			}},
			{Name: "view_summary", Fields: []driver.ViewField{{Name: "messages", Type: viewRecordOf("view_count", false, false), Member: summary}}},
			{Name: "view_count", Fields: []driver.ViewField{count}},
			{Name: "view_list", Fields: []driver.ViewField{count, {Name: "items", Type: viewRecordOf("view_item", true, false), Member: summary}}},
			{Name: "view_item", Fields: []driver.ViewField{{Name: "family", Type: viewScalar("String", false), Member: summary}}},
		}}))
	})
	serve := serveBusView(t, f, source)
	const members = `bus_summary { messages { count } } all:bus_messages { count items { family } }
		one:bus_messages(limit:1) { count items { family } } bus_identification_evidence { count }`
	const view = `view:ebusreg_view_ebusreg_query(instance:"one") { ` + members + ` }`
	// Three reads of both providers enclose two reads of the four selected
	// members; the capture of the tree reads three members before them.
	const reads = 3 + 3*2 + 2*4
	for name, query := range map[string]string{"typed first": members + " " + view, "view first": view + " " + members} {
		t.Run(name, func(t *testing.T) {
			source.accesses = 0
			body := serve("{ "+query+" }", nil)
			var result struct {
				Data   map[string]json.RawMessage
				Errors []any
			}
			if err := json.Unmarshal(body, &result); err != nil || len(result.Errors) != 0 {
				t.Fatalf("GraphQL response %s: %v", body, err)
			}
			if source.accesses != reads {
				t.Fatalf("request made %d reads, want %d", source.accesses, reads)
			}
			var owned map[string]any
			namespaceMust(t, json.Unmarshal(result.Data["view"], &owned))
			if len(owned) != 4 {
				t.Fatalf("view answered %v", owned)
			}
			for field, value := range owned {
				var typed any
				namespaceMust(t, json.Unmarshal(result.Data[field], &typed))
				if !reflect.DeepEqual(typed, value) {
					t.Fatalf("%s differs inside one request: typed %v, view %v", field, typed, value)
				}
			}
			all := owned["all"].(map[string]any)
			if all["count"] != float64(len(all["items"].([]any))) || len(owned["one"].(map[string]any)["items"].([]any)) != 1 ||
				!reflect.DeepEqual(owned["bus_summary"], map[string]any{"messages": map[string]any{"count": all["count"]}}) {
				t.Fatalf("view members disagree: %v", owned)
			}
		})
	}

	// Beside a second instance the typed roots name neither, so the members are
	// refused instead of answered from another observation.
	t.Run("two instances", func(t *testing.T) {
		source := &steppedBusSource{bus: 3, identification: 5}
		serve := busViewResponse(t, source)
		source.accesses, source.always = 0, true
		body := serve(`{ bus_messages { count } ebusreg_view_ebusreg_query(instance:"one") { bus_summary } }`, nil)
		if !bytes.Contains(body, []byte(`"unavailable"`)) || source.accesses != busViewCutReads+3*2+2 {
			t.Fatalf("unsettled request made %d reads: %s", source.accesses, body)
		}
	})
}

// The host completes the status block with state that the instance does not
// have. The view must answer the host's block for every bus list, whether the
// bus pauses or not and whether a typed root is selected or not.
func TestBusViewRequestAnswersStatusFromOneSource(t *testing.T) {
	for _, always := range []bool{false, true} {
		source := &steppedBusSource{bus: 3, identification: 5, always: always, transport: "host"}
		f := newViewFixture(t, viewFixtureOnlyNamespace("ebusreg", "one"), func(_ *viewFixture, bind map[string]viewBinding) {
			b := bind["ebusreg/one"]
			namespaceMust(t, b.reg.ReadMember(b.reg.Root(), driver.MemberSpec{Local: "list", Schema: "schema.view", Units: "unit.view", Mode: "retained", Scope: "diagnostics"}, func(context.Context) ([]byte, error) {
				return json.Marshal(map[string]any{"count": source.take(&source.bus), "status": map[string]any{"transport_class": "instance"}})
			}))
			list := b.member("list")
			roots := []driver.ViewField{}
			for _, name := range []string{"bus_summary", "bus_messages", "bus_periodicity"} {
				roots = append(roots, driver.ViewField{Name: name, Type: viewRecordOf("view_list", false, true), Member: list})
			}
			namespaceMust(t, b.reg.View(driver.ViewSpec{Root: "ebusreg_query", Records: []driver.ViewRecord{
				{Name: "ebusreg_query", Fields: roots},
				{Name: "view_list", Fields: []driver.ViewField{{Name: "status", Type: viewRecordOf("view_status", false, true), Member: list}}},
				{Name: "view_status", Fields: []driver.ViewField{{Name: "transport_class", Type: viewScalar("String", false), Member: list}}},
			}}))
		})
		serve := serveBusView(t, f, source)
		const members = `bus_summary { status { transport_class } } bus_messages { status { transport_class } } bus_periodicity { status { transport_class } }`
		const view = `view:ebusreg_view_ebusreg_query(instance:"one") { ` + members + ` }`
		for name, query := range map[string]string{"view only": view, "typed first": members + " " + view, "view first": view + " " + members} {
			t.Run(fmt.Sprintf("%s/never pauses=%t", name, always), func(t *testing.T) {
				var result struct {
					Data   map[string]any
					Errors []any
				}
				body := serve("{ "+query+" }", nil)
				if err := json.Unmarshal(body, &result); err != nil || len(result.Errors) != 0 {
					t.Fatalf("GraphQL response %s: %v", body, err)
				}
				owned := result.Data["view"].(map[string]any)
				if len(owned) != 3 {
					t.Fatalf("view answered %v", owned)
				}
				want := map[string]any{"status": map[string]any{"transport_class": "host"}}
				for field, value := range owned {
					if !reflect.DeepEqual(value, want) {
						t.Fatalf("view %s = %v, want the host status", field, value)
					}
					if typed, selected := result.Data[field]; selected && !reflect.DeepEqual(typed, value) {
						t.Fatalf("%s differs inside one request: typed %v, view %v", field, typed, value)
					}
				}
			})
		}
	}
}

// Each fragment spreads the next one twice, so following every spread takes
// time that doubles per fragment.
func TestBusViewRequestWalksRepeatedFragmentsOnce(t *testing.T) {
	const depth = 60
	chain := func(prefix, typ, leaf string) string {
		var out strings.Builder
		for i := range depth {
			fmt.Fprintf(&out, " fragment %[1]s%[2]d on %[3]s { ...%[1]s%[4]d ...%[1]s%[4]d }", prefix, i, typ, i+1)
		}
		fmt.Fprintf(&out, " fragment %s%d on %s { %s }", prefix, depth, typ, leaf)
		return out.String()
	}
	source := &steppedBusSource{bus: 3, identification: 5}
	serve := busViewResponse(t, source)
	query := `{ ...r0 first:ebusreg_view_ebusreg_query(instance:"one") { ...m0 } second:ebusreg_view_ebusreg_query(instance:"two") { ...m0 } }` +
		chain("r", "query", "bus_messages { count }") + chain("m", "ebusreg_query", "bus_summary")
	answered := make(chan []byte, 1)
	go func() { answered <- serve(query, nil) }()
	select {
	case body := <-answered:
		var result struct{ Data json.RawMessage }
		var data bytes.Buffer
		if err := json.Unmarshal(body, &result); err != nil {
			t.Fatalf("GraphQL response %s: %v", body, err)
		}
		namespaceMust(t, json.Compact(&data, result.Data))
		if want := `{"bus_messages":{"count":3},"first":{"bus_summary":3},"second":{"bus_summary":13}}`; data.String() != want {
			t.Fatalf("nested fragments answered %s, want %s", body, want)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("a small query with repeated fragment spreads did not finish")
	}
}
