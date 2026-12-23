package graphql

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"sync"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

var namespaceViewName = regexp.MustCompile(`^[_A-Za-z][_0-9A-Za-z]*$`)

// namespaceViewSource keeps the view binding when traversing embedded records.
type namespaceViewSource struct {
	cut      *tree.TreeCut
	ref      tree.Ref
	record   tree.ViewRecord
	embedded map[string]any
	// retained holds the member values this request captured, if any. Only the
	// root record of a view carries it.
	retained map[string]namespaceViewValue
	// sole reports that no other instance declares this view root.
	sole bool
}

type namespaceViewValue struct {
	value tree.Value
	err   error
}

type namespaceViewTypes struct {
	objects map[string]*gql.Object
	all     map[string]tree.ViewRecord
	// reserved holds the type names the other fields of the engine already use.
	reserved map[string]bool
}

func namespaceViewReserve(fieldSets ...gql.Fields) map[string]bool {
	seen := map[string]bool{}
	for _, name := range []string{"String", "Int", "Float", "Boolean", "ID", "Query", "Mutation", "Subscription", "query", "mutation", "subscription"} {
		seen[name] = true
	}
	var walk func(t gql.Type)
	walk = func(t gql.Type) {
		switch v := t.(type) {
		case *gql.List:
			walk(v.OfType)
		case *gql.NonNull:
			walk(v.OfType)
		case *gql.Object:
			if seen[v.Name()] {
				return
			}
			seen[v.Name()] = true
			for _, f := range v.Fields() {
				walk(f.Type)
				for _, a := range f.Args {
					walk(a.Type)
				}
			}
		case *gql.InputObject:
			if seen[v.Name()] {
				return
			}
			seen[v.Name()] = true
			for _, f := range v.Fields() {
				walk(f.Type)
			}
		case *gql.Scalar:
			seen[v.Name()] = true
		case *gql.Enum:
			seen[v.Name()] = true
		case *gql.Interface:
			seen[v.Name()] = true
		case *gql.Union:
			seen[v.Name()] = true
		}
	}
	for _, query := range fieldSets {
		for _, f := range query {
			walk(f.Type)
			for _, a := range f.Args {
				walk(a.Type)
			}
		}
	}
	return seen
}

// namespaceViewFields adds one query field per declared view root, named
// <namespace>_view_<root>, taking the instance that declared the view. The
// record, field, type, nesting and unit of each GraphQL type are those the
// driver declared; the engine holds no knowledge of any driver. A declaration
// that cannot be served (a name that is not a GraphQL name, a shape that
// conflicts with another declaration, a scalar the engine does not serve, or a
// field name that two declarations share) is answered by its own field with the
// stable error, and never disturbs the other fields of the engine.
func namespaceViewFields(query, mutation gql.Fields, cut *tree.TreeCut, views []tree.Descriptor) error {
	type group struct {
		namespace driver.NamespaceID
		root      string
		instances map[driver.InstanceKey]tree.Descriptor
		problem   string
	}
	groups := map[string]*group{}
	for _, d := range views {
		if d.View == nil {
			return namespaceInvalid("view descriptor has no declaration")
		}
		name := string(d.Namespace) + "_view_" + d.View.Root
		g := groups[name]
		if g == nil {
			g = &group{namespace: d.Namespace, root: d.View.Root, instances: map[driver.InstanceKey]tree.Descriptor{}}
			groups[name] = g
		} else if g.namespace != d.Namespace || g.root != d.View.Root {
			g.problem = "two declarations share the field name " + name
		}
		g.instances[d.Instance.Instance] = d
		if !namespaceViewName.MatchString(name) && g.problem == "" {
			g.problem = "view root is not a GraphQL name: " + d.View.Root
		}
	}
	types := &namespaceViewTypes{objects: map[string]*gql.Object{}, all: map[string]tree.ViewRecord{}, reserved: namespaceViewReserve(query, mutation)}
	names := make([]string, 0, len(groups))
	for name := range groups {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if query[name] != nil && groups[name].problem == "" {
			continue // an existing field is never overwritten
		}
		g := groups[name]
		var shape *tree.ViewDescription
		if g.problem == "" {
			g.problem = types.admit(g.instances, &shape, name)
		}
		if g.problem != "" {
			message := g.problem
			query[name] = &gql.Field{
				Type:    gql.String,
				Resolve: func(gql.ResolveParams) (any, error) { return nil, namespaceInvalid(message) },
			}
			continue
		}
		views := g.instances
		root := types.objects[shape.Root]
		query[name] = &gql.Field{
			Type: root,
			Args: gql.FieldConfigArgument{"instance": &gql.ArgumentConfig{Type: gql.NewNonNull(gql.String)}},
			Resolve: func(p gql.ResolveParams) (any, error) {
				d := views[driver.InstanceKey(p.Args["instance"].(string))]
				if d.View == nil {
					return nil, namespaceErrorFrom(&semreg.Error{ID: semreg.DanglingReference, Detail: "no such view instance"})
				}
				for _, record := range d.View.Records {
					if record.Name == d.View.Root {
						return namespaceViewSource{cut: cut, ref: d.Ref, record: record, sole: len(views) == 1}, nil
					}
				}
				return nil, namespaceInvalid("view root is not declared")
			},
		}
	}
	return nil
}

// admit checks one group against the records already held and builds its
// types. It returns the reason the group cannot be served, and leaves the held
// records and types untouched in that case.
func (t *namespaceViewTypes) admit(instances map[driver.InstanceKey]tree.Descriptor, shape **tree.ViewDescription, name string) string {
	pending := map[string]tree.ViewRecord{}
	for _, d := range instances {
		view := d.View
		if *shape == nil {
			*shape = view
		} else if !reflect.DeepEqual(viewShapeOnly(*shape), viewShapeOnly(view)) {
			return "instances declare different shapes for " + name
		}
		for _, record := range view.Records {
			if held, ok := t.all[record.Name]; ok && !reflect.DeepEqual(viewRecordShape(held), viewRecordShape(record)) {
				return "record " + record.Name + " is declared with different shapes"
			}
			pending[record.Name] = record
		}
	}
	var added []string
	for n, record := range pending {
		if _, ok := t.all[n]; !ok {
			t.all[n] = record
			added = append(added, n)
		}
	}
	held := map[string]bool{}
	for n := range t.objects {
		held[n] = true
	}
	if _, err := t.object((*shape).Root); err != nil {
		for _, n := range added {
			delete(t.all, n)
		}
		for n := range t.objects {
			if !held[n] {
				delete(t.objects, n)
			}
		}
		return err.Error()
	}
	return ""
}

func viewRecordShape(r tree.ViewRecord) tree.ViewRecord {
	out := tree.ViewRecord{Name: r.Name, Fields: make([]tree.ViewField, len(r.Fields))}
	for i, f := range r.Fields {
		out.Fields[i] = tree.ViewField{Name: f.Name, Type: f.Type, Unit: f.Unit, Inputs: f.Inputs}
	}
	return out
}

func viewShapeOnly(v *tree.ViewDescription) tree.ViewDescription {
	out := tree.ViewDescription{Root: v.Root}
	for _, r := range v.Records {
		out.Records = append(out.Records, viewRecordShape(r))
	}
	return out
}

func (t *namespaceViewTypes) object(name string) (*gql.Object, error) {
	if held := t.objects[name]; held != nil {
		return held, nil
	}
	record, ok := t.all[name]
	if !ok {
		return nil, namespaceInvalid("view record is not declared: " + name)
	}
	if !namespaceViewName.MatchString(name) {
		return nil, namespaceInvalid("view record is not a GraphQL name: " + name)
	}
	if t.reserved[name] {
		return nil, namespaceInvalid("view record name is used by the engine: " + name)
	}
	if len(record.Fields) == 0 {
		return nil, namespaceInvalid("view record declares no fields: " + name)
	}
	args := make(map[string]gql.FieldConfigArgument)
	for _, f := range record.Fields {
		if !namespaceViewName.MatchString(f.Name) {
			return nil, namespaceInvalid("view field is not a GraphQL name: " + f.Name)
		}
		if len(f.Inputs) == 0 {
			continue
		}
		fieldArgs := make(gql.FieldConfigArgument, len(f.Inputs))
		for _, input := range f.Inputs {
			if !namespaceViewName.MatchString(input.Name) {
				return nil, namespaceInvalid("view input is not a GraphQL name: " + input.Name)
			}
			if input.Type != driver.ViewInputInt32 {
				return nil, namespaceInvalid("view input type is not served: " + string(input.Type))
			}
			fieldArgs[input.Name] = &gql.ArgumentConfig{Type: gql.Int}
		}
		args[f.Name] = fieldArgs
	}
	object := gql.NewObject(gql.ObjectConfig{Name: name, Fields: gql.FieldsThunk(func() gql.Fields {
		fields := make(gql.Fields, len(record.Fields))
		for _, f := range record.Fields {
			out, _ := t.output(f.Type)
			field := &gql.Field{Type: out, Args: args[f.Name], Resolve: namespaceViewResolve(f)}
			if f.Unit != "" {
				field.Description = "unit: " + f.Unit
			}
			fields[f.Name] = field
		}
		return fields
	})})
	t.objects[name] = object
	for _, f := range record.Fields {
		if _, err := t.output(f.Type); err != nil {
			delete(t.objects, name)
			return nil, err
		}
	}
	return object, nil
}

func (t *namespaceViewTypes) output(typ driver.ViewType) (gql.Output, error) {
	var out gql.Output
	if typ.Record {
		object, err := t.object(typ.Name)
		if err != nil {
			return nil, err
		}
		out = object
	} else {
		switch typ.Name {
		case "String":
			out = gql.String
		case "Int":
			out = gql.Int
		case "Float":
			out = gql.Float
		case "Boolean":
			out = gql.Boolean
		default:
			return nil, namespaceInvalid("view scalar is not served: " + typ.Name)
		}
	}
	if typ.List {
		out = gql.NewList(gql.NewNonNull(out))
	}
	if !typ.Nullable {
		out = gql.NewNonNull(out)
	}
	return out, nil
}

func namespaceViewResolve(f tree.ViewField) gql.FieldResolveFn {
	return func(p gql.ResolveParams) (any, error) {
		source, ok := p.Source.(namespaceViewSource)
		if !ok {
			return nil, nil
		}
		if len(f.Inputs) == 0 && source.embedded != nil {
			return source.coerce(f.Name, f.Type, source.embedded[f.Name])
		}
		args, err := namespaceViewArguments(f, p.Args)
		if err != nil {
			return nil, err
		}
		held, ok := source.retained[namespaceViewReadKey(source.ref, f.Name, args)]
		if !ok {
			if held, ok = source.read(p.Context, f, args); !ok {
				return nil, nil
			}
		}
		if held.err != nil {
			return nil, namespaceErrorFrom(held.err)
		}
		return source.member(f, held.value)
	}
}

func namespaceViewArguments(f tree.ViewField, supplied map[string]any) ([]tree.ViewArgument, error) {
	var args []tree.ViewArgument
	for _, input := range f.Inputs {
		raw := supplied[input.Name]
		if raw == nil {
			continue
		}
		encoded, err := json.Marshal(raw)
		if err != nil {
			return nil, namespaceInvalid("view input is not JSON: " + input.Name)
		}
		args = append(args, tree.ViewArgument{Name: input.Name, Value: encoded})
	}
	return args, nil
}

// namespaceViewReadKey names one read of a view root. Nested records retain
// nothing, so the key has no record.
func namespaceViewReadKey(ref tree.Ref, field string, args []tree.ViewArgument) string {
	key := fmt.Sprintf("%q %q", ref, field)
	for _, arg := range args {
		key += fmt.Sprintf(" %q=%s", arg.Name, arg.Value)
	}
	return key
}

// read takes one member from the tree. It reports false for a field that the
// record of this source does not bind.
func (s namespaceViewSource) read(ctx context.Context, f tree.ViewField, args []tree.ViewArgument) (namespaceViewValue, bool) {
	if len(f.Inputs) != 0 {
		value, err := s.cut.ReadView(ctx, s.ref, s.record.Name, f.Name, args)
		return namespaceViewValue{value, err}, true
	}
	for _, bound := range s.record.Fields {
		if bound.Name == f.Name {
			value, err := s.cut.Read(ctx, bound.Member, tree.ReadOptions{})
			return namespaceViewValue{value, err}, true
		}
	}
	return namespaceViewValue{}, false
}

// busViewRoots are the query fields that the typed schema and the instance
// view both answer from the same bus observations.
var busViewRoots = [...]string{"bus_summary", "bus_messages", "bus_periodicity", "bus_identification_evidence"}

// busViewRead is one bus member that an operation selects in the view.
type busViewRead struct {
	bound namespaceViewSource
	field tree.ViewField
	// supplied holds the inputs as a resolver receives them, args as the tree
	// takes them.
	supplied map[string]any
	args     []tree.ViewArgument
}

// captureBusViewRequest makes one operation answer the typed bus roots and the
// same members of the named view from one observation. The tree reads an
// unpinned member again on every access, so the first of these fields to
// resolve reads every selected view member beside the typed snapshot and the
// others use what it retained. When the bus keeps changing during those reads,
// the members are answered from the typed snapshot. The host completes the
// status block with its own admission, startup, cadence and arbitration state,
// so the view of the only instance always answers that block from the typed
// snapshot. The query type belongs to one request.
func captureBusViewRequest(query *gql.Object, view string) {
	fields := query.Fields()
	source := fields[view].Resolve
	typed := map[string]gql.FieldResolveFn{}
	for _, name := range busViewRoots {
		if field := fields[name]; field != nil {
			typed[name] = field.Resolve
		}
	}
	retained := map[string]namespaceViewValue{}
	var once sync.Once
	capture := func(p gql.ResolveParams) {
		once.Do(func() {
			cache := busObservabilitySnapshotCacheFromRoot(p.Info.RootValue)
			if cache == nil {
				return
			}
			reads := selectedBusViewReads(p, view, source)
			if len(reads) == 0 {
				return
			}
			agreed := cache.captureWith(func() {
				for key, read := range reads {
					retained[key], _ = read.bound.read(p.Context, read.field, read.args)
				}
			})
			for key, read := range reads {
				held := retained[key]
				if held.err != nil || !namespaceViewServed(held.value.Status) {
					continue // no observation to replace
				}
				name := read.field.Name
				resolve := typed[name]
				// The typed roots describe the only instance of the view.
				described := resolve != nil && read.bound.sole
				p.Args = read.supplied
				switch {
				case described && agreed:
					held.value.Encoded, held.err = withTypedBusStatus(p, fields[name].Type, resolve, held.value.Encoded)
				case described:
					held.value.Encoded, held.err = typedBusViewMember(p, fields[name].Type, resolve)
				case !agreed:
					held.err = errors.New("bus observations changed during every read")
				}
				retained[key] = held
			}
		})
	}
	for name, resolve := range typed {
		fields[name].Resolve = func(p gql.ResolveParams) (any, error) {
			capture(p)
			return resolve(p)
		}
	}
	fields[view].Resolve = func(p gql.ResolveParams) (any, error) {
		capture(p)
		value, err := source(p)
		if held, ok := value.(namespaceViewSource); ok {
			held.retained = retained
			value = held
		}
		return value, err
	}
}

// typedBusViewMember encodes the answer of a typed bus root as a view member.
// The typed roots and the view name and type their fields alike; decoding the
// member still checks the value against the declared view.
func typedBusViewMember(p gql.ResolveParams, typ gql.Type, resolve gql.FieldResolveFn) ([]byte, error) {
	value, err := resolve(p)
	if err != nil {
		return nil, err
	}
	record, err := typedBusViewValue(p, typ, value)
	if err != nil {
		return nil, err
	}
	return json.Marshal(record)
}

// withTypedBusStatus replaces the status block of an encoded view member with
// the one that the typed bus root answers. A member without that block, or a
// typed root that has no status, leaves the member as it was read.
func withTypedBusStatus(p gql.ResolveParams, typ gql.Type, resolve gql.FieldResolveFn, encoded []byte) ([]byte, error) {
	const name = "status"
	var member map[string]json.RawMessage
	if json.Unmarshal(encoded, &member) != nil {
		return encoded, nil // not a record; decoding judges it
	}
	if _, ok := member[name]; !ok {
		return encoded, nil
	}
	root, ok := gql.GetNullable(typ).(*gql.Object)
	if !ok || root.Fields()[name] == nil {
		return encoded, nil
	}
	field := root.Fields()[name]
	value, err := resolve(p)
	if err != nil {
		return nil, err
	}
	p.Source, p.Args, p.Info.FieldName = value, nil, name
	if value, err = field.Resolve(p); err != nil {
		return nil, err
	}
	status, err := typedBusViewValue(p, field.Type, value)
	if err != nil || status == nil {
		return encoded, err
	}
	if member[name], err = json.Marshal(status); err != nil {
		return nil, err
	}
	return json.Marshal(member)
}

// typedBusViewValue completes a resolved value with every field of its type.
func typedBusViewValue(p gql.ResolveParams, typ gql.Type, value any) (any, error) {
	if required, ok := typ.(*gql.NonNull); ok {
		typ = required.OfType
	}
	held := reflect.ValueOf(value)
	if !held.IsValid() || held.Kind() == reflect.Pointer && held.IsNil() {
		return nil, nil
	}
	switch typ := typ.(type) {
	case *gql.List:
		items := make([]any, held.Len())
		for i := range items {
			item, err := typedBusViewValue(p, typ.OfType, held.Index(i).Interface())
			if err != nil {
				return nil, err
			}
			items[i] = item
		}
		return items, nil
	case *gql.Object:
		record := map[string]any{}
		for name, field := range typ.Fields() {
			resolve := field.Resolve
			if resolve == nil {
				resolve = gql.DefaultResolveFn
			}
			p.Source, p.Args, p.Info.FieldName = value, nil, name
			member, err := resolve(p)
			if err != nil {
				return nil, err
			}
			if record[name], err = typedBusViewValue(p, field.Type, member); err != nil {
				return nil, err
			}
		}
		return record, nil
	case gql.Leaf:
		return typ.Serialize(value), nil
	}
	return nil, namespaceInvalid("typed bus field has no view form: " + typ.String())
}

// selectedBusViewReads collects the bus members that the operation selects in
// the view, by the key under which their resolvers look them up. A selection
// that a directive later skips is read and not used.
func selectedBusViewReads(p gql.ResolveParams, view string, source gql.FieldResolveFn) map[string]busViewRead {
	reads := map[string]busViewRead{}
	operation, ok := p.Info.Operation.(*ast.OperationDefinition)
	if !ok {
		return reads
	}
	// Selections of one instance share their reads, so a fragment that several
	// of them spread is walked once for all.
	walked := map[tree.Ref]map[string]bool{}
	namespaceSelectedFields(operation.SelectionSet, p.Info.Fragments, map[string]bool{}, func(root *ast.Field) {
		if root.Name.Value != view {
			return
		}
		params := p
		params.Args = map[string]any{"instance": namespaceArgument(root, "instance", gql.String, p.Info.VariableValues)}
		if _, ok := params.Args["instance"].(string); !ok {
			return
		}
		value, _ := source(params)
		bound, ok := value.(namespaceViewSource)
		if !ok {
			return
		}
		if walked[bound.ref] == nil {
			walked[bound.ref] = map[string]bool{}
		}
		namespaceSelectedFields(root.SelectionSet, p.Info.Fragments, walked[bound.ref], func(selected *ast.Field) {
			if !slices.Contains(busViewRoots[:], selected.Name.Value) {
				return
			}
			for _, f := range bound.record.Fields {
				if f.Name != selected.Name.Value {
					continue
				}
				supplied := map[string]any{}
				for _, input := range f.Inputs {
					supplied[input.Name] = namespaceArgument(selected, input.Name, gql.Int, p.Info.VariableValues)
				}
				args, err := namespaceViewArguments(f, supplied)
				if err != nil {
					continue
				}
				reads[namespaceViewReadKey(bound.ref, f.Name, args)] = busViewRead{bound, f, supplied, args}
			}
		})
	})
	return reads
}

// namespaceSelectedFields visits the fields of a selection set, including
// those that its fragments contribute. A named fragment contributes the same
// fields wherever it is spread, so one already in walked is not entered again.
func namespaceSelectedFields(set *ast.SelectionSet, fragments map[string]ast.Definition, walked map[string]bool, visit func(*ast.Field)) {
	if set == nil {
		return
	}
	for _, selection := range set.Selections {
		switch selected := selection.(type) {
		case *ast.Field:
			visit(selected)
		case *ast.InlineFragment:
			namespaceSelectedFields(selected.SelectionSet, fragments, walked, visit)
		case *ast.FragmentSpread:
			name := selected.Name.Value
			if fragment, ok := fragments[name].(*ast.FragmentDefinition); ok && !walked[name] {
				walked[name] = true
				namespaceSelectedFields(fragment.SelectionSet, fragments, walked, visit)
			}
		}
	}
}

// namespaceArgument returns the coerced value of a scalar argument, or nil
// when it is absent.
func namespaceArgument(field *ast.Field, name string, scalar *gql.Scalar, variables map[string]any) any {
	for _, argument := range field.Arguments {
		if argument.Name.Value != name {
			continue
		}
		if variable, ok := argument.Value.(*ast.Variable); ok {
			return variables[variable.Name.Value]
		}
		return scalar.ParseLiteral(argument.Value)
	}
	return nil
}

// member answers one view member from the tree's read envelope. Only a value
// the tree reports as holding a sample is decoded; a member without one is
// described but unavailable, which is not malformed JSON. A nullable field
// answers null and a required field answers an availability error, so GraphQL
// null propagation applies as for any other required value. A status the engine
// does not know is treated as unavailable.
func (s namespaceViewSource) member(f tree.ViewField, value tree.Value) (any, error) {
	if namespaceViewServed(value.Status) {
		return s.decode(f, value.Encoded)
	}
	if f.Type.Nullable {
		return nil, nil
	}
	detail := "view member is unavailable for " + f.Name + ": " + string(value.Status)
	if value.Instance != nil && value.Instance.Name != "" {
		detail += ", instance " + value.Instance.Name
	}
	return nil, namespaceError{err: errors.New(detail), code: "unavailable"}
}

func namespaceViewServed(status tree.Status) bool {
	return status == tree.StatusCurrent || status == tree.StatusLiveOnly || status == tree.StatusChanged
}

func (s namespaceViewSource) decode(f tree.ViewField, encoded []byte) (any, error) {
	var raw any
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if err := decoder.Decode(&raw); err != nil {
		return nil, namespaceInvalid("view member is not JSON for " + f.Name)
	}
	return s.coerce(f.Name, f.Type, raw)
}

// Embedded records retain their JSON values for fields without declared inputs.
func (s namespaceViewSource) coerce(name string, typ driver.ViewType, raw any) (any, error) {
	if raw == nil {
		if typ.Nullable {
			return nil, nil
		}
		return nil, namespaceInvalid("view field is null: " + name)
	}
	if typ.List {
		items, ok := raw.([]any)
		if !ok {
			return nil, namespaceInvalid("view field is not a list: " + name)
		}
		element := typ
		element.List, element.Nullable = false, false
		out := make([]any, len(items))
		for i, item := range items {
			v, err := s.coerce(name, element, item)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	}
	bad := namespaceInvalid("view field has the wrong type: " + name)
	switch {
	case typ.Record:
		if object, ok := raw.(map[string]any); ok {
			return namespaceViewSource{cut: s.cut, ref: s.ref, record: tree.ViewRecord{Name: typ.Name}, embedded: object}, nil
		}
	case typ.Name == "String":
		if s, ok := raw.(string); ok {
			return s, nil
		}
	case typ.Name == "Boolean":
		if b, ok := raw.(bool); ok {
			return b, nil
		}
	case typ.Name == "Int":
		if n, ok := raw.(json.Number); ok {
			if i, err := n.Int64(); err == nil && int64(int32(i)) == i {
				return int(i), nil
			}
		}
	case typ.Name == "Float":
		if n, ok := raw.(json.Number); ok {
			if f, err := n.Float64(); err == nil {
				return f, nil
			}
		}
	}
	return nil, bad
}
