package graphql

import (
	"context"
	"regexp"
	"testing"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	graphqlgo "github.com/graphql-go/graphql"
)

func TestNamingContractSchema(t *testing.T) {
	schema, err := NewSchema(NewBuilder(nil, nil), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	valid := regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	for name, typ := range schema.TypeMap() {
		if len(name) > 1 && name[:2] == "__" {
			continue
		}
		switch name {
		case "String", "Int", "Float", "Boolean", "ID":
			continue
		}
		if !valid.MatchString(name) {
			t.Errorf("type %s", name)
		}
		if obj, ok := typ.(*graphqlgo.Object); ok {
			for field, def := range obj.Fields() {
				if !valid.MatchString(field) {
					t.Errorf("field %s.%s", name, field)
				}
				for _, arg := range def.Args {
					if !valid.MatchString(arg.Name()) {
						t.Errorf("arg %s", arg.Name())
					}
				}
			}
		}
	}

	result := graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: `{ __typename }`, Context: context.Background()})
	if len(result.Errors) > 0 {
		t.Fatal(result.Errors)
	}
	for _, old := range []string{"semanticSnapshot", "busSummary"} {
		r := graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: "{ " + old + " { __typename } }"})
		if len(r.Errors) == 0 {
			t.Errorf("accepted old root %s", old)
		}
	}
}

func TestSemanticGraphNamingContract(t *testing.T) {
	schema, err := NewQuerySchema(NewBuilder(nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	fields := schema.QueryType().Fields()
	valid := regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	for _, read := range tree.SemanticReads {
		field := fields[read.GraphQL]
		if field == nil || !valid.MatchString(read.GraphQL) {
			t.Errorf("missing or invalid namespace plan field %q", read.GraphQL)
			continue
		}
		for _, arg := range field.Args {
			if !valid.MatchString(arg.Name()) {
				t.Errorf("invalid argument %s.%s", read.GraphQL, arg.Name())
			}
		}
	}
	for _, name := range []string{"semantic_graph_entry_input", "semantic_graph_element_ref_input", "semantic_graph_element_owner_input", "semantic_graph_pack_ref_input"} {
		input, ok := schema.Type(name).(*graphqlgo.InputObject)
		if !ok {
			t.Errorf("missing graph input type %q", name)
			continue
		}
		for field := range input.Fields() {
			if !valid.MatchString(field) {
				t.Errorf("invalid input field %s.%s", name, field)
			}
		}
	}
	// API-1: neither plane nor projection names introduce semantic fields.
	// Plane selectors are arguments only.
	for _, name := range []string{"plane", "planes", "projection", "projections"} {
		if fields["semantic_"+name] != nil || fields[name] != nil {
			t.Errorf("unexpected semantic field for %q", name)
		}
	}
}
