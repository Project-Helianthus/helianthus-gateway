package graphql

import (
	"reflect"
	"testing"

	graphqlgo "github.com/graphql-go/graphql"
)

type recursiveInputFixtureValue struct {
	Text    *string                         `json:"text,omitempty"`
	Records *[][]recursiveInputFixtureField `json:"records,omitempty"`
}

type recursiveInputFixtureField struct {
	Name  string                     `json:"name"`
	Value recursiveInputFixtureValue `json:"value"`
}

func TestSemanticInputSupportsNestedRecordValues(t *testing.T) {
	types := make(map[reflect.Type]*graphqlgo.InputObject)
	root := semanticInputType(reflect.TypeOf(recursiveInputFixtureValue{}), types)
	schema, err := graphqlgo.NewSchema(graphqlgo.SchemaConfig{
		Query: graphqlgo.NewObject(graphqlgo.ObjectConfig{
			Name: "Query",
			Fields: graphqlgo.Fields{
				"accept": &graphqlgo.Field{
					Type: graphqlgo.Boolean,
					Args: graphqlgo.FieldConfigArgument{"input": &graphqlgo.ArgumentConfig{Type: graphqlgo.NewNonNull(root)}},
					Resolve: func(graphqlgo.ResolveParams) (any, error) {
						return true, nil
					},
				},
			},
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	result := graphqlgo.Do(graphqlgo.Params{
		Schema:        schema,
		RequestString: `{ accept(input: {records: [[{name: "fixture", value: {records: [[{name: "child", value: {text: "present"}}]]}}]]}) }`,
	})
	if len(result.Errors) != 0 || !reflect.DeepEqual(result.Data, map[string]any{"accept": true}) {
		t.Fatalf("nested record input result = %+v", result)
	}
}
