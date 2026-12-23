package graphql

import graphqlgo "github.com/graphql-go/graphql"

func buildQueryType(builder *Builder, types graphqlSchemaTypes) *graphqlgo.Object {
	fields := graphqlgo.Fields{"semantic_snapshot": semanticSnapshotField(builder)}
	addSemanticGraphQueries(fields)
	obj := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "query",
		Fields: mergeQueryFields(fields, graphqlgo.Fields{
			"daemon_status": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(types.statusType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					return builder.statusProvider().DaemonStatus(), nil
				},
			},

			"gateway_identity": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(types.gatewayIdentityType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					return builder.gatewayIdentityProvider().GatewayIdentity(), nil
				},
			},

			"adapter_status": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(types.statusType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					return builder.statusProvider().AdapterStatus(), nil
				},
			},

			"watch_summary": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(types.watchSummaryType),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					return resolveWatchSummary(builder, params.Info.RootValue), nil
				},
			},
		}),
	})
	return obj
}

// mergeQueryFields merges b into a and returns a. On name collisions, b wins
// (so caller-supplied core fields always take precedence over the extension
// map).
func mergeQueryFields(a, b graphqlgo.Fields) graphqlgo.Fields {
	for k, v := range b {
		a[k] = v
	}
	return a
}
