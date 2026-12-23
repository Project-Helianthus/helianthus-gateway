package graphql

import graphqlgo "github.com/graphql-go/graphql"

type graphqlSchemaTypes struct {
	statusType          *graphqlgo.Object
	gatewayIdentityType *graphqlgo.Object
	watchSummaryType    *graphqlgo.Object
}

func buildSchemaTypes() graphqlSchemaTypes {
	statusType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "service_status",
		Fields: graphqlgo.Fields{
			"status": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.String),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(ServiceStatus)
					if !ok {
						return nil, nil
					}
					return status.Status, nil
				},
			},
			"firmware_version": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(ServiceStatus)
					if !ok {
						return nil, nil
					}
					return status.FirmwareVersion, nil
				},
			},

			"updates_available": &graphqlgo.Field{
				Type: graphqlgo.NewNonNull(graphqlgo.Boolean),
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(ServiceStatus)
					if !ok {
						return nil, nil
					}
					return status.UpdatesAvailable, nil
				},
			},

			"initiator_address": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					status, ok := params.Source.(ServiceStatus)
					if !ok {
						return nil, nil
					}
					return status.InitiatorAddress, nil
				},
			},
		},
	})

	gatewayIdentityType := graphqlgo.NewObject(graphqlgo.ObjectConfig{
		Name: "gateway_identity",
		Fields: graphqlgo.Fields{
			"instance_guid": &graphqlgo.Field{
				Type: graphqlgo.String,
				Resolve: func(params graphqlgo.ResolveParams) (any, error) {
					identity, ok := params.Source.(GatewayIdentity)
					if !ok {
						return nil, nil
					}
					if identity.InstanceGUID == "" {
						return nil, nil
					}
					return identity.InstanceGUID, nil
				},
			},
		},
	})

	return graphqlSchemaTypes{
		statusType:          statusType,
		gatewayIdentityType: gatewayIdentityType,
		watchSummaryType:    buildWatchSummaryType(),
	}
}
