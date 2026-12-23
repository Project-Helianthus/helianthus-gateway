package graphql

import (
	"context"
	"fmt"
	"net/http"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	graphqlgo "github.com/graphql-go/graphql"
	"github.com/graphql-go/handler"
)

func NewQuerySchema(builder *Builder) (graphqlgo.Schema, error) {
	if builder == nil {
		return graphqlgo.Schema{}, fmt.Errorf("graphql query schema missing builder: %w", ebuserrors.ErrInvalidPayload)
	}

	return graphqlgo.NewSchema(graphqlgo.SchemaConfig{Query: buildQueryType(builder, buildSchemaTypes())})
}

func NewHandler(builder *Builder) (http.Handler, error) {
	schema, err := NewSchema(builder, nil, nil, nil)
	if err != nil {
		return nil, err
	}

	return handler.New(&handler.Config{
		Schema:   &schema,
		Pretty:   true,
		GraphiQL: false,
		RootObjectFn: func(_ context.Context, _ *http.Request) map[string]interface{} {
			return newGraphQLRootObject(builder)
		},
	}), nil
}

func findDevice(devices []Device, address byte) (Device, bool) {
	for _, device := range devices {
		if deviceHasAddress(device, address) {
			return device, true
		}
	}
	return Device{}, false
}

func deviceHasAddress(device Device, address byte) bool {
	for _, candidate := range normalizeDeviceAddresses(device.Address, device.Addresses) {
		if candidate == address {
			return true
		}
	}
	return false
}
