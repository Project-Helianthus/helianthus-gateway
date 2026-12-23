package graphql

import (
	"context"
	"fmt"
	"net/http"
	"time"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-ebusreg/router"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	graphqlgo "github.com/graphql-go/graphql"
	"github.com/graphql-go/handler"
)

type InvokeRegistry interface {
	Lookup(address byte) (registry.DeviceEntry, bool)
}

type Invoker interface {
	Invoke(ctx context.Context, plane router.Plane, methodName string, params map[string]any) (any, error)
}

type BoilerConfigMutationResult struct {
	Success bool
	Error   string
}

type BoilerConfigWriter interface {
	SetBoilerConfig(ctx context.Context, fieldName string, rawValue string) BoilerConfigMutationResult
}

type SystemConfigWriter interface {
	SetSystemConfig(ctx context.Context, fieldName string, rawValue string) ConfigMutationResult
}

type ScheduleWriter interface {
	SetZoneTimeProgram(ctx context.Context, zone int, weekday int, slots []mcp.TimeProgramSlot) (*mcp.TimeProgramWriteResult, error)
	SetDhwTimeProgram(ctx context.Context, weekday int, slots []mcp.TimeProgramSlot) (*mcp.TimeProgramWriteResult, error)
}

type ConfigMutationResult struct {
	Success bool
	Error   string
}

func NewSchema(builder *Builder, registry InvokeRegistry, invoker Invoker, hub *BroadcastHub) (graphqlgo.Schema, error) {
	return buildSchema(builder, registry, invoker, hub, true)
}

// buildSchema builds the gateway schema; semantic_operation adds the one
// generic semantic operation mutation and the extension that keeps the
// supplied request variables for it. Without it the schema has no mutation. The
// registry, invoker and hub register nothing. A namespaces function adds the
// driver namespace fields to the root objects.
func buildSchema(builder *Builder, _ InvokeRegistry, _ Invoker, _ *BroadcastHub, semantic_operation bool, namespaces ...schemaNamespaces) (graphqlgo.Schema, error) {
	if builder == nil {
		return graphqlgo.Schema{}, fmt.Errorf("graphql schema missing builder: %w", ebuserrors.ErrInvalidPayload)
	}

	queryType := buildQueryType(builder, buildSchemaTypes())

	var mutationType *graphqlgo.Object
	var operation *graphqlgo.Field
	if semantic_operation {
		// The one generic semantic operation route; it reads the builder's
		// injected router per request.
		operation = semanticOperationField(builder)
		mutationType = graphqlgo.NewObject(graphqlgo.ObjectConfig{
			Name:   "mutation",
			Fields: graphqlgo.Fields{semanticOperationFieldName: operation},
		})
	}

	roots := graphqlgo.SchemaConfig{Query: queryType, Mutation: mutationType}
	for _, add := range namespaces {
		if err := add(&roots, operation); err != nil {
			return graphqlgo.Schema{}, err
		}
	}
	schema, err := graphqlgo.NewSchema(roots)
	if err == nil && operation != nil {
		schema.AddExtensions(semanticOperationVariablesExtension{})
	}
	return schema, err
}

func NewInvokeHandler(builder *Builder, registry InvokeRegistry, invoker Invoker) (http.Handler, error) {
	schema, err := NewSchema(builder, registry, invoker, nil)
	if err != nil {
		return nil, err
	}

	base := newInvokeHTTPHandler(builder, &schema)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		runtime, _ := ctx.Value(semanticGraphContextKey{}).(*tree.Tree)
		if runtime == nil {
			base.ServeHTTP(w, r)
			return
		}
		composed, release, err := namespaceQuerySchema(ctx, runtime, builder, registry, invoker)
		if err != nil && !partlyServed(err) {
			serveWithoutNamespaces(w, r, base, &schema, err)
			return
		}
		defer release()
		if served := composed.QueryType().Fields()["ebusreg_view_ebusreg_query"]; served != nil {
			// The host completes the bus members of the view from its own
			// observation, which no root of the schema serves.
			captureBusViewRequest(served, busViewFields(builder))
		}
		if provider, ok := builder.semanticProvider().(interface{ EnergyReferenceTime() time.Time }); ok {
			ctx = WithEnergyReadReference(ctx, provider.EnergyReferenceTime())
		}
		served := newInvokeHTTPHandler(builder, &composed)
		if err != nil {
			serveWithoutNamespaces(w, r.WithContext(ctx), served, &composed, err)
			return
		}
		served.ServeHTTP(w, r.WithContext(ctx))
	}), nil
}

func newInvokeHTTPHandler(builder *Builder, schema *graphqlgo.Schema) http.Handler {
	return handler.New(&handler.Config{
		Schema:   schema,
		Pretty:   true,
		GraphiQL: false,
		RootObjectFn: func(ctx context.Context, r *http.Request) map[string]interface{} {
			root := newGraphQLRootObject(builder)
			// Request-line and header facts for the semantic_operation
			// resolver only; the body is never read here.
			root[semanticOperationTransportRootKey] = semanticOperationTransportOf(r)
			return root
		},
	})
}
