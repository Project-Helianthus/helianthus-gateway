package graphql

import (
	"context"
	"encoding/base64"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	gql "github.com/graphql-go/graphql"
)

// namespaceSubscriptionSchema builds the schema of one subscribe operation with
// the event streams of every hosted driver. The cut is needed only to find the
// streams and is closed before the operation runs: a subscription holds the
// stream's key, which a replaced driver generation serves again. The error is
// unservedNamespaces when the schema serves the other namespaces.
func namespaceSubscriptionSchema(ctx context.Context, runtime *tree.Tree, builder *Builder, registry InvokeRegistry, invoker Invoker, hub *BroadcastHub) (gql.Schema, error) {
	cut, err := runtime.Capture(ctx, tree.CutOptions{})
	if err != nil {
		return gql.Schema{}, err
	}
	defer func() { _ = cut.Close() }()
	var unserved error
	schema, err := buildSchema(builder, registry, invoker, hub, true, func(roots *gql.SchemaConfig, _ *gql.Field) error {
		fields, err := namespaceSubscriptionFields(ctx, runtime, cut, cut.InstallationRoot())
		if unserved = err; err != nil && !partlyServed(err) {
			return err
		}
		return addNamespaceFields(&roots.Subscription, "subscription", fields)
	})
	if err != nil {
		return gql.Schema{}, err
	}
	return schema, unserved
}

// namespaceSubscriptionFields builds one <namespace>_subscribe field for every
// namespace that declares an event stream. The fields do not use the cut.
func namespaceSubscriptionFields(ctx context.Context, runtime *tree.Tree, cut *tree.TreeCut, root tree.NodeRef) (gql.Fields, error) {
	entries, unserved := namespaceEntries(ctx, cut, root)
	if unserved != nil && !partlyServed(unserved) {
		return nil, unserved
	}
	key := newNamespaceKeyInput()
	event := namespaceObject("tree_stream_event", map[string]gql.Output{"native": gql.NewNonNull(gql.String)})
	fields := gql.Fields{}
	for _, d := range entries {
		if d.Kind != tree.EntryStream {
			continue
		}
		name, err := tree.DriverNames(d.Namespace, tree.VerbSubscribe, string(d.Ref))
		if err != nil {
			return nil, err
		}
		if fields[name.GraphQL] != nil {
			continue
		}
		fields[name.GraphQL] = &gql.Field{
			Type: event,
			Args: gql.FieldConfigArgument{
				"key":   &gql.ArgumentConfig{Type: gql.NewNonNull(key)},
				"input": &gql.ArgumentConfig{Type: gql.String},
			},
			Subscribe: namespaceSubscribe(runtime, d.Namespace),
			Resolve:   namespaceEventValue,
		}
	}
	return fields, unserved
}

// namespaceSubscribe opens the stream the key names. The channel carries each
// event's bytes and, when the stream ends before the subscriber leaves, the
// error it ended with.
func namespaceSubscribe(runtime *tree.Tree, namespace driver.NamespaceID) gql.FieldResolveFn {
	return func(p gql.ResolveParams) (any, error) {
		ref, err := namespaceMemberRef(p.Args["key"], namespace, tree.KeywordStreams)
		if err != nil {
			return nil, namespaceFormatted(err)
		}
		input, err := namespaceInput(p.Args["input"])
		if err != nil {
			return nil, namespaceFormatted(err)
		}
		payloads := make(chan any)
		send := func(payload any) {
			select {
			case payloads <- payload:
			case <-p.Context.Done():
			}
		}
		go func() {
			defer close(payloads)
			err := runtime.Subscribe(p.Context, ref, input, func(event []byte) { send(event) })
			if p.Context.Err() == nil {
				send(namespaceErrorFrom(err))
			}
		}()
		return payloads, nil
	}
}

func namespaceEventValue(p gql.ResolveParams) (any, error) {
	switch payload := p.Source.(type) {
	case []byte:
		return map[string]any{"native": base64.StdEncoding.EncodeToString(payload)}, nil
	case error:
		return nil, payload
	default:
		return nil, namespaceInvalid("subscription has no stream event")
	}
}
