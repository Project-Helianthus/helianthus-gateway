package main

import (
	"errors"
	"fmt"
)

// errRetainedEBusConsumersWiring reports a required collaborator that the
// lifecycle shell did not supply.
var errRetainedEBusConsumersWiring = errors.New("retained eBUS consumers: missing required collaborator")

// retainedEBusConsumerOptions are the collaborators of the retained eBUS
// consumers. Every collaborator is required.
type retainedEBusConsumerOptions struct {
	GraphQLWatchSource *lateEBusGraphQLWatchSummaryProvider
}

// retainedEBusConsumers binds the process-scoped eBUS surfaces to the driver
// instance: the late-bound watch provider. The driver owns every bus consumer;
// a stopped instance leaves this binding in place.
type retainedEBusConsumers struct {
	lateGraphQLWatchProvider *lateEBusGraphQLWatchSummaryProvider
}

// newRetainedEBusConsumers validates the collaborators and binds the provider.
// It starts nothing.
func newRetainedEBusConsumers(opts retainedEBusConsumerOptions) (*retainedEBusConsumers, error) {
	if opts.GraphQLWatchSource == nil {
		return nil, fmt.Errorf("%w: GraphQL watch provider", errRetainedEBusConsumersWiring)
	}
	opts.GraphQLWatchSource.Bind(heatingGraphQLWatchSummary{})
	return &retainedEBusConsumers{lateGraphQLWatchProvider: opts.GraphQLWatchSource}, nil
}
