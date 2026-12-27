package main

import (
	"sync"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

// lateEBusGraphQLWatchSummaryProvider is installed before the GraphQL schema
// is built. The HTTP surface stays stable while eBUS startup and source
// selection continue behind it: the summary is degraded until it is bound.
type lateEBusGraphQLWatchSummaryProvider struct {
	mu       sync.RWMutex
	delegate graphql.WatchSummaryProvider
}

func (provider *lateEBusGraphQLWatchSummaryProvider) Bind(delegate graphql.WatchSummaryProvider) {
	provider.mu.Lock()
	provider.delegate = delegate
	provider.mu.Unlock()
}

func (provider *lateEBusGraphQLWatchSummaryProvider) Snapshot() graphql.WatchSummary {
	provider.mu.RLock()
	delegate := provider.delegate
	provider.mu.RUnlock()
	if delegate == nil {
		return graphql.WatchSummary{Degraded: graphql.WatchSummaryDegraded{
			Active:  true,
			Reasons: []string{"driver_unavailable"},
		}}
	}
	return delegate.Snapshot()
}
