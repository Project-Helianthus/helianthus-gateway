package main

import (
	"context"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-ebusreg/router"
	gatewaygraphql "github.com/Project-Helianthus/helianthus-gateway/graphql"
)

type staticLateGraphQLWatchProvider struct{ snapshot gatewaygraphql.WatchSummary }

func (provider staticLateGraphQLWatchProvider) Snapshot() gatewaygraphql.WatchSummary {
	return provider.snapshot
}

type emptyLateInvokeRegistry struct{}

func (emptyLateInvokeRegistry) Lookup(byte) (registry.DeviceEntry, bool) {
	return nil, false
}

type emptyLateInvoker struct{}

func (emptyLateInvoker) Invoke(context.Context, router.Plane, string, map[string]any) (any, error) {
	return nil, nil
}

func TestIssue851EarlyHTTPBindingsFailClosedThenDelegate(t *testing.T) {
	graphQLWatch := &lateEBusGraphQLWatchSummaryProvider{}
	if snapshot := graphQLWatch.Snapshot(); !snapshot.Degraded.Active || len(snapshot.Degraded.Reasons) != 1 || snapshot.Degraded.Reasons[0] != "driver_unavailable" {
		t.Fatalf("unbound GraphQL watch snapshot = %#v", snapshot)
	}

	wantGraphQLWatch := gatewaygraphql.WatchSummary{Inventory: gatewaygraphql.WatchSummaryInventory{TotalEntries: 4}}
	graphQLWatch.Bind(staticLateGraphQLWatchProvider{snapshot: wantGraphQLWatch})
	if got := graphQLWatch.Snapshot(); got.Inventory.TotalEntries != wantGraphQLWatch.Inventory.TotalEntries {
		t.Fatalf("bound GraphQL watch snapshot = %#v", got)
	}
}
