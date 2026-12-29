package main

import (
	"context"
	"errors"
	"io/fs"
	"sync/atomic"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticmetrics"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
)

// composeGatewaySemanticStore creates a missing store and reopens an existing
// one. The caller closes nothing: the file lock is released before return. The
// running gateway does not call it; it opens the store once, in
// holdGatewayMetricStore.
func composeGatewaySemanticStore(directory string) (semanticmetrics.Registry, error) {
	persistence, err := semanticmetrics.NewSlotFileStore(directory, gatewaySemanticMetricTarget)
	if err != nil {
		return semanticmetrics.Registry{}, err
	}
	defer func() { _ = persistence.Close() }()
	var store *semanticmetrics.O21SlotStore
	if _, err = persistence.Load(gatewaySemanticMetricTarget); errors.Is(err, fs.ErrNotExist) {
		store, err = semanticmetrics.O21Create(persistence, gatewaySemanticMetricTarget)
	} else if err != nil {
		return semanticmetrics.Registry{}, err
	} else {
		store, err = semanticmetrics.O21Open(persistence, gatewaySemanticMetricTarget)
	}
	if err != nil {
		return semanticmetrics.Registry{}, err
	}
	// A reopened store does not carry its validation. The stored assignments
	// are attested as they are, so a restart keeps them.
	if err = store.Revalidate(gatewaySemanticMetricTarget, store.Export().Bindings); err != nil {
		return semanticmetrics.Registry{}, err
	}
	registry := store.Export()
	registry.StoreDirectory = directory
	return registry, nil
}

// assignGatewaySemanticSlots assigns the members and retires the slots of every
// identity they omit, through a store the caller holds. The assignments are
// persisted before the registry is returned.
func assignGatewaySemanticSlots(store *semanticmetrics.O21SlotStore, directory string, members []semanticmetrics.CutMember) (semanticmetrics.Registry, error) {
	if _, err := store.Sync(gatewaySemanticMetricTarget, members); err != nil {
		return semanticmetrics.Registry{}, err
	}
	if err := store.Revalidate(gatewaySemanticMetricTarget, store.Export().Bindings); err != nil {
		return semanticmetrics.Registry{}, err
	}
	registry := store.Export()
	registry.StoreDirectory = directory
	return registry, nil
}

// gatewayMetricSlotTask is the one task of the control plane that assigns
// slots while the gateway runs.
type gatewayMetricSlotTask struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func (task *gatewayMetricSlotTask) stop() {
	task.cancel()
	<-task.done
}

var gatewayMetricSlotFollower atomic.Pointer[gatewayMetricSlotTask]

// followGatewaySemanticSlots starts the slot task over the accepted events of
// the source that the scrape reads. A source without events starts no task.
// closeGatewayMetricStore ends the task before it releases the store.
func followGatewaySemanticSlots(metrics *gatewaySemanticMetrics) {
	if metrics.provider == nil {
		return
	}
	source, ok := metrics.provider.hub.(interface{ Subscribe() *semhub.Subscription })
	if !ok {
		return
	}
	// Subscribe before the first read, so no publication falls between them.
	events := source.Subscribe()
	ctx, cancel := context.WithCancel(context.Background())
	task := &gatewayMetricSlotTask{cancel: cancel, done: make(chan struct{})}
	gatewayMetricSlotFollower.Store(task)
	go func() {
		defer close(task.done)
		defer events.Close()
		metrics.follow(ctx, events)
	}()
}

// gatewayMetricSlotInterval bounds the wait for a hub event. A publication to
// the driver host raises none, so the cut is read again after this time.
const gatewayMetricSlotInterval = 5 * time.Second

// follow reconciles with what is already published, again after every accepted
// event and at least once an interval. A reconciliation that changes no
// assignment writes nothing.
// A failure is logged when it begins or changes.
func (m *gatewaySemanticMetrics) follow(ctx context.Context, events *semhub.Subscription) {
	seen := map[string]bool{}
	last := ""
	for {
		message := ""
		if err := m.reconcile(ctx, seen); err != nil && ctx.Err() == nil {
			message = err.Error()
		}
		if message != "" && message != last {
			m.logf("semantic metric slots not assigned: %s", message)
		}
		last = message
		wait, cancel := context.WithTimeout(ctx, gatewayMetricSlotInterval)
		_, err := events.Next(wait)
		cancel()
		if err != nil && (ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded)) {
			return
		}
	}
}
