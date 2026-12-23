package graphql

import (
	"context"
	"fmt"
	"sync"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
)

// broadcastBufferSize buffers bursts so publications never block on slow clients.
const broadcastBufferSize = 16

type broadcastSubscriber struct {
	id        uint64
	ch        chan interface{}
	closeOnce sync.Once
}

func (sub *broadcastSubscriber) close() {
	sub.closeOnce.Do(func() { close(sub.ch) })
}

type BroadcastHub struct {
	mu         sync.RWMutex
	zoneSubs   map[uint64]*broadcastSubscriber
	dhwSubs    map[uint64]*broadcastSubscriber
	energySubs map[uint64]*broadcastSubscriber
	boilerSubs map[uint64]*broadcastSubscriber
	radioSubs  map[uint64]*broadcastSubscriber
	nextID     uint64
}

func NewBroadcastHub(func()) *BroadcastHub {
	return &BroadcastHub{
		zoneSubs:   make(map[uint64]*broadcastSubscriber),
		dhwSubs:    make(map[uint64]*broadcastSubscriber),
		energySubs: make(map[uint64]*broadcastSubscriber),
		boilerSubs: make(map[uint64]*broadcastSubscriber),
		radioSubs:  make(map[uint64]*broadcastSubscriber),
	}
}

func (hub *BroadcastHub) SubscribeZones(ctx context.Context) (chan interface{}, error) {
	return hub.subscribeSemantic(ctx, hub.zoneSubs)
}

func (hub *BroadcastHub) SubscribeDHW(ctx context.Context) (chan interface{}, error) {
	return hub.subscribeSemantic(ctx, hub.dhwSubs)
}

func (hub *BroadcastHub) SubscribeEnergy(ctx context.Context) (chan interface{}, error) {
	return hub.subscribeSemantic(ctx, hub.energySubs)
}

func (hub *BroadcastHub) PublishZoneUpdate(zone Zone) {
	hub.publishSemantic(hub.zoneSubs, zone)
}

func (hub *BroadcastHub) PublishDHWUpdate(status *DhwStatus) {
	if status == nil {
		return
	}
	hub.publishSemantic(hub.dhwSubs, status)
}

func (hub *BroadcastHub) PublishEnergyUpdate(totals *EnergyTotals) {
	if totals == nil {
		return
	}
	hub.publishSemantic(hub.energySubs, totals)
}

func (hub *BroadcastHub) SubscribeBoiler(ctx context.Context) (chan interface{}, error) {
	return hub.subscribeSemantic(ctx, hub.boilerSubs)
}

func (hub *BroadcastHub) SubscribeRadioDevices(ctx context.Context) (chan interface{}, error) {
	return hub.subscribeSemantic(ctx, hub.radioSubs)
}

func (hub *BroadcastHub) PublishBoilerStatusUpdate(status *BoilerStatus) {
	if status == nil {
		return
	}
	hub.publishSemantic(hub.boilerSubs, status)
}

func (hub *BroadcastHub) PublishRadioDevicesUpdate(devices []RadioDevice) {
	out := make([]RadioDevice, len(devices))
	for i, device := range devices {
		out[i] = cloneRadioDevice(device)
	}
	hub.publishSemantic(hub.radioSubs, out)
}

func (hub *BroadcastHub) subscribeSemantic(ctx context.Context, subscribers map[uint64]*broadcastSubscriber) (chan interface{}, error) {
	if hub == nil {
		return nil, fmt.Errorf("broadcast hub missing: %w", ebuserrors.ErrInvalidPayload)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	sub := &broadcastSubscriber{
		ch: make(chan interface{}, broadcastBufferSize),
	}

	hub.mu.Lock()
	hub.nextID++
	sub.id = hub.nextID
	subscribers[sub.id] = sub
	id := sub.id
	hub.mu.Unlock()

	go func(id uint64) {
		<-ctx.Done()
		hub.removeSemanticSubscriber(subscribers, id)
	}(id)

	return sub.ch, nil
}

func (hub *BroadcastHub) removeSemanticSubscriber(subscribers map[uint64]*broadcastSubscriber, id uint64) {
	if hub == nil {
		return
	}
	hub.mu.Lock()
	sub := subscribers[id]
	delete(subscribers, id)
	hub.mu.Unlock()

	if sub != nil {
		sub.close()
	}
}

func (hub *BroadcastHub) publishSemantic(subscribers map[uint64]*broadcastSubscriber, payload any) {
	if hub == nil {
		return
	}

	hub.mu.RLock()
	list := make([]*broadcastSubscriber, 0, len(subscribers))
	for _, sub := range subscribers {
		list = append(list, sub)
	}
	hub.mu.RUnlock()

	for _, sub := range list {
		select {
		case sub.ch <- payload:
		default:
		}
	}
}
