package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const heatingInstanceKey = "primary"
const heatingKind = "ebusreg"
const heatingStatusID runtimecontrol.DriverID = heatingKind + "." + heatingInstanceKey

func newOwnedHeatingObservability(cfg gatewaycore.Config, source gatewaycore.OwnedBusReadSource) *gatewaycore.BusObservabilityStore {
	return gatewaycore.NewOwnedBusObservabilityStore(cfg, source, heatingInstanceKey)
}

var heatingRef = life.Ref{Driver: driver.DriverKind(heatingKind), Instance: heatingInstanceKey}

func bindHeatingGraphQLMethod(runtime *tree.Tree, installation string) (graphql.TypedMethodBinding, error) {
	segment, err := tree.NativeSegment(heatingKind, "invoke")
	if err != nil {
		return graphql.TypedMethodBinding{}, err
	}
	key := tree.Key{
		Node:  tree.NodePath{Installation: installation, Driver: heatingRef.Driver, Instance: heatingRef.Instance},
		Facet: tree.KeywordMethods, Domain: tree.KeywordNative, Segment: segment,
	}
	ref := tree.MethodRef(key.String())
	binding, err := runtime.BindTypedMethod(ref, heatingKind, heatingKind+".invoke.typed")
	return graphql.TypedMethodBinding{Ref: ref, Method: binding}, err
}

func (host *gatewayHost) hasHeatingDeclaration() bool {
	if host == nil || host.declarations == nil {
		return false
	}
	_, declared := host.declarations.refs[heatingStatusID]
	return declared
}

type heatingDocumentSink struct {
	provider *graphql.LiveSemanticProvider
	hub      *graphql.BroadcastHub
}

func (sink *heatingDocumentSink) Retained(plane string, fromCache bool, doc []byte) {
	if err := sink.provider.ApplyRetainedDocument(plane, fromCache, doc); err != nil {
		sink.Undeliverable(plane, err)
	}
}

func (sink *heatingDocumentSink) Published(plane string, doc []byte) {
	if err := sink.hub.PublishDocument(plane, doc); err != nil {
		sink.Undeliverable(plane, err)
	}
}

func (sink *heatingDocumentSink) NoSupportedHeatSourcePath(active bool) {
	sink.provider.SetNoSupportedHeatSourcePath(active)
}

func (sink *heatingDocumentSink) EnergyClock(clock func() time.Time) {
	sink.provider.SetEnergyClock(clock)
}

func (*heatingDocumentSink) EnergyReadReference(ctx context.Context) time.Time {
	return graphql.EnergyReadReference(ctx)
}

func (sink *heatingDocumentSink) LifetimeEnergy(channel, usage string, kwh float64) {
	sink.LifetimeEnergyAt(channel, usage, kwh, time.Time{})
}

func (sink *heatingDocumentSink) LifetimeEnergyAt(channel, usage string, kwh float64, observedAt time.Time) {
	sink.provider.ApplyEnergyFromRegisterAt(sink.provider.EnergyLifetimeKey(channel, usage), kwh, observedAt)
}

func (sink *heatingDocumentSink) WindowEnergy(channel, usage, period, label string, ref time.Time, kwh float64) {
	sink.WindowEnergyAt(channel, usage, period, label, ref, kwh, time.Time{})
}

func (sink *heatingDocumentSink) WindowEnergyAt(channel, usage, period, label string, ref time.Time, kwh float64, observedAt time.Time) {
	sink.provider.ApplyEnergyFromRegisterAt(sink.provider.EnergyWindowKeyAt(channel, usage, period, label, ref), kwh, observedAt)
}

func (sink *heatingDocumentSink) Broadcast(plane string, values map[string]any) {
	sink.BroadcastAt(plane, values, time.Time{})
}

func (sink *heatingDocumentSink) BroadcastAt(plane string, values map[string]any, observedAt time.Time) {
	sink.provider.ApplyBroadcastDocument(plane, values, observedAt)
}

func (*heatingDocumentSink) Undeliverable(plane string, err error) {
	log.Printf("heating publication %q: %v", plane, err)
}

func logHeatingFailure(action string, err error) {
	if err != nil {
		log.Print(fmt.Errorf("heating %s: %w", action, err))
	}
}

// heatingTransaction is a hub transaction whose commit also reaches the driver
// host under the authority its binding was given.
type heatingTransaction struct {
	*semhub.Tx
	host  *hostPublication
	owned *hostAuthority
}

func (tx heatingTransaction) Apply(batch semreg.PublicationBatch, monotonic semreg.MonotonicPoint) error {
	_, _, err := tx.Tx.Apply(batch, monotonic)
	return err
}

func (tx heatingTransaction) Commit() error {
	return tx.host.commit(tx.owned, tx.Tx)
}

func convertHeatingValue[T any](value any) (T, error) {
	var result T
	doc, err := json.Marshal(value)
	if err == nil {
		err = json.Unmarshal(doc, &result)
	}
	return result, err
}

// The registry uses a typed key for startup conditions and string keys for the
// adapter views. Bind both to the same instance for status consumers.
type heatingStatusViews interface {
	Condition(driver.InstanceKey) string
	ProxyReady(string) (bool, error)
}

type heatingStatusFactory struct {
	heatingStatusViews
}

func (factory heatingStatusFactory) Condition(key string) string {
	return factory.heatingStatusViews.Condition(driver.InstanceKey(key))
}

func (host *gatewayHost) heatingObservedState() string {
	if !host.hasHeatingDeclaration() {
		return ""
	}
	status, err := host.declarations.snapshot(heatingRef)
	if err != nil {
		return ""
	}
	return string(status.ObservedState)
}
