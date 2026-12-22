package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/m8sourcestate"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const heatingInstanceKey = "primary"
const heatingKind = "ebusreg"
const heatingStatusID runtimecontrol.DriverID = heatingKind + "." + heatingInstanceKey

// ownedHeatingBusSource returns the factory whose instance owns the bus
// observations. A lent instance has no such views.
func ownedHeatingBusSource() gatewaycore.OwnedBusReadSource {
	factory := heatingFactory()
	if factory == nil {
		return nil
	}
	lent, _ := factory.Lent(heatingInstanceKey)
	if lent {
		return nil
	}
	return factory
}

func newOwnedHeatingObservability(cfg gatewaycore.Config, source gatewaycore.OwnedBusReadSource) *gatewaycore.BusObservabilityStore {
	return gatewaycore.NewOwnedBusObservabilityStore(cfg, source, heatingInstanceKey)
}

var heatingRef = life.Ref{Driver: driver.DriverKind(heatingKind), Instance: heatingInstanceKey}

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

type captureInputHold struct{}

func (captureInputHold) CaptureLeafPromotion(context.Context, mcp.LeafPromotionCaptureRequest) mcp.LeafPromotionCaptureReceipt {
	return mcp.LeafPromotionCaptureReceipt{Category: mcp.LeafPromotionCaptureLiveInputHold}
}

func logHeatingFailure(action string, err error) {
	if err != nil {
		log.Print(fmt.Errorf("heating %s: %w", action, err))
	}
}

type heatingTransaction struct{ *semhub.Tx }

func (tx heatingTransaction) Apply(batch semreg.PublicationBatch, monotonic semreg.MonotonicPoint) error {
	_, _, err := tx.Tx.Apply(batch, monotonic)
	return err
}

func (tx heatingTransaction) Commit() error {
	_, err := tx.Tx.Commit(nil)
	return err
}

type heatingWriter struct {
	heatingCommandRouting
	zone func(context.Context, int, int, []heatingProgramSlot) (*heatingProgramResult, error)
	dhw  func(context.Context, int, []heatingProgramSlot) (*heatingProgramResult, error)
}

func newHeatingWriter(routing heatingCommandRouting) heatingWriter {
	factory := heatingFactory()
	return heatingWriter{
		heatingCommandRouting: routing,
		zone:                  bindHeatingZone(factory.SetZoneTimeProgram),
		dhw:                   bindHeatingDay(factory.SetDhwTimeProgram),
	}
}

func (heatingWriter) SetBoilerConfig(ctx context.Context, field, value string) heatingConfigResult {
	result, err := heatingFactory().SetBoilerConfig(heatingInstanceKey, ctx, field, value)
	if err != nil {
		return heatingConfigResult{Error: err.Error()}
	}
	return heatingConfigResult{Success: result.Success, Error: result.Error}
}

func (heatingWriter) SetSystemConfig(ctx context.Context, field, value string) heatingConfigResult {
	result, err := heatingFactory().SetSystemConfig(heatingInstanceKey, ctx, field, value)
	if err != nil {
		return heatingConfigResult{Error: err.Error()}
	}
	return heatingConfigResult{Success: result.Success, Error: result.Error}
}

type heatingMCPConfigWriter struct {
	heatingCommandRouting
	writer heatingWriter
}

type heatingCommandRouting func() (m8sourcestate.CommandRoutingFragment, error)

func (read heatingCommandRouting) M8CommandRoutingState() (m8sourcestate.CommandRoutingFragment, error) {
	return read()
}

func (w heatingMCPConfigWriter) SetBoilerConfig(ctx context.Context, field, value string) mcp.ConfigSetResult {
	return mcpConfigSetResult(w.writer.SetBoilerConfig(ctx, field, value))
}

func (w heatingMCPConfigWriter) SetSystemConfig(ctx context.Context, field, value string) mcp.ConfigSetResult {
	return mcpConfigSetResult(w.writer.SetSystemConfig(ctx, field, value))
}

func (writer heatingWriter) SetZoneTimeProgram(ctx context.Context, zone, weekday int, slots []heatingProgramSlot) (*heatingProgramResult, error) {
	return writer.zone(ctx, zone, weekday, slots)
}

func (writer heatingWriter) SetDhwTimeProgram(ctx context.Context, weekday int, slots []heatingProgramSlot) (*heatingProgramResult, error) {
	return writer.dhw(ctx, weekday, slots)
}

func bindHeatingZone[S, R any](call func(driver.InstanceKey, context.Context, int, int, []S) (R, error)) func(context.Context, int, int, []heatingProgramSlot) (*heatingProgramResult, error) {
	return func(ctx context.Context, zone, day int, slots []heatingProgramSlot) (*heatingProgramResult, error) {
		return callHeatingProgram(slots, func(converted []S) (R, error) {
			return call(heatingInstanceKey, ctx, zone, day, converted)
		})
	}
}

func bindHeatingDay[S, R any](call func(driver.InstanceKey, context.Context, int, []S) (R, error)) func(context.Context, int, []heatingProgramSlot) (*heatingProgramResult, error) {
	return func(ctx context.Context, day int, slots []heatingProgramSlot) (*heatingProgramResult, error) {
		return callHeatingProgram(slots, func(converted []S) (R, error) {
			return call(heatingInstanceKey, ctx, day, converted)
		})
	}
}

func callHeatingProgram[S, R any](slots []heatingProgramSlot, call func([]S) (R, error)) (*heatingProgramResult, error) {
	var wireSlots []mcp.TimeProgramSlot
	if slots != nil {
		wireSlots = make([]mcp.TimeProgramSlot, len(slots))
		for i, slot := range slots {
			wireSlots[i] = mcp.TimeProgramSlot(slot)
		}
	}
	input, err := convertHeatingValue[[]S](wireSlots)
	if err != nil {
		return nil, err
	}
	result, err := call(input)
	wireResult, decodeErr := convertHeatingValue[*mcp.TimeProgramWriteResult](result)
	if wireResult == nil || decodeErr != nil {
		return nil, errors.Join(err, decodeErr)
	}
	out := &heatingProgramResult{Success: wireResult.Success, Error: wireResult.Error}
	if wireResult.SlotResults != nil {
		out.SlotResults = make([]heatingProgramSlotResult, len(wireResult.SlotResults))
		for i, slot := range wireResult.SlotResults {
			out.SlotResults[i] = heatingProgramSlotResult(slot)
		}
	}
	return out, err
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
	Lent(string) (bool, error)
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
