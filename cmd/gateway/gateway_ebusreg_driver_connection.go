package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync/atomic"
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

var activeHeatingConnection *heatingConnection

// A configured lender owns the retained views even before the instance starts
// and between generations, when Lent reports false.
func ownedHeatingBusSource() gatewaycore.OwnedBusReadSource {
	factory := heatingFactory()
	if factory == nil || activeHeatingConnection != nil {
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

type heatingConnection struct {
	ready       chan struct{}
	scanRelease <-chan struct{}
	registry    any
	bus         any
	transport   any
	router      any
	refresh     func() int
	passive     func() string
	sink        heatingDocumentSink
	busView     atomic.Pointer[graphql.Builder]
}

func newHeatingConnection() *heatingConnection {
	return &heatingConnection{ready: make(chan struct{})}
}

func (connection *heatingConnection) lend(ctx context.Context) (any, any, any, any, func() int, func() string, error) {
	select {
	case <-ctx.Done():
		return nil, nil, nil, nil, nil, nil, ctx.Err()
	case <-connection.ready:
	}
	factory := heatingFactory()
	if err := factory.AttachLentStartupScanBarrier(heatingInstanceKey, connection.scanRelease); err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	if err := factory.AwaitAdmission(heatingInstanceKey); err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	return connection.registry, connection.bus, connection.transport, connection.router, connection.refresh, connection.passive, nil
}

func (connection *heatingConnection) publish(api *gatewayAPIComposition, scanRelease <-chan struct{}) error {
	factory := heatingFactory()
	if err := factory.AttachDocumentSink(heatingInstanceKey, &connection.sink); err != nil {
		return err
	}
	if passiveObserveFirstConfigured(*api.cfg) && api.deduplicator != nil {
		var lane interface {
			AttachLentLane(func(any) error, func(any)) func()
		} = api.deduplicator
		if err := factory.AttachLentPassive(heatingInstanceKey, lane.AttachLentLane); err != nil {
			return err
		}
	}
	store := api.busObservability
	if store != nil {
		if err := factory.AttachLentWatchEfficiency(heatingInstanceKey, func(doc []byte) {
			logHeatingFailure("read metrics", gatewaycore.ObserveLentWatchRead(store, doc))
		}, func(doc []byte) {
			logHeatingFailure("direct apply metrics", gatewaycore.ObserveLentWatchDirectApply(store, doc))
		}); err != nil {
			return err
		}
		connection.passive = func() string {
			return store.Snapshot().Summary.Status.Capability.PassiveState
		}
	}
	gateway := api.gateway
	connection.registry, connection.bus, connection.transport = gateway.Registry, gateway.Bus, gateway.Transport
	if gateway.Router != nil {
		connection.router = gateway.Router
	}
	connection.refresh = gateway.RefreshRouterPlanes
	connection.scanRelease = scanRelease
	connection.sink = heatingDocumentSink{provider: api.semanticRuntime.Provider(), hub: api.hub}
	connection.busView.Store(api.builder)
	close(connection.ready)
	return nil
}

func heatingHostInstance(cfg gatewaycore.Config, enabled bool) gatewayHostInstance {
	transportConfig := cfg.TransportConfig
	transport, err := json.Marshal(map[string]any{
		"protocol": transportConfig.Protocol, "network": transportConfig.Network, "address": transportConfig.Address,
		"read_timeout": transportConfig.ReadTimeout.String(), "write_timeout": transportConfig.WriteTimeout.String(),
		"dial_timeout": transportConfig.DialTimeout.String(),
	})
	if err != nil {
		panic(err)
	}
	options, err := json.Marshal(map[string]any{
		"scan": false, "semantic_cache_path": cfg.SemanticCachePath,
		"state_interval": cfg.SemanticStateInterval.String(), "config_interval": cfg.SemanticConfigInterval.String(),
		"discovery_interval": cfg.SemanticDiscoveryInterval.String(), "energy_interval": cfg.SemanticEnergyInterval.String(),
		"request_timeout": cfg.SemanticRequestTimeout.String(), "dhw_stale_ttl": cfg.SemanticDHWStaleTTL.String(),
		"regulator_recheck_interval":         cfg.SemanticRegulatorRecheckInterval.String(),
		"regulator_absence_grace":            cfg.SemanticRegulatorAbsenceGrace.String(),
		"read_breaker_open_cooldown":         cfg.SemanticReadBreakerOpenCooldown.String(),
		"read_breaker_failure_budget":        cfg.SemanticReadBreakerFailureBudget,
		"read_breaker_half_open_probe_limit": cfg.SemanticReadBreakerHalfOpenProbeLimit,
		"zone_presence_miss_threshold":       cfg.SemanticZonePresenceMissThreshold,
		"zone_presence_hit_threshold":        cfg.SemanticZonePresenceHitThreshold,
		"observe_first":                      cfg.ObserveFirstEnabled, "passive_state_direct_apply": cfg.PassiveStateDirectApply,
		"passive_config_direct_apply": cfg.PassiveConfigDirectApply, "external_write_policy": cfg.ExternalWritePolicy,
		"broadcast_listen": cfg.BroadcastListen,
	})
	if err != nil {
		panic(err)
	}
	return gatewayHostInstance{
		Kind: heatingKind, Instance: heatingInstanceKey, Enabled: enabled, Options: options,
		Transport: transport, statusID: heatingStatusID,
	}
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

func admitHeatingWithHub(source, companion byte, hub *semhub.Hub, handle *semhub.Handle, owner runtimecontrol.DriverID, qualification string) error {
	declare := func(asset semreg.AssetID, source semreg.SourceID, validators []semreg.PackValidator, fenced func(semreg.Snapshot) error) error {
		_, err := hub.Declare(semhub.AssetSpec{
			AssetID: asset, SourceID: source, Driver: string(owner),
			Validators: validators, Graph: semanticFamilyGraph(semanticFamilyThermal),
			OnControl: func(event semhub.ControlEvent) error { return fenced(event.View.Snapshot) },
		})
		return err
	}
	begin := func(authority any, asset semreg.AssetID) (any, error) {
		current, ok := authority.(*semhub.Handle)
		if !ok || current != handle {
			return nil, errors.New("heating publication authority changed")
		}
		tx, err := hub.Begin(current, asset)
		if err != nil {
			return nil, err
		}
		return heatingTransaction{tx}, nil
	}
	snapshot := func(asset semreg.AssetID) (semreg.Snapshot, error) {
		view, err := hub.Inspect(asset)
		return view.Snapshot, err
	}
	return heatingFactory().AdmitLentBoilerFlow(heatingInstanceKey, source, companion, handle, qualification, declare, begin, hub.ReadAdmitted, snapshot)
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
