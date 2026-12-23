package ebusgateway

import (
	"fmt"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
)

type WatchFamily string

const (
	WatchFamilyB509 WatchFamily = "B509"
	WatchFamilyB516 WatchFamily = "B516"
	WatchFamilyB524 WatchFamily = "B524"
	WatchFamilyB555 WatchFamily = "B555"
)

type WatchSemanticClass string

const (
	WatchSemanticClassState     WatchSemanticClass = "state"
	WatchSemanticClassConfig    WatchSemanticClass = "config"
	WatchSemanticClassDiscovery WatchSemanticClass = "discovery"
	WatchSemanticClassDebug     WatchSemanticClass = "debug"
)

type WatchFreshnessProfile string

const (
	WatchFreshnessProfileStateFast WatchFreshnessProfile = "state_fast"
	WatchFreshnessProfileStateSlow WatchFreshnessProfile = "state_slow"
	WatchFreshnessProfileConfig    WatchFreshnessProfile = "config"
	WatchFreshnessProfileDiscovery WatchFreshnessProfile = "discovery"
	WatchFreshnessProfileDebug     WatchFreshnessProfile = "debug"
)

type WatchCorrelationPolicy string

const (
	WatchCorrelationPolicyRequestResponse   WatchCorrelationPolicy = "request_response"
	WatchCorrelationPolicyBroadcastSelector WatchCorrelationPolicy = "broadcast_selector"
	WatchCorrelationPolicyRecordInvalidate  WatchCorrelationPolicy = "record_and_invalidate"
	WatchCorrelationPolicyRecordOnly        WatchCorrelationPolicy = "record_only"
	WatchCorrelationPolicyInvalidateOnly    WatchCorrelationPolicy = "invalidate_only"
)

type WatchDirectApplyPolicy string

const (
	WatchDirectApplyPolicyNever           WatchDirectApplyPolicy = "never"
	WatchDirectApplyPolicyStateDefault    WatchDirectApplyPolicy = "state_default"
	WatchDirectApplyPolicyConfigOptIn     WatchDirectApplyPolicy = "config_opt_in"
	WatchDirectApplyPolicyEnergyMergeOnly WatchDirectApplyPolicy = "energy_merge_only"
)

type WatchObservationState string

const (
	WatchObservationStateActive      WatchObservationState = "active"
	WatchObservationStateInactive    WatchObservationState = "inactive"
	WatchObservationStateCatalogMiss WatchObservationState = "catalog_miss"
)

type WatchKey interface {
	fmt.Stringer
	Canonical() string
	Family() WatchFamily
}

type B524WatchKey struct {
	Target          byte
	Opcode          byte
	Group           byte
	Instance        byte
	RegisterAddress uint16
}

func NewB524WatchKey(target, opcode, group, instance byte, registerAddress uint16) B524WatchKey {
	return B524WatchKey{
		Target:          target,
		Opcode:          opcode,
		Group:           group,
		Instance:        instance,
		RegisterAddress: registerAddress,
	}
}

func (key B524WatchKey) Canonical() string {
	return fmt.Sprintf("b524:%02x:%02x:%02x:%02x:%04x", key.Target, key.Opcode, key.Group, key.Instance, key.RegisterAddress)
}

func (key B524WatchKey) String() string {
	return key.Canonical()
}

func (key B524WatchKey) Family() WatchFamily {
	return WatchFamilyB524
}

type B509WatchKey struct {
	Target          byte
	RegisterAddress uint16
}

func NewB509WatchKey(target byte, registerAddress uint16) B509WatchKey {
	return B509WatchKey{
		Target:          target,
		RegisterAddress: registerAddress,
	}
}

func (key B509WatchKey) Canonical() string {
	return fmt.Sprintf("b509:%02x:%04x", key.Target, key.RegisterAddress)
}

func (key B509WatchKey) String() string {
	return key.Canonical()
}

func (key B509WatchKey) Family() WatchFamily {
	return WatchFamilyB509
}

type B516WatchKey struct {
	Target byte
	Period byte
	Source byte
	Usage  byte
}

func NewB516WatchKey(target, period, source, usage byte) B516WatchKey {
	return B516WatchKey{
		Target: target,
		Period: period,
		Source: source,
		Usage:  usage,
	}
}

func (key B516WatchKey) Canonical() string {
	return fmt.Sprintf("b516:%02x:%02x:%02x:%02x", key.Target, key.Period, key.Source, key.Usage)
}

func (key B516WatchKey) String() string {
	return key.Canonical()
}

func (key B516WatchKey) Family() WatchFamily {
	return WatchFamilyB516
}

type B555WatchKey struct {
	Target byte
	Opcode byte
	Zone   byte
	HC     byte

	Weekday    byte
	Slot       byte
	HasWeekday bool
	HasSlot    bool
}

func NewB555ProgramWatchKey(target, opcode, zone, hc byte) B555WatchKey {
	return B555WatchKey{
		Target: target,
		Opcode: opcode,
		Zone:   zone,
		HC:     hc,
	}
}

func NewB555WatchKey(target, opcode, zone, hc, weekday, slot byte) B555WatchKey {
	return B555WatchKey{
		Target:     target,
		Opcode:     opcode,
		Zone:       zone,
		HC:         hc,
		Weekday:    weekday,
		Slot:       slot,
		HasWeekday: true,
		HasSlot:    true,
	}
}

func (key B555WatchKey) Canonical() string {
	canonical := fmt.Sprintf(
		"b555:%02x:%02x:%02x:%02x:%02x:%02x",
		key.Target,
		key.Opcode,
		key.Zone,
		key.HC,
		b555SelectorByte(key.HasWeekday, key.Weekday),
		b555SelectorByte(key.HasSlot, key.Slot),
	)
	if b555WatchKeySelectorsValid(key) {
		return canonical
	}
	return fmt.Sprintf(
		"%s:raw:%d:%02x:%d:%02x",
		canonical,
		b555BoolByte(key.HasWeekday),
		key.Weekday,
		b555BoolByte(key.HasSlot),
		key.Slot,
	)
}

func (key B555WatchKey) String() string {
	return key.Canonical()
}

func (key B555WatchKey) Family() WatchFamily {
	return WatchFamilyB555
}

type WatchDescriptor struct {
	Key               WatchKey
	SemanticClass     WatchSemanticClass
	FreshnessProfile  WatchFreshnessProfile
	DecoderID         string
	CorrelationPolicy WatchCorrelationPolicy
	DirectApplyPolicy WatchDirectApplyPolicy
	FreshnessTTL      *time.Duration
}

type WatchObservation struct {
	State         WatchObservationState
	Descriptor    WatchDescriptor
	HasDescriptor bool
}

func PassiveWatchKeyFromEvent(event PassiveClassifiedEvent) (WatchKey, bool) {
	if !event.HasRequest {
		return nil, false
	}
	return PassiveWatchKeyFromFrame(event.Request)
}

func PassiveWatchKeyFromFrame(frame protocol.Frame) (WatchKey, bool) {
	switch {
	case frame.Primary == 0xB5 && frame.Secondary == 0x24:
		return parsePassiveB524WatchKey(frame)
	case frame.Primary == 0xB5 && frame.Secondary == 0x09:
		return parsePassiveB509WatchKey(frame)
	default:
		return nil, false
	}
}

func parsePassiveB524WatchKey(frame protocol.Frame) (WatchKey, bool) {
	if len(frame.Data) < 6 {
		return nil, false
	}
	opcode := frame.Data[0]
	if opcode != 0x02 && opcode != 0x06 {
		return nil, false
	}
	addr := uint16(frame.Data[4]) | uint16(frame.Data[5])<<8
	return NewB524WatchKey(frame.Target, opcode, frame.Data[2], frame.Data[3], addr), true
}

func parsePassiveB509WatchKey(frame protocol.Frame) (WatchKey, bool) {
	if len(frame.Data) < 3 {
		return nil, false
	}
	switch frame.Data[0] {
	case 0x0D, 0x29, 0x0E:
	default:
		return nil, false
	}
	addr := uint16(frame.Data[1])<<8 | uint16(frame.Data[2])
	return NewB509WatchKey(frame.Target, addr), true
}

func b555SelectorByte(set bool, value byte) byte {
	if !set {
		return 0xFF
	}
	return value
}

func b555BoolByte(value bool) byte {
	if value {
		return 1
	}
	return 0
}

func b555WatchKeySelectorsValid(key B555WatchKey) bool {
	if key.HasWeekday != key.HasSlot {
		return false
	}
	if !key.HasWeekday {
		return key.Weekday == 0x00 && key.Slot == 0x00
	}
	return key.Weekday != 0xFF && key.Slot != 0xFF
}

func cloneWatchKey(key WatchKey) (WatchKey, error) {
	switch typed := key.(type) {
	case B509WatchKey:
		return typed, nil
	case *B509WatchKey:
		if typed == nil {
			return nil, fmt.Errorf("watch descriptor contains nil *B509WatchKey")
		}
		return *typed, nil
	case B516WatchKey:
		return typed, nil
	case *B516WatchKey:
		if typed == nil {
			return nil, fmt.Errorf("watch descriptor contains nil *B516WatchKey")
		}
		return *typed, nil
	case B524WatchKey:
		return typed, nil
	case *B524WatchKey:
		if typed == nil {
			return nil, fmt.Errorf("watch descriptor contains nil *B524WatchKey")
		}
		return *typed, nil
	case B555WatchKey:
		return typed, nil
	case *B555WatchKey:
		if typed == nil {
			return nil, fmt.Errorf("watch descriptor contains nil *B555WatchKey")
		}
		return *typed, nil
	default:
		return nil, fmt.Errorf("watch descriptor key type %T is not supported for immutable catalog storage", key)
	}
}

func mustCloneWatchKey(key WatchKey) WatchKey {
	cloned, err := cloneWatchKey(key)
	if err != nil {
		panic(err)
	}
	return cloned
}
