package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"expvar"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"time"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
	"github.com/Project-Helianthus/helianthus-gateway/internal/processmetrics"
)

// Prometheus-style expvar metrics for adapter hardware telemetry.
var (
	adapterInfoSupported    = processmetrics.Registered("ebus_adapter_info_supported", expvar.NewInt)
	adapterInfoHealth       = processmetrics.Registered("ebus_adapter_info_health", expvar.NewInt)
	adapterTemperatureC     = processmetrics.Registered("ebus_adapter_temperature_celsius", expvar.NewFloat)
	adapterSupplyVoltageMV  = processmetrics.Registered("ebus_adapter_supply_voltage_millivolts", expvar.NewFloat)
	adapterBusVoltageMaxDV  = processmetrics.Registered("ebus_adapter_bus_voltage_max_decivolts", expvar.NewFloat)
	adapterBusVoltageMinDV  = processmetrics.Registered("ebus_adapter_bus_voltage_min_decivolts", expvar.NewFloat)
	adapterWiFiRSSIDBm      = processmetrics.Registered("ebus_adapter_wifi_rssi_dbm", expvar.NewFloat)
	adapterRestartCount     = processmetrics.Registered("ebus_adapter_restart_count", expvar.NewFloat)
	adapterInfoQueriesTotal = processmetrics.Registered("ebus_adapter_info_queries_total", expvar.NewMap)
)

var errAdapterInfoUnsupported = errors.New("adapter info unsupported")

// vaillantAdapterInfo is the native adapter hardware info that the adapter
// info state hands to its sink after each refresh cycle. identity is a
// detached copy of the parsed version, nil while no version is known; the
// zero value carries no identity and no telemetry.
type vaillantAdapterInfo struct {
	identity       *transport.AdapterVersion
	hardwareID     string
	hardwareConfig string

	temperatureC *float64
	supplyMV     *int
	busMaxDV     *int
	busMinDV     *int
	resetCause   *string
	resetCode    *byte
	restartCount *byte
	wifiRSSI     *int

	lastIdentity  time.Time
	lastTelemetry time.Time
}

// vaillantAdapterInfoSink receives the native adapter hardware info; the
// publication owner maps it to its published form.
type vaillantAdapterInfoSink interface {
	publishAdapterInfo(info vaillantAdapterInfo)
}

// vaillantAdapterInfoState queries the adapter's hardware identity and
// telemetry and keeps the adapter expvars current. mu guards every field
// below it and serializes the hand-over to the sink.
type vaillantAdapterInfoState struct {
	mu sync.Mutex

	bus  *protocol.Bus
	sink vaillantAdapterInfoSink

	identity *transport.AdapterVersion
	hwID     string
	hwConfig string

	tempC        *float64
	supplyMV     *int
	busMaxDV     *int
	busMinDV     *int
	resetCause   *string
	resetCode    *byte
	restartCount *byte
	wifiRSSI     *int

	lastIdentity  time.Time
	lastTelemetry time.Time
}

func newVaillantAdapterInfoState(bus *protocol.Bus, rawTransport transport.RawTransport, sink vaillantAdapterInfoSink) *vaillantAdapterInfoState {
	state := &vaillantAdapterInfoState{
		bus:  bus,
		sink: sink,
	}
	if sink != nil {
		sink.publishAdapterInfo(vaillantAdapterInfo{})
	}
	if _, ok := rawTransport.(transport.InfoRequester); !ok {
		adapterInfoSupported.Set(0)
		adapterInfoHealth.Set(0)
		state.clearTelemetry()
	}
	return state
}

func (s *vaillantAdapterInfoState) run(ctx context.Context) {
	if s == nil {
		return
	}

	s.refreshCycle(ctx)

	const baseInterval = 30 * time.Second
	const jitter = 5 * time.Second

	for {
		// Symmetric jitter (±5s) to avoid thundering-herd without biasing cadence.
		interval := baseInterval - jitter + time.Duration(rand.Int63n(int64(2*jitter)))
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			s.refreshCycle(ctx)
		}
	}
}

func (s *vaillantAdapterInfoState) refreshCycle(ctx context.Context) {
	if s == nil {
		return
	}
	if s.needsIdentityRefresh() {
		s.refreshIdentity(ctx)
	}
	s.refreshTelemetry(ctx)
	s.publish()
}

func (s *vaillantAdapterInfoState) needsIdentityRefresh() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.identity == nil {
		return true
	}
	if !s.identity.SupportsInfo {
		return false
	}
	if s.hwID == "" || s.hwConfig == "" {
		return true
	}
	return s.identity.SupportsInfoID(transport.AdapterInfoResetInfo) && s.restartCount == nil
}

func (s *vaillantAdapterInfoState) refreshIdentity(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := s.queryInfo(ctx, transport.AdapterInfoVersion)
	if err != nil {
		if errors.Is(err, errAdapterInfoUnsupported) {
			adapterInfoSupported.Set(0)
			adapterInfoHealth.Set(0)
			s.clearTelemetry()
			return
		}
		log.Printf("adapter_info: version query failed: %v", err)
		s.invalidateIdentity()
		adapterInfoHealth.Set(0)
		return
	}
	version, err := transport.ParseAdapterVersion(data)
	if err != nil {
		log.Printf("adapter_info: version parse failed: %v", err)
		s.invalidateIdentity()
		adapterInfoHealth.Set(0)
		return
	}

	// Clear gated fields when capabilities change (e.g. adapter reboot
	// from 8-byte to 5-byte firmware, or WiFi to non-WiFi).
	if s.identity != nil {
		if s.identity.HasBootloader && !version.HasBootloader {
			s.resetCause = nil
			s.resetCode = nil
			s.restartCount = nil
			adapterRestartCount.Set(0)
		}
		if s.identity.IsWiFi && !version.IsWiFi {
			s.wifiRSSI = nil
			adapterWiFiRSSIDBm.Set(0)
		}
	}

	s.identity = &version
	adapterInfoSupported.Set(boolToInt64(version.SupportsInfo))
	s.lastIdentity = time.Now()

	if !version.SupportsInfo {
		s.clearTelemetry()
		adapterInfoHealth.Set(1)
		return
	}

	if hwData, err := s.queryInfo(ctx, transport.AdapterInfoHardwareID); err == nil {
		s.hwID = hex.EncodeToString(hwData)
	} else {
		log.Printf("adapter_info: hw_id query failed: %v", err)
		s.hwID = ""
	}

	if confData, err := s.queryInfo(ctx, transport.AdapterInfoHardwareConf); err == nil {
		s.hwConfig = hex.EncodeToString(confData)
	} else {
		log.Printf("adapter_info: hw_config query failed: %v", err)
		s.hwConfig = ""
	}

	if version.SupportsInfoID(transport.AdapterInfoResetInfo) {
		if data, err := s.queryInfo(ctx, transport.AdapterInfoResetInfo); err == nil {
			if info, err := transport.ParseAdapterResetInfo(data); err == nil {
				s.resetCause = &info.Cause
				s.resetCode = &info.CauseCode
				s.restartCount = &info.RestartCount
				adapterRestartCount.Set(float64(info.RestartCount))
			} else {
				log.Printf("adapter_info: reset_info parse failed: %v", err)
				s.clearResetInfo()
			}
		} else {
			log.Printf("adapter_info: reset_info query failed: %v", err)
			s.clearResetInfo()
		}
	} else {
		s.clearResetInfo()
	}

	adapterInfoHealth.Set(boolToInt64(s.hwID != "" && s.hwConfig != ""))
}

func (s *vaillantAdapterInfoState) refreshTelemetry(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.identity == nil || !s.identity.SupportsInfo {
		return
	}
	anySuccess := false

	// Temperature (ID 0x03).
	if data, err := s.queryInfo(ctx, transport.AdapterInfoTemperature); err == nil && len(data) >= 2 {
		v := float64(binary.BigEndian.Uint16(data[:2]))
		s.tempC = &v
		adapterTemperatureC.Set(v)
		anySuccess = true
	} else if s.shouldRebootstrap(err) {
		s.invalidateIdentity()
		adapterInfoHealth.Set(0)
		return
	} else {
		s.tempC = nil
		adapterTemperatureC.Set(0)
	}

	// Supply voltage (ID 0x04).
	if data, err := s.queryInfo(ctx, transport.AdapterInfoSupplyVolt); err == nil && len(data) >= 2 {
		raw := int(binary.BigEndian.Uint16(data[:2]))
		if raw > 0 {
			s.supplyMV = &raw
			adapterSupplyVoltageMV.Set(float64(raw))
			anySuccess = true
		}
	} else if s.shouldRebootstrap(err) {
		s.invalidateIdentity()
		adapterInfoHealth.Set(0)
		return
	} else {
		s.supplyMV = nil
		adapterSupplyVoltageMV.Set(0)
	}

	// Bus voltage (ID 0x05).
	if data, err := s.queryInfo(ctx, transport.AdapterInfoBusVoltage); err == nil && len(data) >= 2 {
		if data[0] > 0 {
			v := int(data[0])
			s.busMaxDV = &v
			adapterBusVoltageMaxDV.Set(float64(v))
		}
		if data[1] > 0 {
			v := int(data[1])
			s.busMinDV = &v
			adapterBusVoltageMinDV.Set(float64(v))
		}
		anySuccess = true
	} else if s.shouldRebootstrap(err) {
		s.invalidateIdentity()
		adapterInfoHealth.Set(0)
		return
	} else {
		s.busMaxDV = nil
		s.busMinDV = nil
		adapterBusVoltageMaxDV.Set(0)
		adapterBusVoltageMinDV.Set(0)
	}

	// Reset info is populated once on the identity/bootstrap path and left
	// unchanged during periodic telemetry refresh.

	// WiFi RSSI is intentionally excluded for this adapter family.
	s.wifiRSSI = nil
	adapterWiFiRSSIDBm.Set(0)

	if anySuccess {
		s.lastTelemetry = time.Now()
	}
}

func (s *vaillantAdapterInfoState) queryInfo(ctx context.Context, id transport.AdapterInfoID) ([]byte, error) {
	var result []byte
	var queryErr error
	err := s.bus.RawTransportOp(ctx, func(rt transport.RawTransport) error {
		requester, ok := rt.(transport.InfoRequester)
		if !ok {
			queryErr = errAdapterInfoUnsupported
			return nil
		}
		data, err := requester.RequestInfo(id)
		if err != nil {
			adapterInfoQueriesTotal.Add(fmt.Sprintf("%s:error", id), 1)
			queryErr = err
			return err
		}
		adapterInfoQueriesTotal.Add(fmt.Sprintf("%s:ok", id), 1)
		result = data
		return nil
	})
	if err != nil && queryErr == nil {
		return nil, err
	}
	if queryErr != nil {
		return nil, queryErr
	}
	return result, nil
}

// publish hands the native adapter info to the sink under the state lock.
func (s *vaillantAdapterInfoState) publish() {
	s.mu.Lock()
	defer s.mu.Unlock()

	info := vaillantAdapterInfo{
		hardwareID:     s.hwID,
		hardwareConfig: s.hwConfig,
		temperatureC:   s.tempC,
		supplyMV:       s.supplyMV,
		busMaxDV:       s.busMaxDV,
		busMinDV:       s.busMinDV,
		resetCause:     s.resetCause,
		resetCode:      s.resetCode,
		restartCount:   s.restartCount,
		wifiRSSI:       s.wifiRSSI,
		lastIdentity:   s.lastIdentity,
		lastTelemetry:  s.lastTelemetry,
	}
	if s.identity != nil {
		identity := *s.identity
		info.identity = &identity
	}
	if s.sink != nil {
		s.sink.publishAdapterInfo(info)
	}
}

func (s *vaillantAdapterInfoState) shouldRebootstrap(err error) bool {
	return errors.Is(err, ebuserrors.ErrTransportClosed)
}

func (s *vaillantAdapterInfoState) invalidateIdentity() {
	s.identity = nil
	adapterInfoSupported.Set(0)
	adapterInfoHealth.Set(0)
	s.clearTelemetry()
	s.lastIdentity = time.Time{}
}

func (s *vaillantAdapterInfoState) clearTelemetry() {
	s.hwID = ""
	s.hwConfig = ""
	s.tempC = nil
	s.supplyMV = nil
	s.busMaxDV = nil
	s.busMinDV = nil
	s.resetCause = nil
	s.resetCode = nil
	s.restartCount = nil
	s.wifiRSSI = nil
	s.lastTelemetry = time.Time{}
	adapterTemperatureC.Set(0)
	adapterSupplyVoltageMV.Set(0)
	adapterBusVoltageMaxDV.Set(0)
	adapterBusVoltageMinDV.Set(0)
	adapterRestartCount.Set(0)
	adapterWiFiRSSIDBm.Set(0)
}

func (s *vaillantAdapterInfoState) clearResetInfo() {
	s.resetCause = nil
	s.resetCode = nil
	s.restartCount = nil
	adapterRestartCount.Set(0)
}

func boolToInt64(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
