package mcp

import (
	"context"
	"errors"
	"time"
)

const (
	modbusV1MaxReadWords         = 125
	modbusV1MaxIdentityBytes     = 128
	ModbusV1MaxRawReadsPerWindow = 4
	ModbusV1RawReadWindow        = time.Second
)

var ErrModbusV1ResourceExhausted = errors.New("modbus V1 raw read quota exhausted")

// ModbusV1Provider is any provider. Each tool is registered only for a
// provider that implements the interface of that tool.
type ModbusV1Provider interface{}

// modbusV1CoreAvailability permits a production composition to add a native
// optional provider without silently advertising the unrelated TCP core.
type modbusV1CoreAvailability interface {
	ModbusV1CoreAvailable() bool
}

func RegisterModbusV1Tools(server *Server, provider ModbusV1Provider) {
	if server == nil || provider == nil {
		return
	}
	coreAvailable := true
	if availability, ok := provider.(modbusV1CoreAvailability); ok {
		coreAvailable = availability.ModbusV1CoreAvailable()
	}
	if coreAvailable {
		registerOutBackAXSV1Tool(server, provider)
	}
}

func (server *Server) handleModbusV1Call(ctx context.Context, name string, args map[string]any) (map[string]any, bool) {
	return server.handleOutBackAXSV1Call(ctx, name, args)
}

func newModbusV1Envelope(
	data any,
	err error,
	providerCalled bool,
	consistencyMode string,
	dataTimestamp string,
) map[string]any {
	var envelopeError any
	if err != nil {
		code := "INVALID_ARGUMENT"
		message := err.Error()
		retriable := false
		if providerCalled {
			code = "UNAVAILABLE"
			message = "modbus provider unavailable"
			retriable = true
		}
		if errors.Is(err, ErrModbusV1ResourceExhausted) {
			code = "RESOURCE_EXHAUSTED"
			message = "modbus raw read quota exhausted"
		}
		envelopeError = map[string]any{
			"code":         code,
			"message":      message,
			"retriable":    retriable,
			"source_layer": "modbus",
		}
	}
	return map[string]any{
		"meta": map[string]any{
			"contract":       map[string]any{"name": "helianthus-modbus-mcp", "major": 1, "minor": 0},
			"consistency":    map[string]any{"mode": consistencyMode},
			"data_timestamp": dataTimestamp,
			"data_hash":      hashData(data),
			"limits": map[string]any{
				"raw_read_max_words":           modbusV1MaxReadWords,
				"raw_reads_per_window":         ModbusV1MaxRawReadsPerWindow,
				"raw_read_window_milliseconds": ModbusV1RawReadWindow.Milliseconds(),
				"identity_max_bytes":           modbusV1MaxIdentityBytes,
			},
		},
		"data":  data,
		"error": envelopeError,
	}
}
