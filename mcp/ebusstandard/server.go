// Package ebusstandard defines the gateway catalog surface contract.
package ebusstandard

import "errors"

// Tool names exposed over MCP.
const (
	ToolServicesList = "ebus_v1_ebus_standard_services_list"
	ToolCommandsList = "ebus_v1_ebus_standard_commands_list"
	ToolCommandGet   = "ebus_v1_ebus_standard_command_get"
	ToolDecode       = "ebus_v1_ebus_standard_decode"
)

// ErrUnknownCommand is returned by command.get and decode when the catalog
// does not contain the requested command.
var ErrUnknownCommand = errors.New("ebus_standard: unknown command")

// ErrInvalidPayload is returned on malformed MCP arguments.
var ErrInvalidPayload = errors.New("ebus_standard: invalid payload")

// DecodeInput is the input struct for the decode surface.
type DecodeInput struct {
	PB         uint8
	SB         uint8
	Direction  string
	FrameType  string
	PayloadHex string
}
