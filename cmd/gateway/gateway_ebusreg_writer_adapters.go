package main

import (
	"context"
	"fmt"
	"reflect"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/m8sourcestate"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

const semanticWriterSourceNotAdmittedError = "source selection not active"

type admittedSourceProvider func() (byte, bool)

func admittedSourceActive(provider admittedSourceProvider) bool {
	if provider == nil {
		return false
	}
	source, admitted := provider()
	return admitted && source != 0
}

type admittedMCPConfigWriter struct {
	writer   mcp.ConfigWriter
	admitted admittedSourceProvider
}

type m8CommandRoutingSnapshotter interface {
	M8CommandRoutingState() (m8sourcestate.CommandRoutingFragment, error)
}

func (writer admittedMCPConfigWriter) M8CommandRoutingState() (m8sourcestate.CommandRoutingFragment, error) {
	owner, ok := writer.writer.(m8CommandRoutingSnapshotter)
	if !ok {
		return m8sourcestate.CommandRoutingFragment{}, fmt.Errorf("config writer does not expose routing state")
	}
	fragment, err := owner.M8CommandRoutingState()
	if err != nil {
		return m8sourcestate.CommandRoutingFragment{}, err
	}
	available := admittedSourceActive(writer.admitted)
	for index := range fragment.Routes {
		fragment.Routes[index].Available = fragment.Routes[index].Available && available
	}
	return fragment, nil
}

func (writer admittedMCPConfigWriter) SetSystemConfig(ctx context.Context, field string, value string) mcp.ConfigSetResult {
	if !admittedSourceActive(writer.admitted) {
		return mcp.ConfigSetResult{Success: false, Error: semanticWriterSourceNotAdmittedError}
	}
	if writer.writer == nil {
		return mcp.ConfigSetResult{Success: false, Error: "system config writer unavailable"}
	}
	return writer.writer.SetSystemConfig(ctx, field, value)
}

func (writer admittedMCPConfigWriter) SetBoilerConfig(ctx context.Context, field string, value string) mcp.ConfigSetResult {
	if !admittedSourceActive(writer.admitted) {
		return mcp.ConfigSetResult{Success: false, Error: semanticWriterSourceNotAdmittedError}
	}
	if writer.writer == nil {
		return mcp.ConfigSetResult{Success: false, Error: "boiler config writer unavailable"}
	}
	return writer.writer.SetBoilerConfig(ctx, field, value)
}

// heatingConfigResult is the native outcome of a boiler or system
// configuration write: Success reports a confirmed write and Error carries
// the reason of a refused or failed one. The writer adapters map it to the
// GraphQL and MCP results with the same field names.
type heatingConfigResult struct {
	Success bool
	Error   string
}

// ebusregBoilerConfigWriter writes one boiler configuration field and
// returns the native result.
type ebusregBoilerConfigWriter interface {
	SetBoilerConfig(ctx context.Context, fieldName string, rawValue string) heatingConfigResult
}

// ebusregSystemConfigWriter writes one system configuration field and
// returns the native result.
type ebusregSystemConfigWriter interface {
	SetSystemConfig(ctx context.Context, fieldName string, rawValue string) heatingConfigResult
}

// heatingProgramSlot is one slot of a time-program write request.
type heatingProgramSlot struct {
	StartHour    int
	StartMinute  int
	EndHour      int
	EndMinute    int
	TemperatureC *float64
}

// heatingProgramSlotResult is the outcome of one written slot.
type heatingProgramSlotResult struct {
	SlotIndex int
	Accepted  bool
	ErrorCode int
	ErrorDesc string
}

// heatingProgramResult is the outcome of a time-program write.
type heatingProgramResult struct {
	Success     bool
	SlotResults []heatingProgramSlotResult
	Error       string
}

// ebusregScheduleWriter writes zone and hot water time programs.
type ebusregScheduleWriter interface {
	SetZoneTimeProgram(ctx context.Context, zone int, weekday int, slots []heatingProgramSlot) (*heatingProgramResult, error)
	SetDhwTimeProgram(ctx context.Context, weekday int, slots []heatingProgramSlot) (*heatingProgramResult, error)
}

// admittedMCPScheduleWriter gates the native schedule writer behind the
// admitted source and maps MCP slots and native write results.
type admittedMCPScheduleWriter struct {
	writer   ebusregScheduleWriter
	admitted admittedSourceProvider
}

func (writer admittedMCPScheduleWriter) M8CommandRoutingState() (m8sourcestate.CommandRoutingFragment, error) {
	owner, ok := writer.writer.(m8CommandRoutingSnapshotter)
	if !ok {
		return m8sourcestate.CommandRoutingFragment{}, fmt.Errorf("schedule writer does not expose routing state")
	}
	fragment, err := owner.M8CommandRoutingState()
	if err != nil {
		return m8sourcestate.CommandRoutingFragment{}, err
	}
	available := admittedSourceActive(writer.admitted)
	for index := range fragment.Routes {
		fragment.Routes[index].Available = fragment.Routes[index].Available && available
	}
	return fragment, nil
}

func (writer admittedMCPScheduleWriter) SetZoneTimeProgram(ctx context.Context, zone int, weekday int, slots []mcp.TimeProgramSlot) (*mcp.TimeProgramWriteResult, error) {
	if !admittedSourceActive(writer.admitted) {
		return &mcp.TimeProgramWriteResult{Success: false, Error: semanticWriterSourceNotAdmittedError}, nil
	}
	if writer.writer == nil {
		return &mcp.TimeProgramWriteResult{Success: false, Error: "schedule writer unavailable"}, nil
	}
	return mcpTimeProgramWriteResult(writer.writer.SetZoneTimeProgram(ctx, zone, weekday, timeProgramSlotsFromMCP(slots)))
}

func (writer admittedMCPScheduleWriter) SetDhwTimeProgram(ctx context.Context, weekday int, slots []mcp.TimeProgramSlot) (*mcp.TimeProgramWriteResult, error) {
	if !admittedSourceActive(writer.admitted) {
		return &mcp.TimeProgramWriteResult{Success: false, Error: semanticWriterSourceNotAdmittedError}, nil
	}
	if writer.writer == nil {
		return &mcp.TimeProgramWriteResult{Success: false, Error: "schedule writer unavailable"}, nil
	}
	return mcpTimeProgramWriteResult(writer.writer.SetDhwTimeProgram(ctx, weekday, timeProgramSlotsFromMCP(slots)))
}

// admittedGraphQLSemanticWriter gates the poller's writers behind the
// admitted source; it maps the native configuration write results to their
// GraphQL form, and its schedule path maps MCP slots to the native schedule
// writer and the native write results back to their MCP form.
type admittedGraphQLSemanticWriter struct {
	boiler   ebusregBoilerConfigWriter
	system   ebusregSystemConfigWriter
	schedule ebusregScheduleWriter
	admitted admittedSourceProvider
}

func (writer admittedGraphQLSemanticWriter) SetBoilerConfig(ctx context.Context, fieldName string, rawValue string) graphql.BoilerConfigMutationResult {
	if !admittedSourceActive(writer.admitted) {
		return graphql.BoilerConfigMutationResult{Success: false, Error: semanticWriterSourceNotAdmittedError}
	}
	if writer.boiler == nil {
		return graphql.BoilerConfigMutationResult{Success: false, Error: "boiler config writer unavailable"}
	}
	return graphqlBoilerConfigResult(writer.boiler.SetBoilerConfig(ctx, fieldName, rawValue))
}

func (writer admittedGraphQLSemanticWriter) SetSystemConfig(ctx context.Context, fieldName string, rawValue string) graphql.ConfigMutationResult {
	if !admittedSourceActive(writer.admitted) {
		return graphql.ConfigMutationResult{Success: false, Error: semanticWriterSourceNotAdmittedError}
	}
	if writer.system == nil {
		return graphql.ConfigMutationResult{Success: false, Error: "system config writer unavailable"}
	}
	return graphqlSystemConfigResult(writer.system.SetSystemConfig(ctx, fieldName, rawValue))
}

func (writer admittedGraphQLSemanticWriter) SetZoneTimeProgram(ctx context.Context, zone int, weekday int, slots []mcp.TimeProgramSlot) (*mcp.TimeProgramWriteResult, error) {
	if !admittedSourceActive(writer.admitted) {
		return &mcp.TimeProgramWriteResult{Success: false, Error: semanticWriterSourceNotAdmittedError}, nil
	}
	if writer.schedule == nil {
		return &mcp.TimeProgramWriteResult{Success: false, Error: "schedule writer unavailable"}, nil
	}
	return mcpTimeProgramWriteResult(writer.schedule.SetZoneTimeProgram(ctx, zone, weekday, timeProgramSlotsFromMCP(slots)))
}

func (writer admittedGraphQLSemanticWriter) SetDhwTimeProgram(ctx context.Context, weekday int, slots []mcp.TimeProgramSlot) (*mcp.TimeProgramWriteResult, error) {
	if !admittedSourceActive(writer.admitted) {
		return &mcp.TimeProgramWriteResult{Success: false, Error: semanticWriterSourceNotAdmittedError}, nil
	}
	if writer.schedule == nil {
		return &mcp.TimeProgramWriteResult{Success: false, Error: "schedule writer unavailable"}, nil
	}
	return mcpTimeProgramWriteResult(writer.schedule.SetDhwTimeProgram(ctx, weekday, timeProgramSlotsFromMCP(slots)))
}

// mcpConfigWriterAdapter adapts the semantic poller's config write methods
// to the MCP ConfigWriter interface and maps their native results.
type mcpConfigWriterAdapter struct {
	poller interface {
		ebusregBoilerConfigWriter
		ebusregSystemConfigWriter
	}
}

func (a *mcpConfigWriterAdapter) ebusregPollerAvailable() bool {
	if a == nil || a.poller == nil {
		return false
	}
	ebusregPoller := reflect.ValueOf(a.poller)
	return ebusregPoller.Kind() != reflect.Pointer || !ebusregPoller.IsNil()
}

func (a *mcpConfigWriterAdapter) M8CommandRoutingState() (m8sourcestate.CommandRoutingFragment, error) {
	if !a.ebusregPollerAvailable() {
		return m8sourcestate.CommandRoutingFragment{}, fmt.Errorf("config writer unavailable")
	}
	return ebusregConfigRoutes()
}

func (a *mcpConfigWriterAdapter) SetSystemConfig(ctx context.Context, field string, value string) mcp.ConfigSetResult {
	if !a.ebusregPollerAvailable() {
		return mcp.ConfigSetResult{Error: "system config writer unavailable"}
	}
	return mcpConfigSetResult(a.poller.SetSystemConfig(ctx, field, value))
}

func (a *mcpConfigWriterAdapter) SetBoilerConfig(ctx context.Context, field string, value string) mcp.ConfigSetResult {
	if !a.ebusregPollerAvailable() {
		return mcp.ConfigSetResult{Error: "boiler config writer unavailable"}
	}
	return mcpConfigSetResult(a.poller.SetBoilerConfig(ctx, field, value))
}

// graphqlBoilerConfigResult maps a native configuration write result to the
// GraphQL boiler mutation result.
func graphqlBoilerConfigResult(result heatingConfigResult) graphql.BoilerConfigMutationResult {
	return graphql.BoilerConfigMutationResult{Success: result.Success, Error: result.Error}
}

// graphqlSystemConfigResult maps a native configuration write result to the
// GraphQL system mutation result.
func graphqlSystemConfigResult(result heatingConfigResult) graphql.ConfigMutationResult {
	return graphql.ConfigMutationResult{Success: result.Success, Error: result.Error}
}

// mcpConfigSetResult maps a native configuration write result to the MCP
// configuration set result.
func mcpConfigSetResult(result heatingConfigResult) mcp.ConfigSetResult {
	return mcp.ConfigSetResult{Success: result.Success, Error: result.Error}
}

// timeProgramSlotsFromMCP maps the MCP slots of a time-program write request
// to native slots.
func timeProgramSlotsFromMCP(slots []mcp.TimeProgramSlot) []heatingProgramSlot {
	if slots == nil {
		return nil
	}
	out := make([]heatingProgramSlot, len(slots))
	for i, slot := range slots {
		out[i] = heatingProgramSlot{
			StartHour:    slot.StartHour,
			StartMinute:  slot.StartMinute,
			EndHour:      slot.EndHour,
			EndMinute:    slot.EndMinute,
			TemperatureC: slot.TemperatureC,
		}
	}
	return out
}

// mcpTimeProgramWriteResult maps a native time-program write result and its
// error to the MCP form; a nil result stays nil.
func mcpTimeProgramWriteResult(result *heatingProgramResult, err error) (*mcp.TimeProgramWriteResult, error) {
	if result == nil {
		return nil, err
	}
	out := &mcp.TimeProgramWriteResult{Success: result.Success, Error: result.Error}
	if result.SlotResults != nil {
		out.SlotResults = make([]mcp.TimeProgramSlotResult, len(result.SlotResults))
		for i, slot := range result.SlotResults {
			out.SlotResults[i] = mcp.TimeProgramSlotResult{
				SlotIndex: slot.SlotIndex,
				Accepted:  slot.Accepted,
				ErrorCode: slot.ErrorCode,
				ErrorDesc: slot.ErrorDesc,
			}
		}
	}
	return out, err
}
