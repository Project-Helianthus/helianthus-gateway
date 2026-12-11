package mcp

import "context"

type TimeProgramSlot struct {
	StartHour    int      `json:"start_hour"`
	StartMinute  int      `json:"start_minute"`
	EndHour      int      `json:"end_hour"`
	EndMinute    int      `json:"end_minute"`
	TemperatureC *float64 `json:"temperature_c,omitempty"`
}

type TimeProgramSlotResult struct {
	SlotIndex int    `json:"slot_index"`
	Accepted  bool   `json:"accepted"`
	ErrorCode int    `json:"error_code"`
	ErrorDesc string `json:"error_description,omitempty"`
}

type TimeProgramWriteResult struct {
	Success     bool                    `json:"success"`
	SlotResults []TimeProgramSlotResult `json:"slot_results"`
	Error       string                  `json:"error,omitempty"`
}

type ScheduleWriter interface {
	SetZoneTimeProgram(ctx context.Context, zone int, weekday int, slots []TimeProgramSlot) (*TimeProgramWriteResult, error)
	SetDhwTimeProgram(ctx context.Context, weekday int, slots []TimeProgramSlot) (*TimeProgramWriteResult, error)
}

type ConfigSetResult struct {
	Success bool   `json:"success"`
	Error   string `json:"error,omitempty"`
}

type ConfigWriter interface {
	SetSystemConfig(ctx context.Context, field string, value string) ConfigSetResult
	SetBoilerConfig(ctx context.Context, field string, value string) ConfigSetResult
}
