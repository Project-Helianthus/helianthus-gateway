package main

import (
	"context"
	"errors"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

// The driver reads an eight-byte history record into its Entry member only. The
// MCP and GraphQL history types have no member for it, so they refuse the record.
const b503CategoryRecordMessage = "b503mcp: history record has the category form, which has no slots"

func b503SlotsError(slots []*int) error {
	if slots == nil {
		return publicB503Error("DECODE_FAILED", b503CategoryRecordMessage)
	}
	return nil
}

type b503GraphQLProvider struct {
	operations mcp.B503Operations
}

var _ graphql.VaillantB503Provider = (*b503GraphQLProvider)(nil)

func newB503GraphQLProvider() *b503GraphQLProvider {
	factory := heatingFactory()
	const key = heatingInstanceKey
	ops := mcp.B503Operations{
		ErrorsGet: func(ctx context.Context, target byte) (mcp.B503Current, error) {
			if factory == nil {
				return mcp.B503Current{}, unavailableB503Read()
			}
			value, err := factory.ErrorsGet(key, ctx, target)
			if err != nil {
				return mcp.B503Current{}, b503ReadError(err.Code, err.Message)
			}
			return mcp.B503Current{FirstActiveError: value.FirstActiveError, Slots: value.Slots}, nil
		},
		ServiceCurrent: func(ctx context.Context, target byte) (mcp.B503Current, error) {
			if factory == nil {
				return mcp.B503Current{}, unavailableB503Read()
			}
			value, err := factory.ServiceCurrentGet(key, ctx, target)
			if err != nil {
				return mcp.B503Current{}, b503ReadError(err.Code, err.Message)
			}
			return mcp.B503Current{FirstActiveError: value.FirstActiveError, Slots: value.Slots}, nil
		},
		ErrorHistory: func(ctx context.Context, target byte, index *byte) (mcp.VaillantB503HistoryRecord, error) {
			if factory == nil {
				return mcp.VaillantB503HistoryRecord{}, unavailableB503Read()
			}
			value, err := factory.ErrorHistoryAt(key, ctx, target, index)
			if err != nil {
				return mcp.VaillantB503HistoryRecord{}, b503ReadError(err.Code, err.Message)
			}
			return mcp.VaillantB503HistoryRecord{Index: value.Index, FirstActiveError: value.FirstActiveError, Slots: value.Slots}, b503SlotsError(value.Slots)
		},
		ServiceHistory: func(ctx context.Context, target byte, index *byte) (mcp.VaillantB503HistoryRecord, error) {
			if factory == nil {
				return mcp.VaillantB503HistoryRecord{}, unavailableB503Read()
			}
			value, err := factory.ServiceHistoryAt(key, ctx, target, index)
			if err != nil {
				return mcp.VaillantB503HistoryRecord{}, b503ReadError(err.Code, err.Message)
			}
			return mcp.VaillantB503HistoryRecord{Index: value.Index, FirstActiveError: value.FirstActiveError, Slots: value.Slots}, b503SlotsError(value.Slots)
		},
		ErrorsHistory: func(ctx context.Context, target byte, limit int) (mcp.VaillantB503HistoryList, error) {
			if factory == nil {
				return unavailableB503History(unavailableB503Read()), nil
			}
			value, err := factory.ErrorsHistoryListWithLimit(key, ctx, target, &limit)
			if err != nil {
				if err.Code == "" {
					return unavailableB503History(unavailableB503Read()), nil
				}
				return mcp.VaillantB503HistoryList{}, publicB503Error(err.Code, err.Message)
			}
			result := mcp.VaillantB503HistoryList{Records: make([]mcp.VaillantB503HistoryRecord, len(value.Records))}
			for i, record := range value.Records {
				if err := b503SlotsError(record.Slots); err != nil {
					// The list ends at the first record these types cannot carry.
					result.Records = result.Records[:i]
					result.Failure = unavailableB503History(mcp.B503OperationError{Code: "DECODE_FAILED", Message: err.Error()}).Failure
					result.Failure.Index = record.Index
					return result, nil
				}
				result.Records[i] = mcp.VaillantB503HistoryRecord{Index: record.Index, FirstActiveError: record.FirstActiveError, Slots: record.Slots}
			}
			if value.Failure != nil {
				failure := mcp.VaillantB503HistoryFailure(*value.Failure)
				result.Failure = &failure
			}
			return result, nil
		},
		LiveMonitor: func(ctx context.Context, action, token string, target byte) (mcp.B503LiveResult, error) {
			if factory != nil {
				value, err := factory.LiveMonitor(key, ctx, action, token, target)
				if err == nil {
					return mcp.B503LiveResult(value), nil
				}
				if err.Code != "" {
					return mcp.B503LiveResult{}, publicB503Error(err.Code, err.Message)
				}
			}
			if action == "enable" {
				return mcp.B503LiveResult{}, publicB503Error("UNKNOWN", "b503mcp: UNKNOWN")
			}
			return mcp.B503LiveResult{}, publicB503Error("SESSION_BUSY", "b503mcp: SESSION_BUSY")
		},
		Session: func(target byte) mcp.VaillantB503SessionStatus {
			if factory != nil {
				value, err := factory.LiveMonitorSession(key, target)
				if err == nil {
					return mcp.VaillantB503SessionStatus(value)
				}
			}
			return mcp.VaillantB503SessionStatus{State: "Idle"}
		},
		Availability: func(ctx context.Context, target byte) mcp.B503Availability {
			if factory != nil {
				value, err := factory.AvailabilityAt(key, ctx, target)
				if err == nil {
					return mcp.B503Availability(value)
				}
			}
			return mcp.AvailabilityUnknown
		},
	}
	return &b503GraphQLProvider{operations: ops}
}

func unavailableB503Read() mcp.B503OperationError {
	return mcp.B503OperationError{Code: "TRANSPORT_DOWN", Message: "b503mcp: TRANSPORT_DOWN"}
}

func unavailableB503History(err mcp.B503OperationError) mcp.VaillantB503HistoryList {
	return mcp.VaillantB503HistoryList{
		Records: []mcp.VaillantB503HistoryRecord{},
		Failure: &mcp.VaillantB503HistoryFailure{Code: err.Code, Message: err.Message},
	}
}

func b503ReadError(code, message string) error {
	if code == "" {
		return unavailableB503Read()
	}
	return publicB503Error(code, message)
}

func publicB503Error(code, message string) error {
	return mcp.B503OperationError{Code: code, Message: message}
}

func (p *b503GraphQLProvider) toolOptions() mcp.VaillantB503Options {
	return mcp.VaillantB503Options{Operations: p.operations, DefaultTarget: defaultVaillantTarget}
}

func b503Target(target *byte) byte {
	if target != nil {
		return *target
	}
	return defaultVaillantTarget
}

func (p *b503GraphQLProvider) Errors(ctx context.Context, target *byte) (graphql.VaillantB503Errors, error) {
	value, err := p.operations.ErrorsGet(ctx, b503Target(target))
	return graphql.VaillantB503Errors(value), err
}

func (p *b503GraphQLProvider) ServiceCurrent(ctx context.Context, target *byte) (graphql.VaillantB503Errors, error) {
	value, err := p.operations.ServiceCurrent(ctx, b503Target(target))
	return graphql.VaillantB503Errors(value), err
}

func (p *b503GraphQLProvider) ErrorHistory(ctx context.Context, target, index *byte) (graphql.VaillantB503HistoryRecord, error) {
	value, err := p.operations.ErrorHistory(ctx, b503Target(target), index)
	return graphql.VaillantB503HistoryRecord(value), err
}

func (p *b503GraphQLProvider) ServiceHistory(ctx context.Context, target, index *byte) (graphql.VaillantB503HistoryRecord, error) {
	value, err := p.operations.ServiceHistory(ctx, b503Target(target), index)
	return graphql.VaillantB503HistoryRecord(value), err
}

func (p *b503GraphQLProvider) ErrorsHistory(ctx context.Context, target *byte, limit int) (graphql.VaillantB503HistoryList, error) {
	value, err := p.operations.ErrorsHistory(ctx, b503Target(target), limit)
	if err != nil {
		return graphql.VaillantB503HistoryList{}, err
	}
	result := graphql.VaillantB503HistoryList{Records: make([]graphql.VaillantB503HistoryRecord, len(value.Records))}
	for i, record := range value.Records {
		result.Records[i] = graphql.VaillantB503HistoryRecord(record)
	}
	if value.Failure != nil {
		failure := graphql.VaillantB503HistoryFailure(*value.Failure)
		result.Failure = &failure
	}
	return result, nil
}

func (p *b503GraphQLProvider) LiveMonitor(ctx context.Context, action string, issuerToken *string, target *byte) (graphql.VaillantB503LiveMonitor, error) {
	var token string
	switch action {
	case "enable", "read":
	case "disable":
		if issuerToken == nil || *issuerToken == "" {
			return graphql.VaillantB503LiveMonitor{}, errors.New("issuer_token required for disable")
		}
		token = *issuerToken
	default:
		return graphql.VaillantB503LiveMonitor{}, errors.New("invalid action (must be enable|read|disable)")
	}
	value, err := p.operations.LiveMonitor(ctx, action, token, b503Target(target))
	return graphql.VaillantB503LiveMonitor(value), err
}

func (p *b503GraphQLProvider) Availability(ctx context.Context, target *byte) string {
	return string(p.operations.Availability(ctx, b503Target(target)))
}

func (p *b503GraphQLProvider) LiveMonitorSession(_ context.Context, target *byte) (graphql.VaillantB503Session, error) {
	return graphql.VaillantB503Session(p.operations.Session(b503Target(target))), nil
}
