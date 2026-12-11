package mcp

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol/vaillant/b503"
	"github.com/Project-Helianthus/helianthus-gateway/internal/vaillant/b503session"
)

// --- public API contracts -------------------------------------------------

// RPCDispatcher is used by the retired gateway dispatcher and its fixtures.
type RPCDispatcher interface {
	Invoke(ctx context.Context, target byte, payload []byte) ([]byte, error)
}

// B503DispatchOutcome records the conservative wire boundary for a B503
// operation. Emitted means bus.Send was entered; it never claims a physical
// receiver accepted the frame.
type B503DispatchOutcome struct {
	Response  []byte
	Emitted   bool
	Native    b503session.NativeResult
	Err       error
	Transport b503session.TransportKey
}

// B503OutcomeDispatcher is an optional internal extension. Generic reads keep
// RPCDispatcher; only lifecycle ownership consumes this outcome.
type B503OutcomeDispatcher interface {
	RPCDispatcher
	InvokeB503Outcome(ctx context.Context, target byte, payload []byte) B503DispatchOutcome
}

// InvokeB503Operation adapts the lifecycle-aware dispatcher to the Manager's
// operation contract. Generic RPCDispatcher remains unchanged, but lifecycle
// operations fail closed before emission when the B503 outcome hook is absent;
// they never infer native or settlement evidence from the generic API.
func InvokeB503Operation(ctx context.Context, dispatcher RPCDispatcher, target byte, payload []byte) b503session.DispatchOutcome {
	if dispatcher == nil {
		return b503session.DispatchOutcome{Err: errNotSupported}
	}
	aware, ok := dispatcher.(B503OutcomeDispatcher)
	if !ok {
		return b503session.DispatchOutcome{Err: errNotSupported}
	}
	outcome := aware.InvokeB503Outcome(ctx, target, payload)
	return b503session.DispatchOutcome{
		Response: outcome.Response, Emitted: outcome.Emitted, Native: outcome.Native,
		Err: outcome.Err, Transport: outcome.Transport,
	}
}

// B503Availability is the public capability-signal enum surfaced via
// VaillantB503Availability(). Spec §11.
type B503Availability string

const (
	AvailabilityAvailable     B503Availability = "AVAILABLE"
	AvailabilityNotSupported  B503Availability = "NOT_SUPPORTED"
	AvailabilityTransportDown B503Availability = "TRANSPORT_DOWN"
	AvailabilitySessionBusy   B503Availability = "SESSION_BUSY"
	AvailabilityUnknown       B503Availability = "UNKNOWN"
)

// VaillantB503Options binds the seven tools to one set of typed operations.
type VaillantB503Options struct {
	Operations    B503Operations
	DefaultTarget byte
}

// B503Operations contains the fixed operations behind both compatibility surfaces.
type B503Operations struct {
	ErrorsGet      func(context.Context, byte) (B503Current, error)
	ServiceCurrent func(context.Context, byte) (B503Current, error)
	ErrorHistory   func(context.Context, byte, *byte) (VaillantB503HistoryRecord, error)
	ServiceHistory func(context.Context, byte, *byte) (VaillantB503HistoryRecord, error)
	ErrorsHistory  func(context.Context, byte, int) (VaillantB503HistoryList, error)
	LiveMonitor    func(context.Context, string, string, byte) (B503LiveResult, error)
	Session        func(byte) VaillantB503SessionStatus
	Availability   func(context.Context, byte) B503Availability
}

type B503Current struct {
	FirstActiveError *int
	Slots            []*int
}

type B503LiveResult struct {
	IssuerToken string
	RawHex      string
	Disabled    bool
}

// B503OperationError preserves the operation code and public message.
type B503OperationError struct {
	Code    string
	Message string
}

func (e B503OperationError) Error() string { return e.Message }

// VaillantB503HistoryRecord is the stable MCP view of one bounded B503
// history record. Empty native slots remain nil so JSON preserves the
// established null representation.
type VaillantB503HistoryRecord struct {
	Index            int    `json:"index"`
	FirstActiveError *int   `json:"first_active_error"`
	Slots            []*int `json:"slots"`
}

// VaillantB503HistoryFailure describes the first failed read in the bounded,
// ordered history prefix. Records before Index are verified native reads;
// later indices are deliberately not fabricated or attempted.
type VaillantB503HistoryFailure struct {
	Index   int    `json:"index"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// VaillantB503HistoryList is the stable partial-result contract for the
// history list tool. Failure is nil only when every requested index was read.
// A non-nil Failure preserves the successful ordered prefix in Records.
type VaillantB503HistoryList struct {
	Records []VaillantB503HistoryRecord `json:"records"`
	Failure *VaillantB503HistoryFailure `json:"failure"`
}

// VaillantB503SessionStatus is the stable read-only ownership view. Owned
// means the gateway session gate is held; it does not identify a client and
// deliberately exposes no issuer token or transport key.
type VaillantB503SessionStatus struct {
	State string `json:"state"`
	Owned bool   `json:"owned"`
}

// Public tool names (spec §3 / plan AD02).
const (
	toolVaillantB503ErrorsGetName         = "ebus_v1_vaillant_errors_get"
	toolVaillantB503ErrorsHistoryGetName  = "ebus_v1_vaillant_errors_history_get"
	toolVaillantB503ErrorsHistoryListName = "ebus_v1_vaillant_errors_history_list"
	toolVaillantB503ServiceCurrentGetName = "ebus_v1_vaillant_service_current_get"
	toolVaillantB503ServiceHistoryGetName = "ebus_v1_vaillant_service_history_get"
	toolVaillantB503LiveMonitorName       = "ebus_v1_vaillant_live_monitor_get"
	toolVaillantB503LiveSessionGetName    = "ebus_v1_vaillant_live_monitor_session_get"
)

// --- server-side state ----------------------------------------------------

// b503State is attached to the Server via a package-private map keyed by
// *Server pointer identity. We avoid growing the Server struct to keep the
// diff minimal and the review surface tight.
type b503State struct {
	opts   VaillantB503Options
	server *Server // back-reference for capability-signal injection
}

// b503States is guarded by a sync.RWMutex so RegisterVaillantB503Tools
// (write) and handleVaillantB503Call / VaillantB503Availability (read)
// can be called concurrently from different goroutines. An unguarded
// shared map across register/dispatch would panic with "concurrent map
// read and map write" under multi-server or late-registration scenarios.
var b503States = struct {
	mu       sync.RWMutex
	byServer map[*Server]*b503State
}{byServer: make(map[*Server]*b503State)}

func b503StateFor(s *Server) (*b503State, bool) {
	b503States.mu.RLock()
	defer b503States.mu.RUnlock()
	st, ok := b503States.byServer[s]
	return st, ok
}

// RegisterVaillantB503Tools installs the 7 Vaillant B503 tools on s.
//
// Incomplete operations leave registration disabled.
func RegisterVaillantB503Tools(s *Server, opts VaillantB503Options) {
	ops := opts.Operations
	if s == nil || ops.ErrorsGet == nil || ops.ServiceCurrent == nil ||
		ops.ErrorHistory == nil || ops.ServiceHistory == nil || ops.ErrorsHistory == nil ||
		ops.LiveMonitor == nil || ops.Session == nil || ops.Availability == nil {
		return
	}
	st := &b503State{opts: opts, server: s}
	b503States.mu.Lock()
	b503States.byServer[s] = st
	b503States.mu.Unlock()

	targetProp := map[string]any{
		"target_address": map[string]any{
			"type":    "integer",
			"minimum": 0,
			"maximum": 255,
		},
	}

	s.tools = append(s.tools,
		Tool{
			Name:        toolVaillantB503ErrorsGetName,
			Description: "Get current Vaillant error slots via B503 family=0x00 selector=0x01 (READ).",
			InputSchema: map[string]any{
				"type":                 "object",
				"properties":           targetProp,
				"additionalProperties": false,
			},
		},
		Tool{
			Name:        toolVaillantB503ErrorsHistoryGetName,
			Description: "Get a Vaillant error-history record via B503 family=0x01 selector=0x01 (READ).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": mergeProps(targetProp, map[string]any{
					"index": map[string]any{"type": "integer", "minimum": 0, "maximum": 255},
				}),
				"additionalProperties": false,
			},
		},
		Tool{
			Name:        toolVaillantB503ErrorsHistoryListName,
			Description: "List a bounded Vaillant error-history prefix in ascending index order; returns verified records and a first-failure marker without probing later indices (READ).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": mergeProps(targetProp, map[string]any{
					"limit": map[string]any{"type": "integer", "minimum": 1, "maximum": 16},
				}),
				"additionalProperties": false,
			},
		},
		Tool{
			Name:        toolVaillantB503ServiceCurrentGetName,
			Description: "Get current Vaillant service-message slots via B503 family=0x00 selector=0x02 (READ).",
			InputSchema: map[string]any{
				"type":                 "object",
				"properties":           targetProp,
				"additionalProperties": false,
			},
		},
		Tool{
			Name:        toolVaillantB503ServiceHistoryGetName,
			Description: "Get a Vaillant service-history record via B503 family=0x01 selector=0x02 (READ).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": mergeProps(targetProp, map[string]any{
					"index": map[string]any{"type": "integer", "minimum": 0, "maximum": 255},
				}),
				"additionalProperties": false,
			},
		},
		Tool{
			Name:        toolVaillantB503LiveMonitorName,
			Description: "Vaillant HMU live-monitor session (SERVICE_WRITE). action ∈ {enable,read,disable}.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": mergeProps(targetProp, map[string]any{
					"action":       map[string]any{"type": "string", "enum": []string{"enable", "read", "disable"}},
					"issuer_token": map[string]any{"type": "string"},
				}),
				"required":             []string{"action"},
				"additionalProperties": false,
			},
		},
		Tool{
			Name:        toolVaillantB503LiveSessionGetName,
			Description: "Get the gateway-held Vaillant live-monitor session state without exposing authority (READ).",
			InputSchema: map[string]any{
				"type":                 "object",
				"properties":           targetProp,
				"additionalProperties": false,
			},
		},
	)
}

func mergeProps(a, b map[string]any) map[string]any {
	out := make(map[string]any, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

// --- dispatch -------------------------------------------------------------

// handleVaillantB503Call is invoked from handleToolsCall before the main
// switch. Returns (result, true) when handled.
func (s *Server) handleVaillantB503Call(ctx context.Context, name string, args map[string]any) (map[string]any, bool) {
	st, ok := b503StateFor(s)
	if !ok {
		return nil, false
	}
	switch name {
	case toolVaillantB503ErrorsGetName:
		return st.handleCurrent(ctx, args, st.opts.Operations.ErrorsGet), true
	case toolVaillantB503ErrorsHistoryGetName:
		return st.handleHistory(ctx, args, st.opts.Operations.ErrorHistory), true
	case toolVaillantB503ErrorsHistoryListName:
		return st.handleErrorsHistoryList(ctx, args), true
	case toolVaillantB503ServiceCurrentGetName:
		return st.handleCurrent(ctx, args, st.opts.Operations.ServiceCurrent), true
	case toolVaillantB503ServiceHistoryGetName:
		return st.handleHistory(ctx, args, st.opts.Operations.ServiceHistory), true
	case toolVaillantB503LiveMonitorName:
		return st.handleLiveMonitor(ctx, args), true
	case toolVaillantB503LiveSessionGetName:
		return st.handleLiveMonitorSession(ctx, args), true
	}
	return nil, false
}

// target resolves the target device address from args. Returns
// (address, nil) when target_address is absent or a valid uint8; returns
// (0, errInvalidArgument-wrapped) when target_address is present but
// malformed. Silent fallback to DefaultTarget on malformed input would
// misroute reads/writes to a different device than the caller named.
func (st *b503State) target(args map[string]any) (byte, error) {
	raw, ok := args["target_address"]
	if !ok || raw == nil {
		return st.opts.DefaultTarget, nil
	}
	v, ok := toUint8(raw)
	if !ok {
		return 0, fmt.Errorf("%w: target_address must be an unsigned 8-bit integer (0-255)", errInvalidArgument)
	}
	return v, nil
}

// historyIndex extracts an optional `index` argument for history reads.
// Returns (idx, true, nil) when present and valid; (0, false, nil) when
// absent; (0, false, errInvalidArgument-wrapped) when present but
// malformed. Silently dropping a malformed index changes semantics from
// "requested record" to "whatever the decoder/device defaults to" and
// makes malformed input look successful while returning the wrong
// history entry.
func historyIndex(args map[string]any) (byte, bool, error) {
	raw, ok := args["index"]
	if !ok || raw == nil {
		return 0, false, nil
	}
	v, ok := toUint8(raw)
	if !ok {
		return 0, false, fmt.Errorf("%w: index must be an unsigned 8-bit integer (0-255)", errInvalidArgument)
	}
	return v, true, nil
}

func historyLimit(args map[string]any) (int, error) {
	raw, ok := args["limit"]
	if !ok || raw == nil {
		return 5, nil
	}
	value, ok := raw.(float64)
	if !ok || value != float64(int(value)) || value < 1 || value > 16 {
		return 0, fmt.Errorf("%w: limit must be an integer between 1 and 16", errInvalidArgument)
	}
	return int(value), nil
}

func (st *b503State) handleCurrent(ctx context.Context, args map[string]any, read func(context.Context, byte) (B503Current, error)) map[string]any {
	target, err := st.target(args)
	if err != nil {
		return st.errEnvelope(ctx, err)
	}
	result, err := read(ctx, target)
	if err != nil {
		return st.errEnvelope(ctx, err)
	}
	return st.okEnvelope(ctx, map[string]any{
		"slots": result.Slots, "first_active_error": result.FirstActiveError,
	})
}

func (st *b503State) handleHistory(ctx context.Context, args map[string]any, read func(context.Context, byte, *byte) (VaillantB503HistoryRecord, error)) map[string]any {
	target, err := st.target(args)
	if err != nil {
		return st.errEnvelope(ctx, err)
	}
	idx, present, err := historyIndex(args)
	if err != nil {
		return st.errEnvelope(ctx, err)
	}
	var index *byte
	if present {
		index = &idx
	}
	result, err := read(ctx, target, index)
	if err != nil {
		return st.errEnvelope(ctx, err)
	}
	return st.okEnvelope(ctx, map[string]any{
		"index": result.Index, "slots": result.Slots, "first_active_error": result.FirstActiveError,
	})
}

func (st *b503State) handleErrorsHistoryList(ctx context.Context, args map[string]any) map[string]any {
	target, err := st.target(args)
	if err != nil {
		return st.errEnvelope(ctx, err)
	}
	limit, err := historyLimit(args)
	if err != nil {
		return st.errEnvelopeAt(ctx, target, err)
	}
	result, err := st.opts.Operations.ErrorsHistory(ctx, target, limit)
	if err != nil {
		return st.errEnvelopeAt(ctx, target, err)
	}
	return st.okEnvelopeAt(ctx, target, result)
}

func (st *b503State) handleLiveMonitorSession(ctx context.Context, args map[string]any) map[string]any {
	target, err := st.target(args)
	if err != nil {
		return st.errEnvelope(ctx, err)
	}
	return st.okEnvelopeAt(ctx, target, st.opts.Operations.Session(target))
}

func (st *b503State) handleLiveMonitor(ctx context.Context, args map[string]any) map[string]any {
	raw, present := args["action"]
	if !present {
		return st.errEnvelope(ctx, fmt.Errorf("%w: action is required (enable|read|disable)", errInvalidArgument))
	}
	action, ok := raw.(string)
	if !ok {
		return st.errEnvelope(ctx, fmt.Errorf("%w: action must be a string (enable|read|disable)", errInvalidArgument))
	}
	switch action {
	case "enable", "read", "disable":
	default:
		return st.errEnvelope(ctx, fmt.Errorf("%w: action must be one of enable|read|disable, got %q", errInvalidArgument, action))
	}
	target, err := st.target(args)
	if err != nil {
		return st.errEnvelope(ctx, err)
	}
	var token string
	if action == "disable" {
		rawToken, present := args["issuer_token"]
		if !present {
			return st.errEnvelope(ctx, fmt.Errorf("%w: issuer_token is required for disable", errInvalidArgument))
		}
		token, ok = rawToken.(string)
		if !ok {
			return st.errEnvelope(ctx, fmt.Errorf("%w: issuer_token must be a string", errInvalidArgument))
		}
		if token == "" {
			return st.errEnvelope(ctx, fmt.Errorf("%w: issuer_token must be non-empty", errInvalidArgument))
		}
	}
	result, err := st.opts.Operations.LiveMonitor(ctx, action, token, target)
	if err != nil {
		return st.errEnvelopeAt(ctx, target, err)
	}
	switch action {
	case "enable":
		return st.okEnvelope(ctx, map[string]any{"issuer_token": result.IssuerToken})
	case "read":
		return st.okEnvelope(ctx, map[string]any{"raw_hex": result.RawHex})
	default:
		return st.okEnvelope(ctx, map[string]any{"disabled": result.Disabled})
	}
}

// LegacyB503Operations adapts the retired dispatcher for its retained callers.
func LegacyB503Operations(dispatcher RPCDispatcher, manager *b503session.Manager) B503Operations {
	current := func(ctx context.Context, target byte, payload []byte, decode func([]byte) (b503.ErrorSlots, error)) (B503Current, error) {
		resp, err := dispatcher.Invoke(ctx, target, payload)
		if err != nil {
			return B503Current{}, normalizeB503OperationErr(err)
		}
		slots, err := decode(resp)
		if err != nil {
			return B503Current{}, fmt.Errorf("%w: %v", errDecodeFailed, err)
		}
		result := historyToRecord(b503.ErrorHistoryRecord{Slots: slots.Slots})
		return B503Current{FirstActiveError: result.FirstActiveError, Slots: result.Slots}, nil
	}
	history := func(ctx context.Context, target byte, index *byte, payload []byte, decode func([]byte) (b503.ErrorHistoryRecord, error)) (VaillantB503HistoryRecord, error) {
		if index != nil {
			payload = append(payload, *index)
		}
		resp, err := dispatcher.Invoke(ctx, target, payload)
		if err != nil {
			return VaillantB503HistoryRecord{}, normalizeB503OperationErr(err)
		}
		record, err := decode(resp)
		if err != nil {
			return VaillantB503HistoryRecord{}, fmt.Errorf("%w: %v", errDecodeFailed, err)
		}
		return historyToRecord(record), nil
	}
	return B503Operations{
		ErrorsGet: func(ctx context.Context, target byte) (B503Current, error) {
			return current(ctx, target, b503.EncodeCurrentError(), b503.DecodeCurrentError)
		},
		ServiceCurrent: func(ctx context.Context, target byte) (B503Current, error) {
			return current(ctx, target, b503.EncodeCurrentService(), b503.DecodeCurrentService)
		},
		ErrorHistory: func(ctx context.Context, target byte, index *byte) (VaillantB503HistoryRecord, error) {
			return history(ctx, target, index, b503.EncodeErrorHistory(), b503.DecodeErrorHistory)
		},
		ServiceHistory: func(ctx context.Context, target byte, index *byte) (VaillantB503HistoryRecord, error) {
			return history(ctx, target, index, b503.EncodeServiceHistory(), b503.DecodeServiceHistory)
		},
		ErrorsHistory: func(ctx context.Context, target byte, limit int) (VaillantB503HistoryList, error) {
			return legacyB503HistoryList(ctx, dispatcher, target, limit)
		},
		LiveMonitor: func(ctx context.Context, action, token string, target byte) (B503LiveResult, error) {
			dispatch := func(ctx context.Context, target byte) b503session.DispatchOutcome {
				return InvokeB503Operation(ctx, dispatcher, target, b503.EncodeLiveMonitorMain())
			}
			switch action {
			case "enable":
				key, err := manager.EnableOperation(ctx, target, dispatch)
				return B503LiveResult{IssuerToken: key.IssuerToken}, normalizeB503OperationErr(err)
			case "read":
				resp, err := manager.ReadOperation(ctx, target, dispatch)
				return B503LiveResult{RawHex: hexString(resp)}, normalizeB503OperationErr(err)
			default:
				key := b503session.SessionKey{Transport: manager.TransportKey(), IssuerToken: token}
				err := manager.DisableOperation(ctx, key, target, dispatch)
				return B503LiveResult{Disabled: err == nil}, normalizeB503OperationErr(err)
			}
		},
		Session: func(byte) VaillantB503SessionStatus {
			snapshot := manager.StatusSnapshot()
			return VaillantB503SessionStatus{State: snapshot.State.String(), Owned: snapshot.Owned}
		},
		Availability: func(ctx context.Context, target byte) B503Availability {
			return legacyB503Availability(ctx, dispatcher, manager, target)
		},
	}
}

func legacyB503HistoryList(ctx context.Context, dispatcher RPCDispatcher, target byte, limit int) (VaillantB503HistoryList, error) {
	if limit < 1 || limit > 16 {
		return VaillantB503HistoryList{}, fmt.Errorf("%w: limit must be between 1 and 16", errInvalidArgument)
	}
	records := make([]VaillantB503HistoryRecord, 0, limit)
	for index := 0; index < limit; index++ {
		payload := append(b503.EncodeErrorHistory(), byte(index))
		resp, err := dispatcher.Invoke(ctx, target, payload)
		if err != nil {
			normalized := normalizeB503OperationErr(err)
			code, ok := classifyB503Error(normalized)
			if !ok {
				code = "UPSTREAM_RPC_FAILED"
			}
			return VaillantB503HistoryList{Records: records, Failure: &VaillantB503HistoryFailure{
				Index: index, Code: code, Message: err.Error(),
			}}, nil
		}
		record, err := b503.DecodeErrorHistory(resp)
		if err != nil {
			return VaillantB503HistoryList{Records: records, Failure: &VaillantB503HistoryFailure{
				Index: index, Code: "DECODE_FAILED", Message: err.Error(),
			}}, nil
		}
		if record.Index != byte(index) {
			return VaillantB503HistoryList{Records: records, Failure: &VaillantB503HistoryFailure{
				Index: index, Code: "DECODE_FAILED", Message: fmt.Sprintf("requested history index %d, device echoed %d", index, record.Index),
			}}, nil
		}
		records = append(records, historyToRecord(record))
	}
	return VaillantB503HistoryList{Records: records}, nil
}

func historyToRecord(r b503.ErrorHistoryRecord) VaillantB503HistoryRecord {
	record := VaillantB503HistoryRecord{
		Index: int(r.Index),
		Slots: make([]*int, len(r.Slots)),
	}
	for index, slot := range r.Slots {
		if slot == b503.EmptySlot {
			continue
		}
		value := int(slot)
		record.Slots[index] = &value
	}
	if value, ok := r.FirstActive(); ok {
		first := int(value)
		record.FirstActiveError = &first
	}
	return record
}

func hexString(b []byte) string {
	const hexd = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[2*i] = hexd[v>>4]
		out[2*i+1] = hexd[v&0x0f]
	}
	return string(out)
}

// --- error model ----------------------------------------------------------

var (
	errSessionBusy       = errors.New("b503mcp: SESSION_BUSY")
	errTransportDown     = errors.New("b503mcp: TRANSPORT_DOWN")
	errUnknown           = errors.New("b503mcp: UNKNOWN")
	errNotSupported      = errors.New("b503mcp: NOT_SUPPORTED")
	errInvalidToken      = errors.New("b503mcp: INVALID_TOKEN")
	errInvalidArgument   = errors.New("b503mcp: INVALID_ARGUMENT")
	errDecodeFailed      = errors.New("b503mcp: DECODE_FAILED")
	errUpstreamRPCFailed = errors.New("b503mcp: UPSTREAM_RPC_FAILED")
)

// normalizeSessionErr maps internal FSM errors to the public code set.
// EXPIRED is an internal-only state and is NEVER surfaced (spec §7.1.1).
func normalizeSessionErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, b503session.ErrTransportDown):
		return errTransportDown
	case errors.Is(err, b503session.ErrSessionBusy):
		return errSessionBusy
	case errors.Is(err, b503session.ErrWrongToken):
		// Spec §7.1.1: issuer_token mismatch surfaces as SESSION_BUSY on
		// the public wire (disable-with-wrong-token is indistinguishable
		// from second-claimant to the caller).
		return errSessionBusy
	case errors.Is(err, b503session.ErrTargetMismatch):
		return errSessionBusy
	case errors.Is(err, b503session.ErrCleanupPending):
		return errUnknown
	case errors.Is(err, b503session.ErrNotActive):
		return errSessionBusy
	default:
		return errSessionBusy
	}
}

func normalizeB503OperationErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, b503session.ErrTransportDown),
		errors.Is(err, b503session.ErrSessionBusy),
		errors.Is(err, b503session.ErrWrongToken),
		errors.Is(err, b503session.ErrTargetMismatch),
		errors.Is(err, b503session.ErrCleanupPending),
		errors.Is(err, b503session.ErrNotActive):
		return normalizeSessionErr(err)
	default:
		return fmt.Errorf("%w: %v", errUpstreamRPCFailed, err)
	}
}

// classifyB503Error maps b503mcp sentinels to public envelope codes.
func classifyB503Error(err error) (string, bool) {
	var operation B503OperationError
	if errors.As(err, &operation) {
		return operation.Code, true
	}
	switch {
	case errors.Is(err, errSessionBusy):
		return "SESSION_BUSY", true
	case errors.Is(err, errTransportDown):
		return "TRANSPORT_DOWN", true
	case errors.Is(err, errUnknown):
		return "UNKNOWN", true
	case errors.Is(err, errNotSupported):
		return "NOT_SUPPORTED", true
	case errors.Is(err, errInvalidToken):
		return "INVALID_TOKEN", true
	case errors.Is(err, errInvalidArgument):
		return "INVALID_ARGUMENT", true
	case errors.Is(err, errDecodeFailed):
		return "DECODE_FAILED", true
	case errors.Is(err, errUpstreamRPCFailed):
		return "UPSTREAM_RPC_FAILED", true
	}
	return "", false
}

// b503Envelope wraps newToolEnvelope and injects
// `meta.capabilities.vaillant_b503.reason` so clients can consume the
// capability signal directly from every B503 tool response, instead of
// only inferring state by watching which calls fail. The capability
// probe honors the request context so a slow dispatcher cannot hang
// tools/call after the main handler has already produced a result.
func (st *b503State) b503Envelope(ctx context.Context, data any, err error, isError bool) map[string]any {
	return st.b503EnvelopeFor(ctx, nil, data, err, isError)
}

// b503EnvelopeFor binds capability metadata to target when a tool has already
// resolved one. The established tools retain b503Envelope's default-target
// behavior; the two newly promoted target-aware tools must not report a
// different device's probe result in their stable output metadata.
func (st *b503State) b503EnvelopeFor(ctx context.Context, target *byte, data any, err error, isError bool) map[string]any {
	env := newToolEnvelope(data, err)
	reason := AvailabilityUnknown
	if st != nil && st.server != nil {
		if target == nil {
			reason = st.server.VaillantB503AvailabilityCtx(ctx)
		} else {
			reason = st.server.VaillantB503AvailabilityAtCtx(ctx, *target)
		}
	}
	if meta, ok := env["meta"].(map[string]any); ok {
		caps, _ := meta["capabilities"].(map[string]any)
		if caps == nil {
			caps = make(map[string]any)
		}
		caps["vaillant_b503"] = map[string]any{
			"reason":    string(reason),
			"available": reason == AvailabilityAvailable,
		}
		meta["capabilities"] = caps
	}
	return callToolResultText(mustJSON(env), isError)
}

func (st *b503State) okEnvelope(ctx context.Context, data any) map[string]any {
	return st.b503Envelope(ctx, data, nil, false)
}

func (st *b503State) okEnvelopeAt(ctx context.Context, target byte, data any) map[string]any {
	return st.b503EnvelopeFor(ctx, &target, data, nil, false)
}

func (st *b503State) errEnvelope(ctx context.Context, err error) map[string]any {
	return st.b503Envelope(ctx, nil, err, true)
}

func (st *b503State) errEnvelopeAt(ctx context.Context, target byte, err error) map[string]any {
	return st.b503EnvelopeFor(ctx, &target, nil, err, true)
}

// --- capability -----------------------------------------------------------

// VaillantB503Availability returns the current capability reason for the
// B503 surface on this server. Back-compat shim around the context-aware
// form — avoid this in request paths because it uses
// context.Background() and will not honor caller timeouts/cancellation.
func (s *Server) VaillantB503Availability() B503Availability {
	return s.VaillantB503AvailabilityCtx(context.Background())
}

// VaillantB503AvailabilityCtx returns the current capability reason,
// honoring the caller's context for probe cancellation/deadline. Used
// by st.b503Envelope so every B503 tool response reports a capability
// derived under the same deadline as the response itself.
func (s *Server) VaillantB503AvailabilityCtx(ctx context.Context) B503Availability {
	st, ok := b503StateFor(s)
	if !ok {
		return AvailabilityUnknown
	}
	return st.opts.Operations.Availability(ctx, st.opts.DefaultTarget)
}

func (s *Server) VaillantB503AvailabilityAtCtx(ctx context.Context, target byte) B503Availability {
	st, ok := b503StateFor(s)
	if !ok {
		return AvailabilityUnknown
	}
	return st.opts.Operations.Availability(ctx, target)
}

func legacyB503Availability(ctx context.Context, dispatcher RPCDispatcher, manager *b503session.Manager, target byte) B503Availability {
	manager.MarkQualifiedTarget(target)
	if manager.TargetBlocked(target) {
		return AvailabilityUnknown
	}
	if manager.LastRefreshTransportDown() {
		return AvailabilityTransportDown
	}
	snapshot := manager.StatusSnapshot()
	if snapshot.State == b503session.Refreshing {
		return AvailabilityUnknown
	}
	if snapshot.Owned {
		// Live-monitor session gate is held (Enabling / Active / Refreshing) → enable/disable by
		// another client would return SESSION_BUSY. Surface that
		// literally so preflight/backoff logic doesn't see AVAILABLE
		// contradicted by a concurrent error.code=SESSION_BUSY. Using
		// IsOwned() (rather than State()==Active) covers Refreshing too.
		return AvailabilitySessionBusy
	}
	_, err := dispatcher.Invoke(ctx, target, b503.EncodeCurrentError())
	if err == nil {
		return AvailabilityAvailable
	}
	if errors.Is(err, b503session.ErrTransportDown) {
		return AvailabilityTransportDown
	}
	return AvailabilityUnknown
}
