package mcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-ebusreg/router"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
)

type Registry interface {
	Iterate(func(registry.DeviceEntry) bool)
	Lookup(address byte) (registry.DeviceEntry, bool)
	// IterateSnapshots is the value-typed counterpart to Iterate
	// (added in helianthus-ebusreg P9). Each callback invocation
	// receives a DeviceEntrySnapshot taken under the registry's
	// RLock; the lock is released before the callback runs.
	// Race-free reads of identity fields without lock-free
	// dereferencing of live *deviceEntry pointers.
	IterateSnapshots(func(registry.DeviceEntrySnapshot) bool)
	// LookupEntrySnapshot is the value-typed counterpart to Lookup
	// (added in helianthus-ebusreg P9). Returns a value copy of the
	// entry's identity fields under the registry's RLock; race-free
	// for callers that don't need the live pointer or Planes /
	// Projections.
	LookupEntrySnapshot(address byte) (registry.DeviceEntrySnapshot, bool)
	// LookupSlot exposes the AddressSlot enum state so MCP responses
	// can project discovery_source / verification_state into
	// JSON-serializable strings (P3.5). Mirrors the same method on
	// *registry.DeviceRegistry.
	//
	// DEPRECATED for label projection: prefer LookupSlotSnapshot for
	// any code that reads `slot.DiscoverySource` / `.VerificationState`
	// outside the registry's lock. The live pointer can be mutated
	// concurrently by Register / RegisterPassiveObserved / MarkSlot*
	// callers; reading the int-typed enums is atomic in practice on
	// supported architectures but the race detector flags it under
	// contention. Retained for callers that need a stable pointer
	// for FirstObservedAt walks or device-attached probes.
	LookupSlot(address byte) (*registry.AddressSlot, bool)
	// LookupSlotSnapshot returns a value-typed snapshot of the slot
	// taken under the registry's RLock. Callers can read snapshot
	// fields without race risk (P8.1 / P8.3). Mirrors the same
	// method on *registry.DeviceRegistry.
	LookupSlotSnapshot(address byte) (registry.AddressSlotSnapshot, bool)
}

type Invoker interface {
	Invoke(ctx context.Context, plane router.Plane, methodName string, params map[string]any) (any, error)
}

type ServiceStatus struct {
	Status           string `json:"status"`
	FirmwareVersion  string `json:"firmware_version"`
	UpdatesAvailable bool   `json:"updates_available"`
	InitiatorAddress string `json:"initiator_address,omitempty"`
	// Condition names a degraded or failed condition of the service, for
	// example the failed generation-owned startup task of an admitted eBUS
	// generation. Empty when there is none.
	Condition string `json:"condition,omitempty"`
}

type StatusProvider interface {
	DaemonStatus() ServiceStatus
	AdapterStatus() ServiceStatus
}

type Server struct {
	registry                 Registry
	invoker                  Invoker
	readerSource             func() (Registry, Invoker)
	statusProvider           StatusProvider
	semanticGraph            *tree.Tree
	serverVersion            string
	sharedSemanticMu         sync.RWMutex
	sharedSemanticProvider   SemanticSnapshotProvider
	sharedSemanticRegistered bool
	runtimeControlMu         sync.RWMutex
	runtimeControl           RuntimeControlService
	runtimeControlRegistered bool

	tools []Tool
}

// toolRuntimeStatusGetName reads the state of the gateway process and of its
// adapter link.
const toolRuntimeStatusGetName = "helianthus_runtime_status_get"

type staticStatusProvider struct{}

func (staticStatusProvider) DaemonStatus() ServiceStatus {
	return ServiceStatus{
		Status:           "running",
		FirmwareVersion:  "",
		UpdatesAvailable: false,
		InitiatorAddress: "",
	}
}

func (staticStatusProvider) AdapterStatus() ServiceStatus {
	return ServiceStatus{
		Status:           "unknown",
		FirmwareVersion:  "",
		UpdatesAvailable: false,
	}
}

type envelopeConsistency struct {
	mode          string
	snapshotID    string
	dataTimestamp time.Time
}

func (s *Server) hasToolNamed(name string) bool {
	if s == nil {
		return false
	}
	for _, tool := range s.tools {
		if tool.Name == name {
			return true
		}
	}
	return false
}

func (s *Server) SetStatusProvider(provider StatusProvider) {
	if s == nil || provider == nil {
		return
	}
	s.statusProvider = provider
}

// SetServerVersion binds the immutable process release authority exposed by
// MCP initialize. Callers configure it once during server construction.
func (s *Server) SetServerVersion(version string) error {
	if s == nil {
		return errors.New("mcp server is nil")
	}
	version = strings.TrimSpace(version)
	if version == "" || len(version) > 64 || strings.ContainsAny(version, "\r\n\x00") {
		return errors.New("mcp server version is invalid")
	}
	s.serverVersion = version
	return nil
}

// SetReaderSource installs the live registry and router source before serving.
func (s *Server) SetReaderSource(source func() (Registry, Invoker)) {
	s.readerSource = source
}

// CurrentRegistry returns the registry for the current request.
func (s *Server) CurrentRegistry() Registry {
	registry, _ := s.currentReaders()
	return registry
}

func (s *Server) currentReaders() (Registry, Invoker) {
	if s.readerSource == nil {
		return s.registry, s.invoker
	}
	return s.readerSource()
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.ServeHTTP)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r == nil {
		http.Error(w, "request missing", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPost:
		s.handlePost(w, r)
	default:
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handlePost(w http.ResponseWriter, r *http.Request) {
	const maximumRequestBodyBytes = 1 << 20
	body, err := io.ReadAll(io.LimitReader(r.Body, maximumRequestBodyBytes+1))
	if err != nil {
		http.Error(w, "read failed", http.StatusBadRequest)
		return
	}
	defer func() { _ = r.Body.Close() }()
	if len(body) > maximumRequestBodyBytes {
		s.writeRPCError(w, nil, rpcErrorInvalidRequest("request body too large"))
		return
	}

	var req rpcRequest
	if !json.Valid(body) {
		s.writeRPCError(w, req.ID, rpcErrorInvalidRequest("invalid json"))
		return
	}
	// The members are checked before they are decoded, so a doubled member is
	// named whatever its values are. The id of a refused envelope is not read
	// from it, so the answer carries an explicit null.
	if err := validateRPCEnvelopeMembers(body); err != nil {
		s.writeRPCError(w, json.RawMessage("null"), rpcErrorInvalidRequest(err.Error()))
		return
	}
	if err := json.Unmarshal(body, &req); err != nil {
		s.writeRPCError(w, req.ID, rpcErrorInvalidRequest("invalid json"))
		return
	}
	if req.JSONRPC != "2.0" || req.Method == "" {
		s.writeRPCError(w, req.ID, rpcErrorInvalidRequest("invalid jsonrpc request"))
		return
	}

	result, rpcErr := s.dispatch(r.Context(), req.Method, req.Params)
	if req.ID == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if rpcErr != nil {
		s.writeRPCError(w, req.ID, rpcErr)
		return
	}
	s.writeRPCResult(w, req.ID, result)
}

// validateRPCEnvelopeMembers checks only the envelope; params retain their own validation.
// The caller has already validated the JSON syntax with json.Valid.
func validateRPCEnvelopeMembers(body []byte) error {
	decoder := json.NewDecoder(strings.NewReader(string(body)))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != json.Delim('{') {
		return nil
	}
	seen := make(map[string]struct{})
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("invalid jsonrpc request member")
		}
		// encoding/json fills a field of rpcRequest from any member whose
		// name equals the field's name under Unicode case folding, so those
		// names are compared the same way. Other members are dropped by the
		// decoder and are compared by their exact letters.
		name := rpcRequestMember(key)
		if _, exists := seen[name]; exists {
			return fmt.Errorf("duplicate jsonrpc request member %q", name)
		}
		seen[name] = struct{}{}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return err
		}
	}
	_, err = decoder.Token()
	return err
}

// rpcRequestMember returns the name of the rpcRequest field that encoding/json
// fills from key, or key itself when no field takes it.
func rpcRequestMember(key string) string {
	for _, field := range []string{"jsonrpc", "id", "method", "params"} {
		if strings.EqualFold(key, field) {
			return field
		}
	}
	return key
}

func (s *Server) dispatch(ctx context.Context, method string, params json.RawMessage) (any, *rpcError) {
	switch method {
	case "initialize":
		return s.handleInitialize(params)
	case "tools/list":
		return s.handleToolsList()
	case "tools/call":
		return s.handleToolsCall(ctx, params)
	case "ping":
		return map[string]any{}, nil
	default:
		return nil, rpcErrorMethodNotFound(fmt.Sprintf("method %q not found", method))
	}
}

func (s *Server) handleInitialize(params json.RawMessage) (any, *rpcError) {
	var initParams map[string]any
	if len(params) > 0 {
		if err := json.Unmarshal(params, &initParams); err != nil {
			return nil, rpcErrorInvalidParams("initialize params invalid")
		}
	}

	sessionID, err := newSessionID()
	if err != nil {
		return nil, rpcErrorInternal("failed to generate session id")
	}

	return map[string]any{
		"protocolVersion": "2025-03-26",
		"capabilities": map[string]any{
			"tools": map[string]any{},
		},
		"serverInfo": map[string]any{
			"name":    "helianthus-gateway",
			"version": s.serverVersion,
		},
		"sessionId": sessionID,
	}, nil
}

func (s *Server) handleToolsList() (any, *rpcError) {
	return map[string]any{
		"tools": s.tools,
	}, nil
}

func jsonHasDuplicateKeys(document []byte) bool {
	decoder := json.NewDecoder(bytes.NewReader(document))
	decoder.UseNumber()
	duplicate, err := walkJSONValue(decoder)
	if err != nil {
		return false
	}
	if duplicate {
		return true
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return false
	}
	return false
}

func walkJSONValue(decoder *json.Decoder) (bool, error) {
	token, err := decoder.Token()
	if err != nil {
		return false, err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return false, nil
	}
	switch delimiter {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			rawKey, err := decoder.Token()
			if err != nil {
				return false, err
			}
			key, ok := rawKey.(string)
			if !ok {
				return false, errors.New("JSON object key is not a string")
			}
			if _, exists := seen[key]; exists {
				return true, nil
			}
			seen[key] = struct{}{}
			duplicate, err := walkJSONValue(decoder)
			if err != nil || duplicate {
				return duplicate, err
			}
		}
		_, err := decoder.Token()
		return false, err
	case '[':
		for decoder.More() {
			duplicate, err := walkJSONValue(decoder)
			if err != nil || duplicate {
				return duplicate, err
			}
		}
		_, err := decoder.Token()
		return false, err
	default:
		return false, errors.New("unexpected JSON delimiter")
	}
}

type callToolParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

type rawCallToolParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

func (s *Server) handleToolsCall(ctx context.Context, params json.RawMessage) (any, *rpcError) {
	var rawCall rawCallToolParams
	if err := json.Unmarshal(params, &rawCall); err != nil {
		return nil, rpcErrorInvalidParams("tools/call params invalid")
	}
	if rawCall.Name == "" {
		return nil, rpcErrorInvalidParams("tools/call missing name")
	}
	hasDuplicateKeys := jsonHasDuplicateKeys(params)
	if !s.hasToolNamed(rawCall.Name) {
		return nil, rpcErrorInvalidParams(fmt.Sprintf("unknown tool %q", rawCall.Name))
	}
	switch rawCall.Name {
	case SemanticSnapshotTool:
		return s.handleSharedSemanticSnapshot(ctx, rawCall.Arguments, hasDuplicateKeys), nil
	case SemanticResourcesListTool, SemanticTraverseTool, SemanticLensGetTool, SemanticCatalogGetTool:
		return s.handleSemanticGraph(ctx, rawCall, hasDuplicateKeys), nil
	case driverNamespacesListTool:
		return treeToolResult(s.listDriverNamespaces(ctx, rawCall, hasDuplicateKeys)), nil
	case driverMembersListTool:
		return treeToolResult(s.listDriverMembers(ctx, rawCall, hasDuplicateKeys)), nil
	case driverMemberGetTool:
		return treeToolResult(s.readDriverMember(ctx, rawCall, hasDuplicateKeys)), nil
	case driverMethodCallTool:
		return treeToolResult(s.callDriverMethod(ctx, rawCall, hasDuplicateKeys)), nil
	}
	if isRuntimeControlTool(rawCall.Name) {
		// Lifecycle tools refuse duplicate, missing, additional and
		// non-string members as a tool-level INVALID_ARGUMENT, so they read
		// the raw arguments before the generic duplicate-key rejection and
		// before any decoding into a map could discard a member.
		return s.handleRuntimeControlRawCall(ctx, rawCall.Name, rawCall.Arguments, hasDuplicateKeys), nil
	}
	if hasDuplicateKeys {
		return nil, rpcErrorInvalidParams("tools/call params contain duplicate object keys")
	}

	var call callToolParams
	if err := json.Unmarshal(params, &call); err != nil {
		return nil, rpcErrorInvalidParams("tools/call params invalid")
	}

	if result, handled := s.handleModbusV1Call(ctx, call.Name, call.Arguments); handled {
		return result, nil
	}

	if call.Name != toolRuntimeStatusGetName {
		return nil, rpcErrorInvalidParams(fmt.Sprintf("unknown tool %q", call.Name))
	}
	return callToolResultText(mustJSON(newToolEnvelope(s.runtimeStatus(), nil)), false), nil
}

func newToolEnvelope(data any, err error) map[string]any {
	return newToolEnvelopeWithConsistency(data, err, envelopeConsistency{
		mode:          "LIVE",
		dataTimestamp: time.Now().UTC(),
	})
}

func newToolEnvelopeWithConsistency(data any, err error, consistency envelopeConsistency) map[string]any {
	mode := strings.TrimSpace(consistency.mode)
	if mode == "" {
		mode = "LIVE"
	}
	timestamp := consistency.dataTimestamp
	if timestamp.IsZero() {
		timestamp = time.Now().UTC()
	}
	consistencyMeta := map[string]any{
		"mode": mode,
	}
	if strings.TrimSpace(consistency.snapshotID) != "" {
		consistencyMeta["snapshot_id"] = consistency.snapshotID
	}

	meta := map[string]any{
		"contract": map[string]any{
			"name":  "helianthus-ebus-mcp",
			"major": 1,
			"minor": 0,
		},
		"consistency":    consistencyMeta,
		"data_timestamp": timestamp.UTC().Format(time.RFC3339Nano),
		"data_hash":      hashData(data),
	}

	var envelopeError any
	if err != nil {
		code, retriable, sourceLayer := classifyToolError(err)
		envelopeError = map[string]any{
			"code":         code,
			"message":      err.Error(),
			"retriable":    retriable,
			"source_layer": sourceLayer,
		}
	}

	return map[string]any{
		"meta":  meta,
		"data":  data,
		"error": envelopeError,
	}
}

func hashData(data any) string {
	raw, err := json.Marshal(data)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func classifyToolError(err error) (code string, retriable bool, sourceLayer string) {
	if errors.Is(err, context.DeadlineExceeded) {
		return "TIMEOUT", true, "gateway"
	}
	return "INTERNAL", false, "gateway"
}

func (s *Server) runtimeStatus() map[string]any {
	return map[string]any{
		"daemon_status":  s.statusProvider.DaemonStatus(),
		"adapter_status": s.statusProvider.AdapterStatus(),
	}
}

type Tool struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	InputSchema map[string]any `json:"inputSchema"`
}

func callToolResultText(text string, isError bool) map[string]any {
	return map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": text},
		},
		"isError": isError,
	}
}

func mustJSON(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("%v", value)
	}
	return string(data)
}

func newSessionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id,omitempty"`
	Result  any       `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (s *Server) writeRPCResult(w http.ResponseWriter, id any, result any) {
	s.writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: id, Result: result})
}

func (s *Server) writeRPCError(w http.ResponseWriter, id any, err *rpcError) {
	s.writeRPC(w, rpcResponse{JSONRPC: "2.0", ID: id, Error: err})
}

func (s *Server) writeRPC(w http.ResponseWriter, response rpcResponse) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(response)
}

func rpcErrorInvalidRequest(message string) *rpcError {
	return &rpcError{Code: -32600, Message: message}
}

func rpcErrorMethodNotFound(message string) *rpcError {
	return &rpcError{Code: -32601, Message: message}
}

func rpcErrorInvalidParams(message string) *rpcError {
	return &rpcError{Code: -32602, Message: message}
}

func rpcErrorInternal(message string) *rpcError {
	return &rpcError{Code: -32603, Message: message}
}
