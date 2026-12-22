package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

type m2mGraphQLRuntime struct {
	listener net.Listener
	server   *http.Server
}

const (
	m2mHTTPHeaderTimeout     = 5 * time.Second
	m2mHTTPBodyTimeout       = 10 * time.Second
	m2mResponseHeadroom      = 500 * time.Millisecond
	m2mProcessingHeadroom    = 250 * time.Millisecond
	m2mRequestTimeout        = m2mHTTPBodyTimeout - m2mResponseHeadroom
	m2mNativeOperationBudget = m2mRequestTimeout - m2mProcessingHeadroom
	m2mMaxPreTLSConnections  = 16
)

type boundedM2MListener struct {
	net.Listener
	slots chan struct{}
}

type boundedM2MConnection struct {
	net.Conn
	release func()
	once    sync.Once
}

func newBoundedM2MListener(listener net.Listener, capacity int) *boundedM2MListener {
	return &boundedM2MListener{Listener: listener, slots: make(chan struct{}, capacity)}
}

func (listener *boundedM2MListener) Accept() (net.Conn, error) {
	for {
		connection, err := listener.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case listener.slots <- struct{}{}:
			return &boundedM2MConnection{Conn: connection, release: func() { <-listener.slots }}, nil
		default:
			_ = connection.Close()
		}
	}
}

func (connection *boundedM2MConnection) Close() error {
	err := connection.Conn.Close()
	connection.once.Do(connection.release)
	return err
}

func newM2MGraphQLRuntimeWithRoutes(config ebusgateway.Config, bindings *managedSidecarBindings, routes func(http.Handler) (http.Handler, error)) (*m2mGraphQLRuntime, error) {
	if config.M2MGraphQL.Disabled() {
		return nil, nil
	}
	if err := validateM2MGraphQLConfig(config.M2MGraphQL); err != nil {
		return nil, err
	}
	if err := config.ValidatePortalStorage(); err != nil {
		return nil, err
	}
	tlsConfig, err := newM2MTLSConfig(config.M2MGraphQL)
	if err != nil {
		return nil, errors.New("M2M GraphQL TLS configuration is invalid")
	}
	allowed := make(map[string]struct{}, len(config.M2MGraphQL.AllowedAssets))
	for _, asset := range config.M2MGraphQL.AllowedAssets {
		allowed[asset] = struct{}{}
	}
	pvCurrent := hostSemanticCurrentRead(bindings.hostTree, hostPVPack)
	storageCurrent := bindings.storageCurrentRead(config)
	evseCurrent := hostSemanticCurrentRead(bindings.hostTree, hostEVSEPack)
	graphqlHandler, err := m2mgraphql.NewHandler(m2mgraphql.Config{
		AllowedAssets:          allowed,
		SemanticPVCurrent:      pvCurrent,
		SemanticStorageCurrent: storageCurrent,
		SemanticEVSECurrent:    evseCurrent,
	})
	if err != nil {
		return nil, errors.New("M2M GraphQL handler configuration is invalid")
	}
	graphqlHandler, err = gatewayRemoteSemanticHandler(graphqlHandler, allowed, pvCurrent, storageCurrent, evseCurrent)
	if err != nil {
		return nil, errors.New("M2M GraphQL handler configuration is invalid")
	}
	handler := graphqlHandler
	if routes != nil {
		handler, err = routes(graphqlHandler)
		if err != nil {
			return nil, err
		}
	}
	rawListener, err := net.Listen("tcp", config.M2MGraphQL.ListenAddr)
	if err != nil {
		return nil, errors.New("M2M GraphQL listener could not start")
	}
	listener := newBoundedM2MListener(rawListener, m2mMaxPreTLSConnections)
	runtime := &m2mGraphQLRuntime{listener: listener}
	// The listener provides server-authenticated TLS 1.3 transport integrity
	// only. No client principal is derived: client certificates are optional
	// and publication is filtered by the configured asset allow-list.
	runtime.server = &http.Server{TLSConfig: tlsConfig, ErrorLog: log.New(io.Discard, "", 0), ReadHeaderTimeout: m2mHTTPHeaderTimeout, ReadTimeout: m2mHTTPBodyTimeout, WriteTimeout: m2mHTTPBodyTimeout, IdleTimeout: m2mHTTPBodyTimeout, Handler: newM2MRequestDeadlineHandler(handler, m2mRequestTimeout)}
	go func() { _ = runtime.server.Serve(tls.NewListener(listener, tlsConfig)) }()
	return runtime, nil
}

func newM2MRequestDeadlineHandler(next http.Handler, timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		ctx, cancel := context.WithTimeout(request.Context(), timeout)
		defer cancel()
		next.ServeHTTP(response, request.WithContext(ctx))
	})
}

// gatewayGraphCodedError carries a SemReg error id in the extension the remote
// graph handler copies onto the response. A plain error stays SOURCE_UNAVAILABLE.
type gatewayGraphCodedError struct {
	code    string
	message string
}

func (e gatewayGraphCodedError) Error() string { return e.message }

func (e gatewayGraphCodedError) Extensions() map[string]any {
	return map[string]any{"code": e.code}
}

func gatewayGraphCode(err error) error {
	if err == nil {
		return nil
	}
	var semantic *semreg.Error
	if errors.As(err, &semantic) && semantic != nil && semantic.ID != "" {
		return gatewayGraphCodedError{code: string(semantic.ID), message: semantic.Error()}
	}
	return err
}

// The page and the omission vector use the same JSON shape as the local schema
// and the MCP tools, so one request has one canonical record.
type gatewayGraphResourceList struct {
	graph.ResourcePage
	NotIncluded []graph.NotIncludedAsset `json:"not_included,omitempty"`
}

type gatewayGraphTraversal struct {
	graph.TraversalPage
	NotIncluded []graph.NotIncludedAsset `json:"not_included,omitempty"`
}

func gatewayGraphTree() (*tree.Tree, error) {
	graphTree := gatewayComposedTree()
	if graphTree == nil {
		return nil, errors.New("semantic graph read unavailable")
	}
	return graphTree, nil
}

func gatewayGraphDecode(variables map[string]any, dst any) error {
	if variables == nil {
		variables = map[string]any{}
	}
	raw, err := json.Marshal(variables)
	if err != nil {
		return &semreg.Error{ID: semreg.InvalidValue, Detail: "invalid semantic graph arguments"}
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return &semreg.Error{ID: semreg.InvalidValue, Detail: "invalid semantic graph arguments"}
	}
	return nil
}

func gatewayGraphFinish(record semreg.Record, err error) (json.RawMessage, error) {
	if err != nil {
		return nil, gatewayGraphCode(err)
	}
	canonical, err := semreg.CanonicalJSON(record)
	if err != nil {
		return nil, gatewayGraphCode(err)
	}
	return json.RawMessage(canonical), nil
}

func gatewaySemanticResourcesRead(ctx context.Context, variables map[string]any) (json.RawMessage, error) {
	graphTree, err := gatewayGraphTree()
	if err != nil {
		return nil, err
	}
	var request graph.ListRequest
	if err := gatewayGraphDecode(variables, &request); err != nil {
		return nil, gatewayGraphCode(err)
	}
	result, err := graphTree.ListResources(ctx, request)
	return gatewayGraphFinish(gatewayGraphResourceList{result.Page, result.NotIncluded}, err)
}

func gatewaySemanticTraversalRead(ctx context.Context, variables map[string]any) (json.RawMessage, error) {
	graphTree, err := gatewayGraphTree()
	if err != nil {
		return nil, err
	}
	var request graph.TraversalRequest
	if err := gatewayGraphDecode(variables, &request); err != nil {
		return nil, gatewayGraphCode(err)
	}
	result, err := graphTree.Traverse(ctx, request)
	return gatewayGraphFinish(gatewayGraphTraversal{result.Page, result.NotIncluded}, err)
}

func gatewaySemanticLensRead(ctx context.Context, variables map[string]any) (json.RawMessage, error) {
	graphTree, err := gatewayGraphTree()
	if err != nil {
		return nil, err
	}
	var request graph.LensRequest
	if err := gatewayGraphDecode(variables, &request); err != nil {
		return nil, gatewayGraphCode(err)
	}
	result, err := graphTree.RetrieveLens(ctx, request)
	return gatewayGraphFinish(result, err)
}

func gatewaySemanticElementCatalogRead(ctx context.Context, _ map[string]any) (json.RawMessage, error) {
	graphTree, err := gatewayGraphTree()
	if err != nil {
		return nil, err
	}
	return gatewayGraphFinish(graphTree.Catalog(ctx))
}

func newM2MTLSConfig(config ebusgateway.M2MGraphQLConfig) (*tls.Config, error) {
	certificate, err := tls.LoadX509KeyPair(config.ServerCertFile, config.ServerKeyFile)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(certificate.Certificate[0])
	if err != nil || leaf.VerifyHostname(config.ServerName) != nil {
		return nil, errors.New("server certificate identity mismatch")
	}
	certificate.Leaf = leaf
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate}, ClientAuth: tls.NoClientCert, SessionTicketsDisabled: true}
	return tlsConfig, nil
}

func (runtime *m2mGraphQLRuntime) Addr() string {
	if runtime == nil || runtime.listener == nil {
		return ""
	}
	return runtime.listener.Addr().String()
}
func (runtime *m2mGraphQLRuntime) Close() error {
	if runtime == nil || runtime.server == nil {
		return nil
	}
	return runtime.server.Close()
}
