package main

import (
	"bufio"
	"context"
	"errors"
	"expvar"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mdns"
	"github.com/Project-Helianthus/helianthus-gateway/ui"
)

func newHTTPControlPlaneGraphQLHandlers(
	builder *graphql.Builder,
	hub *graphql.BroadcastHub,
	readers currentReaders,
) (http.Handler, http.Handler, http.Handler, error) {
	query, err := newReaderHandler(readers, func(registry mcp.Registry, router mcp.Invoker) (http.Handler, error) {
		return graphql.NewInvokeHandler(builder, registry, router)
	})
	if err != nil {
		return nil, nil, nil, err
	}
	snapshot, err := graphql.NewProjectionSnapshotHandler(builder)
	if err != nil {
		return nil, nil, nil, err
	}
	subscription, err := newReaderHandler(readers, func(registry mcp.Registry, router mcp.Invoker) (http.Handler, error) {
		return graphql.NewSubscriptionHandler(builder, registry, router, hub)
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return gatewaySemanticGraphQueryHandler(query), snapshot, gatewaySemanticGraphQueryHandler(subscription), nil
}

func newReaderHandler(readers currentReaders, build func(mcp.Registry, mcp.Invoker) (http.Handler, error)) (http.Handler, error) {
	registry, router := readers()
	handler, err := build(registry, router)
	if err != nil {
		return nil, err
	}
	var mu sync.Mutex
	handlerForRequest := func() (http.Handler, error) {
		currentRegistry, currentRouter := readers()
		mu.Lock()
		defer mu.Unlock()
		if currentRegistry != registry || currentRouter != router {
			currentHandler, err := build(currentRegistry, currentRouter)
			if err != nil {
				return nil, err
			}
			registry, router, handler = currentRegistry, currentRouter, currentHandler
		}
		return handler, nil
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler, err := handlerForRequest()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		handler.ServeHTTP(w, r)
	}), nil
}

type httpControlPlaneRoutePlan struct {
	metricsPath      string
	graphqlPath      string
	snapshotPath     string
	subscriptionPath string
	mcpPath          string
	dumpUploadPath   string
	uiPath           string
	portalPath       string
}

func newHTTPControlPlaneRoutePlan(cfg ebusgateway.Config, hasBusObservability bool) httpControlPlaneRoutePlan {
	plan := httpControlPlaneRoutePlan{
		graphqlPath:      cfg.GraphQLPath,
		snapshotPath:     cfg.SnapshotPath,
		subscriptionPath: cfg.SubscriptionPath,
		mcpPath:          cfg.MCPPath,
	}
	if hasBusObservability {
		plan.metricsPath = normalizeMountPath(cfg.MetricsPath, ebusgateway.DefaultMetricsPath)
	}
	if cfg.DumpUploadPath != "" {
		plan.dumpUploadPath = cfg.DumpUploadPath
		if !strings.HasPrefix(plan.dumpUploadPath, "/") {
			plan.dumpUploadPath = "/" + plan.dumpUploadPath
		}
	}
	if cfg.UIPath != "" {
		plan.uiPath = normalizeMountPath(cfg.UIPath, "/ui")
	}
	if cfg.PortalPath != "" {
		plan.portalPath = normalizeMountPath(cfg.PortalPath, "/portal")
	}
	return plan
}

func (plan httpControlPlaneRoutePlan) manifest() []string {
	routes := make([]string, 0, 13)
	if plan.metricsPath != "" {
		routes = append(routes, plan.metricsPath)
	}
	routes = append(routes,
		"/debug/vars",
		"/debug/v8/admin-events",
		plan.graphqlPath,
		plan.snapshotPath,
		plan.subscriptionPath,
		plan.mcpPath,
		"/graphql/portal/v1",
		"/admin/eebus/v1/",
	)
	if plan.dumpUploadPath != "" {
		routes = append(routes, plan.dumpUploadPath)
	}
	if plan.uiPath != "" {
		routes = append(routes, plan.uiPath+"/", plan.uiPath)
	}
	if plan.portalPath != "" {
		routes = append(routes, plan.portalPath+"/", plan.portalPath)
	}
	return routes
}

func httpControlPlaneRouteManifest(cfg ebusgateway.Config, hasBusObservability bool) []string {
	return newHTTPControlPlaneRoutePlan(cfg, hasBusObservability).manifest()
}

func registerHTTPControlPlaneCoreRoutes(
	mux *http.ServeMux,
	plan httpControlPlaneRoutePlan,
	dumpOutputDir string,
	metricsHandler http.Handler,
	queryHandler http.Handler,
	snapshotHandler http.Handler,
	subscriptionHandler http.Handler,
	mcpServer *mcp.Server,
	eebusAdminHandler http.Handler,
) {
	if plan.metricsPath != "" {
		mux.Handle(plan.metricsPath, metricsHandler)
	}
	// The gateway owns its mux, so expvar's default-mux registration must be
	// mounted explicitly.
	mux.Handle("/debug/vars", expvar.Handler())
	mux.HandleFunc("/debug/v8/admin-events", handleV8AdminEvents)
	mux.Handle(plan.graphqlPath, queryHandler)
	mux.Handle(plan.snapshotPath, snapshotHandler)
	mux.Handle(plan.subscriptionPath, subscriptionHandler)
	mux.Handle(plan.mcpPath, mcpServer.Handler())
	mux.Handle("/admin/eebus/v1/", eebusAdminHandler)
	if plan.dumpUploadPath != "" {
		mux.Handle(plan.dumpUploadPath, ebusgateway.NewRegisterDumpUploadHandler(dumpOutputDir))
	}
	if plan.uiPath != "" {
		uiHandler := ui.NewHandler(plan.graphqlPath)
		mux.Handle(plan.uiPath+"/", http.StripPrefix(plan.uiPath, uiHandler))
		mux.HandleFunc(plan.uiPath, func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, plan.uiPath+"/", http.StatusMovedPermanently)
		})
	}
}

// newGatewayControlPlaneContext retains request and operator context values while
// deferring shared lifecycle cancellation until final transport retirement.
func newGatewayControlPlaneContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(context.WithoutCancel(ctx))
}

// httpControlPlaneHandler retains host resources until admitted HTTP handlers
// finish. Hijacked transports cannot access the Portal configuration store.
type httpControlPlaneHandler struct {
	http.Handler
	mu             sync.Mutex
	active         int
	retired        bool
	closeResources func()
}

func (h *httpControlPlaneHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	if h.retired {
		h.mu.Unlock()
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	h.active++
	h.mu.Unlock()
	release := sync.OnceFunc(func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.active--
		if h.retired && h.active == 0 {
			h.closeResources()
		}
	})
	defer release()
	h.Handler.ServeHTTP(&httpControlPlaneResponseWriter{ResponseWriter: w, release: release}, r)
}

type httpControlPlaneResponseWriter struct {
	http.ResponseWriter
	release func()
}

func (w *httpControlPlaneResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *httpControlPlaneResponseWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *httpControlPlaneResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		// net/http no longer owns this connection, and shutdown does not wait
		// for it. Do not let its read loop retain the configuration writer.
		w.release()
	}
	return conn, rw, err
}

func (h *httpControlPlaneHandler) retire() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.retired = true
	if h.active == 0 {
		h.closeResources()
	}
}

// The control plane's operating-system endpoints are seams for offline
// composition fixtures. Production binds the configured TCP address and the
// owner-only eeBUS operator socket (see openEEBusOperatorEndpoint for its
// location); a fixture substitutes in-memory transports so the composed mux,
// server and shutdown path run without binding anything.
var (
	listenHTTPControlPlane     = net.Listen
	startEEBusOperatorEndpoint = (*mcp.Server).StartEEBusV1OperatorEndpoint
)

func startHTTPControlPlaneListener(
	ctx context.Context,
	cfg ebusgateway.Config,
	mux *http.ServeMux,
	gateway *ebusgateway.Gateway,
	mcpServer *mcp.Server,
	eebusProvider mcp.EEBusV1Provider,
	resources ...io.Closer,
) (*http.Server, mdns.Advertiser, error) {
	// Startup failure, Serve termination, and the shutdown owner may race to clean up.
	closeResources := sync.OnceFunc(func() {
		for _, resource := range resources {
			_ = resource.Close()
		}
	})
	started := false
	defer func() {
		if !started {
			closeResources()
		}
	}()
	var operatorEndpoint io.Closer
	var err error
	if eebusProvider != nil {
		operatorEndpoint, err = openEEBusOperatorEndpoint(ctx, mcpServer, eebusConfiguredStateRoot(cfg), eebusOperatorSocketDirectory(cfg))
		if err != nil {
			return nil, nil, fmt.Errorf("start eeBUS operator MCP endpoint: %w", err)
		}
	}

	listener, err := listenHTTPControlPlane("tcp", cfg.HTTPAddr)
	if err != nil {
		if operatorEndpoint != nil {
			_ = operatorEndpoint.Close()
		}
		return nil, nil, err
	}

	handler := &httpControlPlaneHandler{Handler: mux, closeResources: closeResources}
	server := &http.Server{Addr: listener.Addr().String(), Handler: handler}
	if operatorEndpoint != nil {
		server.RegisterOnShutdown(func() {
			_ = operatorEndpoint.Close()
		})
	}
	go func() {
		defer handler.retire()
		defer func() {
			if operatorEndpoint != nil {
				_ = operatorEndpoint.Close()
			}
		}()
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Printf("http server error: %v", err)
		}
	}()

	var advertiser mdns.Advertiser
	if cfg.MDNSAdvertise {
		port := listener.Addr().(*net.TCPAddr).Port
		advertiser, err = mdns.Advertise(ctx, mdns.Service{
			Instance: cfg.MDNSInstance,
			Service:  mdns.ServiceTypeGateway,
			Port:     port,
			Text:     gatewayMDNSText(cfg),
		})
		if err != nil {
			_ = server.Close()
			if operatorEndpoint != nil {
				_ = operatorEndpoint.Close()
			}
			return nil, nil, err
		}
	}

	started = true
	return server, advertiser, nil
}

func shutdownHTTPControlPlane(server *http.Server) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return shutdownHTTPControlPlaneWithContext(server, ctx)
}

func shutdownHTTPControlPlaneWithContext(server *http.Server, ctx context.Context) error {
	if server == nil {
		return nil
	}
	if handler, ok := server.Handler.(*httpControlPlaneHandler); ok {
		defer handler.retire()
	}
	if err := server.Shutdown(ctx); err == nil {
		return nil
	} else if closeErr := server.Close(); closeErr != nil {
		return errors.Join(err, closeErr)
	} else {
		return err
	}
}
