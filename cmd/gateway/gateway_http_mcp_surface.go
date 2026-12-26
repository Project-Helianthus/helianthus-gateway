package main

import (
	"encoding/json"
	"fmt"
	"log"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mcp/ebusstandard"
)

// gatewayHTTPMCPSurface holds the collaborators of the MCP surface that the
// HTTP server installs after provider composition and before any route is
// mounted. server, builder and cfg are required; both writers are optional.
type gatewayHTTPMCPSurface struct {
	server         *mcp.Server
	builder        *graphql.Builder
	cfg            *ebusgateway.Config
	scheduleWriter mcp.ScheduleWriter
	configWriter   mcp.ConfigWriter
}

func (surface gatewayHTTPMCPSurface) validate() error {
	switch {
	case surface.server == nil:
		return fmt.Errorf("mcp server missing for http mcp surface")
	case surface.builder == nil:
		return fmt.Errorf("graphql builder missing for http mcp surface")
	case surface.cfg == nil:
		return fmt.Errorf("configuration missing for http mcp surface")
	}
	return nil
}

// installGatewayHTTPMCPSurface binds the B503 tools and fields to the
// registered driver's operations before installing the remaining capabilities.
func installGatewayHTTPMCPSurface(surface gatewayHTTPMCPSurface) error {
	if err := surface.validate(); err != nil {
		return err
	}
	provider := newB503GraphQLProvider()
	mcp.RegisterVaillantB503Tools(surface.server, provider.toolOptions())
	surface.builder.SetVaillantB503Provider(provider)
	var factory responderCapabilityFactory
	if heating := heatingFactory(); heating != nil {
		factory = heatingResponderFactory{heating}
		installStandardCatalog(surface.server, heating)
	}
	installGatewayResponderCapability(*surface.cfg, factory)
	if surface.scheduleWriter != nil {
		surface.server.SetScheduleWriter(surface.scheduleWriter)
	}
	if surface.configWriter != nil {
		surface.server.SetConfigWriter(surface.configWriter)
	}
	for _, writer := range []any{surface.scheduleWriter, surface.configWriter} {
		if routes, ok := writer.(interface{ BindToolLookup(func(string) bool) }); ok {
			routes.BindToolLookup(surface.server.ToolRegistered)
		}
	}
	return attachGatewaySemanticGraph(surface.server)
}

func installStandardCatalog(server *mcp.Server, factory standardCatalogFactory) {
	server.SetStandardCatalogServer(&standardCatalogProvider[ebusstandard.DecodeInput]{
		factory: factory,
		decodeFields: func(in ebusstandard.DecodeInput) (uint8, uint8, string, string, string) {
			return in.PB, in.SB, in.Direction, in.FrameType, in.PayloadHex
		},
		unknownCommand: ebusstandard.ErrUnknownCommand,
		invalidPayload: ebusstandard.ErrInvalidPayload,
	})
}

// attachGatewaySemanticGraph registers the four semantic reads and the driver
// namespace tools on the host tree. An unbound host leaves the server as it is.
func attachGatewaySemanticGraph(server *mcp.Server) error {
	graphTree := gatewayComposedTree()
	if graphTree == nil || server == nil {
		return nil
	}
	if err := mcp.RegisterSemanticGraphTools(server, graphTree); err != nil {
		return fmt.Errorf("register semantic graph MCP tools: %w", err)
	}
	return nil
}

type responderCapabilityFactory interface {
	responderCapability(string) ([]byte, bool, error)
}

func installGatewayResponderCapability(cfg ebusgateway.Config, factory responderCapabilityFactory) {
	provider, err := gatewayResponderProvider(factory)
	ebusstandard.SetResponderCapabilityProvider(provider)
	if cfg.HeatingAdapterUnset {
		return // The one start message of an unset adapter covers it.
	}
	if err != nil {
		log.Printf("warning: meta.capabilities.responder omitted: %v", err)
	} else if provider == nil {
		log.Printf("warning: meta.capabilities.responder omitted: transport protocol %q does not canonicalize to ENH/ENS/ebusd-tcp", cfg.TransportConfig.Protocol)
	}
}

func gatewayResponderProvider(factory responderCapabilityFactory) (ebusstandard.ResponderCapabilityProvider, error) {
	if factory == nil {
		return nil, fmt.Errorf("responder capability factory unavailable")
	}
	document, present, err := factory.responderCapability(heatingInstanceKey)
	if err != nil {
		return nil, fmt.Errorf("read primary responder capability: %w", err)
	}
	if !present {
		return nil, nil
	}
	var capability ebusstandard.ResponderCapability
	if err := json.Unmarshal(document, &capability); err != nil {
		return nil, fmt.Errorf("decode responder capability: %w", err)
	}
	active := capability.Active
	if capability.Version == "" || active.Transport == "" || active.Scope == "" || active.Surfaces == nil || len(capability.Transports) == 0 {
		return nil, fmt.Errorf("incomplete responder capability document")
	}
	for _, row := range capability.Transports {
		if row.Transport == "" || row.State == "" || row.Scope == "" || row.Surfaces == nil {
			return nil, fmt.Errorf("incomplete responder capability transport row")
		}
	}
	if active.Refusal != nil && (active.Refusal.Code == "" || active.Refusal.Reason == "") {
		return nil, fmt.Errorf("incomplete responder capability refusal")
	}
	return func() ebusstandard.ResponderCapability { return capability }, nil
}
