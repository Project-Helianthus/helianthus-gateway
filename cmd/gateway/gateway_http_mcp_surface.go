package main

import (
	"fmt"
	"log"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mcp/ebusstandard"
)

// gatewayHTTPMCPSurface holds the collaborators of the MCP surface that the
// HTTP server installs after provider composition and before any route is
// mounted. server, gateway, builder and cfg are required; the source
// provider, the eBUS driver controller and both writers are optional.
type gatewayHTTPMCPSurface struct {
	server         *mcp.Server
	gateway        *ebusgateway.Gateway
	builder        *graphql.Builder
	cfg            *ebusgateway.Config
	sourceProvider func() (byte, bool)
	ebusDriver     *ebusDriverController
	scheduleWriter mcp.ScheduleWriter
	configWriter   mcp.ConfigWriter
}

func (surface gatewayHTTPMCPSurface) validate() error {
	switch {
	case surface.server == nil:
		return fmt.Errorf("mcp server missing for http mcp surface")
	case surface.gateway == nil:
		return fmt.Errorf("gateway missing for http mcp surface")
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
	installGatewayResponderCapability(*surface.cfg, surface.gateway)
	if surface.scheduleWriter != nil {
		surface.server.SetScheduleWriter(surface.scheduleWriter)
	}
	if surface.configWriter != nil {
		surface.server.SetConfigWriter(surface.configWriter)
	}
	return attachGatewaySemanticGraph(surface.server)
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

// installGatewayResponderCapability publishes the package-level responder
// capability before any MCP surface serves its first envelope; consumers treat
// its absence as fail-closed. The live transport instance decides whether the
// bus path can emit responder bytes, so a configured protocol whose active path
// cannot respond is downgraded. A transport protocol that maps to none of the
// published rows omits the capability entirely rather than widening the schema.
func installGatewayResponderCapability(cfg ebusgateway.Config, gateway *ebusgateway.Gateway) {
	if provider := buildResponderCapabilityProvider(cfg, gateway.Transport); provider != nil {
		ebusstandard.SetResponderCapabilityProvider(provider)
	} else {
		log.Printf("warning: meta.capabilities.responder omitted: transport protocol %q does not canonicalize to ENH/ENS/ebusd-tcp", cfg.TransportConfig.Protocol)
	}
}
