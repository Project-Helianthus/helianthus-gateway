package main

import "github.com/Project-Helianthus/helianthus-gateway/internal/m8sourcestate"

func ebusregConfigRoutes() (m8sourcestate.CommandRoutingFragment, error) {
	return m8sourcestate.CommandRoutingFragment{Routes: []m8sourcestate.CommandRoute{
		{SemanticPath: "/mcp/ebus_v1_semantic_boiler_status_set_config", Source: "ebus", Available: true},
		{SemanticPath: "/mcp/ebus_v1_semantic_system_set_config", Source: "ebus", Available: true},
	}}, nil
}
