package main

import (
	"errors"
	"fmt"

	"github.com/Project-Helianthus/helianthus-gateway/internal/m8sourcestate"
)

// errRetainedEBusConsumersWiring reports a required collaborator that the
// lifecycle shell did not supply.
var errRetainedEBusConsumersWiring = errors.New("retained eBUS consumers: missing required collaborator")

// retainedEBusConsumerOptions are the collaborators of the retained eBUS
// consumers. Every collaborator is required.
type retainedEBusConsumerOptions struct {
	// AdmittedSource is the live admitted-source authority.
	AdmittedSource func() (byte, bool)

	ScheduleWriter     *lateEBusScheduleWriter
	ConfigWriter       *lateEBusConfigWriter
	WatchProvider      *lateEBusWatchSummaryProvider
	GraphQLWriter      *lateEBusGraphQLWriter
	GraphQLWatchSource *lateEBusGraphQLWatchSummaryProvider
}

// retainedEBusConsumers binds the process-scoped eBUS surfaces to the driver
// instance: the late-bound writers and watch providers. The driver owns every
// bus consumer; a stopped instance leaves these bindings in place and they
// fail closed.
type retainedEBusConsumers struct {
	liveAdmittedSource func() (byte, bool)

	lateScheduleWriter       *lateEBusScheduleWriter
	lateConfigWriter         *lateEBusConfigWriter
	lateWatchProvider        *lateEBusWatchSummaryProvider
	lateGraphQLWriter        *lateEBusGraphQLWriter
	lateGraphQLWatchProvider *lateEBusGraphQLWatchSummaryProvider
}

// newRetainedEBusConsumers validates the collaborators and binds the writers.
// It starts nothing.
func newRetainedEBusConsumers(opts retainedEBusConsumerOptions) (*retainedEBusConsumers, error) {
	required := []struct {
		name    string
		missing bool
	}{
		{"admitted source", opts.AdmittedSource == nil},
		{"schedule writer", opts.ScheduleWriter == nil},
		{"config writer", opts.ConfigWriter == nil},
		{"watch provider", opts.WatchProvider == nil},
		{"GraphQL writer", opts.GraphQLWriter == nil},
		{"GraphQL watch provider", opts.GraphQLWatchSource == nil},
	}
	for _, collaborator := range required {
		if collaborator.missing {
			return nil, fmt.Errorf("%w: %s", errRetainedEBusConsumersWiring, collaborator.name)
		}
	}
	c := &retainedEBusConsumers{
		liveAdmittedSource:       opts.AdmittedSource,
		lateScheduleWriter:       opts.ScheduleWriter,
		lateConfigWriter:         opts.ConfigWriter,
		lateWatchProvider:        opts.WatchProvider,
		lateGraphQLWriter:        opts.GraphQLWriter,
		lateGraphQLWatchProvider: opts.GraphQLWatchSource,
	}
	c.bindOwnerWriters()
	return c, nil
}

func (c *retainedEBusConsumers) bindOwnerWriters() {
	writer := newHeatingWriter(ebusregScheduleRoutes)
	c.lateScheduleWriter.Bind(admittedMCPScheduleWriter{writer: writer, admitted: c.liveAdmittedSource})
	c.lateConfigWriter.Bind(admittedMCPConfigWriter{writer: heatingMCPConfigWriter{ebusregConfigRoutes, writer}, admitted: c.liveAdmittedSource})
	c.lateGraphQLWriter.Bind(admittedGraphQLSemanticWriter{boiler: writer, system: writer, schedule: writer, admitted: c.liveAdmittedSource})
	c.lateWatchProvider.Bind(heatingMCPWatchSummary{})
	c.lateGraphQLWatchProvider.Bind(heatingGraphQLWatchSummary{})
}

// Each owner write names its MCP tool. The late-bound writers report only the
// routes whose tool the MCP server registers.
func ebusregConfigRoutes() (m8sourcestate.CommandRoutingFragment, error) {
	return m8sourcestate.CommandRoutingFragment{Routes: []m8sourcestate.CommandRoute{
		{SemanticPath: "/mcp/ebus_v1_semantic_boiler_status_set_config", Source: "ebus", Available: true},
		{SemanticPath: "/mcp/ebus_v1_semantic_system_set_config", Source: "ebus", Available: true},
	}}, nil
}

func ebusregScheduleRoutes() (m8sourcestate.CommandRoutingFragment, error) {
	return m8sourcestate.CommandRoutingFragment{Routes: []m8sourcestate.CommandRoute{
		{SemanticPath: "/mcp/ebus_v1_semantic_schedules_set_dhw_time_program", Source: "ebus", Available: true},
		{SemanticPath: "/mcp/ebus_v1_semantic_schedules_set_zone_time_program", Source: "ebus", Available: true},
	}}, nil
}
