package mcp

import (
	"fmt"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
)

func NewServer(reg Registry, invoker Invoker) (*Server, error) {
	if reg == nil {
		return nil, fmt.Errorf("mcp server missing registry: %w", ebuserrors.ErrInvalidPayload)
	}

	server := &Server{
		registry:       reg,
		invoker:        invoker,
		statusProvider: staticStatusProvider{},
		serverVersion:  "0.0.0",
	}
	server.tools = defaultServerTools()

	return server, nil
}
