package main

import (
	"fmt"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
)

// preflightSemanticHub starts the process's semantic publication hub and
// composes the pairings between families and then the operator records, once
// each, before any runtime, release check or evidence sidecar starts; a
// refusal of either is fatal. Startup defers operator publication until the
// host recovers its accepted records. The SemReg instances declare their
// identities to the host.
func preflightSemanticHub(cfg ebusgateway.Config, deferOperatorPublication bool) (*semhub.Hub, error) {
	hub, err := semhub.New(semhub.Options{})
	if err != nil {
		return nil, fmt.Errorf("semantic publication hub: %w", err)
	}
	if err := composeSemanticPairings(hub, cfg); err != nil {
		return nil, fmt.Errorf("semantic publication preflight: %w", err)
	}
	if err := composeOperatorRecords(hub, cfg, deferOperatorPublication); err != nil {
		return nil, fmt.Errorf("semantic publication preflight: %w", err)
	}
	return hub, nil
}
