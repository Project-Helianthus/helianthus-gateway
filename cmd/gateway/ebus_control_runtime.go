package main

import (
	"errors"
	"fmt"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
)

var (
	errEBusControlStale         = errors.New("ebus control: stale lifecycle correlation")
	errEBusControlForeign       = errors.New("ebus control: correlation names another driver or source")
	errEBusControlInvalidConfig = errors.New("ebus control: invalid configuration")
)

// ebusControlError is a closed, non-retryable executor failure. The service
// maps ReasonCode to its categorical reason and never retries it.
type ebusControlError struct {
	reason drivermanager.ReasonCode
	err    error
}

func (e *ebusControlError) Error() string                        { return e.err.Error() }
func (e *ebusControlError) Unwrap() error                        { return e.err }
func (e *ebusControlError) ReasonCode() drivermanager.ReasonCode { return e.reason }

func ebusControlFailure(reason drivermanager.ReasonCode, err error) error {
	return &ebusControlError{reason: reason, err: err}
}

// newEBusPrimaryDescriptor builds the typed registration of the
// lifecycle-only ebus.primary driver. The native contract reference and the
// configured source are caller supplied and required: no placeholder is
// installed and no identity is derived from an endpoint. It declares no hook.
func newEBusPrimaryDescriptor(native runtimecontrol.NativeContractRef, source runtimecontrol.SourceID, adapter runtimecontrol.LifecycleAdapter) (runtimecontrol.Descriptor, error) {
	if native.Owner == "" || native.Contract == "" || native.Version == "" {
		return runtimecontrol.Descriptor{}, fmt.Errorf("%w: native contract owner, contract and version are required", errEBusControlInvalidConfig)
	}
	if source == "" {
		return runtimecontrol.Descriptor{}, fmt.Errorf("%w: a configured source identity is required", errEBusControlInvalidConfig)
	}
	if adapter == nil {
		return runtimecontrol.Descriptor{}, fmt.Errorf("%w: a lifecycle adapter is required", errEBusControlInvalidConfig)
	}
	return runtimecontrol.Descriptor{
		Format:         runtimecontrol.DescriptorFormatV1,
		DriverID:       primaryHeatingDriverID,
		Direction:      runtimecontrol.DirectionSouthbound,
		Disposition:    runtimecontrol.DispositionEnabled,
		NativeContract: native,
		Adapter:        adapter,
		Sources:        []runtimecontrol.SourceID{source},
	}, nil
}
