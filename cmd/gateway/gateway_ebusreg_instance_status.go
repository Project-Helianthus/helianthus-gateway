package main

import "sync/atomic"

type instanceStatusFactory interface {
	Condition(string) string
	ProxyReady(string) (bool, error)
	Lent(string) (bool, error)
}

type instanceAdmission struct {
	source    byte
	companion byte
}

type instanceAdmissionState struct {
	current atomic.Pointer[instanceAdmission]
}

func (state *instanceAdmissionState) transition(phase string, source, companion byte, _ string) {
	if phase != "active" || source == 0 {
		state.current.Store(nil)
		return
	}
	state.current.Store(&instanceAdmission{source: source, companion: companion})
}

type adapterInstanceStatus struct {
	key           string
	factory       instanceStatusFactory
	hostState     func() string
	readAdmission func() *instanceAdmission

	lending         bool
	proxyConfigured bool
	legacyState     func() string
	legacyCondition func() string
	legacyProxy     func() string
	legacySource    func() (byte, bool)
}

func (status *adapterInstanceStatus) hostOwnsInstance() bool {
	// A configured lender owns the readback between active substrates as well.
	if status.factory == nil || status.lending {
		return false
	}
	lent, _ := status.factory.Lent(status.key)
	return !lent
}

func (status *adapterInstanceStatus) lifecycle() string {
	if status.hostOwnsInstance() {
		return adapterLifecycleText(status.hostState(), func() string { return status.factory.Condition(status.key) })
	}
	if status.legacyState != nil {
		return adapterLifecycleText(status.legacyState(), status.legacyCondition)
	}
	return ""
}

func adapterLifecycleText(state string, condition func() string) string {
	switch state {
	case "RUNNING", "DEGRADED":
		if condition != nil && condition() != "" {
			return adapterStatusDegraded
		}
		return ""
	case "STOPPED", "DISABLED":
		return adapterStatusStopped
	default:
		return adapterStatusUnavailable
	}
}

func (status *adapterInstanceStatus) condition() string {
	if status.hostOwnsInstance() {
		return status.factory.Condition(status.key)
	}
	if status.legacyCondition != nil {
		return status.legacyCondition()
	}
	return ""
}

func (status *adapterInstanceStatus) proxyReadiness() string {
	if !status.proxyConfigured {
		return "DISABLED"
	}
	if !status.hostOwnsInstance() {
		if status.legacyProxy != nil {
			return status.legacyProxy()
		}
		return "DEGRADED"
	}
	if status.hostState() == "RUNNING" {
		if ready, err := status.factory.ProxyReady(status.key); err == nil && ready {
			return "READY"
		}
	}
	return "DEGRADED"
}

func (status *adapterInstanceStatus) admittedSource() (byte, bool) {
	if !status.hostOwnsInstance() {
		if status.legacySource != nil {
			return status.legacySource()
		}
		return 0, false
	}
	if status.readAdmission == nil {
		return 0, false
	}
	// An admission record changes identity even if a replacement reuses the address.
	source := status.readAdmission()
	if source == nil || status.hostState() != "RUNNING" || status.readAdmission() != source {
		return 0, false
	}
	return source.source, true
}
