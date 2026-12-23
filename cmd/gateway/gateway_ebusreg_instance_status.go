package main

import "sync/atomic"

type instanceStatusFactory interface {
	Condition(string) string
	ProxyReady(string) (bool, error)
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

	proxyConfigured bool
}

func (status *adapterInstanceStatus) lifecycle() string {
	if status.factory == nil {
		return ""
	}
	return adapterLifecycleText(status.hostState(), func() string { return status.factory.Condition(status.key) })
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
	if status.factory == nil {
		return ""
	}
	return status.factory.Condition(status.key)
}

func (status *adapterInstanceStatus) proxyReadiness() string {
	if !status.proxyConfigured {
		return "DISABLED"
	}
	if status.factory != nil && status.hostState() == "RUNNING" {
		if ready, err := status.factory.ProxyReady(status.key); err == nil && ready {
			return "READY"
		}
	}
	return "DEGRADED"
}

func (status *adapterInstanceStatus) admittedSource() (byte, bool) {
	if status.factory == nil || status.readAdmission == nil {
		return 0, false
	}
	// An admission record changes identity even if a replacement reuses the address.
	source := status.readAdmission()
	if source == nil || status.hostState() != "RUNNING" || status.readAdmission() != source {
		return 0, false
	}
	return source.source, true
}
