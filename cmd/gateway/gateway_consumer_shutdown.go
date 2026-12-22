package main

import (
	"io"
	"log"
)

// gatewayConsumerShutdown owns only the HTTP and observability tail. The
// lifecycle shell cancels the control-plane context after shutdown. Call
// shutdown once from that shell.
type gatewayConsumerShutdown struct {
	stopTransportWatch func()
	publishRetirement  func()
	drainHTTP          func() error
	deduplicator       io.Closer
	busObservability   io.Closer
	advertiser         io.Closer
	logf               func(string, ...any)
}

func (s gatewayConsumerShutdown) shutdown() {
	if s.stopTransportWatch != nil {
		s.stopTransportWatch()
	}
	if s.publishRetirement != nil {
		s.publishRetirement()
	}
	if s.drainHTTP != nil {
		s.logError("http server shutdown", s.drainHTTP())
	}
	s.close("deduplicator close", s.deduplicator)
	s.close("bus observability close", s.busObservability)
	s.close("mdns close", s.advertiser)
}

func (s gatewayConsumerShutdown) close(label string, resource io.Closer) {
	if resource != nil {
		s.logError(label, resource.Close())
	}
}

func (s gatewayConsumerShutdown) logError(label string, err error) {
	if err == nil {
		return
	}
	logf := s.logf
	if logf == nil {
		logf = log.Printf
	}
	logf("%s: %v", label, err)
}
