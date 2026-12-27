package main

import (
	"log"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
)

// driverFailureLog writes the cause of a driver that cannot run to the process
// log, once for each change of its class or text. It only reads the host's
// lifecycle catalog; retries belong to the host.
type driverFailureLog struct {
	declarations *declaredInstanceSnapshots
	logged       map[runtimecontrol.DriverID]runtimecontrol.FailureView
	stop         chan struct{}
	done         chan struct{}
}

func startDriverFailureLog(declarations *declaredInstanceSnapshots) *driverFailureLog {
	if declarations == nil {
		return nil
	}
	follower := &driverFailureLog{
		declarations: declarations,
		logged:       map[runtimecontrol.DriverID]runtimecontrol.FailureView{},
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
	}
	go follower.run()
	return follower
}

// Close ends the log and joins it.
func (follower *driverFailureLog) Close() {
	if follower == nil {
		return
	}
	close(follower.stop)
	<-follower.done
}

func (follower *driverFailureLog) run() {
	defer close(follower.done)
	for {
		// The change signal is taken before the reads, so no change is lost.
		_, changed := follower.declarations.watch()
		for id, ref := range follower.declarations.refs {
			follower.observe(follower.declarations.status(id, ref, 0))
		}
		select {
		case <-follower.stop:
			return
		case <-changed:
		}
	}
}

// observe logs the failure of one status when it differs from the one logged
// last. A driver that runs or is stopped ends its failure, so the same cause is
// logged again when it returns. A start between two retries does not end it.
func (follower *driverFailureLog) observe(status runtimecontrol.DriverStatus) {
	switch status.ObservedState {
	case drivermanager.ObservedRunning, drivermanager.ObservedDegraded, drivermanager.ObservedStopped, drivermanager.ObservedDisabled:
		delete(follower.logged, status.DriverID)
		return
	}
	failure, ok := status.Failure()
	if recovery, scheduled := status.Recovery(); scheduled && status.LastFailureClass != "" {
		failure, ok = runtimecontrol.FailureView{FailureClass: recovery.FailureClass, FailureCause: recovery.FailureCause}, true
	}
	if !ok || follower.logged[status.DriverID] == failure {
		return
	}
	follower.logged[status.DriverID] = failure
	log.Printf("driver failure driver=%s class=%s cause=%q", status.DriverID, failure.FailureClass, failure.FailureCause)
}
