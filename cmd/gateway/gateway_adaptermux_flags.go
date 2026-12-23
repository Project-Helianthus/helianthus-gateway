package main

import (
	"flag"
	"time"
)

type adapterMuxTiming struct {
	IdleReleaseGrace     time.Duration
	MaxOwnershipDuration time.Duration
	ReadTimeout          time.Duration
}

var adapterMuxOptions = registerAdapterMuxFlags(flag.CommandLine)

func registerAdapterMuxFlags(fs *flag.FlagSet) *adapterMuxTiming {
	timing := &adapterMuxTiming{}
	fs.DurationVar(&timing.IdleReleaseGrace, "adapter-mux-idle-release-grace", 200*time.Millisecond, "adapter mux idle release grace")
	fs.DurationVar(&timing.MaxOwnershipDuration, "adapter-mux-max-ownership-duration", 10*time.Second, "adapter mux maximum continuous ownership duration")
	fs.DurationVar(&timing.ReadTimeout, "adapter-mux-read-timeout", 50*time.Millisecond, "adapter mux read timeout")
	return timing
}
