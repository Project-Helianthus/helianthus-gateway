package main

import (
	"encoding/json"
	"flag"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func TestT02_AdapterMuxTimingFlags(t *testing.T) {
	fs := flag.NewFlagSet("timing", flag.ContinueOnError)
	cfg := ebusgateway.DefaultConfig()
	bindFlags(fs, &cfg)
	timing := registerAdapterMuxFlags(fs)
	if err := fs.Parse([]string{"--adapter-mux-idle-release-grace=80ms", "--adapter-mux-max-ownership-duration=3s", "--adapter-mux-read-timeout=70ms"}); err != nil {
		t.Fatal(err)
	}
	if want := (adapterMuxTiming{IdleReleaseGrace: 80 * time.Millisecond, MaxOwnershipDuration: 3 * time.Second, ReadTimeout: 70 * time.Millisecond}); *timing != want {
		t.Fatalf("timing=%+v, want %+v", *timing, want)
	}
}

func TestT02_AdapterMuxTimingDefaultsAndValidation(t *testing.T) {
	timing := registerAdapterMuxFlags(flag.NewFlagSet("timing", flag.ContinueOnError))
	if want := (adapterMuxTiming{IdleReleaseGrace: 200 * time.Millisecond, MaxOwnershipDuration: 10 * time.Second, ReadTimeout: 50 * time.Millisecond}); *timing != want {
		t.Fatalf("defaults=%+v, want %+v", *timing, want)
	}
	for _, name := range []string{"adapter-mux-idle-release-grace", "adapter-mux-max-ownership-duration", "adapter-mux-read-timeout"} {
		t.Run(name, func(t *testing.T) {
			cfg := parseHeatingMuxFlags(t, "-transport=adapter-direct", "-network=tcp", "-address=fixture.invalid:101", "-"+name+"=-1s")
			instance := heatingHostInstance(cfg, true)
			var options map[string]json.RawMessage
			if err := json.Unmarshal(instance.Options, &options); err != nil {
				t.Fatal(err)
			}
			if got := string(options[strings.ReplaceAll(name, "-", "_")]); got != `"-1s"` {
				t.Fatalf("option carries %s, want the flag value", got)
			}
			if _, err := planOwnedHeatingTiming(instance); err == nil {
				t.Fatal("negative duration accepted")
			}
		})
	}
}
