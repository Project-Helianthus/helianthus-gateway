package ebusgateway

import (
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
)

func TestPassiveWatchKeyFromEventMatchesB524SchedulerKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		data    []byte
		wantKey B524WatchKey
	}{
		{
			name:    "read",
			data:    []byte{0x06, 0x00, 0x03, 0x01, 0x1C, 0x00},
			wantKey: NewB524WatchKey(0x15, 0x06, 0x03, 0x01, 0x001C),
		},
		{
			name:    "write",
			data:    []byte{0x02, 0x02, 0x03, 0x01, 0x1C, 0x00, 0xAA, 0x55},
			wantKey: NewB524WatchKey(0x15, 0x02, 0x03, 0x01, 0x001C),
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			event := PassiveClassifiedEvent{
				HasRequest: true,
				Request: protocol.Frame{
					Source:    0x10,
					Target:    0x15,
					Primary:   0xB5,
					Secondary: 0x24,
					Data:      test.data,
				},
			}

			key, ok := PassiveWatchKeyFromEvent(event)
			if !ok {
				t.Fatal("PassiveWatchKeyFromEvent() = !ok; want ok")
			}
			if got := key.Canonical(); got != test.wantKey.Canonical() {
				t.Fatalf("PassiveWatchKeyFromEvent().Canonical() = %q; want %q", got, test.wantKey.Canonical())
			}
		})
	}
}

func TestPassiveWatchKeyFromEventMatchesB509SchedulerKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		opcode  byte
		wantOK  bool
		wantKey B509WatchKey
	}{
		{name: "read", opcode: 0x0D, wantOK: true, wantKey: NewB509WatchKey(0x08, 0x0200)},
		{name: "passive", opcode: 0x29, wantOK: true, wantKey: NewB509WatchKey(0x08, 0x0200)},
		{name: "write", opcode: 0x0E, wantOK: true, wantKey: NewB509WatchKey(0x08, 0x0200)},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			event := PassiveClassifiedEvent{
				HasRequest: true,
				Request: protocol.Frame{
					Source:    0x10,
					Target:    0x08,
					Primary:   0xB5,
					Secondary: 0x09,
					Data:      []byte{test.opcode, 0x02, 0x00},
				},
			}

			key, ok := PassiveWatchKeyFromEvent(event)
			if ok != test.wantOK {
				t.Fatalf("PassiveWatchKeyFromEvent() ok = %t for opcode 0x%02x; want %t", ok, test.opcode, test.wantOK)
			}
			if !test.wantOK {
				if key != nil {
					t.Fatalf("PassiveWatchKeyFromEvent() key = %v for opcode 0x%02x; want nil", key, test.opcode)
				}
				return
			}
			if got := key.Canonical(); got != test.wantKey.Canonical() {
				t.Fatalf("PassiveWatchKeyFromEvent().Canonical() = %q; want %q", got, test.wantKey.Canonical())
			}
		})
	}
}

func TestWatchKeyBuildersRemainStable(t *testing.T) {
	t.Parallel()

	if got := NewB516WatchKey(0x15, 0x01, 0x02, 0x03).Canonical(); got != "b516:15:01:02:03" {
		t.Fatalf("NewB516WatchKey().Canonical() = %q; want %q", got, "b516:15:01:02:03")
	}
	if got := NewB555ProgramWatchKey(0x15, 0xA4, 0x02, 0x00).Canonical(); got != "b555:15:a4:02:00:ff:ff" {
		t.Fatalf("NewB555ProgramWatchKey().Canonical() = %q; want %q", got, "b555:15:a4:02:00:ff:ff")
	}
	if got := NewB555WatchKey(0x15, 0xA5, 0x02, 0x00, 0x06, 0x03).Canonical(); got != "b555:15:a5:02:00:06:03" {
		t.Fatalf("NewB555WatchKey().Canonical() = %q; want %q", got, "b555:15:a5:02:00:06:03")
	}
}

func TestB555WatchKeyCanonicalPreservesSelectorAxes(t *testing.T) {
	t.Parallel()

	keys := []B555WatchKey{
		NewB555ProgramWatchKey(0x15, 0xA4, 0x02, 0x00),
		NewB555ProgramWatchKey(0x15, 0xA4, 0x02, 0x01),
		NewB555WatchKey(0x15, 0xA5, 0x02, 0x00, 0x06, 0x03),
		NewB555WatchKey(0x15, 0xA5, 0x01, 0x00, 0x06, 0x03),
		NewB555WatchKey(0x15, 0xA5, 0x02, 0x01, 0x06, 0x03),
		NewB555WatchKey(0x15, 0xA5, 0x02, 0x00, 0x05, 0x03),
		NewB555WatchKey(0x15, 0xA5, 0x02, 0x00, 0x06, 0x02),
	}

	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		canonical := key.Canonical()
		if _, exists := seen[canonical]; exists {
			t.Fatalf("B555 canonical alias detected for %q", canonical)
		}
		seen[canonical] = struct{}{}
	}
}

func TestB555WatchKeyCanonicalDisambiguatesMalformedProgramSelectors(t *testing.T) {
	t.Parallel()

	validProgram := NewB555ProgramWatchKey(0x15, 0xA4, 0x02, 0x00)
	malformed := B555WatchKey{
		Target:  0x15,
		Opcode:  0xA4,
		Zone:    0x02,
		HC:      0x00,
		Weekday: 0x06,
		Slot:    0x03,
	}

	if malformed.Canonical() == validProgram.Canonical() {
		t.Fatalf("malformed program canonical = %q; aliased valid program key", malformed.Canonical())
	}
	if !strings.Contains(malformed.Canonical(), ":raw:0:06:0:03") {
		t.Fatalf("malformed program canonical = %q; want raw disambiguator", malformed.Canonical())
	}
}

func TestB555WatchKeyCanonicalDisambiguatesSentinelTimerSelectors(t *testing.T) {
	t.Parallel()

	validProgram := NewB555ProgramWatchKey(0x15, 0xA5, 0x02, 0x00)
	malformed := B555WatchKey{
		Target:     0x15,
		Opcode:     0xA5,
		Zone:       0x02,
		HC:         0x00,
		Weekday:    0xFF,
		Slot:       0x03,
		HasWeekday: true,
		HasSlot:    true,
	}

	if malformed.Canonical() == validProgram.Canonical() {
		t.Fatalf("malformed timer canonical = %q; aliased valid program key", malformed.Canonical())
	}
	if !strings.Contains(malformed.Canonical(), ":raw:1:ff:1:03") {
		t.Fatalf("malformed timer canonical = %q; want raw disambiguator", malformed.Canonical())
	}
}
