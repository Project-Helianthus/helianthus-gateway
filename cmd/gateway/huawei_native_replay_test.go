package main

import (
	"encoding/binary"
	"fmt"
)

// The original gateway donor remains exact. These responses supplement only
// the documented additional reads exercised by the registry's managed replay.
func h10NativeCompanion(family string, unit byte, pdu []byte) ([]byte, bool) {
	key := fmt.Sprintf("%d/%x", unit, pdu)
	if reply, ok := h10ControlReadbackCompanion(key); ok {
		return reply, true
	}

	switch family {
	case "SmartLogger":
		switch key {
		case "0/039e490006", "0/039e700004":
			return []byte{0x83, 2}, true
		case "11/037e040021":
			return h10CompanionWords(33, 0x8000, 101, 0, 23001, 0, 23002,
				11, 12, 13, 14, 15, 16, 0xffff, 0xff85, 0, 124, 0, 125, 0xffff, 0xfb2e, 17, 18, 19, 20, 0xff06), true
		case "11/037e4f001e":
			return h10CompanionWords(30, 0, 1011, 0xffff, 0xf80a, 0, 3033, 1, 2, 3, 4,
				21, 22, 23, 24, 0xfffe, 0x1234, 0x5678, 0x9abc, 25, 26, 27, 28, 0, 0, 9, 29), true
		}
	case "S-Dongle":
		switch key {
		case "100/03927a0008", "100/03928c0002",
			"1/0390880005", "1/03908e0005", "1/0390960005", "1/03909d0002", "1/0390a10001", "1/0390b60004", "1/0390ca0004",
			"1/03936d0001", "1/03936f0002", "1/039372000b", "1/03937e0003", "1/0393820005", "1/0393940008", "1/0394200006",
			"1/0395540002", "1/0395590004", "1/03955e0004", "1/03957e0002", "1/0395830004", "1/0395880004",
			"1/0395a80002", "1/0395ad0004", "1/0395b20004", "1/0395d20002", "1/0395d70004", "1/0395dc0004",
			"1/0395fc0002", "1/0396010004", "1/0396060004", "1/0396260002", "1/03962b0004", "1/0396300004",
			"1/0396340002", "1/0396360002", "1/0396380002", "1/03963a0002", "1/03963c0002", "1/03963e0002":
			return []byte{0x83, 2}, true
		case "1/0390ec0001":
			return h10CompanionWords(1), true
		case "1/0390ed0018":
			return h10CompanionWords(24), true
		case "1/0391050001":
			return h10CompanionWords(1), true
		case "1/039106000d":
			return h10CompanionWords(13), true
		}
	}
	return nil, false
}

func h10ControlReadbackCompanion(key string) ([]byte, bool) {
	switch key {
	case "1/039cbe0002", "2/039cbe0002", "1/03b9380002", "2/03b9380002":
		return h10CompanionWords(2, 0, 5000), true
	default:
		return nil, false
	}
}

func h10CompanionWords(count int, words ...uint16) []byte {
	reply := make([]byte, 2+2*count)
	reply[0], reply[1] = 3, byte(2*count)
	for index, word := range words {
		binary.BigEndian.PutUint16(reply[2+2*index:], word)
	}
	return reply
}
