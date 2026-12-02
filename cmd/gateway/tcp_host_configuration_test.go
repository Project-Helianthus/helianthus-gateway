package main

import (
	"testing"
	"time"
)

func TestTCPHostRecordPreservesConfiguredOperands(t *testing.T) {
	endpoint := tcpHostTransport{Endpoint: "tcp://host.example.invalid:502", DialTimeout: 750 * time.Millisecond}
	pacing := &tcpHostPacing{Gap: 200 * time.Millisecond, Settle: time.Second, Cycle: 15 * time.Second, BackoffFloor: 5 * time.Second, BackoffCeiling: 300 * time.Second}
	record, err := tcpHostRecord("test-driver", "site-a", endpoint, "site-a", "test-family", []byte{2, 1}, pacing)
	if err != nil {
		t.Fatal(err)
	}
	if record.Kind != "test-driver" || record.Instance != "site-a" || !record.Enabled {
		t.Fatal("configured host identity changed")
	}
	if string(record.Transport) != `{"endpoint":"tcp://host.example.invalid:502","dial_timeout":750000000}` {
		t.Fatalf("transport changed: %s", record.Transport)
	}
	want := `{"label":"site-a","family":"test-family","units":[2,1],"pacing":{"gap":200000000,"settle":1000000000,"cycle":15000000000,"backoff_floor":5000000000,"backoff_ceiling":300000000000}}`
	if string(record.Options) != want {
		t.Fatalf("configured options changed: %s", record.Options)
	}
}

func TestTCPHostRecordOmitsUnspecifiedPacingAndUnits(t *testing.T) {
	record, err := tcpHostRecord("test-driver", "site-a", tcpHostTransport{}, "site-a", "test-family", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(record.Options) != `{"label":"site-a","family":"test-family"}` {
		t.Fatalf("unspecified options entered the host record: %s", record.Options)
	}
}
