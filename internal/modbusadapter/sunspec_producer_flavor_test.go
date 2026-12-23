package modbusadapter

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	sunspectest "github.com/Project-Helianthus/helianthus-gateway/internal/modbusadapter/testfixture"
	"github.com/Project-Helianthus/helianthus-modbusreg/fronius"
	"github.com/Project-Helianthus/helianthus-modbusreg/sunspec"
)

func startFroniusSunSpecProducer(t *testing.T, words []uint16) (*Adapter, *SunSpecProducer) {
	t.Helper()
	listener, _ := serveSunSpecChain(t, words)
	adapter, err := Start(context.Background(), integrationConfig(t, "tcp://"+listener.Addr().String()), realDialer, realFactory)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = adapter.Close() })
	producer, err := NewSunSpecProducer(adapter, SunSpecProducerConfig{
		UnitID: 1, AuthorizationScope: "smoke:fronius-readonly", ReadTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewSunSpecProducer: %v", err)
	}
	return adapter, producer
}

func TestSunSpecProducerRetainsFroniusObservationWithUnseenFirmware(t *testing.T) {
	adapter, producer := startFroniusSunSpecProducer(t,
		sunspectest.ObservedFroniusFloatControlsWordsForFirmware("1.43.0-1"))

	result, err := producer.Qualify(context.Background(), SunSpecPollIdentity{PollGeneration: 61, DeadlineIdentity: 161})
	if err != nil {
		t.Fatalf("Qualify(unseen firmware): %v", err)
	}
	if result.Outcome != SunSpecQualificationGO || result.ObservationCount != 1 || result.SampleID == "" ||
		result.CapabilityReason != sunspec.CapabilityReasonAdmitted ||
		result.SupportReason != fronius.SunSpecFroniusReasonMatched {
		t.Fatalf("qualification result = %#v; want one GO observation", result)
	}
	if got := sunSpecWireKeys(result.Chain.Occurrences()); !reflect.DeepEqual(got, []sunspec.WireKey{
		{ModelID: 1, ModelLength: 65}, {ModelID: 113, ModelLength: 60},
		{ModelID: 120, ModelLength: 26}, {ModelID: 121, ModelLength: 30},
		{ModelID: 122, ModelLength: 44}, {ModelID: 123, ModelLength: 24},
		{ModelID: 160, ModelLength: 88}, {ModelID: 124, ModelLength: 24},
	}) {
		t.Fatalf("published SunSpec chain = %v; want the walked controls chain", got)
	}

	retained, encoded, ok := adapter.SunSpecQualificationObservation(result.CapabilityID, result.SampleID)
	if !ok || retained.SampleID() != result.SampleID ||
		!reflect.DeepEqual(retained.RawWords(), result.Chain.RawWords()) {
		t.Fatalf("retained observation ok=%v sample=%q; want sample %q and its raw words", ok, retained.SampleID(), result.SampleID)
	}
	if !strings.Contains(string(encoded), `"sample_id":"`+result.SampleID+`"`) {
		t.Fatal("serialized evidence does not carry the retained sample ID")
	}
}

func TestSunSpecProducerReportsUnsupportedFroniusIdentity(t *testing.T) {
	words := sunspectest.ObservedFroniusFloatControlsWords()
	const commonPayloadStart = 4
	sunspectest.PutString(words[commonPayloadStart:commonPayloadStart+16], "Synthetic maker")
	adapter, producer := startFroniusSunSpecProducer(t, words)
	result, err := producer.Qualify(context.Background(), SunSpecPollIdentity{PollGeneration: 62, DeadlineIdentity: 162})
	if err != nil {
		t.Fatalf("Qualify(unsupported identity): %v", err)
	}
	if result.Outcome != SunSpecQualificationNoGo ||
		result.CapabilityReason != sunspec.CapabilityReasonAdmitted ||
		result.SupportReason != fronius.SunSpecFroniusReasonCommonIdentityMismatch ||
		result.ObservationCount != 0 || result.SampleID != "" {
		t.Fatalf("result = %#v; want admitted capability and unsupported identity without observation", result)
	}
	if _, _, ok := adapter.SunSpecQualificationObservation(result.CapabilityID, "sunspec-62-162"); ok {
		t.Fatal("unsupported identity was retained")
	}
	assertNoSunSpecQualificationChain(t, result)
}

func TestSunSpecProducerReportsCapabilityRefusal(t *testing.T) {
	_, producer := startFroniusSunSpecProducer(t, sunSpecWords(1, 65, 101, 50, 0xffff, 0))
	result, err := producer.Qualify(context.Background(), SunSpecPollIdentity{PollGeneration: 63, DeadlineIdentity: 163})
	if err != nil {
		t.Fatalf("Qualify: %v", err)
	}
	if result.Outcome == SunSpecQualificationGO || result.CapabilityReason == sunspec.CapabilityReasonAdmitted ||
		result.SupportReason != fronius.SunSpecFroniusReasonCapabilityNotAdmitted {
		t.Fatalf("result = %#v; want a capability refusal from the registry", result)
	}
}
