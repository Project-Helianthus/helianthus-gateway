package ebusgateway

import (
	"expvar"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/protocol"
)

func TestActivePassiveDeduplicator_ForwardsLentBusEventsAfterHandling(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	request, response := directTransactionPair()
	events := []protocol.BusEvent{
		{Kind: protocol.BusEventEchoMismatch, Byte: protocol.SymbolSyn, ByteKnown: true, EchoWasEscaped: true},
		activeAttemptEvent(request, response),
		{Kind: protocol.BusEventObserverFault, Outcome: protocol.BusOutcomeObserverFault},
	}
	var forwarded []protocol.BusEvent
	detach := deduplicator.AttachLentLane(func(value any) error {
		event, ok := value.(protocol.BusEvent)
		if !ok {
			t.Fatalf("lent value = %T; want protocol.BusEvent", value)
		}
		if event.Kind == protocol.BusEventAttemptComplete {
			local := deduplicator.LocalAddressSnapshot()
			if !local.Known || local.Address != request.Source {
				t.Errorf("local address at forwarding = %+v; want source %d", local, request.Source)
			}
			if !event.HasRequest || !event.HasResponse || !sameLentTestFrame(event.Request, request) || !sameLentTestFrame(event.Response, response) {
				t.Errorf("lent exchange = %+v; want the original request and response", event)
			}
		}
		forwarded = append(forwarded, event)
		return ErrSourceSelectionBusInquiryUnsupported
	}, nil)
	for _, event := range events {
		if err := deduplicator.OnBusEvent(event); err != nil {
			t.Fatalf("OnBusEvent(%v) error = %v", event.Kind, err)
		}
	}
	detach()
	_ = deduplicator.OnBusEvent(events[0])
	if len(forwarded) != len(events) {
		t.Fatalf("forwarded %d events; want %d", len(forwarded), len(events))
	}
	for index, want := range events {
		got := forwarded[index]
		if got.Kind != want.Kind || got.Outcome != want.Outcome || got.FrameType != want.FrameType ||
			got.Byte != want.Byte || got.ByteKnown != want.ByteKnown || got.EchoWasEscaped != want.EchoWasEscaped {
			t.Errorf("forwarded event %d = %+v; want %+v", index, got, want)
		}
	}
}

func sameLentTestFrame(got, want protocol.Frame) bool {
	return got.Source == want.Source && got.Target == want.Target && got.Primary == want.Primary &&
		got.Secondary == want.Secondary && string(got.Data) == string(want.Data)
}

func TestActivePassiveDeduplicator_DefaultBudgetsStayFrozenToM1Envelope(t *testing.T) {
	cfg := DefaultConfig()

	deduplicator, err := NewActivePassiveDeduplicator(cfg)
	if err != nil {
		t.Fatalf("NewActivePassiveDeduplicator error = %v", err)
	}

	budgets := deduplicator.Budgets()
	// Expected values with DefaultBusConfig (TimeoutRetries=0, NACKRetries=1,
	// CollisionResyncSYNCount=2):
	// LogicalRequestEnvelope = (1+0+1)*250ms + 2*125ms = 750ms
	// ActivePublishBudget    = 750ms + 250ms = 1000ms
	// PendingGraceTimeout    = max(1000ms, 500ms) + 250ms = 1250ms
	// FingerprintRetention   = 1250ms + 500ms = 1750ms
	if budgets.LogicalRequestEnvelope != 750*time.Millisecond {
		t.Fatalf("LogicalRequestEnvelope = %s; want 750ms", budgets.LogicalRequestEnvelope)
	}
	if budgets.ActivePublishBudget != 1000*time.Millisecond {
		t.Fatalf("ActivePublishBudget = %s; want 1000ms", budgets.ActivePublishBudget)
	}
	if budgets.PendingGraceTimeout != 1250*time.Millisecond {
		t.Fatalf("PendingGraceTimeout = %s; want 1250ms", budgets.PendingGraceTimeout)
	}
	if budgets.ActiveFingerprintRetention != 1750*time.Millisecond {
		t.Fatalf("ActiveFingerprintRetention = %s; want 1750ms", budgets.ActiveFingerprintRetention)
	}
	if budgets.PendingCapacity != 256 {
		t.Fatalf("PendingCapacity = %d; want 256", budgets.PendingCapacity)
	}
}

func TestActivePassiveDeduplicator_MatchesPendingPassiveFirstArrival(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request, response := directTransactionPair()
	setKnownLocalAddress(deduplicator, request.Source)
	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))

	select {
	case event := <-subscription.Events():
		t.Fatalf("unexpected early adjudicated event: %+v", event)
	default:
	}

	deduplicator.nowFunc = func() time.Time { return base.Add(500 * time.Millisecond) }
	if err := deduplicator.OnBusEvent(activeAttemptEvent(request, response)); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionMatchedActiveCopy)
	if !event.MatchedActiveDuplicate {
		t.Fatal("MatchedActiveDuplicate = false; want true")
	}
	if !event.SuppressShadow || !event.SuppressWatchEfficiency {
		t.Fatalf("suppression flags = shadow:%t watch:%t; want both true", event.SuppressShadow, event.SuppressWatchEfficiency)
	}
	if event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = true; want false for matched duplicate")
	}
}

func TestActivePassiveDeduplicator_MatchesDelayedPassiveWithinRetention(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request, response := directTransactionPair()
	setKnownLocalAddress(deduplicator, request.Source)
	if err := deduplicator.OnBusEvent(activeAttemptEvent(request, response)); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}

	// Deliver passive copy within ActiveFingerprintRetention (1750ms).
	deduplicator.nowFunc = func() time.Time { return base.Add(1500 * time.Millisecond) }
	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base.Add(1500*time.Millisecond), request, response))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionMatchedActiveCopy)
	if !event.MatchedActiveDuplicate {
		t.Fatal("MatchedActiveDuplicate = false; want true")
	}
	if got, want := event.Fingerprint.Source, request.Source; got != want {
		t.Fatalf("fingerprint source = 0x%02x; want 0x%02x", got, want)
	}
}

func TestActivePassiveDeduplicator_PassiveFingerprintCarriesSharedWatchKey(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request := protocol.Frame{
		Source:    0x31,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x24,
		Data:      []byte{0x06, 0x00, 0x03, 0x01, 0x1C, 0x00},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x42, 0x01, 0x03, 0x1C, 0x00, 0x22},
	}

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time {
		return base.Add(100*time.Millisecond + deduplicator.budgets.PendingGraceTimeout + time.Millisecond)
	}
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionObservabilityOnly)
	if event.Fingerprint.SharedWatchKey == nil {
		t.Fatal("SharedWatchKey = nil; want parsed passive watch key")
	}
	want := NewB524WatchKey(0x15, 0x06, 0x03, 0x01, 0x001C).Canonical()
	if got := event.Fingerprint.SharedWatchKey.Canonical(); got != want {
		t.Fatalf("SharedWatchKey.Canonical() = %q; want %q", got, want)
	}
	if event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = true; want false without active watch observer evidence")
	}
}

func TestActivePassiveDeduplicator_B524CorrelatedReadUsesRuntimeObserverFallback(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)
	stateKey := NewB524WatchKey(0x15, 0x06, 0x03, 0x01, 0x001C)
	deduplicator.cfg.WatchObserver = staticWatchObserver{
		byCanonical: map[string]WatchObservation{
			stateKey.Canonical(): {
				State: WatchObservationStateActive,
				Descriptor: WatchDescriptor{
					Key:               stateKey,
					SemanticClass:     WatchSemanticClassState,
					CorrelationPolicy: WatchCorrelationPolicyRequestResponse,
					DirectApplyPolicy: WatchDirectApplyPolicyStateDefault,
				},
				HasDescriptor: true,
			},
		},
	}

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	activeRequest := protocol.Frame{
		Source:    0x31,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x24,
		Data:      []byte{0x06, 0x00, 0x03, 0x01, 0x1C, 0x00},
	}
	activeResponse := protocol.Frame{
		Source:    activeRequest.Target,
		Target:    activeRequest.Source,
		Primary:   activeRequest.Primary,
		Secondary: activeRequest.Secondary,
		Data:      []byte{0x42, 0x01, 0x03, 0x1C, 0x00, 0x22},
	}

	if err := deduplicator.OnBusEvent(activeAttemptEvent(activeRequest, activeResponse)); err != nil {
		t.Fatalf("OnBusEvent(active) error = %v", err)
	}
	observation := deduplicator.Observe(stateKey)
	if observation.State != WatchObservationStateActive {
		t.Fatalf("Observe(B524 key).State = %q; want %q", observation.State, WatchObservationStateActive)
	}

	passiveRequest := activeRequest
	passiveRequest.Source = 0x10
	passiveResponse := activeResponse
	passiveResponse.Target = passiveRequest.Source

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base.Add(100*time.Millisecond), passiveRequest, passiveResponse))
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)
	if len(deduplicator.pending) == 0 {
		t.Fatal("pending entries = 0; want at least 1 before grace expiry")
	}

	deduplicator.nowFunc = func() time.Time {
		return base.Add(100*time.Millisecond + deduplicator.budgets.PendingGraceTimeout + time.Millisecond)
	}
	outputs := deduplicator.releaseExpiredPending(deduplicator.now())
	if len(outputs) == 0 {
		t.Fatal("releaseExpiredPending() produced 0 outputs after grace expiry")
	}
	deduplicator.publishAll(outputs)

	timeout := time.NewTimer(time.Second)
	defer timeout.Stop()
	var event AdjudicatedPassiveEvent
	select {
	case out, ok := <-subscription.Events():
		if !ok {
			t.Fatal("subscription closed before adjudicated event arrived")
		}
		event = out
	case <-timeout.C:
		t.Fatalf("timeout waiting for adjudicated event")
	}
	if event.Disposition != DedupDispositionUnmatchedThirdParty {
		t.Fatalf("Disposition = %q; want %q (event=%+v)", event.Disposition, DedupDispositionUnmatchedThirdParty, event)
	}
	if !event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = false; want true with runtime active-observer evidence")
	}
	if event.FamilyPolicy.DirectApplyPolicy != ObserveFirstDirectApplyPolicyStateDefault {
		t.Fatalf("DirectApplyPolicy = %q; want %q", event.FamilyPolicy.DirectApplyPolicy, ObserveFirstDirectApplyPolicyStateDefault)
	}
}

func TestActivePassiveDeduplicator_B524CorrelatedReadUsesShadowWatchObserver(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)
	stateKey := NewB524WatchKey(0x15, 0x06, 0x03, 0x01, 0x001C)
	catalog, activations := testShadowCatalogAndActivations(t, nil, WatchActivationSourceTooling)
	shadow := newTestShadowCache(t, catalog, activations, time.Unix(0, 0), ShadowCacheOptions{})
	if err := shadow.BootstrapRuntimeDescriptor(WatchDescriptor{
		Key:               stateKey,
		SemanticClass:     WatchSemanticClassState,
		FreshnessProfile:  WatchFreshnessProfileStateFast,
		DecoderID:         "test.semantic",
		CorrelationPolicy: WatchCorrelationPolicyRequestResponse,
		DirectApplyPolicy: WatchDirectApplyPolicyStateDefault,
	}, WatchActivationSourcePoller); err != nil {
		t.Fatalf("BootstrapRuntimeDescriptor() error = %v", err)
	}
	deduplicator.SetWatchObserver(shadow)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request := protocol.Frame{
		Source:    0x31,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x24,
		Data:      []byte{0x06, 0x00, 0x03, 0x01, 0x1C, 0x00},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x42, 0x01, 0x03, 0x1C, 0x00, 0x22},
	}

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time {
		return base.Add(deduplicator.budgets.PendingGraceTimeout + time.Millisecond)
	}
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionUnmatchedThirdParty)
	if !event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = false; want true with semantic shadow watch observer")
	}
	if event.FamilyPolicy.DirectApplyPolicy != ObserveFirstDirectApplyPolicyStateDefault {
		t.Fatalf("DirectApplyPolicy = %q; want %q", event.FamilyPolicy.DirectApplyPolicy, ObserveFirstDirectApplyPolicyStateDefault)
	}
	if event.Fingerprint.SharedWatchKey == nil || event.Fingerprint.SharedWatchKey.Canonical() != stateKey.Canonical() {
		t.Fatalf("SharedWatchKey = %v; want %s", event.Fingerprint.SharedWatchKey, stateKey.Canonical())
	}
}

func TestActivePassiveDeduplicator_B524ConfigShadowObserverDoesNotPromoteToStateDefault(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)
	configKey := NewB524WatchKey(0x15, 0x06, 0x03, 0x01, 0x0005)
	catalog, activations := testShadowCatalogAndActivations(t, nil, WatchActivationSourceTooling)
	shadow := newTestShadowCache(t, catalog, activations, time.Unix(0, 0), ShadowCacheOptions{})
	if err := shadow.BootstrapRuntimeDescriptor(WatchDescriptor{
		Key:               configKey,
		SemanticClass:     WatchSemanticClassConfig,
		FreshnessProfile:  WatchFreshnessProfileConfig,
		DecoderID:         "test.semantic.config",
		CorrelationPolicy: WatchCorrelationPolicyRequestResponse,
		DirectApplyPolicy: WatchDirectApplyPolicyConfigOptIn,
	}, WatchActivationSourcePoller); err != nil {
		t.Fatalf("BootstrapRuntimeDescriptor() error = %v", err)
	}
	deduplicator.SetWatchObserver(shadow)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request := protocol.Frame{
		Source:    0x31,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x24,
		Data:      []byte{0x06, 0x00, 0x03, 0x01, 0x05, 0x00},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x42, 0x01, 0x03, 0x05, 0x00, 0x22},
	}

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time {
		return base.Add(deduplicator.budgets.PendingGraceTimeout + time.Millisecond)
	}
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionObservabilityOnly)
	if event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = true; want false for config-class B524 shadow observation")
	}
	if event.FamilyPolicy.DirectApplyPolicy == ObserveFirstDirectApplyPolicyStateDefault {
		t.Fatalf("DirectApplyPolicy = %q; config-class B524 must not promote to state_default", event.FamilyPolicy.DirectApplyPolicy)
	}
}

func TestActivePassiveDeduplicator_B524ConfigDirectApplyRemainsObservabilityOnlyForNormalizedFlags(t *testing.T) {
	configKey := NewB524WatchKey(0x15, 0x06, 0x03, 0x01, 0x0005)
	request := protocol.Frame{
		Source:    0x31,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x24,
		Data:      []byte{0x06, 0x00, 0x03, 0x01, 0x05, 0x00},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x42, 0x01, 0x03, 0x05, 0x00, 0x22},
	}
	cases := []struct {
		name  string
		flags ObserveFirstFeatureFlags
	}{
		{
			name:  "config flag enabled",
			flags: NormalizeObserveFirstFeatureFlags(true, true, true, ObserveFirstExternalWritePolicyRecordAndInvalidate),
		},
		{
			name:  "config flag normalized disabled",
			flags: NormalizeObserveFirstFeatureFlags(true, false, true, ObserveFirstExternalWritePolicyRecordAndInvalidate),
		},
	}

	for _, test := range cases {
		test := test
		t.Run(test.name, func(t *testing.T) {
			catalog, err := NewWatchCatalog([]WatchDescriptor{{
				Key:               configKey,
				SemanticClass:     WatchSemanticClassConfig,
				FreshnessProfile:  WatchFreshnessProfileConfig,
				DecoderID:         "test.semantic.config.flags",
				CorrelationPolicy: WatchCorrelationPolicyRequestResponse,
				DirectApplyPolicy: WatchDirectApplyPolicyConfigOptIn,
			}})
			if err != nil {
				t.Fatalf("NewWatchCatalog error = %v", err)
			}
			activations := NewWatchActivationSet(catalog)
			if err := activations.Activate(WatchActivationSourcePoller, configKey); err != nil {
				t.Fatalf("Activate error = %v", err)
			}
			base := time.Unix(0, 0)
			shadow := NewShadowCache(ShadowCacheOptions{
				Catalog:      catalog,
				Activations:  activations,
				FeatureFlags: test.flags,
				Now:          func() time.Time { return base },
			})
			cfg := DefaultConfig()
			cfg.ObserveFirstFlags = test.flags
			cfg.WatchObserver = shadow
			deduplicator, err := NewActivePassiveDeduplicator(cfg)
			if err != nil {
				t.Fatalf("NewActivePassiveDeduplicator error = %v", err)
			}
			defer func() {
				if err := deduplicator.Close(); err != nil {
					t.Errorf("deduplicator.Close error = %v", err)
				}
			}()
			forceHealthyDedup(deduplicator)
			deduplicator.nowFunc = func() time.Time { return base }
			subscription, err := deduplicator.Subscribe("test-config-no-direct-apply", DedupSubscriberCritical, 2)
			if err != nil {
				t.Fatalf("Subscribe error = %v", err)
			}
			defer subscription.Close()

			deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))
			deduplicator.publishAll(deduplicator.releaseExpiredPending(base.Add(deduplicator.budgets.PendingGraceTimeout + time.Millisecond)))
			event := requireAdjudicatedEvent(t, subscription, DedupDispositionObservabilityOnly)
			if event.ThirdPartyEligible {
				t.Fatal("ThirdPartyEligible = true; want false for config direct-apply without runtime admission")
			}
			if event.FamilyPolicy.DirectApplyPolicy != ObserveFirstDirectApplyPolicyNever {
				t.Fatalf("DirectApplyPolicy = %q; want never", event.FamilyPolicy.DirectApplyPolicy)
			}
		})
	}
}

func TestActivePassiveDeduplicator_B524ConfigPolicyNotPromotedToStateDefault(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	forceHealthyDedup(deduplicator)

	configKey := NewB524WatchKey(0x15, 0x06, 0x03, 0x01, 0x0005)
	deduplicator.cfg.WatchObserver = staticWatchObserver{
		byCanonical: map[string]WatchObservation{
			configKey.Canonical(): {
				State: WatchObservationStateActive,
				Descriptor: WatchDescriptor{
					Key:               configKey,
					SemanticClass:     WatchSemanticClassConfig,
					CorrelationPolicy: WatchCorrelationPolicyRequestResponse,
					DirectApplyPolicy: WatchDirectApplyPolicyConfigOptIn,
				},
				HasDescriptor: true,
			},
		},
	}

	activeRequest := protocol.Frame{
		Source:    0x31,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x24,
		Data:      []byte{0x06, 0x00, 0x03, 0x01, 0x05, 0x00},
	}
	activeResponse := protocol.Frame{
		Source:    activeRequest.Target,
		Target:    activeRequest.Source,
		Primary:   activeRequest.Primary,
		Secondary: activeRequest.Secondary,
		Data:      []byte{0x42, 0x01, 0x03, 0x05, 0x00, 0x22},
	}

	if err := deduplicator.OnBusEvent(activeAttemptEvent(activeRequest, activeResponse)); err != nil {
		t.Fatalf("OnBusEvent(active) error = %v", err)
	}

	observation := deduplicator.Observe(configKey)
	if observation.State != WatchObservationStateCatalogMiss {
		t.Fatalf("Observe(config B524 key).State = %q; want %q", observation.State, WatchObservationStateCatalogMiss)
	}
}

func TestActivePassiveDeduplicator_B555RecordInvalidateFlowsToRuntimeThirdParty(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request := protocol.Frame{
		Source:    0x10,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x55,
		Data:      []byte{0xA3, 0x01},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x00},
	}

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time { return base.Add(deduplicator.budgets.PendingGraceTimeout + time.Millisecond) }
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionUnmatchedThirdParty)
	if !event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = false; want true for record/invalidate policy")
	}
	if event.FamilyPolicy.CorrelationPolicy != WatchCorrelationPolicyRecordInvalidate {
		t.Fatalf("CorrelationPolicy = %q; want %q", event.FamilyPolicy.CorrelationPolicy, WatchCorrelationPolicyRecordInvalidate)
	}
}

func TestActivePassiveDeduplicator_PassiveFingerprintCarriesSharedB509WatchKeyForPassiveOpcode(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request := protocol.Frame{
		Source:    0x10,
		Target:    0x08,
		Primary:   0xB5,
		Secondary: 0x09,
		Data:      []byte{0x29, 0x02, 0x00},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x29, 0x02, 0x00, 0x01},
	}

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time { return base.Add(deduplicator.budgets.PendingGraceTimeout + time.Millisecond) }
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionObservabilityOnly)
	if event.Fingerprint.SharedWatchKey == nil {
		t.Fatal("SharedWatchKey = nil; want parsed passive watch key")
	}
	want := NewB509WatchKey(0x08, 0x0200).Canonical()
	if got := event.Fingerprint.SharedWatchKey.Canonical(); got != want {
		t.Fatalf("SharedWatchKey.Canonical() = %q; want %q", got, want)
	}
	if event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = true; want false without an active normalized descriptor")
	}
}

func TestBuildActiveFingerprint_B509HeaderOnlyResponseUsesFamilyClassifier(t *testing.T) {
	request := protocol.Frame{
		Source:    0x31,
		Target:    0x08,
		Primary:   0xB5,
		Secondary: 0x09,
		Data:      []byte{0x29, 0x02, 0x00},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x29, 0x02, 0x00},
	}

	fingerprint, ok := buildActiveFingerprint(
		7,
		activeAttemptEvent(request, response),
		time.Unix(0, 0),
		DefaultObserveFirstFeatureFlags(),
		nil,
	)
	if !ok {
		t.Fatal("buildActiveFingerprint ok = false; want true")
	}
	if fingerprint.ResponseClass != DedupResponseHeaderOnly {
		t.Fatalf("ResponseClass = %q; want %q", fingerprint.ResponseClass, DedupResponseHeaderOnly)
	}
}

func TestActivePassiveDeduplicator_B509ThirdPartyAdmissionUsesActiveNormalizedDescriptor(t *testing.T) {
	base := time.Unix(0, 0)
	key := NewB509WatchKey(0x08, 0x0200)
	request := protocol.Frame{
		Source:    0x10,
		Target:    0x08,
		Primary:   0xB5,
		Secondary: 0x09,
		Data:      []byte{0x29, 0x02, 0x00},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x29, 0x02, 0x00, 0x7F},
	}

	tests := []struct {
		name        string
		class       WatchSemanticClass
		policy      WatchDirectApplyPolicy
		disposition DedupDisposition
	}{
		{
			name:        "state default is admitted",
			class:       WatchSemanticClassState,
			policy:      WatchDirectApplyPolicyStateDefault,
			disposition: DedupDispositionUnmatchedThirdParty,
		},
		{
			name:        "never is observability only",
			class:       WatchSemanticClassState,
			policy:      WatchDirectApplyPolicyNever,
			disposition: DedupDispositionObservabilityOnly,
		},
		{
			name:        "energy merge only is observability only",
			class:       WatchSemanticClassState,
			policy:      WatchDirectApplyPolicyEnergyMergeOnly,
			disposition: DedupDispositionObservabilityOnly,
		},
		{
			name:        "unknown policy is observability only",
			class:       WatchSemanticClassState,
			policy:      WatchDirectApplyPolicy("unknown"),
			disposition: DedupDispositionObservabilityOnly,
		},
		{
			name:        "semantic class policy mismatch is observability only",
			class:       WatchSemanticClassConfig,
			policy:      WatchDirectApplyPolicyConfigOptIn,
			disposition: DedupDispositionObservabilityOnly,
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			descriptor := WatchDescriptor{
				Key:               key,
				SemanticClass:     test.class,
				FreshnessProfile:  WatchFreshnessProfileStateFast,
				DecoderID:         "test.active.normalized.b509",
				CorrelationPolicy: WatchCorrelationPolicyRequestResponse,
				DirectApplyPolicy: test.policy,
			}
			if test.class == WatchSemanticClassConfig {
				descriptor.FreshnessProfile = WatchFreshnessProfileConfig
			}
			catalog, err := NewWatchCatalog([]WatchDescriptor{descriptor})
			if err != nil {
				t.Fatalf("NewWatchCatalog error = %v", err)
			}
			activations := NewWatchActivationSet(catalog)
			if err := activations.Activate(WatchActivationSourcePoller, key); err != nil {
				t.Fatalf("Activate error = %v", err)
			}
			shadow := NewShadowCache(ShadowCacheOptions{
				Catalog:      catalog,
				Activations:  activations,
				FeatureFlags: NormalizeObserveFirstFeatureFlags(true, true, true, ObserveFirstExternalWritePolicyRecordAndInvalidate),
				Now:          func() time.Time { return base },
			})
			cfg := DefaultConfig()
			cfg.WatchObserver = shadow
			cfg.ObserveFirstFlags = shadow.FeatureFlags()
			deduplicator, err := NewActivePassiveDeduplicator(cfg)
			if err != nil {
				t.Fatalf("NewActivePassiveDeduplicator error = %v", err)
			}
			defer func() {
				if err := deduplicator.Close(); err != nil {
					t.Errorf("deduplicator.Close error = %v", err)
				}
			}()
			forceHealthyDedup(deduplicator)
			deduplicator.nowFunc = func() time.Time { return base }
			subscription, err := deduplicator.Subscribe("test-normalized-b509", DedupSubscriberCritical, 2)
			if err != nil {
				t.Fatalf("Subscribe error = %v", err)
			}
			defer subscription.Close()

			deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))
			deduplicator.publishAll(deduplicator.releaseExpiredPending(base.Add(deduplicator.budgets.PendingGraceTimeout + time.Millisecond)))
			event := requireAdjudicatedEvent(t, subscription, test.disposition)
			if event.Fingerprint.FamilyPolicy.DirectApplyPolicy != ObserveFirstDirectApplyPolicyStateDefault && test.disposition == DedupDispositionUnmatchedThirdParty {
				t.Fatalf("permitted descriptor policy = %q; want state_default", event.Fingerprint.FamilyPolicy.DirectApplyPolicy)
			}
			if event.Disposition == DedupDispositionUnmatchedThirdParty && event.SuppressShadow {
				t.Fatal("permitted B509 descriptor suppressed shadow; want direct-apply lane available")
			}
		})
	}
}

func TestActivePassiveDeduplicator_BuildPassiveFingerprint_B524HeaderOnlyUsesFamilyClassifier(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	request := protocol.Frame{
		Source:    0x10,
		Target:    0x15,
		Primary:   0xB5,
		Secondary: 0x24,
		Data:      []byte{0x06, 0x00, 0x03, 0x01, 0x1C, 0x00},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x42, 0x01, 0x03, 0x1C, 0x00},
	}

	deduplicator.mu.Lock()
	fingerprint, matchEligible, disposition := deduplicator.buildPassiveFingerprintLocked(
		passiveTransactionEvent(time.Unix(0, 0), request, response),
		time.Unix(0, 0),
	)
	deduplicator.mu.Unlock()

	if !matchEligible {
		t.Fatalf("matchEligible = false; want true (disposition=%q)", disposition)
	}
	if fingerprint.ResponseClass != DedupResponseHeaderOnly {
		t.Fatalf("ResponseClass = %q; want %q", fingerprint.ResponseClass, DedupResponseHeaderOnly)
	}
}

func TestActivePassiveDeduplicator_ConsumesActiveFingerprintAfterSingleMatch(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request, response := directTransactionPair()
	setKnownLocalAddress(deduplicator, request.Source)
	if err := deduplicator.OnBusEvent(activeAttemptEvent(request, response)); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base.Add(10*time.Millisecond), request, response))
	requireAdjudicatedEvent(t, subscription, DedupDispositionMatchedActiveCopy)

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base.Add(20*time.Millisecond), request, response))
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time { return base.Add(deduplicator.budgets.PendingGraceTimeout + time.Second) }
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionObservabilityOnly)
	if event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = true; want false when family policy denies runtime third-party")
	}
}

func TestActivePassiveDeduplicator_OneActiveFingerprintMatchesOnlyOnePendingEntry(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request, response := directTransactionPair()
	setKnownLocalAddress(deduplicator, request.Source)
	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))
	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base.Add(10*time.Millisecond), request, response))
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time { return base.Add(500 * time.Millisecond) }
	if err := deduplicator.OnBusEvent(activeAttemptEvent(request, response)); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}

	requireAdjudicatedEvent(t, subscription, DedupDispositionMatchedActiveCopy)
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time { return base.Add(deduplicator.budgets.PendingGraceTimeout + time.Second) }
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionObservabilityOnly)
	if event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = true; want false when family policy denies runtime third-party")
	}
}

func TestActivePassiveDeduplicator_ObserverFaultKeepsPendingReleaseObservabilityOnly(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request, response := directTransactionPair()
	setKnownLocalAddress(deduplicator, request.Source)
	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))

	deduplicator.nowFunc = func() time.Time { return base.Add(100 * time.Millisecond) }
	if err := deduplicator.OnBusEvent(protocol.BusEvent{
		Kind:    protocol.BusEventObserverFault,
		Outcome: protocol.BusOutcomeObserverFault,
	}); err != nil {
		t.Fatalf("observer fault event error = %v", err)
	}

	deduplicator.nowFunc = func() time.Time { return base.Add(deduplicator.budgets.PendingGraceTimeout + time.Millisecond) }
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionObservabilityOnly)
	if !event.ObservabilityOnly {
		t.Fatal("ObservabilityOnly = false; want true")
	}
	if event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = true; want false while degraded")
	}
}

func TestActivePassiveDeduplicator_LocalParticipantInboundUsesRuntimeAddress(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }

	request, response := directTransactionPair()
	if err := deduplicator.OnBusEvent(activeAttemptEvent(request, response)); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}

	masterFrame := protocol.Frame{
		Source:    0x10,
		Target:    request.Source,
		Primary:   0x01,
		Secondary: 0x02,
		Data:      []byte{0x03},
	}
	deduplicator.OnPassiveClassifiedEvent(PassiveClassifiedEvent{
		Kind:       PassiveClassifiedEventMasterFrame,
		FrameType:  protocol.FrameTypeInitiatorInitiator,
		Request:    masterFrame,
		HasRequest: true,
		ObservedAt: base.Add(100 * time.Millisecond),
	})

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionLocalParticipantIn)
	if !event.LocalParticipantInbound {
		t.Fatal("LocalParticipantInbound = false; want true")
	}
	if !event.SuppressWatchEfficiency {
		t.Fatal("SuppressWatchEfficiency = false; want true")
	}
	if event.ThirdPartyEligible {
		t.Fatal("ThirdPartyEligible = true; want false")
	}
}

func TestActivePassiveDeduplicator_InitialLocalAddressLearnDoesNotResetEpoch(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }
	request, response := directTransactionPair()

	beforeEpoch := deduplicator.currentEpoch
	if err := deduplicator.OnBusEvent(activeAttemptEvent(request, response)); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}

	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)
	if deduplicator.currentEpoch != beforeEpoch {
		t.Fatalf("currentEpoch = %d; want %d", deduplicator.currentEpoch, beforeEpoch)
	}
	if !deduplicator.localAddr.Known || deduplicator.localAddr.Address != request.Source {
		t.Fatalf("localAddr = %+v; want known source 0x%02x", deduplicator.localAddr, request.Source)
	}
}

func TestActivePassiveDeduplicator_DegradedSkipsActiveFingerprintSuppression(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)

	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }
	request, response := directTransactionPair()
	setKnownLocalAddress(deduplicator, request.Source)

	if err := deduplicator.OnBusEvent(activeAttemptEvent(request, response)); err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)

	deduplicator.nowFunc = func() time.Time { return base.Add(100 * time.Millisecond) }
	if err := deduplicator.OnBusEvent(protocol.BusEvent{
		Kind:    protocol.BusEventObserverFault,
		Outcome: protocol.BusOutcomeObserverFault,
	}); err != nil {
		t.Fatalf("observer fault event error = %v", err)
	}

	deduplicator.nowFunc = func() time.Time { return base.Add(200 * time.Millisecond) }
	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base.Add(200*time.Millisecond), request, response))

	deduplicator.nowFunc = func() time.Time { return base.Add(deduplicator.budgets.PendingGraceTimeout + time.Second) }
	deduplicator.publishAll(deduplicator.releaseExpiredPending(deduplicator.now()))

	event := requireAdjudicatedEvent(t, subscription, DedupDispositionObservabilityOnly)
	if !event.ObservabilityOnly {
		t.Fatal("ObservabilityOnly = false; want true")
	}
	if event.MatchedActiveDuplicate {
		t.Fatal("MatchedActiveDuplicate = true; want false while degraded")
	}
	if len(deduplicator.active) != 0 {
		t.Fatalf("active fingerprints = %d; want 0 after observer fault", len(deduplicator.active))
	}
}

func TestActivePassiveDeduplicator_DiscontinuityResetsEpochAndFlushesPending(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("test", DedupSubscriberCritical, 16)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)
	base := time.Unix(0, 0)
	deduplicator.nowFunc = func() time.Time { return base }
	request, response := directTransactionPair()
	setKnownLocalAddress(deduplicator, request.Source)

	deduplicator.OnPassiveClassifiedEvent(passiveTransactionEvent(base, request, response))

	beforeEpochResets := expvarIntValue(observeFirstDedupEpochResetTotal)
	beforePendingEpochFlush := expvarMapInt64(observeFirstDedupPendingFlushTotal, "epoch_reset")

	deduplicator.OnPassiveClassifiedEvent(PassiveClassifiedEvent{
		Kind:                PassiveClassifiedEventDiscontinuity,
		ObservedAt:          base.Add(100 * time.Millisecond),
		DiscontinuityReason: PassiveDiscontinuityTransportReset,
	})

	discontinuity := requireAdjudicatedEvent(t, subscription, DedupDispositionDiscontinuity)
	if discontinuity.Event.DiscontinuityReason != PassiveDiscontinuityTransportReset {
		t.Fatalf("DiscontinuityReason = %q; want %q", discontinuity.Event.DiscontinuityReason, PassiveDiscontinuityTransportReset)
	}
	assertNoAdjudicatedEvent(t, subscription, 25*time.Millisecond)
	if got := expvarIntValue(observeFirstDedupEpochResetTotal); got != beforeEpochResets+1 {
		t.Fatalf("epoch reset total = %d; want %d", got, beforeEpochResets+1)
	}
	if got := expvarMapInt64(observeFirstDedupPendingFlushTotal, "epoch_reset"); got != beforePendingEpochFlush+1 {
		t.Fatalf("pending epoch_reset flush total = %d; want %d", got, beforePendingEpochFlush+1)
	}
	if len(deduplicator.pending) != 0 {
		t.Fatalf("pending entries = %d; want 0 after epoch reset", len(deduplicator.pending))
	}
}

func TestActivePassiveDeduplicator_CriticalSubscriberOverflowAdvancesEpoch(t *testing.T) {
	deduplicator := newTestDeduplicator(t)
	subscription, err := deduplicator.Subscribe("overflow", DedupSubscriberCritical, 1)
	if err != nil {
		t.Fatalf("Subscribe error = %v", err)
	}
	defer subscription.Close()

	forceHealthyDedup(deduplicator)
	request, _ := directTransactionPair()
	setKnownLocalAddress(deduplicator, request.Source)

	base := time.Unix(0, 0)
	masterFrame := PassiveClassifiedEvent{
		Kind:       PassiveClassifiedEventMasterFrame,
		FrameType:  protocol.FrameTypeInitiatorInitiator,
		Request:    protocol.Frame{Source: 0x10, Target: request.Source, Primary: 0x01, Secondary: 0x02, Data: []byte{0x03}},
		HasRequest: true,
		ObservedAt: base,
	}
	beforeEpochResets := expvarIntValue(observeFirstDedupEpochResetTotal)

	deduplicator.OnPassiveClassifiedEvent(masterFrame)
	deduplicator.OnPassiveClassifiedEvent(PassiveClassifiedEvent{
		Kind:       masterFrame.Kind,
		FrameType:  masterFrame.FrameType,
		Request:    masterFrame.Request,
		HasRequest: true,
		ObservedAt: base.Add(10 * time.Millisecond),
	})

	fault := requireAdjudicatedEvent(t, subscription, DedupDispositionDiscontinuity)
	if fault.Event.DiscontinuityReason != PassiveDiscontinuityCriticalSubscriberFault {
		t.Fatalf("DiscontinuityReason = %q; want %q", fault.Event.DiscontinuityReason, PassiveDiscontinuityCriticalSubscriberFault)
	}
	if got := expvarIntValue(observeFirstDedupEpochResetTotal); got != beforeEpochResets+1 {
		t.Fatalf("epoch reset total = %d; want %d", got, beforeEpochResets+1)
	}
}

func TestChainBusObserversCallsAllObservers(t *testing.T) {
	first := &countingObserver{}
	second := &countingObserver{}
	observer := ChainBusObservers(first, second)
	if observer == nil {
		t.Fatal("ChainBusObservers returned nil")
	}

	err := observer.OnBusEvent(protocol.BusEvent{Kind: protocol.BusEventAttemptComplete})
	if err != nil {
		t.Fatalf("OnBusEvent error = %v", err)
	}
	if first.calls != 1 || second.calls != 1 {
		t.Fatalf("observer calls = (%d, %d); want (1, 1)", first.calls, second.calls)
	}
}

func TestDedupFamilyPolicyAllowsRuntimeThirdParty_RecordInvalidateAllowed(t *testing.T) {
	policy := ObserveFirstFamilyPolicy{
		CorrelationPolicy: WatchCorrelationPolicyRecordInvalidate,
		DirectApplyPolicy: ObserveFirstDirectApplyPolicyNever,
	}
	if !dedupFamilyPolicyAllowsRuntimeThirdParty(policy) {
		t.Fatal("dedupFamilyPolicyAllowsRuntimeThirdParty() = false; want true for record/invalidate")
	}
}

func newTestDeduplicator(t *testing.T) *ActivePassiveDeduplicator {
	t.Helper()

	deduplicator, err := NewActivePassiveDeduplicator(DefaultConfig())
	if err != nil {
		t.Fatalf("NewActivePassiveDeduplicator error = %v", err)
	}
	return deduplicator
}

type staticWatchObserver struct {
	byCanonical map[string]WatchObservation
}

func (observer staticWatchObserver) Observe(key WatchKey) WatchObservation {
	if key == nil || observer.byCanonical == nil {
		return WatchObservation{State: WatchObservationStateCatalogMiss}
	}
	if observation, ok := observer.byCanonical[key.Canonical()]; ok {
		return observation
	}
	return WatchObservation{State: WatchObservationStateCatalogMiss}
}

func forceHealthyDedup(deduplicator *ActivePassiveDeduplicator) {
	deduplicator.mu.Lock()
	defer deduplicator.mu.Unlock()
	deduplicator.degraded = false
	deduplicator.recovery = recoveryState{}
	deduplicator.updateExpvarsLocked()
}

func setKnownLocalAddress(deduplicator *ActivePassiveDeduplicator, address byte) {
	deduplicator.mu.Lock()
	defer deduplicator.mu.Unlock()
	deduplicator.localAddr = LocalAddressSnapshot{
		Address: address,
		Known:   true,
		Epoch:   deduplicator.currentEpoch,
	}
}

func directTransactionPair() (protocol.Frame, protocol.Frame) {
	request := protocol.Frame{
		Source:    0x31,
		Target:    0x08,
		Primary:   0xB5,
		Secondary: 0x09,
		Data:      []byte{0x01},
	}
	response := protocol.Frame{
		Source:    request.Target,
		Target:    request.Source,
		Primary:   request.Primary,
		Secondary: request.Secondary,
		Data:      []byte{0x11, 0x22},
	}
	return request, response
}

func passiveTransactionEvent(observedAt time.Time, request, response protocol.Frame) PassiveClassifiedEvent {
	return PassiveClassifiedEvent{
		Kind:        PassiveClassifiedEventTransaction,
		FrameType:   protocol.FrameTypeInitiatorTarget,
		Request:     request,
		Response:    response,
		HasRequest:  true,
		HasResponse: true,
		ObservedAt:  observedAt,
	}
}

func activeAttemptEvent(request, response protocol.Frame) protocol.BusEvent {
	return protocol.BusEvent{
		Kind:        protocol.BusEventAttemptComplete,
		FrameType:   request.Type(),
		Outcome:     protocol.BusOutcomeSuccess,
		Request:     request,
		Response:    response,
		HasRequest:  true,
		HasResponse: true,
	}
}

func requireAdjudicatedEvent(t *testing.T, subscription *AdjudicatedPassiveSubscription, disposition DedupDisposition) AdjudicatedPassiveEvent {
	t.Helper()

	timeout := time.NewTimer(time.Second)
	defer timeout.Stop()

	for {
		select {
		case event, ok := <-subscription.Events():
			if !ok {
				t.Fatal("subscription closed before adjudicated event arrived")
			}
			if event.Disposition == disposition {
				return event
			}
		case <-timeout.C:
			t.Fatalf("timeout waiting for adjudicated disposition %q", disposition)
		}
	}
}

func assertNoAdjudicatedEvent(t *testing.T, subscription *AdjudicatedPassiveSubscription, wait time.Duration) {
	t.Helper()

	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case event, ok := <-subscription.Events():
		if !ok {
			return
		}
		t.Fatalf("unexpected adjudicated event: %+v", event)
	case <-timer.C:
	}
}

func expvarIntValue(value *expvar.Int) int64 {
	if value == nil {
		return 0
	}
	return value.Value()
}

func expvarMapInt64(value *expvar.Map, key string) int64 {
	if value == nil {
		return 0
	}
	variable := value.Get(key)
	if variable == nil {
		return 0
	}
	counter, ok := variable.(*expvar.Int)
	if !ok {
		return 0
	}
	return counter.Value()
}

type countingObserver struct {
	calls int
}

func (observer *countingObserver) OnBusEvent(event protocol.BusEvent) error {
	observer.calls++
	return nil
}
