package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
)

func TestNewGatewayBuildInfo_RejectsMissingReleaseAuthority(t *testing.T) {
	if _, err := newGatewayBuildInfo("", "build-1"); err == nil {
		t.Fatal("empty release version accepted")
	}
	info, err := newGatewayBuildInfo("0.6.42", "build-1")
	if err != nil {
		t.Fatalf("newGatewayBuildInfo: %v", err)
	}
	if info.ReleaseVersion != "0.6.42" || info.BuildID != "build-1" {
		t.Fatalf("build info = %#v; want one injected version/build identity", info)
	}
	dev, err := newGatewayBuildInfo("dev", "unknown")
	if err != nil || dev.ReleaseVersion != "dev" {
		t.Fatalf("development build info = %#v, %v", dev, err)
	}
}

func TestResolveGatewayBuildInfo_UsesOneResolvedIdentityAcrossEvidenceSurfaces(t *testing.T) {
	originalResolver := gatewayBuildRevisionResolver
	t.Cleanup(func() { gatewayBuildRevisionResolver = originalResolver })
	calls := 0
	gatewayBuildRevisionResolver = func() (string, error) {
		calls++
		return "0123456789abcdef0123456789abcdef01234567", nil
	}

	info, err := resolveGatewayBuildInfo("0.6.42", "unknown")
	if err != nil {
		t.Fatalf("resolveGatewayBuildInfo() error = %v", err)
	}
	if calls != 1 {
		t.Fatalf("revision resolver calls = %d; want 1", calls)
	}
	if info.BuildID != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("BuildID = %q; want resolved full revision", info.BuildID)
	}
	if got, want := gatewayBuildString(info), "0.6.42+0123456789abcdef0123456789abcdef01234567"; got != want {
		t.Fatalf("gateway build = %q; want %q", got, want)
	}
}

func TestResolveGatewayBuildInfo_UnavailableRevisionFallsBackToSingleUnknownIdentity(t *testing.T) {
	originalResolver := gatewayBuildRevisionResolver
	t.Cleanup(func() { gatewayBuildRevisionResolver = originalResolver })
	calls := 0
	gatewayBuildRevisionResolver = func() (string, error) {
		calls++
		return "", errors.New("vcs metadata omitted")
	}

	info, err := resolveGatewayBuildInfo("dev", "unknown")
	if err != nil {
		t.Fatalf("resolveGatewayBuildInfo() error = %v", err)
	}
	if calls != 1 {
		t.Fatalf("revision resolver calls = %d; want 1", calls)
	}
	if info.BuildID != "unknown" {
		t.Fatalf("BuildID = %q; want unknown fallback", info.BuildID)
	}
	if got, want := gatewayBuildString(info), "dev+unknown"; got != want {
		t.Fatalf("gateway build = %q; want %q", got, want)
	}
}

func TestIssue846RuntimeStateUsesTheProcessReleaseAuthority(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.RuntimeStatePath = t.TempDir() + "/runtime-state.json"
	info, err := newGatewayBuildInfo("0.6.56", "0123456789abcdef0123456789abcdef01234567")
	if err != nil {
		t.Fatal(err)
	}
	mgr, state := initRuntimeStateManager(context.Background(), cfg, info)
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = mgr.Stop(stopCtx)
	})
	if state.Meta.GatewayBuild != gatewayBuildString(info) {
		t.Fatalf("gateway build = %q; want %q", state.Meta.GatewayBuild, gatewayBuildString(info))
	}
	if state.Meta.AddonVersion != info.ReleaseVersion {
		t.Fatalf("add-on version = %q; want process release %q", state.Meta.AddonVersion, info.ReleaseVersion)
	}
	content, err := os.ReadFile(cfg.RuntimeStatePath)
	if err != nil {
		t.Fatalf("startup metadata is not durable before init returns: %v", err)
	}
	var persisted struct {
		Meta struct {
			InstanceGUID string `json:"instance_guid"`
			GatewayBuild string `json:"gateway_build"`
			AddonVersion string `json:"addon_version"`
		} `json:"meta"`
	}
	if err := json.Unmarshal(content, &persisted); err != nil {
		t.Fatalf("decode persisted runtime state: %v", err)
	}
	if persisted.Meta.InstanceGUID != "" || persisted.Meta.GatewayBuild != gatewayBuildString(info) || persisted.Meta.AddonVersion != info.ReleaseVersion {
		t.Fatalf("persisted startup metadata = %#v; want empty identity and exact process build", persisted.Meta)
	}
}

type legacyOnlySemanticProvider struct {
	graphql.SemanticProvider
}

func TestPortalFM5Interpretation_UnavailableBeforeFirstCoherentClassification(t *testing.T) {
	provider := graphql.NewLiveSemanticProvider()

	if got := portalFM5Interpretation(provider); got != (graphql.Fm5Interpretation{}) {
		t.Fatalf("Portal FM5 interpretation = %#v; want unavailable zero tuple", got)
	}
	if got := provider.FM5SemanticMode(); got != graphql.Fm5SemanticModeAbsent {
		t.Fatalf("legacy FM5 scalar = %s; want stable ABSENT", got)
	}
}

func TestPortalFM5Interpretation_LegacyOnlyProviderIsUnavailable(t *testing.T) {
	provider := graphql.NewLiveSemanticProvider()
	provider.SetFM5SemanticMode(graphql.Fm5SemanticModeGPIOOnly)
	legacy := legacyOnlySemanticProvider{SemanticProvider: provider}

	if got := legacy.FM5SemanticMode(); got != graphql.Fm5SemanticModeGPIOOnly {
		t.Fatalf("legacy FM5 scalar = %s; want stable GPIO_ONLY", got)
	}
	if got := portalFM5Interpretation(legacy); got != (graphql.Fm5Interpretation{}) {
		t.Fatalf("Portal legacy-only interpretation = %#v; want unavailable zero tuple", got)
	}
}

func TestMCPSemanticProviderAdapter_LegacyOnlyInterpretationIsUnavailable(t *testing.T) {
	provider := graphql.NewLiveSemanticProvider()
	provider.SetFM5SemanticMode(graphql.Fm5SemanticModeGPIOOnly)
	legacy := legacyOnlySemanticProvider{SemanticProvider: provider}

	if got := legacy.FM5SemanticMode(); got != graphql.Fm5SemanticModeGPIOOnly {
		t.Fatalf("legacy FM5 scalar = %s; want stable GPIO_ONLY", got)
	}
	mcpVerdict := (mcpSemanticProviderAdapter{provider: legacy}).FM5Interpretation()
	if mcpVerdict.Mode != "" || mcpVerdict.DegradedReason != nil || mcpVerdict.EvidenceRevision != "" {
		t.Fatalf("MCP adapter legacy-only interpretation = %#v; want unavailable zero tuple", mcpVerdict)
	}
}
