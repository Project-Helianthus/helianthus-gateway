package main

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
)

func TestM2MGraphQLRuntime_IsDisabledByDefaultAndSeparateFromGenericHTTP(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, nil, nil)
	if err != nil {
		t.Fatalf("newM2MGraphQLRuntime: %v", err)
	}
	if runtime != nil {
		t.Fatalf("default config exposed M2M runtime: %#v", runtime)
	}
}

func TestM2MTLSConfigAcceptsMissingClientCertificate(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.M2MGraphQLConfig{ServerName: "m2m.gateway.test", ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile}
	config, err := newM2MTLSConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if config.ClientAuth != tls.NoClientCert || config.ClientCAs != nil || config.VerifyPeerCertificate != nil {
		t.Fatal("client certificate authentication remains")
	}
	if config.MinVersion != tls.VersionTLS13 || len(config.Certificates) != 1 {
		t.Fatal("server TLS identity or TLS 1.3 floor lost")
	}

}

func TestPortalRawModbusMainAuditLogListsOnlySanitizedFields(t *testing.T) {
	source, err := os.ReadFile("gateway_http_portal_surface.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	for _, required := range []string{"request_id=%s", "surface=%s", "tool=%s", "unit_id=%", "function=%", "offset=%", "quantity=%", "outcome=%s", "error_code=%s", "duration_ms=%", "endpoint_ref=%s"} {
		if !strings.Contains(text, required) {
			t.Fatalf("Portal surface audit log lacks %q", required)
		}
	}
	if !strings.Contains(text, " logGatewayPortalRawModbusAudit,") {
		t.Fatal("Portal options do not bind the sanitized audit log")
	}
}

func TestM2MGraphQLRuntime_ServerTLSAndClosesListener(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{"pv-asset-fixture"},
	}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, nil, nil)
	if err != nil {
		t.Fatalf("newM2MGraphQLRuntime: %v", err)
	}
	if runtime == nil || runtime.server == nil || runtime.server.TLSConfig == nil {
		t.Fatalf("runtime=%#v; want dedicated server-TLS listener", runtime)
	}
	if got := runtime.server.TLSConfig.ClientAuth; got != tls.NoClientCert {
		t.Fatalf("client auth=%v; want NoClientCert", got)
	}
	if runtime.server.ReadHeaderTimeout <= 0 || runtime.server.ReadTimeout <= 0 || runtime.server.WriteTimeout <= 0 || runtime.server.IdleTimeout <= 0 {
		t.Fatalf("M2M listener has unbounded network deadlines: %#v", runtime.server)
	}
	t.Cleanup(func() { _ = runtime.Close() })

	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "m2m.gateway.test", certs.goodClient, true)
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "wrong.m2m.gateway.test", certs.goodClient, false)
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "m2m.gateway.test", tls.Certificate{}, true)
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "m2m.gateway.test", certs.untrustedClient, true)
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "m2m.gateway.test", certs.deniedClient, true)
	assertM2MTLS12Rejected(t, runtime.Addr(), certs.pool)
	if err := runtime.Close(); err != nil {
		t.Fatalf("close dedicated M2M listener: %v", err)
	}
	if _, err := net.DialTimeout("tcp", runtime.Addr(), 100*time.Millisecond); err == nil {
		t.Fatal("closed dedicated M2M listener still accepts TCP")
	}
}

func TestM2MGraphQLRuntime_ServesTLSToClientsWithAndWithoutCertificates(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{"pv-asset-known"},
	}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, nil, nil)
	if err != nil {
		t.Fatalf("server-TLS listener rejected: %v", err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	if got := runtime.server.TLSConfig.ClientAuth; got != tls.NoClientCert {
		t.Fatalf("client auth=%v; want NoClientCert", got)
	}
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "m2m.gateway.test", tls.Certificate{}, true)
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "m2m.gateway.test", certs.goodClient, true)
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "m2m.gateway.test", certs.deniedClient, true)
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "wrong.m2m.gateway.test", tls.Certificate{}, false)
	assertM2MTLS12Rejected(t, runtime.Addr(), certs.pool)
	if code := m2mPVErrorCode(t, runtime.Addr(), certs.pool, tls.Certificate{}, "pv-asset-known"); code != "SOURCE_UNAVAILABLE" {
		t.Fatalf("certificate-less client did not reach the GraphQL handler: code=%q", code)
	}
}

func TestM2MGraphQLRuntime_NoCertificateClientReachesGraphQLAndAllowListStillFilters(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{"pv-asset-known"},
	}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	if code := m2mPVErrorCode(t, runtime.Addr(), certs.pool, tls.Certificate{}, "pv-asset-other"); code != "ASSET_FORBIDDEN" {
		t.Fatalf("certificate-less client bypassed the asset allow-list: code=%q", code)
	}
	if code := m2mPVErrorCode(t, runtime.Addr(), certs.pool, certs.goodClient, "pv-asset-other"); code != "ASSET_FORBIDDEN" {
		t.Fatalf("certificate client bypassed the asset allow-list: code=%q", code)
	}
	// The two forbidden requests spent two tokens; the third remains available.
	if code := m2mPVErrorCode(t, runtime.Addr(), certs.pool, tls.Certificate{}, "pv-asset-known"); code != "SOURCE_UNAVAILABLE" {
		t.Fatalf("certificate-less client did not reach the GraphQL handler: code=%q", code)
	}
}

func TestM2MGraphQLRuntime_RateLimitIsKeyedByRemoteAddressNotCertificate(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{"pv-asset-known"},
	}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	// One remote host holds three request tokens refilled once per second. A
	// certificate client and a certificate-less client from the same host on
	// separate connections share that budget.
	codes := []string{
		m2mPVErrorCode(t, runtime.Addr(), certs.pool, certs.goodClient, "pv-asset-known"),
		m2mPVErrorCode(t, runtime.Addr(), certs.pool, tls.Certificate{}, "pv-asset-known"),
		m2mPVErrorCode(t, runtime.Addr(), certs.pool, certs.goodClient, "pv-asset-known"),
		m2mPVErrorCode(t, runtime.Addr(), certs.pool, tls.Certificate{}, "pv-asset-known"),
	}
	if codes[0] != "SOURCE_UNAVAILABLE" || codes[1] != "SOURCE_UNAVAILABLE" || codes[2] != "SOURCE_UNAVAILABLE" || codes[3] != "REQUEST_LIMIT_EXCEEDED" {
		t.Fatalf("remote-address budget codes=%v; want three admitted then REQUEST_LIMIT_EXCEEDED", codes)
	}
}

func m2mPVErrorCode(t *testing.T, addr string, roots *x509.CertPool, certificate tls.Certificate, asset string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"operationName": "SemanticPVCurrent", "query": "query SemanticPVCurrent($request: m2m_current_snapshot_request!) { semantic_pv_current(request: $request) { snapshot evaluation selections projection } }",
		"variables": map[string]any{"request": map[string]string{"contract_id": "PUBLIC_GRAPHQL_SEMANTIC_PV_V1", "asset_ref": asset}},
	})
	if err != nil {
		t.Fatal(err)
	}
	config := &tls.Config{RootCAs: roots, ServerName: "m2m.gateway.test", MinVersion: tls.VersionTLS13}
	if len(certificate.Certificate) != 0 {
		config.Certificates = []tls.Certificate{certificate}
	}
	transport := &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Timeout: 5 * time.Second, Transport: transport}
	response, err := client.Post("https://"+addr+"/graphql/m2m/v1", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("M2M request certificate=%t: %v", len(certificate.Certificate) != 0, err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("M2M status=%d certificate=%t", response.StatusCode, len(certificate.Certificate) != 0)
	}
	var envelope struct {
		Errors []struct {
			Extensions struct {
				Code string `json:"code"`
			} `json:"extensions"`
		} `json:"errors"`
	}
	if err := json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	if len(envelope.Errors) != 1 {
		return ""
	}
	return envelope.Errors[0].Extensions.Code
}

func assertM2MTLS12Rejected(t *testing.T, addr string, roots *x509.CertPool) {
	t.Helper()
	connection, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", addr, &tls.Config{RootCAs: roots, ServerName: "m2m.gateway.test", MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12})
	if err == nil {
		_ = connection.Close()
		t.Fatal("M2M listener accepted a TLS 1.2 client")
	}
}

func TestM2MGraphQLRuntime_IncompleteEnabledConfigFailsClosed(t *testing.T) {
	_, err := newM2MGraphQLRuntimeWithRoutes(ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{ListenAddr: "127.0.0.1:0", AllowedAssets: []string{"pv-asset-fixture"}}}, nil, nil)
	if err == nil {
		t.Fatal("incomplete enabled M2M configuration started a listener")
	}
}

func TestM2MRequestDeadlineLeavesProcessingReserveBeforeStorageProvider(t *testing.T) {
	// Check context contracts without claiming an elapsed processing reserve.
	t.Run("O14StorageResponseAndChildDeadline", func(t *testing.T) {
		parent, cancel := context.WithCancel(context.Background())
		defer cancel()
		var child context.Context
		providerCalled := false
		handler, err := m2mgraphql.NewHandler(m2mgraphql.Config{AllowedAssets: map[string]struct{}{"asset:storage-o14": {}}, SemanticStorageCurrent: func(ctx context.Context, _ string) (json.RawMessage, bool) {
			providerCalled = true
			child = ctx
			return json.RawMessage(`{"snapshot":{},"evaluation":{},"selections":[],"projection":{}}`), ctx.Err() == nil
		}})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/graphql/m2m/v1", strings.NewReader(`{"operationName":"SemanticStorageCurrent","query":"query SemanticStorageCurrent($request: m2m_current_snapshot_request!) { semantic_storage_current(request: $request) { snapshot evaluation selections projection } }","variables":{"request":{"contract_id":"PUBLIC_GRAPHQL_SEMANTIC_STORAGE_V1","asset_ref":"asset:storage-o14"}}}`)).WithContext(parent)
		response := httptest.NewRecorder()
		before := time.Now()
		newM2MRequestDeadlineHandler(handler, m2mRequestTimeout).ServeHTTP(response, request)
		after := time.Now()
		if !providerCalled || response.Code != http.StatusOK {
			t.Fatalf("provider/status=%t/%d body=%s", providerCalled, response.Code, response.Body.String())
		}
		var got map[string]any
		if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{"data": map[string]any{"semantic_storage_current": map[string]any{
			"snapshot": map[string]any{}, "evaluation": map[string]any{}, "selections": []any{}, "projection": map[string]any{},
		}}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("storage response=%s; want valid storage data without errors", response.Body.String())
		}
		deadline, ok := child.Deadline()
		if !ok || deadline.Before(before.Add(m2mRequestTimeout)) || deadline.After(after.Add(m2mRequestTimeout)) {
			t.Fatalf("child deadline=%v present=%t; want request timeout anchored within ServeHTTP", deadline, ok)
		}
		if child.Err() != context.Canceled {
			t.Errorf("child error after ServeHTTP=%v; want cancellation on return", child.Err())
		}
		if parent.Err() != nil {
			t.Errorf("child cleanup canceled parent: %v", parent.Err())
		}
	})

	for _, tc := range []struct {
		name   string
		offset time.Duration
		want   error
	}{
		{name: "O14EarlierParentDeadline", offset: -time.Hour},
		{name: "O14ExpiredParentDeadline", offset: -3 * time.Hour, want: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Future and expired deadlines vary independently of explicit cancellation.
			deadline := time.Now().Add(2*time.Hour + tc.offset)
			parent, cancel := context.WithDeadline(context.Background(), deadline)
			defer cancel()
			var child context.Context
			var during error
			handler := http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
				child = request.Context()
				during = child.Err()
			})
			newM2MRequestDeadlineHandler(handler, 3*time.Hour).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil).WithContext(parent))
			if child == nil {
				t.Fatal("handler was not called")
			}
			if got, ok := child.Deadline(); !ok || !got.Equal(deadline) {
				t.Errorf("child deadline=%v present=%t; want exact parent deadline %v", got, ok, deadline)
			}
			if during != tc.want || parent.Err() != tc.want {
				t.Errorf("handler/parent errors=%v/%v; want %v", during, parent.Err(), tc.want)
			}
		})
	}

	t.Run("O14ParentCancellationDuringHandler", func(t *testing.T) {
		parent, cancel := context.WithCancel(context.Background())
		defer cancel()
		captured := make(chan context.Context)
		release := make(chan struct{})
		finished := make(chan struct{})
		var during error
		handler := http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			captured <- request.Context()
			<-release
			during = request.Context().Err()
		})
		go func() {
			defer close(finished)
			newM2MRequestDeadlineHandler(handler, m2mRequestTimeout).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil).WithContext(parent))
		}()
		child := <-captured
		cancel()
		errBeforeReturn := child.Err()
		close(release)
		<-finished
		if errBeforeReturn != context.Canceled || during != context.Canceled {
			t.Fatalf("child errors before return/in handler=%v/%v; want parent cancellation propagated", errBeforeReturn, during)
		}
	})
}

func TestM2MGraphQLRuntime_StalledHandshakeDoesNotBlockOtherPrincipals(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{"pv-asset-fixture"},
	}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	stalled, err := net.Dial("tcp", runtime.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stalled.Close() })
	time.Sleep(50 * time.Millisecond)
	assertM2MTLSDial(t, runtime.Addr(), certs.pool, "m2m.gateway.test", certs.goodClient, true)
}

func TestM2MGraphQLRuntime_RejectsServerCertificateForDifferentConfiguredIdentity(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	_, err := newM2MGraphQLRuntimeWithRoutes(ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "other.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{"pv-asset-fixture"},
	}}, nil, nil)
	if err == nil {
		t.Fatal("server certificate identity mismatch was accepted")
	}
}

func TestM2MGraphQLFlags_WireDedicatedListenerConfiguration(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("m2m-graphql", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	err := fs.Parse([]string{
		"-m2m-graphql-listen=127.0.0.1:8443",
		"-m2m-graphql-server-name=m2m.gateway.test",
		"-m2m-graphql-server-cert=/run/secrets/server.pem",
		"-m2m-graphql-server-key=/run/secrets/server-key.pem",
		"-m2m-graphql-allowed-assets=pv-b,pv-a",
	})
	if err != nil {
		t.Fatalf("parse M2M GraphQL flags: %v", err)
	}
	got := cfg.M2MGraphQL
	if got.ListenAddr != "127.0.0.1:8443" || got.ServerName != "m2m.gateway.test" ||
		got.ServerCertFile != "/run/secrets/server.pem" ||
		got.ServerKeyFile != "/run/secrets/server-key.pem" || len(got.AllowedAssets) != 2 || got.AllowedAssets[0] != "pv-a" {
		t.Fatalf("M2M GraphQL flag config=%+v", got)
	}
}

func TestM2MGraphQLRuntime_AllowedAssetWithoutPublicationReturnsSourceUnavailable(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{"pv-asset-known"},
	}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	body, err := json.Marshal(map[string]any{
		"operationName": "SemanticPVCurrent", "query": "query SemanticPVCurrent($request: m2m_current_snapshot_request!) { semantic_pv_current(request: $request) { snapshot evaluation selections projection } }",
		"variables": map[string]any{"request": map[string]string{"contract_id": "PUBLIC_GRAPHQL_SEMANTIC_PV_V1", "asset_ref": "pv-asset-known"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		RootCAs: certs.pool, ServerName: "m2m.gateway.test", MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certs.goodClient},
	}}}
	response, err := client.Post("https://"+runtime.Addr()+"/graphql/m2m/v1", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := response.Body.Close(); err != nil {
			t.Errorf("close response body: %v", err)
		}
	})
	var envelope struct {
		Errors []struct {
			Extensions struct {
				Code string `json:"code"`
			} `json:"extensions"`
		} `json:"errors"`
	}
	if err := json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	if len(envelope.Errors) != 1 || envelope.Errors[0].Extensions.Code != "SOURCE_UNAVAILABLE" {
		t.Fatalf("known asset without snapshot response=%+v", envelope)
	}
}

func TestM2MGraphQLRuntime_BoundsPreMTLSConnectionsAndReleasesSlots(t *testing.T) {
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{"pv-asset-fixture"},
	}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	stalled := make([]net.Conn, 0, m2mMaxPreTLSConnections-1)
	for range m2mMaxPreTLSConnections - 1 {
		connection, err := net.Dial("tcp", runtime.Addr())
		if err != nil {
			t.Fatal(err)
		}
		stalled = append(stalled, connection)
	}
	t.Cleanup(func() {
		for _, connection := range stalled {
			_ = connection.Close()
		}
	})
	time.Sleep(50 * time.Millisecond)
	valid, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", runtime.Addr(), &tls.Config{
		RootCAs: certs.pool, ServerName: "m2m.gateway.test", MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certs.goodClient},
	})
	if err != nil {
		t.Fatalf("admitted client failed while bounded slots remained: %v", err)
	}
	excess, err := net.Dial("tcp", runtime.Addr())
	if err != nil {
		t.Fatal(err)
	}
	_ = excess.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := excess.Read(make([]byte, 1)); err == nil {
		t.Fatal("connection beyond pre-mTLS capacity was not rejected")
	}
	_ = excess.Close()
	_ = valid.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		config := &tls.Config{RootCAs: certs.pool, ServerName: "m2m.gateway.test", MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certs.goodClient}}
		connection, err := tls.DialWithDialer(&net.Dialer{Timeout: 250 * time.Millisecond}, "tcp", runtime.Addr(), config)
		if err == nil {
			_ = connection.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("released pre-mTLS slot did not become reusable: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type m2mTLSCertificates struct {
	pool                                      *x509.CertPool
	caFile, serverCertFile, serverKeyFile     string
	goodClient, untrustedClient, deniedClient tls.Certificate
}

func newM2MTLSCertificates(t *testing.T) m2mTLSCertificates {
	t.Helper()
	dir := t.TempDir()
	caKey, ca := newM2MCertificateAuthority(t)
	server := newM2MLeafCertificate(t, ca, caKey, "m2m.gateway.test", false)
	good := newM2MLeafCertificate(t, ca, caKey, "principal-good", true)
	denied := newM2MLeafCertificate(t, ca, caKey, "principal-denied", true)
	otherKey, otherCA := newM2MCertificateAuthority(t)
	untrusted := newM2MLeafCertificate(t, otherCA, otherKey, "principal-untrusted", true)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return m2mTLSCertificates{pool: pool, caFile: writeM2MPEM(t, dir, "client-ca.pem", "CERTIFICATE", ca.Raw), serverCertFile: writeM2MPEM(t, dir, "server.pem", "CERTIFICATE", server.Certificate[0]), serverKeyFile: writeM2MPEM(t, dir, "server-key.pem", "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(server.PrivateKey.(*rsa.PrivateKey))), goodClient: good, untrustedClient: untrusted, deniedClient: denied}
}

func newM2MCertificateAuthority(t *testing.T) (*rsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "m2m test CA"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return key, cert
}

func newM2MLeafCertificate(t *testing.T, ca *x509.Certificate, caKey crypto.Signer, name string, client bool) tls.Certificate {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name}, DNSNames: []string{name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment}
	if client {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	} else {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func writeM2MPEM(t *testing.T, dir, name, kind string, der []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func assertM2MTLSDial(t *testing.T, addr string, roots *x509.CertPool, name string, certificate tls.Certificate, want bool) {
	t.Helper()
	config := &tls.Config{RootCAs: roots, ServerName: name, MinVersion: tls.VersionTLS13}
	if len(certificate.Certificate) != 0 {
		config.Certificates = []tls.Certificate{certificate}
	}
	dialer := &net.Dialer{Timeout: time.Second}
	connection, err := tls.DialWithDialer(dialer, "tcp", addr, config)
	// TLS 1.3 allows the client to finish locally before it observes the
	// server's fatal client-certificate alert. Force one application read so
	// this assertion observes the peer's final certificate outcome; an
	// accepted connection only times out on that read.
	if err == nil {
		_ = connection.SetDeadline(time.Now().Add(250 * time.Millisecond))
		_, err = connection.Read(make([]byte, 1))
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			err = nil
		}
	}
	if connection != nil {
		_ = connection.Close()
	}
	if (err == nil) != want {
		t.Fatalf("TLS dial serverName=%q certificate=%t err=%v want success=%t", name, len(certificate.Certificate) != 0, err, want)
	}
}

// The machine GraphQL route serves the host publication of an allowed asset. An
// asset that publishes no storage service has no storage read.
func TestM2MGraphQLServesTheHostPublication(t *testing.T) {
	bindings, _, _, asset := h08OpenPV(t)
	certs := newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
		ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{asset},
	}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, bindings, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	dir := t.TempDir()
	client, err := m2mgraphql.NewClient(m2mgraphql.ClientConfig{
		URL: (&url.URL{Scheme: "https", Host: runtime.Addr(), Path: "/graphql/m2m/v1"}).String(), ServerName: "m2m.gateway.test",
		CAFile:         certs.caFile,
		ClientCertFile: writeM2MPEM(t, dir, "client.pem", "CERTIFICATE", certs.goodClient.Certificate[0]),
		ClientKeyFile:  writeM2MPEM(t, dir, "client-key.pem", "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(certs.goodClient.PrivateKey.(*rsa.PrivateKey))),
		AssetRef:       asset,
	})
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Current(context.Background())
	if err != nil || bytes.Contains(response.Body, []byte(`"errors"`)) || !bytes.Contains(response.Body, []byte("pv.ac.power")) || !bytes.Contains(response.Body, []byte(asset)) {
		t.Fatalf("photovoltaic response=%s err=%v", response.Body, err)
	}
	if response, err := client.StorageCurrent(context.Background()); err == nil && !bytes.Contains(response.Body, []byte("SOURCE_UNAVAILABLE")) {
		t.Fatalf("storage response=%s; want SOURCE_UNAVAILABLE", response.Body)
	}
}

func TestM2MGraphQLFlags_ClientAuthFlagsAreNotDefined(t *testing.T) {
	for _, name := range []string{"m2m-graphql-client-ca", "m2m-graphql-denied-principals"} {
		t.Run(name, func(t *testing.T) {
			cfg := ebusgateway.DefaultConfig()
			want := ebusgateway.DefaultConfig()
			fs := flag.NewFlagSet("m2m-client-auth", flag.ContinueOnError)
			fs.SetOutput(&bytes.Buffer{})
			bindM2MGraphQLFlags(fs, &cfg)
			if fs.Lookup(name) != nil {
				t.Fatalf("flag %q is defined", name)
			}
			var output bytes.Buffer
			previous := log.Writer()
			log.SetOutput(&output)
			defer log.SetOutput(previous)
			err := fs.Parse([]string{"-" + name + "=x"})
			if err == nil || !strings.Contains(err.Error(), "flag provided but not defined: -"+name) {
				t.Fatalf("want undefined-flag error for %q, got %v", name, err)
			}
			if output.Len() != 0 {
				t.Fatalf("want no log output, got %q", output.String())
			}
			if !reflect.DeepEqual(cfg, want) {
				t.Fatal("rejected flag changed configuration")
			}
		})
	}
}
