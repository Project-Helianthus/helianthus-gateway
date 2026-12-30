package portal

import (
	"bytes"
	"cmp"
	"context"
	"embed"
	"encoding/json"
	"expvar"
	"fmt"
	"html/template"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
)

//go:embed static/*
var assets embed.FS

var staticFS = func() fs.FS {
	sub, err := fs.Sub(assets, "static")
	if err != nil {
		panic(err)
	}
	return sub
}()

var indexTemplate = template.Must(template.ParseFS(assets, "static/index.html"))

type assetHashEntry struct {
	SHA256 string `json:"sha256"`
}

type assetManifest struct {
	Assets map[string]assetHashEntry `json:"assets"`
}

var (
	portalRequestCount      = expvar.NewMap("portal_requests_total")
	portalRouteDurationMS   = expvar.NewMap("portal_route_duration_ms_total")
	portalAssetETagByTarget = loadAssetETags()
	portalStreamEventsTotal = expvar.NewMap("portal_stream_events_total")
	portalStreamDropped     = expvar.NewMap("portal_stream_dropped_total")
)

type Options struct {
	Config *ConfigCallbacks

	// PortalCatalogAvailable declares a catalog route mounted by the host outside
	// this handler. A configured URL alone does not establish availability.
	PortalCatalogAvailable bool
	BasePath               string
	// ExternalPrefix is a trusted configured path stripped by the embedding proxy.
	// BasePath remains the internal Portal directory mount. Headers never select
	// either; the IngressPathHeader value only prefixes URLs written in a response.
	ExternalPrefix string
	// SemanticSnapshotAvailable is set by the host only after mounting the
	// accepted shared GraphQL read; a catalog capture provider alone is insufficient.
	SemanticSnapshotAvailable bool
	Contributions             *ContributionOptions
	SharedSemanticView        func(context.Context) (semanticview.View, error)
	GraphQLPath               string
	PortalCatalogPath         string
	SnapshotPath              string
	SubscriptionPath          string
	MCPPath                   string
	GatewayVersion            string
	BuildID                   string
	// ReadInstallation reads the shared graph and the driver namespaces once.
	// Search, stream, snapshots, comparison and the issue report read it.
	ReadInstallation       func(context.Context) (Installation, error)
	GetBusObservability    func() any
	SemanticPVEnabled      bool
	SemanticStorageEnabled bool
	SemanticPV             func(context.Context) (ForwardedResponse, error)
	SemanticStorage        func(context.Context) (ForwardedResponse, error)
	Readiness              func() RuntimeReadiness
}

type RuntimeReadiness struct {
	ProcessReadiness string
	HTTPReadiness    string
	ProxyReadiness   string
	Driver           DriverReadiness
}

// DriverReadiness is the readiness of one hosted driver. Key is the field name
// that the driver declares for it; without a key nothing is written.
type DriverReadiness struct {
	Key            string
	State          string
	DegradedReason string
}

// MarshalJSON writes the driver's state under the driver's own key and its
// degraded reason, when there is one, under the matching reason key.
func (r RuntimeReadiness) MarshalJSON() ([]byte, error) {
	fields := [][2]string{
		{"process_readiness", r.ProcessReadiness},
		{"http_readiness", r.HTTPReadiness},
		{"proxy_readiness", r.ProxyReadiness},
	}
	if r.Driver.Key != "" {
		fields = append(fields, [2]string{r.Driver.Key, r.Driver.State})
		if r.Driver.DegradedReason != "" {
			fields = append(fields, [2]string{strings.TrimSuffix(r.Driver.Key, "_readiness") + "_degraded_reason", r.Driver.DegradedReason})
		}
	}
	out := []byte{'{'}
	for i, field := range fields {
		if i > 0 {
			out = append(out, ',')
		}
		key, err := json.Marshal(field[0])
		if err != nil {
			return nil, err
		}
		value, err := json.Marshal(field[1])
		if err != nil {
			return nil, err
		}
		out = append(append(append(out, key...), ':'), value...)
	}
	return append(out, '}'), nil
}

type ForwardedResponse struct {
	Status      int
	ContentType string
	Body        []byte
}

type handler struct {
	opts      Options
	mountPath string
	// relativeShell keeps the historical "./" shell base for handlers created
	// without a mount or prefix, whose external directory is unknown.
	relativeShell bool
	files         http.Handler
	timeline      *timelineBuffer
	snapshots     *snapshotStore
	sessions      *sessionStore
}

// Installation is one read of the shared graph and the driver namespaces.
type Installation struct {
	Resources []GraphResource `json:"resources"`
	Members   []DriverMember  `json:"members"`
	// NotIncluded names the assets that the graph read does not include.
	NotIncluded []OmittedAsset `json:"not_included,omitempty"`
}

// OmittedAsset is one asset that a graph read leaves out, and why.
type OmittedAsset struct {
	AssetID string `json:"asset_id"`
	Reason  string `json:"reason"`
}

// GraphResource is one current resource of the shared graph and its facts.
type GraphResource struct {
	AssetID    string      `json:"asset_id"`
	ResourceID string      `json:"resource_id"`
	Kind       string      `json:"kind"`
	Facts      []GraphFact `json:"facts,omitempty"`
	// Relations are the current relations that start or end at the resource.
	Relations []GraphRelation `json:"relations,omitempty"`
}

// GraphRelation is one current relation of the graph and the planes it is on.
type GraphRelation struct {
	Definition string   `json:"definition"`
	From       string   `json:"from"`
	To         string   `json:"to"`
	Planes     []string `json:"planes,omitempty"`
}

// GraphFact is one candidate of a fact, with the source that the graph names.
type GraphFact struct {
	FactID string `json:"fact_id"`
	// Candidate tells the candidates of one fact apart and stays the same
	// from one read to the next.
	Candidate    string          `json:"candidate,omitempty"`
	Dimensions   []string        `json:"dimensions,omitempty"`
	Value        json.RawMessage `json:"value,omitempty"`
	Source       string          `json:"source,omitempty"`
	Origin       string          `json:"origin,omitempty"`
	Validity     string          `json:"validity"`
	Availability string          `json:"availability"`
	Freshness    string          `json:"freshness"`
}

// DriverMember is one readable attribute of a driver namespace.
type DriverMember struct {
	Driver   string `json:"driver"`
	Instance string `json:"instance"`
	// Name includes an opaque node prefix for attributes below the instance root.
	Name  string `json:"name"`
	Value any    `json:"value"`
	// Unreadable is the read status of an attribute that could not be read;
	// such a member has no value.
	Unreadable string `json:"unreadable,omitempty"`
}

func (member DriverMember) localName() string {
	return member.Name[strings.LastIndexAny(member.Name, "./")+1:]
}

type SearchResult struct {
	Layer    string `json:"layer"`
	Kind     string `json:"kind"`
	ID       string `json:"id"`
	Title    string `json:"title"`
	Subtitle string `json:"subtitle,omitempty"`
	Address  *int   `json:"address,omitempty"`
}

type StreamEventEnvelope struct {
	At            string         `json:"at"`
	Type          string         `json:"type"`
	Layer         string         `json:"layer"`
	CorrelationID string         `json:"correlation_id"`
	Payload       map[string]any `json:"payload"`
	Provenance    StreamSource   `json:"provenance"`
}

type StreamSource struct {
	Source   string `json:"source"`
	Dropped  int    `json:"dropped"`
	Interval int    `json:"interval_ms"`
}

type ProvenanceRecord struct {
	CorrelationID string   `json:"correlation_id"`
	Layer         string   `json:"layer"`
	At            string   `json:"at"`
	Source        string   `json:"source"`
	Dropped       int      `json:"dropped"`
	IntervalMS    int      `json:"interval_ms"`
	DecodePath    []string `json:"decode_path"`
	PayloadKeys   []string `json:"payload_keys"`
	Confidence    float64  `json:"confidence"`
}

type timelineBuffer struct {
	mu      sync.Mutex
	cap     int
	entries []StreamEventEnvelope
}

type SnapshotEnvelope struct {
	ID         string         `json:"id"`
	Label      string         `json:"label,omitempty"`
	CapturedAt string         `json:"captured_at"`
	Payload    map[string]any `json:"payload"`
}

type SnapshotDiffEntry struct {
	Path   string `json:"path"`
	Change string `json:"change"`
	From   string `json:"from,omitempty"`
	To     string `json:"to,omitempty"`
}

type snapshotStore struct {
	mu           sync.Mutex
	maxSnapshots int
	seq          uint64
	items        []SnapshotEnvelope
}

type InvestigationSession struct {
	ID        string       `json:"id"`
	Name      string       `json:"name"`
	CreatedAt string       `json:"created_at"`
	UpdatedAt string       `json:"updated_at"`
	State     SessionState `json:"state"`
}

type SessionState struct {
	SearchQuery           string `json:"search_query,omitempty"`
	TimelineCorrelation   string `json:"timeline_correlation,omitempty"`
	ProvenanceCorrelation string `json:"provenance_correlation,omitempty"`
	SnapshotFromID        string `json:"snapshot_from_id,omitempty"`
	SnapshotToID          string `json:"snapshot_to_id,omitempty"`
	SelectedLayer         string `json:"selected_layer,omitempty"`
}

type sessionStore struct {
	mu          sync.Mutex
	maxSessions int
	seq         uint64
	items       []InvestigationSession
}

type IssueDraft struct {
	Title    string         `json:"title"`
	Markdown string         `json:"markdown"`
	Evidence map[string]any `json:"evidence"`
}

func NewHandler(opts Options) http.Handler {
	standalone := opts.BasePath == ""
	if opts.Contributions != nil {
		contributions := *opts.Contributions
		opts.Contributions = &contributions
	}
	if opts.GraphQLPath == "" {
		opts.GraphQLPath = "/graphql"
	}
	if opts.BasePath == "" {
		opts.BasePath = "/portal/"
	}
	if opts.PortalCatalogPath == "" {
		opts.PortalCatalogPath = "/graphql/portal/v1"
	}
	if opts.SnapshotPath == "" {
		opts.SnapshotPath = "/snapshot"
	}
	if opts.SubscriptionPath == "" {
		opts.SubscriptionPath = "/graphql/subscriptions"
	}
	if opts.MCPPath == "" {
		opts.MCPPath = "/mcp"
	}
	if err := validatePortalPaths(opts); err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "invalid portal path configuration", http.StatusInternalServerError)
		})
	}
	mountPath := strings.TrimSuffix(opts.BasePath, "/")
	// opts.BasePath keeps the configured external directory for route matching;
	// response URLs are built per request by servedURLs.
	opts.BasePath = opts.ExternalPrefix + opts.BasePath
	if opts.GatewayVersion == "" {
		opts.GatewayVersion = "dev"
	}
	if opts.BuildID == "" {
		opts.BuildID = "unknown"
	}
	if opts.Readiness == nil {
		opts.Readiness = func() RuntimeReadiness {
			return RuntimeReadiness{ProcessReadiness: "READY", HTTPReadiness: "READY", ProxyReadiness: "DISABLED"}
		}
	}
	h := &handler{
		opts:          opts,
		mountPath:     mountPath,
		relativeShell: standalone && opts.ExternalPrefix == "",
		files:         http.FileServer(http.FS(staticFS)),
		timeline:      newTimelineBuffer(1000),
		snapshots:     newSnapshotStore(50),
		sessions:      newSessionStore(100),
	}
	return h
}

func newTimelineBuffer(capacity int) *timelineBuffer {
	if capacity <= 0 {
		capacity = 100
	}
	return &timelineBuffer{
		cap:     capacity,
		entries: make([]StreamEventEnvelope, 0, capacity),
	}
}

func (tb *timelineBuffer) add(event StreamEventEnvelope) {
	if tb == nil {
		return
	}
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if len(tb.entries) >= tb.cap {
		copy(tb.entries, tb.entries[1:])
		tb.entries[len(tb.entries)-1] = cloneStreamEvent(event)
		return
	}
	tb.entries = append(tb.entries, cloneStreamEvent(event))
}

func (tb *timelineBuffer) query(limit int, layer, correlationID string, since time.Time) []StreamEventEnvelope {
	if tb == nil {
		return []StreamEventEnvelope{}
	}
	tb.mu.Lock()
	defer tb.mu.Unlock()

	items := make([]StreamEventEnvelope, 0, limit)
	wantsLayer := strings.TrimSpace(strings.ToLower(layer)) != ""
	wantsCorrelation := strings.TrimSpace(strings.ToLower(correlationID)) != ""
	sinceActive := !since.IsZero()

	for i := len(tb.entries) - 1; i >= 0; i-- {
		item := tb.entries[i]
		if wantsLayer && !strings.EqualFold(item.Layer, layer) {
			continue
		}
		if wantsCorrelation && !strings.Contains(strings.ToLower(item.CorrelationID), strings.ToLower(correlationID)) {
			continue
		}
		if sinceActive {
			at, err := time.Parse(time.RFC3339Nano, item.At)
			if err != nil {
				at, err = time.Parse(time.RFC3339, item.At)
			}
			if err == nil && at.Before(since) {
				continue
			}
		}
		items = append(items, cloneStreamEvent(item))
		if limit > 0 && len(items) >= limit {
			break
		}
	}

	return items
}

func cloneStreamEvent(event StreamEventEnvelope) StreamEventEnvelope {
	cloned := event
	if event.Payload == nil {
		return cloned
	}
	clonedPayload := make(map[string]any, len(event.Payload))
	for key, value := range event.Payload {
		clonedPayload[key] = value
	}
	cloned.Payload = clonedPayload
	return cloned
}

func newSnapshotStore(maxSnapshots int) *snapshotStore {
	if maxSnapshots <= 0 {
		maxSnapshots = 50
	}
	return &snapshotStore{
		maxSnapshots: maxSnapshots,
		items:        make([]SnapshotEnvelope, 0, maxSnapshots),
	}
}

func (ss *snapshotStore) capture(label string, payload map[string]any) SnapshotEnvelope {
	if ss == nil {
		return SnapshotEnvelope{}
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	ss.seq++
	snapshot := SnapshotEnvelope{
		ID:         fmt.Sprintf("snap-%d", ss.seq),
		Label:      strings.TrimSpace(label),
		CapturedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Payload:    cloneMap(payload),
	}
	if len(ss.items) >= ss.maxSnapshots {
		copy(ss.items, ss.items[1:])
		ss.items[len(ss.items)-1] = snapshot
	} else {
		ss.items = append(ss.items, snapshot)
	}
	return snapshot
}

func (ss *snapshotStore) list(limit int) []SnapshotEnvelope {
	if ss == nil {
		return []SnapshotEnvelope{}
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()

	items := make([]SnapshotEnvelope, 0, limit)
	for i := len(ss.items) - 1; i >= 0; i-- {
		items = append(items, SnapshotEnvelope{
			ID:         ss.items[i].ID,
			Label:      ss.items[i].Label,
			CapturedAt: ss.items[i].CapturedAt,
			Payload:    cloneMap(ss.items[i].Payload),
		})
		if limit > 0 && len(items) >= limit {
			break
		}
	}
	return items
}

func (ss *snapshotStore) setMaxSnapshots(maxSnapshots int) int {
	if ss == nil {
		return 0
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if maxSnapshots < 1 {
		maxSnapshots = 1
	}
	if maxSnapshots > 500 {
		maxSnapshots = 500
	}
	ss.maxSnapshots = maxSnapshots
	for len(ss.items) > ss.maxSnapshots {
		ss.items = ss.items[1:]
	}
	return ss.maxSnapshots
}

func (ss *snapshotStore) config() (maxSnapshots int, count int) {
	if ss == nil {
		return 0, 0
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return ss.maxSnapshots, len(ss.items)
}

func (ss *snapshotStore) getByID(id string) (SnapshotEnvelope, bool) {
	if ss == nil {
		return SnapshotEnvelope{}, false
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	for i := len(ss.items) - 1; i >= 0; i-- {
		if ss.items[i].ID == id {
			return SnapshotEnvelope{
				ID:         ss.items[i].ID,
				Label:      ss.items[i].Label,
				CapturedAt: ss.items[i].CapturedAt,
				Payload:    cloneMap(ss.items[i].Payload),
			}, true
		}
	}
	return SnapshotEnvelope{}, false
}

func (ss *snapshotStore) latestTwo() (SnapshotEnvelope, SnapshotEnvelope, bool) {
	if ss == nil {
		return SnapshotEnvelope{}, SnapshotEnvelope{}, false
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if len(ss.items) < 2 {
		return SnapshotEnvelope{}, SnapshotEnvelope{}, false
	}
	from := ss.items[len(ss.items)-2]
	to := ss.items[len(ss.items)-1]
	return SnapshotEnvelope{
		ID:         from.ID,
		Label:      from.Label,
		CapturedAt: from.CapturedAt,
		Payload:    cloneMap(from.Payload),
	}, SnapshotEnvelope{
		ID:         to.ID,
		Label:      to.Label,
		CapturedAt: to.CapturedAt,
		Payload:    cloneMap(to.Payload),
	}, true
}

func cloneMap(payload map[string]any) map[string]any {
	if payload == nil {
		return nil
	}
	cloned := make(map[string]any, len(payload))
	for key, value := range payload {
		cloned[key] = value
	}
	return cloned
}

func newSessionStore(maxSessions int) *sessionStore {
	if maxSessions <= 0 {
		maxSessions = 100
	}
	return &sessionStore{
		maxSessions: maxSessions,
		items:       make([]InvestigationSession, 0, maxSessions),
	}
}

func (ss *sessionStore) save(name string, state SessionState) InvestigationSession {
	if ss == nil {
		return InvestigationSession{}
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()

	now := time.Now().UTC().Format(time.RFC3339Nano)
	trimmedName := strings.TrimSpace(name)
	if trimmedName == "" {
		trimmedName = "investigation-session"
	}

	ss.seq++
	session := InvestigationSession{
		ID:        fmt.Sprintf("sess-%d", ss.seq),
		Name:      trimmedName,
		CreatedAt: now,
		UpdatedAt: now,
		State: SessionState{
			SearchQuery:           strings.TrimSpace(state.SearchQuery),
			TimelineCorrelation:   strings.TrimSpace(state.TimelineCorrelation),
			ProvenanceCorrelation: strings.TrimSpace(state.ProvenanceCorrelation),
			SnapshotFromID:        strings.TrimSpace(state.SnapshotFromID),
			SnapshotToID:          strings.TrimSpace(state.SnapshotToID),
			SelectedLayer:         strings.TrimSpace(state.SelectedLayer),
		},
	}

	if len(ss.items) >= ss.maxSessions {
		copy(ss.items, ss.items[1:])
		ss.items[len(ss.items)-1] = session
	} else {
		ss.items = append(ss.items, session)
	}
	return session
}

func (ss *sessionStore) list(limit int) []InvestigationSession {
	if ss == nil {
		return []InvestigationSession{}
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()

	out := make([]InvestigationSession, 0, limit)
	for i := len(ss.items) - 1; i >= 0; i-- {
		item := ss.items[i]
		out = append(out, item)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

func (ss *sessionStore) get(id string) (InvestigationSession, bool) {
	if ss == nil {
		return InvestigationSession{}, false
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	for i := len(ss.items) - 1; i >= 0; i-- {
		if ss.items[i].ID == id {
			return ss.items[i], true
		}
	}
	return InvestigationSession{}, false
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r == nil {
		http.Error(w, "request missing", http.StatusBadRequest)
		return
	}
	if r.URL == nil {
		http.Error(w, "request url missing", http.StatusBadRequest)
		return
	}
	if !validPortalRequestPath(r.URL) {
		http.Error(w, "invalid portal request path", http.StatusBadRequest)
		return
	}
	if r.URL.Path == h.opts.PortalCatalogPath || r.URL.Path == h.externalEndpoint(h.opts.PortalCatalogPath) {
		h.serveContributionCatalog(w, r)
		return
	}
	// Accept direct mounts as well as the existing host StripPrefix adapter.
	for _, base := range []string{strings.TrimSuffix(h.opts.BasePath, "/"), h.mountPath} {
		if base == "" {
			continue
		}
		if r.URL.Path == base {
			urls, ok := h.responseURLs(w, r)
			if !ok {
				return
			}
			target := urls.base
			if r.URL.RawQuery != "" {
				target += "?" + r.URL.RawQuery
			}
			w.Header().Set("Location", target)
			w.WriteHeader(http.StatusMovedPermanently)
			return
		}
		if strings.HasPrefix(r.URL.Path, base+"/") {
			r = r.Clone(r.Context())
			r.URL.Path = strings.TrimPrefix(r.URL.Path, base)
			r.URL.RawPath = ""
			break
		}
	}
	path := r.URL.Path
	if path == "" {
		path = "/"
	}
	route := classifyRoute(path)
	startedAt := time.Now()
	recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	defer func() {
		duration := time.Since(startedAt).Milliseconds()
		portalRequestCount.Add(fmt.Sprintf("%s|%s|%d", r.Method, route, recorder.status), 1)
		portalRouteDurationMS.Add(route, duration)
		log.Printf("portal request method=%s path=%q route=%s status=%d duration_ms=%d", r.Method, path, route, recorder.status, duration)
	}()

	if strings.HasPrefix(path, "/api/v1/") {
		h.handleAPI(recorder, r, strings.TrimPrefix(path, "/api/v1/"))
		return
	}
	if path == "/" || path == "/index.html" {
		urls, ok := h.responseURLs(recorder, r)
		if !ok {
			return
		}
		shellBase := urls.base
		if h.relativeShell {
			// Preserve direct and StripPrefix mounting for callers without an explicit mount.
			shellBase = "./"
		}
		recorder.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = indexTemplate.Execute(recorder, map[string]any{
			"GraphQLPath": urls.endpoint(h.opts.GraphQLPath),
			"BasePath":    shellBase,
		})
		return
	}
	if strings.HasPrefix(path, "/assets/") {
		info, err := fs.Stat(staticFS, strings.TrimPrefix(path, "/"))
		if err != nil || info.IsDir() {
			http.NotFound(recorder, r)
			return
		}
		recorder.Header().Set("Cache-Control", "no-cache")
		if applyAssetETag(recorder, r, path) {
			return
		}
		h.files.ServeHTTP(recorder, r)
		return
	}
	http.NotFound(recorder, r)
}

func (h *handler) handleAPI(w http.ResponseWriter, r *http.Request, path string) {
	w.Header().Set("Cache-Control", "no-store")

	// These routes are checked before the GET-only guard.
	trimmed := strings.Trim(path, "/")
	if trimmed == "config" {
		h.handleConfig(w, r)
		return
	}
	if trimmed == "semantic/pv/current" {
		h.handleSemanticPV(w, r)
		return
	}
	if trimmed == "semantic/storage/current" {
		h.handleSemanticStorage(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	switch strings.Trim(path, "/") {
	case "health":
		writeJSON(w, http.StatusOK, map[string]any{
			"status":          "ok",
			"gateway_version": h.opts.GatewayVersion,
			"build_id":        h.opts.BuildID,
			"time_utc":        time.Now().UTC().Format(time.RFC3339),
			"readiness":       h.opts.Readiness(),
		})
	case "bootstrap":
		urls, ok := h.responseURLs(w, r)
		if !ok {
			return
		}
		base := urls.base
		streamEnabled := h.opts.ReadInstallation != nil
		writeJSON(w, http.StatusOK, map[string]any{
			"portal_read": h.portalRead(base),
			"capabilities": map[string]bool{
				"registry":          streamEnabled,
				"semantic":          streamEnabled,
				"bus_observability": h.opts.GetBusObservability != nil,
				"projection":        streamEnabled,
				"search":            streamEnabled,
				"stream":            streamEnabled,
				"timeline":          streamEnabled,
				"provenance":        streamEnabled,
				"snapshots":         streamEnabled,
				"snapshot_diff":     streamEnabled,
				"snapshot_view":     streamEnabled,
				"sessions":          true,
				"issue_builder":     true,
				"migration":         false,
				"semantic_pv":       h.opts.SemanticPVEnabled && h.opts.SemanticPV != nil,
				"semantic_storage":  h.opts.SemanticStorageEnabled && h.opts.SemanticStorage != nil,
			},
			"endpoints": map[string]string{
				"graphql":                  urls.endpoint(h.opts.GraphQLPath),
				"portal_catalog":           urls.endpoint(h.opts.PortalCatalogPath),
				"snapshot":                 urls.endpoint(h.opts.SnapshotPath),
				"subscriptions":            urls.endpoint(h.opts.SubscriptionPath),
				"mcp":                      urls.endpoint(h.opts.MCPPath),
				"bus_observability":        base + "api/v1/bus/observability",
				"search":                   base + "api/v1/search",
				"stream":                   base + "api/v1/stream",
				"timeline":                 base + "api/v1/timeline/events",
				"provenance":               base + "api/v1/provenance/events",
				"snapshots":                base + "api/v1/snapshots",
				"capture":                  base + "api/v1/snapshots/capture",
				"retention":                base + "api/v1/snapshots/retention",
				"snapshot_diff":            base + "api/v1/snapshots/diff",
				"snapshot_view":            base + "api/v1/snapshots/view",
				"semantic_storage_current": base + "api/v1/semantic/storage/current",
				"sessions":                 base + "api/v1/sessions",
				"session_save":             base + "api/v1/sessions/save",
				"session_load":             base + "api/v1/sessions/load",
				"issue_draft":              base + "api/v1/issues/draft",
				"issue_export":             base + "api/v1/issues/export",
				"semantic_pv_current":      base + "api/v1/semantic/pv/current",
			},
			"limits": map[string]any{
				"max_events_per_second": 200,
				"snapshot_retention":    "disabled_in_m0",
			},
			"ui_version": "m0",
		})
	case "bus/observability":
		h.handleBusObservability(w)
	case "search":
		h.handleSearch(w, r)
	case "stream":
		h.handleStream(w, r)
	case "timeline/events":
		h.handleTimelineEvents(w, r)
	case "provenance/events":
		h.handleProvenanceEvents(w, r)
	case "snapshots":
		h.handleSnapshotsList(w, r)
	case "snapshots/capture":
		h.handleSnapshotsCapture(w, r)
	case "snapshots/retention":
		h.handleSnapshotsRetention(w, r)
	case "snapshots/view":
		h.handleSnapshotView(w, r)
	case "snapshots/diff":
		h.handleSnapshotsDiff(w, r)
	case "sessions":
		h.handleSessionsList(w, r)
	case "sessions/save":
		h.handleSessionsSave(w, r)
	case "sessions/load":
		h.handleSessionsLoad(w, r)
	case "issues/draft":
		h.handleIssueDraft(w, r)
	case "issues/export":
		h.handleIssueExport(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *handler) handleSemanticPV(w http.ResponseWriter, r *http.Request) {
	if !h.opts.SemanticPVEnabled || h.opts.SemanticPV == nil {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.RawQuery != "" {
		http.NotFound(w, r)
		return
	}
	response, err := h.opts.SemanticPV(r.Context())
	if err != nil {
		http.Error(w, "semantic PV unavailable", http.StatusBadGateway)
		return
	}
	if response.ContentType != "" {
		w.Header().Set("Content-Type", response.ContentType)
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(response.Status)
	_, _ = w.Write(response.Body)
}

func (h *handler) handleSemanticStorage(w http.ResponseWriter, r *http.Request) {
	if !h.opts.SemanticStorageEnabled || h.opts.SemanticStorage == nil {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.RawQuery != "" {
		http.NotFound(w, r)
		return
	}
	response, err := h.opts.SemanticStorage(r.Context())
	if err != nil {
		http.Error(w, "semantic storage unavailable", http.StatusBadGateway)
		return
	}
	if response.ContentType != "" {
		w.Header().Set("Content-Type", response.ContentType)
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(response.Status)
	_, _ = w.Write(response.Body)
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (rec *statusRecorder) WriteHeader(code int) {
	rec.status = code
	rec.ResponseWriter.WriteHeader(code)
}

func (rec *statusRecorder) Write(payload []byte) (int, error) {
	if rec.status == 0 {
		rec.status = http.StatusOK
	}
	return rec.ResponseWriter.Write(payload)
}

func (rec *statusRecorder) Flush() {
	if flusher, ok := rec.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func classifyRoute(path string) string {
	switch {
	case strings.HasPrefix(path, "/api/v1/health"):
		return "api.health"
	case strings.HasPrefix(path, "/api/v1/bootstrap"):
		return "api.bootstrap"
	case strings.HasPrefix(path, "/api/v1/semantic/pv/current"):
		return "api.semantic.pv.current"
	case strings.HasPrefix(path, "/api/v1/bus/observability"):
		return "api.bus.observability"
	case strings.HasPrefix(path, "/api/v1/search"):
		return "api.search"
	case strings.HasPrefix(path, "/api/v1/stream"):
		return "api.stream"
	case strings.HasPrefix(path, "/api/v1/timeline/events"):
		return "api.timeline.events"
	case strings.HasPrefix(path, "/api/v1/provenance/events"):
		return "api.provenance.events"
	case strings.HasPrefix(path, "/api/v1/snapshots/capture"):
		return "api.snapshots.capture"
	case strings.HasPrefix(path, "/api/v1/snapshots/retention"):
		return "api.snapshots.retention"
	case strings.HasPrefix(path, "/api/v1/snapshots/view"):
		return "api.snapshots.view"
	case strings.HasPrefix(path, "/api/v1/snapshots/diff"):
		return "api.snapshots.diff"
	case strings.HasPrefix(path, "/api/v1/snapshots"):
		return "api.snapshots.list"
	case strings.HasPrefix(path, "/api/v1/sessions/save"):
		return "api.sessions.save"
	case strings.HasPrefix(path, "/api/v1/sessions/load"):
		return "api.sessions.load"
	case strings.HasPrefix(path, "/api/v1/sessions"):
		return "api.sessions.list"
	case strings.HasPrefix(path, "/api/v1/issues/draft"):
		return "api.issues.draft"
	case strings.HasPrefix(path, "/api/v1/issues/export"):
		return "api.issues.export"
	case strings.HasPrefix(path, "/assets/"):
		return "assets"
	case path == "/" || strings.EqualFold(path, "/index.html"):
		return "index"
	default:
		return "static"
	}
}

func loadAssetETags() map[string]string {
	raw, err := assets.ReadFile("static/assets/manifest.json")
	if err != nil {
		return nil
	}
	var manifest assetManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil
	}
	etags := make(map[string]string, len(manifest.Assets))
	for name, entry := range manifest.Assets {
		hash := strings.TrimSpace(entry.SHA256)
		if hash == "" {
			continue
		}
		etags[name] = fmt.Sprintf("\"sha256-%s\"", hash)
	}
	return etags
}

func applyAssetETag(w http.ResponseWriter, r *http.Request, assetPath string) bool {
	if len(portalAssetETagByTarget) == 0 || r == nil {
		return false
	}
	name := path.Base(assetPath)
	etag, ok := portalAssetETagByTarget[name]
	if !ok {
		return false
	}
	w.Header().Set("ETag", etag)
	if strings.TrimSpace(r.Header.Get("If-None-Match")) == etag {
		w.WriteHeader(http.StatusNotModified)
		return true
	}
	return false
}

func parseQueryLimit(raw string, fallback int) int {
	if strings.TrimSpace(raw) == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	switch {
	case value <= 0:
		return 0
	case value > 1000:
		return 1000
	default:
		return value
	}
}

func (h *handler) handleBusObservability(w http.ResponseWriter) {
	if h.opts.GetBusObservability == nil {
		http.Error(w, "bus observability unavailable", http.StatusServiceUnavailable)
		return
	}
	payload := h.opts.GetBusObservability()
	if payload == nil {
		http.Error(w, "bus observability unavailable", http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func (h *handler) handleSearch(w http.ResponseWriter, r *http.Request) {
	needle := strings.TrimSpace(strings.ToLower(r.URL.Query().Get("q")))
	limit := parseQueryLimit(r.URL.Query().Get("limit"), 25)
	results := []SearchResult{}
	if needle != "" && h.opts.ReadInstallation != nil {
		installation, err := h.readInstallation(r.Context())
		if err != nil {
			http.Error(w, "search unavailable", http.StatusServiceUnavailable)
			return
		}
		results = searchInstallation(installation, needle, limit)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"query": needle,
		"count": len(results),
		"items": results,
	})
}

func (h *handler) handleTimelineEvents(w http.ResponseWriter, r *http.Request) {
	if h.timeline == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"count": 0,
			"items": []StreamEventEnvelope{},
		})
		return
	}

	limit := parseQueryLimit(r.URL.Query().Get("limit"), 100)
	layer := strings.TrimSpace(r.URL.Query().Get("layer"))
	correlationID := strings.TrimSpace(r.URL.Query().Get("correlation_id"))
	sinceRaw := strings.TrimSpace(r.URL.Query().Get("since"))
	var since time.Time
	if sinceRaw != "" {
		parsed, err := time.Parse(time.RFC3339, sinceRaw)
		if err != nil {
			parsed, err = time.Parse(time.RFC3339Nano, sinceRaw)
		}
		if err != nil {
			http.Error(w, "invalid since timestamp", http.StatusBadRequest)
			return
		}
		since = parsed
	}

	items := h.timeline.query(limit, layer, correlationID, since)
	writeJSON(w, http.StatusOK, map[string]any{
		"count": len(items),
		"items": items,
	})
}

func (h *handler) handleProvenanceEvents(w http.ResponseWriter, r *http.Request) {
	if h.timeline == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"count": 0,
			"items": []ProvenanceRecord{},
		})
		return
	}
	limit := parseQueryLimit(r.URL.Query().Get("limit"), 50)
	layer := strings.TrimSpace(r.URL.Query().Get("layer"))
	correlationID := strings.TrimSpace(r.URL.Query().Get("correlation_id"))
	items := h.timeline.query(limit, layer, correlationID, time.Time{})

	records := make([]ProvenanceRecord, 0, len(items))
	for _, item := range items {
		records = append(records, toProvenanceRecord(item))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"count": len(records),
		"items": records,
	})
}

func (h *handler) handleSnapshotsList(w http.ResponseWriter, r *http.Request) {
	if h.snapshots == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"count": 0,
			"items": []SnapshotEnvelope{},
		})
		return
	}
	limit := parseQueryLimit(r.URL.Query().Get("limit"), 20)
	items := h.snapshots.list(limit)
	maxSnapshots, count := h.snapshots.config()
	writeJSON(w, http.StatusOK, map[string]any{
		"count":         len(items),
		"stored_count":  count,
		"max_snapshots": maxSnapshots,
		"items":         items,
	})
}

func (h *handler) handleSnapshotView(w http.ResponseWriter, r *http.Request) {
	if h.snapshots == nil {
		http.Error(w, "snapshot store unavailable", http.StatusServiceUnavailable)
		return
	}
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if id == "" {
		http.Error(w, "missing id parameter", http.StatusBadRequest)
		return
	}
	snapshot, ok := h.snapshots.getByID(id)
	if !ok {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, http.StatusOK, snapshot)
}

func (h *handler) handleSnapshotsCapture(w http.ResponseWriter, r *http.Request) {
	if h.snapshots == nil {
		http.Error(w, "snapshot store unavailable", http.StatusServiceUnavailable)
		return
	}
	if h.opts.ReadInstallation == nil {
		http.Error(w, "snapshot capture unavailable", http.StatusServiceUnavailable)
		return
	}
	installation, err := h.readInstallation(r.Context())
	if err != nil {
		http.Error(w, "snapshot capture unavailable", http.StatusServiceUnavailable)
		return
	}
	label := strings.TrimSpace(r.URL.Query().Get("label"))
	snapshot := h.snapshots.capture(label, h.buildSnapshotPayload(installation))
	maxSnapshots, count := h.snapshots.config()
	writeJSON(w, http.StatusOK, map[string]any{
		"snapshot":      snapshot,
		"stored_count":  count,
		"max_snapshots": maxSnapshots,
	})
}

func (h *handler) handleSnapshotsRetention(w http.ResponseWriter, r *http.Request) {
	if h.snapshots == nil {
		http.Error(w, "snapshot store unavailable", http.StatusServiceUnavailable)
		return
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("max_snapshots")); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil {
			http.Error(w, "invalid max_snapshots", http.StatusBadRequest)
			return
		}
		h.snapshots.setMaxSnapshots(value)
	}
	maxSnapshots, count := h.snapshots.config()
	writeJSON(w, http.StatusOK, map[string]any{
		"max_snapshots": maxSnapshots,
		"stored_count":  count,
	})
}

func (h *handler) handleSnapshotsDiff(w http.ResponseWriter, r *http.Request) {
	if h.snapshots == nil {
		http.Error(w, "snapshot store unavailable", http.StatusServiceUnavailable)
		return
	}
	fromID := strings.TrimSpace(r.URL.Query().Get("from_id"))
	toID := strings.TrimSpace(r.URL.Query().Get("to_id"))

	var (
		from SnapshotEnvelope
		to   SnapshotEnvelope
		ok   bool
	)
	switch {
	case fromID == "" && toID == "":
		from, to, ok = h.snapshots.latestTwo()
		if !ok {
			http.Error(w, "need at least two snapshots", http.StatusNotFound)
			return
		}
	case fromID == "" || toID == "":
		http.Error(w, "both from_id and to_id are required", http.StatusBadRequest)
		return
	default:
		from, ok = h.snapshots.getByID(fromID)
		if !ok {
			http.Error(w, "from snapshot not found", http.StatusNotFound)
			return
		}
		to, ok = h.snapshots.getByID(toID)
		if !ok {
			http.Error(w, "to snapshot not found", http.StatusNotFound)
			return
		}
	}

	limit := parseQueryLimit(r.URL.Query().Get("limit"), 200)
	diffEntries := buildSnapshotDiffEntries(from.Payload, to.Payload)
	totalChanges := len(diffEntries)
	if limit > 0 && len(diffEntries) > limit {
		diffEntries = diffEntries[:limit]
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"from_snapshot": map[string]any{
			"id":          from.ID,
			"label":       from.Label,
			"captured_at": from.CapturedAt,
		},
		"to_snapshot": map[string]any{
			"id":          to.ID,
			"label":       to.Label,
			"captured_at": to.CapturedAt,
		},
		"change_count": totalChanges,
		"count":        len(diffEntries),
		"items":        diffEntries,
	})
}

func (h *handler) handleSessionsList(w http.ResponseWriter, r *http.Request) {
	if h.sessions == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"count": 0,
			"items": []InvestigationSession{},
		})
		return
	}
	limit := parseQueryLimit(r.URL.Query().Get("limit"), 30)
	items := h.sessions.list(limit)
	writeJSON(w, http.StatusOK, map[string]any{
		"count": len(items),
		"items": items,
	})
}

func (h *handler) handleSessionsSave(w http.ResponseWriter, r *http.Request) {
	if h.sessions == nil {
		http.Error(w, "session store unavailable", http.StatusServiceUnavailable)
		return
	}
	state := SessionState{
		SearchQuery:           r.URL.Query().Get("search_query"),
		TimelineCorrelation:   r.URL.Query().Get("timeline_correlation"),
		ProvenanceCorrelation: r.URL.Query().Get("provenance_correlation"),
		SnapshotFromID:        r.URL.Query().Get("snapshot_from_id"),
		SnapshotToID:          r.URL.Query().Get("snapshot_to_id"),
		SelectedLayer:         r.URL.Query().Get("selected_layer"),
	}
	saved := h.sessions.save(r.URL.Query().Get("name"), state)
	writeJSON(w, http.StatusOK, map[string]any{
		"session": saved,
	})
}

func (h *handler) handleSessionsLoad(w http.ResponseWriter, r *http.Request) {
	if h.sessions == nil {
		http.Error(w, "session store unavailable", http.StatusServiceUnavailable)
		return
	}
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if id == "" {
		http.Error(w, "missing id", http.StatusBadRequest)
		return
	}
	session, ok := h.sessions.get(id)
	if !ok {
		http.Error(w, "session not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"session": session,
	})
}

func (h *handler) handleIssueDraft(w http.ResponseWriter, r *http.Request) {
	draft := h.buildIssueDraft(r)
	writeJSON(w, http.StatusOK, draft)
}

func (h *handler) handleIssueExport(w http.ResponseWriter, r *http.Request) {
	draft := h.buildIssueDraft(r)
	bundle := map[string]any{
		"format_version": "helianthus-issue-bundle/v1",
		"generated_at":   time.Now().UTC().Format(time.RFC3339Nano),
		"title":          draft.Title,
		"markdown":       draft.Markdown,
		"evidence":       draft.Evidence,
		"filename_hint":  sanitizeFilename(draft.Title) + ".json",
	}
	writeJSON(w, http.StatusOK, bundle)
}

func (h *handler) buildIssueDraft(r *http.Request) IssueDraft {
	query := r.URL.Query()
	title := strings.TrimSpace(query.Get("title"))
	if title == "" {
		title = "Vaillant semantic mapping candidate"
	}
	observation := defaultText(query.Get("observation"), "Observed behavior requiring semantic mapping.")
	repro := defaultText(query.Get("reproduction_steps"), "1) Open portal 2) Capture evidence 3) Compare expected vs actual behavior")
	hypothesis := defaultText(query.Get("hypothesis"), "Potential register/method meaning inferred from correlated evidence.")
	impact := defaultText(query.Get("impact"), "Incorrect/unknown mapping blocks reliable gateway semantic extension.")
	proposal := defaultText(query.Get("proposal"), "Implement semantic mapping in gateway provider and expose through GraphQL contract.")
	ac := defaultText(query.Get("acceptance_criteria"), "1) Deterministic mapping 2) Contract fields populated 3) Tests and docs updated")
	controller := defaultText(query.Get("controller"), "unknown-controller")
	device := defaultText(query.Get("device"), "unknown-device")

	evidence := h.collectIssueEvidence(r.Context())
	prettyEvidence, _ := json.MarshalIndent(evidence, "", "  ")
	markdown := strings.Join([]string{
		"# " + title,
		"",
		"## 1) Context",
		fmt.Sprintf("- gateway_version: `%s`", h.opts.GatewayVersion),
		fmt.Sprintf("- build_id: `%s`", h.opts.BuildID),
		fmt.Sprintf("- controller: `%s`", controller),
		fmt.Sprintf("- device: `%s`", device),
		"",
		"## 2) Observation & Goal",
		observation,
		"",
		"## 3) Reproduction Steps",
		repro,
		"",
		"## 4) Evidence",
		"- snapshots: included in JSON bundle",
		"- timeline/provenance: included in JSON bundle",
		"```json",
		string(prettyEvidence),
		"```",
		"",
		"## 5) Semantic Hypothesis",
		hypothesis,
		"",
		"## 6) Impact",
		impact,
		"",
		"## 7) Proposed Implementation",
		proposal,
		"",
		"## 8) Acceptance Criteria",
		ac,
		"",
	}, "\n")

	return IssueDraft{
		Title:    title,
		Markdown: markdown,
		Evidence: evidence,
	}
}

func (h *handler) collectIssueEvidence(ctx context.Context) map[string]any {
	evidence := map[string]any{
		"captured_at": time.Now().UTC().Format(time.RFC3339Nano),
	}
	if h.snapshots != nil {
		evidence["snapshots"] = h.snapshots.list(3)
	}
	if h.timeline != nil {
		events := h.timeline.query(20, "", "", time.Time{})
		evidence["timeline"] = events
		provenance := make([]ProvenanceRecord, 0, len(events))
		for _, event := range events {
			provenance = append(provenance, toProvenanceRecord(event))
		}
		evidence["provenance"] = provenance
	}
	if h.opts.ReadInstallation != nil {
		if installation, err := h.readInstallation(ctx); err != nil {
			evidence["installation_status"] = "unavailable"
		} else {
			evidence["registry_devices"] = installationDevices(installation)
			evidence["driver_members"] = installationDocuments(installation)
		}
	}
	return evidence
}

func defaultText(value, fallback string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return fallback
	}
	return trimmed
}

func sanitizeFilename(value string) string {
	trimmed := strings.TrimSpace(strings.ToLower(value))
	if trimmed == "" {
		return "issue-draft"
	}
	var builder strings.Builder
	for _, ch := range trimmed {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			builder.WriteRune(ch)
			continue
		}
		if ch == '-' || ch == '_' || ch == ' ' {
			builder.WriteByte('-')
		}
	}
	out := strings.Trim(builder.String(), "-")
	if out == "" {
		return "issue-draft"
	}
	return out
}

func buildSnapshotDiffEntries(fromPayload map[string]any, toPayload map[string]any) []SnapshotDiffEntry {
	from, to := normalizePayload(fromPayload), normalizePayload(toPayload)
	fromUnread, toUnread := takeUnreadMembers(from), takeUnreadMembers(to)
	withoutUnknownEntries(from, to)
	fromFlat := flattenSnapshotPayload(from)
	toFlat := flattenSnapshotPayload(to)
	withoutUnreadMembers(fromFlat, fromUnread, toUnread)
	withoutUnreadMembers(toFlat, toUnread, fromUnread)

	pathsMap := make(map[string]struct{}, len(fromFlat)+len(toFlat))
	for path := range fromFlat {
		pathsMap[path] = struct{}{}
	}
	for path := range toFlat {
		pathsMap[path] = struct{}{}
	}
	paths := make([]string, 0, len(pathsMap))
	for path := range pathsMap {
		paths = append(paths, path)
	}
	slices.Sort(paths)

	entries := make([]SnapshotDiffEntry, 0, len(paths))
	for _, path := range paths {
		fromValue, fromOK := fromFlat[path]
		toValue, toOK := toFlat[path]
		switch {
		case !fromOK && toOK:
			entries = append(entries, SnapshotDiffEntry{
				Path:   path,
				Change: "added",
				To:     toValue,
			})
		case fromOK && !toOK:
			entries = append(entries, SnapshotDiffEntry{
				Path:   path,
				Change: "removed",
				From:   fromValue,
			})
		case fromOK && toOK && fromValue != toValue:
			entries = append(entries, SnapshotDiffEntry{
				Path:   path,
				Change: "changed",
				From:   fromValue,
				To:     toValue,
			})
		}
	}
	return entries
}

// withoutUnknownEntries drops from two normalized snapshots the entries that
// either of them cannot know: the graph entries of an asset that it does not
// include, and the devices and projections of a driver instance whose device list
// it could not read. Such entries have neither left nor appeared.
func withoutUnknownEntries(snapshots ...map[string]any) {
	omitted, unlisted := map[string]bool{}, map[string]bool{}
	for _, snapshot := range snapshots {
		semantic, _ := snapshot["semantic"].(map[string]any)
		assets, _ := semantic["not_included"].(map[string]any)
		for asset := range assets {
			omitted[asset] = true
		}
		// The members hold a device list only when it could not be read.
		members, _ := semantic["members"].(map[string]any)
		for instance, item := range members {
			documents, _ := item.(map[string]any)
			if _, failed := documents[deviceListMember]; failed {
				unlisted[instance] = true
			}
		}
	}
	if len(omitted) == 0 && len(unlisted) == 0 {
		return
	}
	// A driver device is not a graph entry, whatever its members are named.
	unknown := func(item any) bool {
		entry, _ := item.(map[string]any)
		if driver, listed := entry["driver"]; listed {
			return unlisted[fmt.Sprintf("%v/%v", driver, entry["instance"])]
		}
		asset, _ := entry["asset_id"].(string)
		return omitted[asset]
	}
	for _, snapshot := range snapshots {
		semantic, _ := snapshot["semantic"].(map[string]any)
		resources, _ := semantic["resources"].(map[string]any)
		maps.DeleteFunc(resources, func(_ string, item any) bool { return unknown(item) })
		for _, name := range []string{"registry", "projection"} {
			section, _ := snapshot[name].(map[string]any)
			if items, ok := section["items"].([]any); ok {
				items = slices.DeleteFunc(items, unknown)
				section["items"], section["count"] = items, len(items)
			}
		}
	}
}

// unreadMembersKey is where the semantic section of a snapshot names the paths
// of the members that could not be read. It is not compared itself.
const unreadMembersKey = "unread"

// takeUnreadMembers removes that list from a normalized snapshot and returns it.
func takeUnreadMembers(snapshot map[string]any) map[string]bool {
	semantic, _ := snapshot["semantic"].(map[string]any)
	listed, _ := semantic[unreadMembersKey].([]any)
	delete(semantic, unreadMembersKey)
	paths := map[string]bool{}
	for _, item := range listed {
		if path, ok := item.(string); ok {
			paths[path] = true
		}
	}
	return paths
}

// withoutUnreadMembers drops from a flattened snapshot what it holds of the
// members that only the other snapshot could not read: their fields have
// neither left nor appeared.
func withoutUnreadMembers(flat map[string]string, own, other map[string]bool) {
	maps.DeleteFunc(flat, func(path, _ string) bool {
		for member := range other {
			rest, within := strings.CutPrefix(path, member)
			if within && !own[member] && (rest == "" || rest[0] == '.' || rest[0] == '[') {
				return true
			}
		}
		return false
	})
}

func flattenSnapshotPayload(payload map[string]any) map[string]string {
	out := make(map[string]string)
	flattenValue("$", payload, out)
	return out
}

func normalizePayload(payload map[string]any) map[string]any {
	if payload == nil {
		return map[string]any{}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return cloneMap(payload)
	}
	var normalized map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&normalized); err != nil {
		return cloneMap(payload)
	}
	return normalized
}

func flattenValue(path string, value any, out map[string]string) {
	switch typed := value.(type) {
	case map[string]any:
		if len(typed) == 0 {
			out[path] = "{}"
			return
		}
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			flattenValue(childPath(path, key), typed[key], out)
		}
	case []any:
		if len(typed) == 0 {
			out[path] = "[]"
			return
		}
		for idx, item := range typed {
			flattenValue(fmt.Sprintf("%s[%d]", path, idx), item, out)
		}
	default:
		encoded, err := json.Marshal(typed)
		if err != nil {
			out[path] = fmt.Sprintf("%v", typed)
			return
		}
		out[path] = string(encoded)
	}
}

// childPath names one key of an object. A key that holds a path separator is
// quoted, so that it never names the same path as a nested member.
func childPath(path, key string) string {
	if strings.ContainsAny(key, ".[") {
		return path + "[" + strconv.Quote(key) + "]"
	}
	return path + "." + key
}

func (h *handler) buildSnapshotPayload(installation Installation) map[string]any {
	devices := installationDevices(installation)
	projections := installationProjections(installation)
	payload := map[string]any{
		"captured_at": time.Now().UTC().Format(time.RFC3339Nano),
		"registry": map[string]any{
			"count": len(devices),
			"items": devices,
		},
		"semantic": installationValues(installation),
		"projection": map[string]any{
			"count": len(projections),
			"items": projections,
		},
	}
	if h.timeline != nil {
		events := h.timeline.query(20, "", "", time.Time{})
		provenance := make([]ProvenanceRecord, 0, len(events))
		for _, event := range events {
			provenance = append(provenance, toProvenanceRecord(event))
		}
		payload["timeline"] = map[string]any{
			"count": len(events),
			"items": events,
		}
		payload["provenance"] = map[string]any{
			"count": len(provenance),
			"items": provenance,
		}
	}
	return payload
}

func toProvenanceRecord(event StreamEventEnvelope) ProvenanceRecord {
	keys := make([]string, 0, len(event.Payload))
	for key := range event.Payload {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return ProvenanceRecord{
		CorrelationID: event.CorrelationID,
		Layer:         event.Layer,
		At:            event.At,
		Source:        event.Provenance.Source,
		Dropped:       event.Provenance.Dropped,
		IntervalMS:    event.Provenance.Interval,
		DecodePath: []string{
			fmt.Sprintf("source:%s", event.Provenance.Source),
			fmt.Sprintf("layer:%s", event.Layer),
			"gateway.portal.stream",
			"gateway.portal.timeline",
		},
		PayloadKeys: keys,
		Confidence:  0.7,
	}
}

func (h *handler) handleStream(w http.ResponseWriter, r *http.Request) {
	if h.opts.ReadInstallation == nil {
		http.Error(w, "stream unavailable", http.StatusServiceUnavailable)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	intervalMS := parseIntBounded(r.URL.Query().Get("interval_ms"), 1000, 200, 5000)
	maxEventsPerSecond := parseIntBounded(r.URL.Query().Get("max_events_per_second"), 3, 1, 30)
	maxEvents := parseIntBounded(r.URL.Query().Get("max_events"), 0, 0, 200)

	selectedLayers := parseLayerSelection(r.URL.Query().Get("layers"))

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Connection", "keep-alive")

	produceTicker := time.NewTicker(time.Duration(intervalMS) * time.Millisecond)
	defer produceTicker.Stop()
	flushTicker := time.NewTicker(time.Second / time.Duration(maxEventsPerSecond))
	defer flushTicker.Stop()
	heartbeatTicker := time.NewTicker(15 * time.Second)
	defer heartbeatTicker.Stop()

	var (
		pending            *StreamEventEnvelope
		pendingUnavailable bool
		dropped            int
		sentEvents         int
	)
	for {
		select {
		case <-r.Context().Done():
			return
		case <-produceTicker.C:
			event, err := h.snapshotStreamEvent(r.Context(), selectedLayers, intervalMS)
			if pending != nil {
				dropped++
			}
			pending = event
			pendingUnavailable = err != nil
			if event != nil {
				event.Provenance.Dropped = dropped
			}
		case <-flushTicker.C:
			if pendingUnavailable {
				if _, err := fmt.Fprint(w, "event: installation\ndata: {\"status\":\"unavailable\"}\n\n"); err != nil {
					return
				}
				flusher.Flush()
				pendingUnavailable = false
				continue
			}
			if pending == nil {
				continue
			}
			payload, err := json.Marshal(pending)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "event: update\ndata: %s\n\n", payload); err != nil {
				return
			}
			flusher.Flush()
			portalStreamEventsTotal.Add(pending.Layer, 1)
			if dropped > 0 {
				portalStreamDropped.Add(pending.Layer, int64(dropped))
			}
			h.timeline.add(*pending)
			dropped = 0
			pending = nil
			sentEvents++
			if maxEvents > 0 && sentEvents >= maxEvents {
				return
			}
		case <-heartbeatTicker.C:
			if _, err := fmt.Fprint(w, ": keep-alive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func parseIntBounded(raw string, fallback, min, max int) int {
	value := fallback
	if strings.TrimSpace(raw) != "" {
		parsed, err := strconv.Atoi(raw)
		if err == nil {
			value = parsed
		}
	}
	if value < min {
		return min
	}
	if value > max {
		return max
	}
	return value
}

func parseLayerSelection(raw string) map[string]bool {
	layers := map[string]bool{
		"registry":   true,
		"semantic":   true,
		"projection": true,
	}
	if strings.TrimSpace(raw) == "" {
		return layers
	}
	selected := map[string]bool{
		"registry":   false,
		"semantic":   false,
		"projection": false,
	}
	for _, token := range strings.Split(strings.ToLower(raw), ",") {
		key := strings.TrimSpace(token)
		if _, ok := selected[key]; ok {
			selected[key] = true
		}
	}
	return selected
}

func (h *handler) snapshotStreamEvent(ctx context.Context, layers map[string]bool, intervalMS int) (*StreamEventEnvelope, error) {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	payload := make(map[string]any, 3)

	installation, err := h.readInstallation(ctx)
	if err != nil {
		return nil, err
	}

	if layers["registry"] {
		payload["registry"] = map[string]any{
			"device_count": len(installationDevices(installation)),
		}
	}

	if layers["semantic"] {
		values, resources := 0, 0
		for _, resource := range installation.Resources {
			values += len(resource.Facts)
			if resource.ResourceID != "" {
				resources++
			}
		}
		payload["semantic"] = map[string]any{
			"resource_count": resources,
			"value_count":    values,
			"member_count":   len(installationDocuments(installation)),
		}
	}

	if layers["projection"] {
		items := installationProjections(installation)
		projectionCount := 0
		for _, item := range items {
			planes, _ := item["projections"].([]any)
			projectionCount += len(planes)
		}
		payload["projection"] = map[string]any{
			"device_count":     len(items),
			"projection_count": projectionCount,
		}
	}

	if len(payload) == 0 {
		return nil, nil
	}

	return &StreamEventEnvelope{
		At:            now,
		Type:          "snapshot",
		Layer:         "composite",
		CorrelationID: fmt.Sprintf("snap-%d", time.Now().UnixNano()),
		Payload:       payload,
		Provenance: StreamSource{
			Source:   "poll:composite",
			Interval: intervalMS,
		},
	}, nil
}

// deviceListMember is the member in which a driver lists its devices.
const deviceListMember = "query.devices"

// graphOnlyValues are the values that the Portal takes from the shared graph
// alone, so a driver member never supplies them.
var graphOnlyValues = []string{"outdoor_temperature", "flow_temperature"}

// withheldName reports graph-only readings and private fields to omit from
// Portal investigation data.
func withheldName(name string) bool {
	switch strings.ToLower(strings.ReplaceAll(name, "_", "")) {
	case "macaddress", "installername", "installerphonenumber", "installeraccesscode":
		return true
	}
	return slices.Contains(graphOnlyValues, name) || peerKeyName(name)
}

// peerKeyName reports a name under which a driver gives the subject key
// identifier of itself or of a peer.
func peerKeyName(name string) bool {
	switch strings.ToLower(strings.ReplaceAll(name, "_", "")) {
	case "ski", "localski", "remoteski":
		return true
	}
	return false
}

// appendPeerKeys collects the key identifiers that a document names.
func appendPeerKeys(keys []string, value any) []string {
	switch typed := value.(type) {
	case map[string]any:
		for name, item := range typed {
			if text, ok := item.(string); ok && text != "" && peerKeyName(name) {
				keys = append(keys, text)
			}
			keys = appendPeerKeys(keys, item)
		}
	case []any:
		for _, item := range typed {
			keys = appendPeerKeys(keys, item)
		}
	}
	return keys
}

func (h *handler) readInstallation(ctx context.Context) (Installation, error) {
	installation, err := h.opts.ReadInstallation(ctx)
	if err != nil {
		return Installation{}, err
	}
	// A peer key can also be part of another text, such as a source path, so
	// its value is collected from every document before any is filtered.
	var keys []string
	for _, member := range installation.Members {
		if text, ok := member.Value.(string); ok && text != "" && peerKeyName(member.localName()) {
			keys = append(keys, text)
		}
		keys = appendPeerKeys(keys, member.Value)
	}
	members := make([]DriverMember, 0, len(installation.Members))
	for _, member := range installation.Members {
		if withheldName(member.localName()) {
			continue
		}
		member.Value = withoutWithheldValues(member.Value, keys)
		members = append(members, member)
	}
	installation.Members = members
	return installation, nil
}

// withoutWithheldValues drops the withheld members of a document and masks the
// peer keys that are part of its texts.
func withoutWithheldValues(value any, keys []string) any {
	switch typed := value.(type) {
	case map[string]any:
		kept := make(map[string]any, len(typed))
		for key, item := range typed {
			if !withheldName(key) {
				kept[key] = withoutWithheldValues(item, keys)
			}
		}
		return kept
	case []any:
		kept := make([]any, len(typed))
		for i, item := range typed {
			kept[i] = withoutWithheldValues(item, keys)
		}
		return kept
	case string:
		for _, key := range keys {
			typed = strings.ReplaceAll(typed, key, "withheld")
		}
		return typed
	}
	return value
}

// driverDevices returns the devices that the drivers list, each with the
// driver instance that lists it.
func driverDevices(installation Installation) []map[string]any {
	var devices []map[string]any
	for _, member := range installation.Members {
		if member.Name != deviceListMember {
			continue
		}
		listed, _ := member.Value.([]any)
		for _, item := range listed {
			entry, ok := item.(map[string]any)
			if !ok {
				continue
			}
			device := maps.Clone(entry)
			device["driver"] = member.Driver
			device["instance"] = member.Instance
			devices = append(devices, device)
		}
	}
	return devices
}

// installationDevices lists the devices that the drivers name, followed by the
// resources of the shared graph.
func installationDevices(installation Installation) []map[string]any {
	devices := []map[string]any{}
	for _, device := range driverDevices(installation) {
		delete(device, "projections")
		devices = append(devices, device)
	}
	for _, resource := range installation.Resources {
		if resource.ResourceID == "" {
			continue
		}
		devices = append(devices, map[string]any{
			"asset_id":    resource.AssetID,
			"resource_id": resource.ResourceID,
			"kind":        resource.Kind,
		})
	}
	return devices
}

// installationDocuments returns the driver members other than the device lists,
// which the registry and projection layers hold. A device list that could not be
// read stays, so that the failed read shows.
func installationDocuments(installation Installation) []DriverMember {
	members := []DriverMember{}
	for _, member := range installation.Members {
		if member.Name != deviceListMember || member.Unreadable != "" {
			members = append(members, member)
		}
	}
	return members
}

// installationValues keys the graph values and the driver members by their
// names, so that a comparison of two snapshots pairs the same value even when
// another one has appeared or left.
func installationValues(installation Installation) map[string]any {
	resources := map[string]any{}
	for _, resource := range installation.Resources {
		facts := map[string]map[string][]GraphFact{}
		for _, fact := range resource.Facts {
			key := strings.Join(append([]string{fact.FactID}, fact.Dimensions...), "/")
			if facts[key] == nil {
				facts[key] = map[string][]GraphFact{}
			}
			facts[key][fact.Candidate] = append(facts[key][fact.Candidate], fact)
		}
		resources[graphEntryID(resource)] = map[string]any{"asset_id": resource.AssetID, "kind": resource.Kind, "facts": facts}
	}
	members := map[string]map[string]any{}
	var unread []string
	for _, member := range installationDocuments(installation) {
		instance := member.Driver + "/" + member.Instance
		if members[instance] == nil {
			members[instance] = map[string]any{}
		}
		members[instance][member.Name] = member.Value
		if member.Unreadable != "" {
			members[instance][member.Name] = map[string]any{"read_status": member.Unreadable}
			unread = append(unread, childPath(childPath("$.semantic.members", instance), member.Name))
		}
	}
	values := map[string]any{"resources": resources, "members": members}
	if len(unread) > 0 {
		values[unreadMembersKey] = unread
	}
	if len(installation.NotIncluded) > 0 {
		omitted := map[string]any{}
		for _, asset := range installation.NotIncluded {
			omitted[asset.AssetID] = asset.Reason
		}
		values["not_included"] = omitted
	}
	return values
}

// graphEntryID names a graph entry: the resource, or the asset when the entry
// holds the facts that belong to no resource.
func graphEntryID(resource GraphResource) string {
	return cmp.Or(resource.ResourceID, resource.AssetID)
}

func installationProjections(installation Installation) []map[string]any {
	items := []map[string]any{}
	for _, device := range driverDevices(installation) {
		if planes, _ := device["projections"].([]any); len(planes) == 0 {
			continue
		}
		item := map[string]any{}
		for _, key := range []string{"driver", "instance", "address", "device_id", "display_name", "manufacturer", "projections"} {
			if value, ok := device[key]; ok {
				item[key] = value
			}
		}
		items = append(items, item)
	}
	for _, resource := range installation.Resources {
		if resource.ResourceID == "" || len(resource.Relations) == 0 {
			continue
		}
		if planes := resourceProjections(resource.Relations); len(planes) > 0 {
			items = append(items, map[string]any{
				"asset_id": resource.AssetID, "resource_id": resource.ResourceID, "kind": resource.Kind, "projections": planes,
			})
		}
	}
	return items
}

// resourceProjections groups the relations of one graph resource by plane, in
// the shape of the projections that a driver lists for a device.
func resourceProjections(relations []GraphRelation) []any {
	edges := map[string][]any{}
	ends := map[string]map[string]bool{}
	for _, relation := range relations {
		for _, plane := range relation.Planes {
			if ends[plane] == nil {
				ends[plane] = map[string]bool{}
			}
			ends[plane][relation.From], ends[plane][relation.To] = true, true
			edges[plane] = append(edges[plane], map[string]any{
				"definition": relation.Definition, "from": relation.From, "to": relation.To,
			})
		}
	}
	var planes []any
	for _, plane := range slices.Sorted(maps.Keys(edges)) {
		var nodes []any
		for _, id := range slices.Sorted(maps.Keys(ends[plane])) {
			nodes = append(nodes, map[string]any{"id": id})
		}
		planes = append(planes, map[string]any{"plane": plane, "nodes": nodes, "edges": edges[plane]})
	}
	return planes
}

func textMember(object map[string]any, name string) string {
	text, _ := object[name].(string)
	return text
}

// scalarText joins the plain values of an object in the order of their names.
func scalarText(object map[string]any) string {
	var texts []string
	for _, key := range slices.Sorted(maps.Keys(object)) {
		switch value := object[key].(type) {
		case string:
			texts = append(texts, value)
		case float64:
			texts = append(texts, strconv.FormatFloat(value, 'f', -1, 64))
		case json.Number:
			texts = append(texts, value.String())
		}
	}
	return strings.Join(texts, " ")
}

func searchInstallation(installation Installation, needle string, limit int) []SearchResult {
	results := []SearchResult{}
	appendResult := func(item SearchResult) {
		if limit > 0 && len(results) >= limit {
			return
		}
		results = append(results, item)
	}
	matches := func(fields ...string) bool {
		return strings.Contains(strings.ToLower(strings.Join(fields, " ")), needle)
	}
	address := func(device map[string]any) (*int, string) {
		number, ok := device["address"].(float64)
		if !ok {
			return nil, textMember(device, "driver")
		}
		value := int(number)
		return &value, fmt.Sprintf("addr=0x%02x", value)
	}
	deviceID := func(device map[string]any) string {
		if resource := textMember(device, "resource_id"); resource != "" {
			return resource
		}
		key := textMember(device, "device_id")
		if number, ok := device["address"].(float64); ok {
			key = fmt.Sprintf("%02x", int(number))
		}
		return textMember(device, "driver") + "/" + textMember(device, "instance") + "/" + key
	}
	title := func(object map[string]any, fallback string) string {
		for _, name := range []string{"display_name", "name", "device_model", "device_id", "id"} {
			if text := strings.TrimSpace(textMember(object, name)); text != "" {
				return text
			}
		}
		return fallback
	}

	for _, device := range driverDevices(installation) {
		at, subtitle := address(device)
		summary := maps.Clone(device)
		delete(summary, "driver")
		delete(summary, "instance")
		if matches(scalarText(summary)) {
			appendResult(SearchResult{
				Layer: "registry", Kind: "device", ID: "reg:" + deviceID(device), Address: at, Subtitle: subtitle,
				Title: strings.TrimSpace(textMember(device, "manufacturer") + " " + textMember(device, "device_id")),
			})
		}
		planes, _ := device["planes"].([]any)
		for _, item := range planes {
			plane, _ := item.(map[string]any)
			name := textMember(plane, "name")
			if matches(name) {
				appendResult(SearchResult{
					Layer: "registry", Kind: "plane", ID: "reg:" + deviceID(device) + ":" + strings.ToLower(name),
					Title: name + " plane", Subtitle: subtitle, Address: at,
				})
			}
			methods, _ := plane["methods"].([]any)
			for _, item := range methods {
				method, _ := item.(map[string]any)
				methodName := textMember(method, "name")
				if matches(methodName) {
					appendResult(SearchResult{
						Layer: "registry", Kind: "method", Address: at,
						ID:    "reg:" + deviceID(device) + ":" + strings.ToLower(name) + ":" + strings.ToLower(methodName),
						Title: methodName, Subtitle: name + " plane " + subtitle,
					})
				}
			}
		}
	}
	for _, resource := range installation.Resources {
		if resource.ResourceID != "" && matches(resource.ResourceID, resource.Kind, resource.AssetID) {
			appendResult(SearchResult{
				Layer: "registry", Kind: "resource", ID: "graph:" + resource.ResourceID,
				Title: resource.Kind, Subtitle: resource.AssetID,
			})
		}
	}
	for _, resource := range installation.Resources {
		for _, fact := range resource.Facts {
			if matches(fact.FactID, string(fact.Value), fact.Source) {
				appendResult(SearchResult{
					Layer: "semantic", Kind: "value", ID: "graph:" + graphEntryID(resource) + ":" + fact.FactID,
					Title:    fact.FactID,
					Subtitle: fmt.Sprintf("%s source=%s %s", resource.Kind, fact.Source, fact.Value),
				})
			}
		}
	}
	for _, member := range installationDocuments(installation) {
		id := member.Driver + "/" + member.Instance + "/" + member.Name
		subtitle := member.Driver + " " + member.Instance
		// A plain member has no entries to walk, so its value is matched here.
		if matches(member.Name, scalarText(map[string]any{"value": member.Value})) {
			appendResult(SearchResult{Layer: "semantic", Kind: "member", ID: id, Title: member.Name, Subtitle: subtitle})
		}
		var walk func(path string, value any)
		walk = func(path string, value any) {
			switch typed := value.(type) {
			case map[string]any:
				found := matches(scalarText(typed))
				// A field is also found by its name and its path in the member.
				for key, item := range typed {
					if _, nested := item.(map[string]any); !nested {
						found = found || matches(strings.TrimPrefix(path+"."+key, "."))
					}
				}
				if found {
					appendResult(SearchResult{
						Layer: "semantic", Kind: "entry", ID: id + path,
						Title: title(typed, member.Name+path), Subtitle: subtitle + " " + member.Name,
					})
				}
				for _, key := range slices.Sorted(maps.Keys(typed)) {
					walk(path+"."+key, typed[key])
				}
			case []any:
				for i, item := range typed {
					walk(fmt.Sprintf("%s[%d]", path, i), item)
				}
			}
		}
		walk("", member.Value)
	}
	for _, item := range installationProjections(installation) {
		at, subtitle := address(item)
		if resource := textMember(item, "resource_id"); resource != "" {
			subtitle = textMember(item, "kind") + " " + resource
		}
		if matches(textMember(item, "device_id"), textMember(item, "display_name"), textMember(item, "manufacturer")) {
			appendResult(SearchResult{
				Layer: "projection", Kind: "device", ID: "proj:" + deviceID(item), Address: at, Subtitle: subtitle,
				Title: title(item, "Projection Device"),
			})
		}
		planes, _ := item["projections"].([]any)
		for _, entry := range planes {
			plane, _ := entry.(map[string]any)
			name := textMember(plane, "plane")
			if !matches(name) {
				continue
			}
			nodes, _ := plane["nodes"].([]any)
			edges, _ := plane["edges"].([]any)
			appendResult(SearchResult{
				Layer: "projection", Kind: "plane", ID: "proj:" + deviceID(item) + ":" + strings.ToLower(name), Address: at,
				Title: name, Subtitle: fmt.Sprintf("%s nodes=%d edges=%d", subtitle, len(nodes), len(edges)),
			})
		}
	}
	return results
}
