package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync"
	"testing"
	"testing/cryptotest"
	"testing/synctest"
	"time"
	"unsafe"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// recordedDeviceData is the synthetic input of the recorded machine replies:
// the gateway options, the holding registers of the battery and the frames of
// the charger. The photovoltaic registers are recordedPVImage.
type recordedDeviceData struct {
	GatewayFlags         []string `json:"gateway_flags"`
	PhotovoltaicInstance string   `json:"photovoltaic_instance"`
	Battery              struct {
		SerialPath string              `json:"serial_path"`
		AssetRef   string              `json:"asset_ref"`
		Unit       byte                `json:"unit"`
		Registers  []managedReplayRead `json:"registers"`
	} `json:"battery"`
	Charger struct {
		SerialPath string `json:"serial_path"`
		AssetRef   string `json:"asset_ref"`
		Opening    string `json:"opening"`
		Frames     []struct {
			Request string `json:"request"`
			Reply   string `json:"reply"`
		} `json:"frames"`
	} `json:"charger"`
}

// TestRecordedCurrentsAreTheDriverHostReplies builds the three typed currents
// from the device data, through the registered drivers in the driver host, and
// compares the bytes of each GraphQL reply with its file. The clock and the
// random source are fixed, so no member of a reply depends on the run.
func TestRecordedCurrentsAreTheDriverHostReplies(t *testing.T) {
	var device recordedDeviceData
	if err := json.Unmarshal(recordedFile(t, "m2m/device-data.json"), &device); err != nil {
		t.Fatal(err)
	}
	// The photovoltaic peer and the certificates live outside the fixed clock.
	peer := h08ServePeer(t, "127.0.0.1:0")
	peer.image = recordedPVImage()
	certs := newM2MTLSCertificates(t)
	cryptotest.SetGlobalRandom(t, 1)
	synctest.Test(t, func(t *testing.T) {
		flags := slices.Clone(device.GatewayFlags)
		for i := range flags {
			flags[i] = string(bytes.ReplaceAll([]byte(flags[i]), []byte("{endpoint}"), []byte(peer.endpoint())))
		}
		lines := newRecordedSerialLines(t, device)
		cfg, bindings := openRecordedDeviceHost(t, flags, lines)
		// The serial drivers have completed their first observations.
		time.Sleep(time.Second)
		synctest.Wait()

		assets := []string{
			string(managedInstanceAsset(runtimecontrol.DriverID(device.PhotovoltaicInstance))),
			device.Battery.AssetRef,
			device.Charger.AssetRef,
		}
		cfg.M2MGraphQL = ebusgateway.M2MGraphQLConfig{ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
			ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile, AllowedAssets: assets}
		// The handler is taken before the listener is opened: a listener and
		// the certificate dates do not work under the fixed clock.
		var handler http.Handler
		taken := errors.New("handler taken")
		if _, err := newM2MGraphQLRuntimeWithRoutes(cfg, bindings, func(graphql http.Handler) (http.Handler, error) {
			handler = graphql
			return nil, taken
		}); !errors.Is(err, taken) {
			t.Fatal(err)
		}
		for i, current := range []struct{ file, operation, field, contract string }{
			{"m2m/pv.json", "SemanticPVCurrent", "semantic_pv_current", "PUBLIC_GRAPHQL_SEMANTIC_PV_V1"},
			{"m2m/storage.json", "SemanticStorageCurrent", "semantic_storage_current", "PUBLIC_GRAPHQL_SEMANTIC_STORAGE_V1"},
			{"m2m/evse.json", "SemanticEVSECurrent", "semantic_evse_current", "PUBLIC_GRAPHQL_SEMANTIC_EVSE_V1"},
		} {
			body, err := json.Marshal(map[string]any{
				"operationName": current.operation,
				"query":         "query " + current.operation + "($request: m2m_current_snapshot_request!) {\n  " + current.field + "(request: $request) { snapshot evaluation selections projection }\n}",
				"variables":     map[string]any{"request": map[string]string{"contract_id": current.contract, "asset_ref": assets[i]}},
			})
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, "https://m2m.gateway.test/graphql/m2m/v1", bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			reply := httptest.NewRecorder()
			handler.ServeHTTP(reply, request)
			want := recordedFile(t, current.file)
			if got := reply.Body.Bytes(); reply.Code != http.StatusOK || !bytes.Equal(got, want) {
				at := 0
				for at < len(got) && at < len(want) && got[at] == want[at] {
					at++
				}
				t.Errorf("%s: status %d, the reply differs from the file at byte %d\nreply %s", current.file, reply.Code, at, got)
			}
		}
		if unknown := lines.unanswered(); len(unknown) != 0 {
			t.Errorf("frames without a recorded reply: %v", unknown)
		}
	})
}

// openRecordedDeviceHost composes the gateway options, opens the driver host
// with the registered drivers and starts it. Only the serial lines are
// replaced.
func openRecordedDeviceHost(t *testing.T, flags []string, lines *recordedSerialLines) (ebusgateway.Config, *managedSidecarBindings) {
	t.Helper()
	cfg, fs := parseGatewayFlagSet(t, flags...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	sidecars := prepareManagedSidecars(t.Context(), cfg, newTestSemanticHub(t), rctlGUID, nil)
	factories := gatewayDriverFactories()
	registered := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, driver.DriverKind(managedHostKind()))
	})
	records := h08HostRecords(sidecars)
	lines.learnEndpoint(t, gatewayDriverFactories()[registered], records)
	factories[registered] = recordedSerialFactory{Factory: factories[registered], lines: lines}
	host, err := openGatewayHost(t.Context(), t.TempDir()+"/runtime_state.json", records, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.site.WaitInitial(t.Context()); err != nil {
		t.Fatal(err)
	}
	contributions.bindHostTree(host.site.Tree())
	return cfg, &managedSidecarBindings{sidecars: sidecars, host: host}
}

// recordedSerialFactory builds the instances of the registered factory and
// gives each serial instance an opener of a synthetic line.
type recordedSerialFactory struct {
	driver.Factory
	lines *recordedSerialLines
}

func (f recordedSerialFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := f.Factory.Construct(ctx, plan)
	if err == nil {
		f.lines.replaceOpener(instance)
	}
	return instance, err
}

// recordedSerialLines holds the synthetic serial lines by device path. A serial
// driver opens its line through an unexported function field, and the transport
// module opens serial devices on Linux only. The test keeps the production
// endpoint of the transport and gives it a byte stream of recorded frames.
type recordedSerialLines struct {
	t *testing.T
	// endpoint and lines do not change after the host opens.
	endpoint reflect.Type
	lines    map[string]*recordedSerialLine
}

type recordedSerialLine struct {
	mu      sync.Mutex
	started time.Time
	opening []byte
	replies map[string][]byte
	pending []byte
	arrived chan struct{}
	unknown []string
	written int
	sent    [][]byte
	// holding keeps back the reply of the next request until release.
	holding bool
	held    []byte
}

// requests is the number of frames the driver has sent on the line.
func (s *recordedSerialLine) requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.written
}

func newRecordedSerialLines(t *testing.T, device recordedDeviceData) *recordedSerialLines {
	t.Helper()
	decode := func(text string) []byte {
		value, err := hex.DecodeString(text)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	line := func(opening []byte) *recordedSerialLine {
		return &recordedSerialLine{opening: opening, replies: map[string][]byte{}, arrived: make(chan struct{}, 1)}
	}
	battery, charger := line(nil), line(decode(device.Charger.Opening))
	for _, read := range device.Battery.Registers {
		read.Count = uint16(len(read.Words))
		battery.replies[string(managedRTURequest(device.Battery.Unit, read))] = managedRTUReply(device.Battery.Unit, read.Words)
	}
	for _, frame := range device.Charger.Frames {
		request, reply := decode(frame.Request), decode(frame.Reply)
		// The opening tokens are raw bytes; every later frame has a checksum.
		if !bytes.Equal(request, charger.opening) {
			request, reply = managedRTUSeal(request), managedRTUSeal(reply)
		}
		charger.replies[string(request)] = reply
	}
	return &recordedSerialLines{t: t, lines: map[string]*recordedSerialLine{device.Battery.SerialPath: battery, device.Charger.SerialPath: charger}}
}

func (l *recordedSerialLines) unanswered() []string {
	var unknown []string
	for path, line := range l.lines {
		line.mu.Lock()
		for _, frame := range line.unknown {
			unknown = append(unknown, path+" "+frame)
		}
		line.mu.Unlock()
	}
	return unknown
}

func settableField(value reflect.Value, name string) reflect.Value {
	field := value.FieldByName(name)
	if !field.IsValid() {
		return field
	}
	return reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem()
}

// serialOpener returns the field of an instance that opens its serial line.
func serialOpener(instance driver.Instance) (reflect.Value, bool) {
	open := settableField(reflect.ValueOf(instance).Elem(), "open")
	ok := open.IsValid() && open.Kind() == reflect.Func && open.Type().NumIn() == 1 && open.Type().In(0).Name() == "RTUProductionConfig"
	return open, ok
}

// learnEndpoint takes the endpoint type of the transport from an instance that
// is built for this purpose and never started. The production opener refuses an
// empty configuration and returns a nil endpoint of its own type, without any
// input or output.
func (l *recordedSerialLines) learnEndpoint(t *testing.T, factory driver.Factory, records []gatewayHostInstance) {
	t.Helper()
	for _, record := range records {
		plans, err := factory.Plan(driver.Config{Instance: record.Instance, Enabled: true, Transport: record.Transport, Options: record.Options})
		if err != nil {
			t.Fatal(err)
		}
		for _, plan := range plans {
			instance, err := factory.Construct(t.Context(), plan)
			if err != nil {
				t.Fatal(err)
			}
			if open, ok := serialOpener(instance); ok && !open.IsNil() {
				l.endpoint = open.Call([]reflect.Value{reflect.Zero(open.Type().In(0))})[0].Elem().Type()
				return
			}
		}
	}
	t.Fatal("no registered instance has a production serial opener")
}

// replaceOpener sets the serial opener of an instance. An instance without one
// is left as built.
func (l *recordedSerialLines) replaceOpener(instance driver.Instance) {
	open, ok := serialOpener(instance)
	if !ok {
		return
	}
	opener := open.Type()
	open.Set(reflect.MakeFunc(opener, func(args []reflect.Value) []reflect.Value {
		config := args[0]
		path := config.FieldByName("Serial").FieldByName("Path").String()
		line := l.lines[path]
		if line == nil {
			l.t.Errorf("no synthetic line for %q", path)
			return []reflect.Value{reflect.Zero(opener.Out(0)), reflect.ValueOf(errors.New("no synthetic line")).Convert(opener.Out(1))}
		}
		line.mu.Lock()
		line.started, line.pending = time.Now(), slices.Clone(line.opening)
		line.mu.Unlock()
		endpoint := reflect.New(l.endpoint.Elem())
		for name, value := range map[string]reflect.Value{
			"endpoint":   config.FieldByName("Endpoint"),
			"stream":     reflect.ValueOf(line),
			"timing":     config.FieldByName("Timing"),
			"timeout":    config.FieldByName("ResponseTimeout"),
			"generation": reflect.ValueOf(uint64(1)),
			"admission":  config.FieldByName("Admission"),
			"private":    config.FieldByName("PrivateFunction"),
		} {
			settableField(endpoint.Elem(), name).Set(value)
		}
		return []reflect.Value{endpoint.Convert(opener.Out(0)), reflect.Zero(opener.Out(1))}
	}))
}

func (s *recordedSerialLine) ReadRTUByte(ctx context.Context) (byte, time.Duration, error) {
	for {
		s.mu.Lock()
		if len(s.pending) > 0 {
			value := s.pending[0]
			s.pending = s.pending[1:]
			s.mu.Unlock()
			return value, s.RTUOffset(), nil
		}
		s.mu.Unlock()
		select {
		case <-s.arrived:
		case <-ctx.Done():
			return 0, s.RTUOffset(), ctx.Err()
		}
	}
}

func (s *recordedSerialLine) WriteRTU(_ context.Context, frame []byte) (int, error) {
	s.mu.Lock()
	reply, known := s.replies[string(frame)]
	if !known {
		s.unknown = append(s.unknown, hex.EncodeToString(frame))
	}
	if s.holding {
		s.holding, s.held = false, reply
	} else {
		s.pending = append(s.pending, reply...)
	}
	s.written++
	s.sent = append(s.sent, slices.Clone(frame))
	s.mu.Unlock()
	select {
	case s.arrived <- struct{}{}:
	default:
	}
	return len(frame), nil
}

// release delivers the reply that was held back.
func (s *recordedSerialLine) release() {
	s.mu.Lock()
	s.pending = append(s.pending, s.held...)
	s.held = nil
	s.mu.Unlock()
	select {
	case s.arrived <- struct{}{}:
	default:
	}
}

func (s *recordedSerialLine) RTUOffset() time.Duration { return time.Since(s.started) }
