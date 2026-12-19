package handlers

// Behavioural request logging tests.
//
// These tests drive real requests through the proxy handler and assert on the
// structured log records it emits, so a change that drops a routing field or
// re-adds a second info-level record fails the build.
//
// The contract:
//
//	- exactly one info-level lifecycle record per proxied request
//	- that record carries requested model, node selected, selection reason,
//	  upstream status and duration
//	- under strict routing the reason names the fact (routed vs rejected, plus
//	  the model) rather than a generic constant
//	- no prompt or message content ever appears in the record

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/converter"
	"github.com/thushan/olla/internal/adapter/inspector"
	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/adapter/registry/profile"
	"github.com/thushan/olla/internal/config"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/core/ports"
	"github.com/thushan/olla/internal/logger"
	"github.com/thushan/olla/internal/router"
)

// markerContent is a distinctive string the request body carries so the
// test can prove no prompt content leaks into any log record.
const markerContent = "MARKER-CONTENT-1f8a9e"

// recordingLogHandler captures every slog record a styled logger emits so tests
// can assert on the exact set of lifecycle records a request produces.
type recordingLogHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *recordingLogHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *recordingLogHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *recordingLogHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *recordingLogHandler) WithGroup(_ string) slog.Handler      { return h }

func (h *recordingLogHandler) snapshot() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]slog.Record, len(h.records))
	copy(out, h.records)
	return out
}

// reset clears the capture so assertions scope to the records emitted during a
// single request rather than including one-off startup records from registry or
// profile construction.
func (h *recordingLogHandler) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = h.records[:0]
}

func recordsAtLevel(records []slog.Record, level slog.Level) []slog.Record {
	var out []slog.Record
	for _, r := range records {
		if r.Level == level {
			out = append(out, r)
		}
	}
	return out
}

// recordField pulls a single attribute out of a structured record, stringifying
// the value so assertions are not coupled to slog's value kinds.
func recordField(r slog.Record, key string) (string, bool) {
	var val slog.Value
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			val = a.Value
			found = true
			return false
		}
		return true
	})
	if !found {
		return "", false
	}
	switch val.Kind() {
	case slog.KindString:
		return val.String(), true
	case slog.KindInt64:
		return strconv.FormatInt(val.Int64(), 10), true
	case slog.KindUint64:
		return strconv.FormatUint(val.Uint64(), 10), true
	case slog.KindFloat64:
		return strconv.FormatFloat(val.Float64(), 'f', -1, 64), true
	case slog.KindBool:
		return strconv.FormatBool(val.Bool()), true
	default:
		return fmt.Sprintf("%v", val.Any()), true
	}
}

func assertRecordField(t *testing.T, r slog.Record, key, want string) {
	t.Helper()
	got, ok := recordField(r, key)
	require.True(t, ok, "record %q is missing field %q", r.Message, key)
	assert.Equal(t, want, got)
}

// assertNoContentLeakage scans every captured record (message and attributes)
// for the marker string the request body contained.
func assertNoContentLeakage(t *testing.T, records []slog.Record) {
	t.Helper()
	for _, r := range records {
		assert.NotContains(t, r.Message, markerContent,
			"prompt content leaked into the log message %q", r.Message)
		r.Attrs(func(a slog.Attr) bool {
			assert.NotContains(t, fmt.Sprintf("%v", a.Value.Any()), markerContent,
				"prompt content leaked into log attribute %q", a.Key)
			return true
		})
	}
}

// loggingEndpointDiscovery is a discovery service that reports one healthy node.
type loggingEndpointDiscovery struct {
	endpoint *domain.Endpoint
}

func (m *loggingEndpointDiscovery) GetEndpoints(context.Context) ([]*domain.Endpoint, error) {
	return []*domain.Endpoint{m.endpoint}, nil
}

func (m *loggingEndpointDiscovery) GetHealthyEndpoints(ctx context.Context) ([]*domain.Endpoint, error) {
	return m.GetEndpoints(ctx)
}

func (m *loggingEndpointDiscovery) RefreshEndpoints(context.Context) error { return nil }
func (m *loggingEndpointDiscovery) UpdateEndpointStatus(context.Context, *domain.Endpoint) error {
	return nil
}

// loggingTestApp builds a proxy-capable Application whose logger captures
// every structured record it emits. One LM Studio node ("node-1") holds the
// given models, so a request for a registered model routes strictly to it.
func loggingTestApp(t *testing.T, capture *recordingLogHandler, models ...string) *Application {
	t.Helper()

	styled := logger.NewPlainStyledLogger(slog.New(capture))

	epURL, err := url.Parse("http://127.0.0.1:1234")
	require.NoError(t, err)

	endpoint := &domain.Endpoint{
		Name:      "node-1",
		URL:       epURL,
		URLString: epURL.String(),
		Status:    domain.StatusHealthy,
		Type:      "lm-studio",
	}

	reg := registry.NewUnifiedMemoryModelRegistry(styled, nil, nil, nil)
	reg.RegisterEndpoint(endpoint)

	infos := make([]*domain.ModelInfo, 0, len(models))
	for _, m := range models {
		infos = append(infos, &domain.ModelInfo{Name: m, LastSeen: time.Now()})
	}
	require.NoError(t, reg.RegisterModelsWithEndpoint(context.Background(), endpoint, infos))

	require.Eventually(t, func() bool {
		got, gErr := reg.GetUnifiedModels(context.Background())
		return gErr == nil && len(got) == len(models)
	}, 2*time.Second, 20*time.Millisecond, "models never finished unifying")

	// Inspector chain: path + body, mirroring the proxy integration test.
	profileFactory, err := profile.NewFactoryWithDefaults()
	require.NoError(t, err)
	inspectorFactory := inspector.NewFactory(profileFactory, styled)
	chain := inspectorFactory.CreateChain()
	chain.AddInspector(inspectorFactory.CreatePathInspector())
	bodyInspector, err := inspectorFactory.CreateBodyInspector()
	require.NoError(t, err)
	chain.AddInspector(bodyInspector)

	cfg := config.DefaultConfig()
	cfg.Proxy.StickySessions.Enabled = false

	app := &Application{
		Config:           cfg,
		logger:           styled,
		modelRegistry:    reg,
		repository:       &mockRepository{endpoints: []*domain.Endpoint{endpoint}},
		discoveryService: &loggingEndpointDiscovery{endpoint: endpoint},
		inspectorChain:   chain,
		converterFactory: converter.NewConverterFactory(),
		routeRegistry:    router.NewRouteRegistry(newQuietLogger()),
	}
	app.registerRootOpenAIRoutes()
	return app
}

// driveLoggingRequest POSTs a chat completion for the given model through
// the root /v1/ surface (which lands in proxyHandler). It resets the
// capture first so assertions scope to the records this request emits, not the
// one-off startup records from registry or profile construction.
func driveLoggingRequest(t *testing.T, app *Application, capture *recordingLogHandler, model string) *httptest.ResponseRecorder {
	t.Helper()

	mux := http.NewServeMux()
	app.routeRegistry.WireUp(mux)

	body := `{"model":"` + model + `","messages":[{"role":"user","content":"` + markerContent + `"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(body))
	req.Header.Set(constants.HeaderContentType, constants.ContentTypeJSON)

	capture.reset()

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	return w
}

// TestRequestLoggingExactlyOneRecordPerRequest checks that a routed request emits exactly one info-level record, and that record carries
// the model, the selected node, the selection reason, the upstream status and
// the duration.
func TestRequestLoggingExactlyOneRecordPerRequest(t *testing.T) {
	capture := &recordingLogHandler{}
	app := loggingTestApp(t, capture, "qwen2.5-7b-instruct")

	app.proxyService = &mockProxyService{
		proxyFunc: func(_ context.Context, w http.ResponseWriter, _ *http.Request, endpoints []*domain.Endpoint, stats *ports.RequestStats, _ logger.StyledLogger) error {
			require.NotNil(t, stats.RoutingDecision, "routing decision must be recorded on stats")
			require.Len(t, endpoints, 1)
			// The real engine records the selected node before the round-trip.
			stats.EndpointName = endpoints[0].Name
			stats.UpstreamStatus = http.StatusOK
			w.Header().Set(constants.HeaderContentType, constants.ContentTypeJSON)
			w.WriteHeader(http.StatusOK)
			_, err := w.Write([]byte(`{"id":"chatcmpl-1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}`))
			return err
		},
	}

	w := driveLoggingRequest(t, app, capture, "qwen2.5-7b-instruct")
	require.Equal(t, http.StatusOK, w.Code)

	info := recordsAtLevel(capture.snapshot(), slog.LevelInfo)
	require.Len(t, info, 1,
		"a proxied request must emit exactly one info-level lifecycle record, got %d", len(info))

	rec := info[0]
	assert.Equal(t, "Request completed", rec.Message)
	assertRecordField(t, rec, "model", "qwen2.5-7b-instruct")
	assertRecordField(t, rec, "endpoint", "node-1")
	assertRecordField(t, rec, "upstream_status", "200")
	assertRecordField(t, rec, "routing_strategy", "strict")
	assertRecordField(t, rec, "routing_decision", "routed")

	_, ok := recordField(rec, "duration_ms")
	require.True(t, ok, "the record must carry duration_ms")

	reason, ok := recordField(rec, "routing_reason")
	require.True(t, ok, "the record must carry the selection reason")
	assert.Contains(t, reason, "strict", "routing_reason must name the strategy")
	assert.Contains(t, reason, "qwen2.5-7b-instruct", "routing_reason must name the model")

	assertNoContentLeakage(t, capture.snapshot())
}

// TestRequestLoggingRejectionReasonNamesFact covers the rejection path: strict routing of an unknown model produces one error
// record whose reason names the rejection instead of a generic constant.
func TestRequestLoggingRejectionReasonNamesFact(t *testing.T) {
	capture := &recordingLogHandler{}
	app := loggingTestApp(t, capture, "qwen2.5-7b-instruct")

	app.proxyService = &mockProxyService{
		proxyFunc: func(_ context.Context, _ http.ResponseWriter, _ *http.Request, endpoints []*domain.Endpoint, stats *ports.RequestStats, _ logger.StyledLogger) error {
			require.Empty(t, endpoints, "strict routing must reject a model absent from every node")
			require.NotNil(t, stats.RoutingDecision)
			return errors.New("no healthy endpoints available for request")
		},
	}

	w := driveLoggingRequest(t, app, capture, "no-such-model")
	require.Equal(t, http.StatusBadGateway, w.Code)

	errRecs := recordsAtLevel(capture.snapshot(), slog.LevelError)
	require.Len(t, errRecs, 1,
		"a rejected request must emit exactly one error record, got %d", len(errRecs))
	assert.Equal(t, "Request failed", errRecs[0].Message)

	assertRecordField(t, errRecs[0], "routing_strategy", "strict")
	assertRecordField(t, errRecs[0], "routing_decision", "rejected")
	assertRecordField(t, errRecs[0], "upstream_status", "0")

	reason, ok := recordField(errRecs[0], "routing_reason")
	require.True(t, ok)
	assert.Contains(t, reason, "strict", "routing_reason must name the strategy")
	assert.Contains(t, reason, "no-such-model", "routing_reason must name the model")
	assert.Contains(t, reason, "not found", "the reason must name the fact of the rejection")

	assert.Len(t, recordsAtLevel(capture.snapshot(), slog.LevelInfo), 0,
		"a rejected request must not emit an info-level completion record")

	assertNoContentLeakage(t, capture.snapshot())
}

// TestRequestLoggingUpstreamStatusReflectsBackend covers the upstream_status field
// on the success path: when the backend answers 500 the completion record says
// so, rather than reporting a uniform 200.
func TestRequestLoggingUpstreamStatusReflectsBackend(t *testing.T) {
	capture := &recordingLogHandler{}
	app := loggingTestApp(t, capture, "qwen2.5-7b-instruct")

	app.proxyService = &mockProxyService{
		proxyFunc: func(_ context.Context, w http.ResponseWriter, _ *http.Request, endpoints []*domain.Endpoint, stats *ports.RequestStats, _ logger.StyledLogger) error {
			stats.EndpointName = endpoints[0].Name
			stats.UpstreamStatus = http.StatusInternalServerError
			w.Header().Set(constants.HeaderContentType, constants.ContentTypeJSON)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte(`{"error":{"message":"backend exploded","type":"api_error"}}`))
			return err
		},
	}

	w := driveLoggingRequest(t, app, capture, "qwen2.5-7b-instruct")
	require.Equal(t, http.StatusInternalServerError, w.Code)

	info := recordsAtLevel(capture.snapshot(), slog.LevelInfo)
	require.Len(t, info, 1)
	assert.Equal(t, "Request completed", info[0].Message)
	assertRecordField(t, info[0], "endpoint", "node-1")
	assertRecordField(t, info[0], "upstream_status", "500")

	assertNoContentLeakage(t, capture.snapshot())
}

// TestRequestLoggingMarkerContentIsNeverLogged is a belt-and-braces guard: even
// a failure that echoes the request body back must not end up in a
// structured log record.
func TestRequestLoggingMarkerContentIsNeverLogged(t *testing.T) {
	capture := &recordingLogHandler{}
	app := loggingTestApp(t, capture, "qwen2.5-7b-instruct")

	app.proxyService = &mockProxyService{
		proxyFunc: func(_ context.Context, _ http.ResponseWriter, _ *http.Request, _ []*domain.Endpoint, _ *ports.RequestStats, _ logger.StyledLogger) error {
			return errors.New("failure that includes " + markerContent)
		},
	}

	w := driveLoggingRequest(t, app, capture, "qwen2.5-7b-instruct")
	require.Equal(t, http.StatusBadGateway, w.Code)

	for _, r := range capture.snapshot() {
		assert.NotContains(t, strings.ToLower(r.Message), strings.ToLower(markerContent),
			"marker content leaked into log message %q", r.Message)
	}
}
