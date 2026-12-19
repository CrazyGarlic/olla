package handlers

// Conformance suite for the root /v1/models listing.
//
// It runs on every `go test ./...`, needs no real LM Studio node and touches no
// non-loopback address, so a change that quietly reintroduces a stripped field
// fails the build rather than reaching a client.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/converter"
	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/logger"
	"github.com/thushan/olla/internal/router"
	"github.com/thushan/olla/test/fakelmstudio"
)

// rootOpenAITestApp builds an Application backed by an in-memory registry holding the
// given models on one healthy LM Studio endpoint.
func rootOpenAITestApp(t *testing.T, models ...string) *Application {
	t.Helper()

	log, _, _ := logger.New(&logger.Config{Level: "error", Theme: "default"})
	styled := logger.NewPlainStyledLogger(log)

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

	// Unification is asynchronous; the registry tests poll the same way.
	require.Eventually(t, func() bool {
		got, gErr := reg.GetUnifiedModels(context.Background())
		return gErr == nil && len(got) == len(models)
	}, 2*time.Second, 20*time.Millisecond, "models never finished unifying")

	return &Application{
		modelRegistry:    reg,
		repository:       &mockRepository{endpoints: []*domain.Endpoint{endpoint}},
		converterFactory: converter.NewConverterFactory(),
		logger:           styled,
	}
}

// TestRootModelsServedAtRootPath checks the path is /v1/models
// with no /olla/ prefix and no provider segment.
func TestRootModelsServedAtRootPath(t *testing.T) {
	log, _, _ := logger.New(&logger.Config{Level: "error", Theme: "default"})
	app := rootOpenAITestApp(t, "qwen2.5-7b-instruct")
	app.routeRegistry = router.NewRouteRegistry(logger.NewPlainStyledLogger(log))

	app.registerRootOpenAIRoutes()

	mux := http.NewServeMux()
	app.routeRegistry.WireUp(mux)

	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code, "GET /v1/models must be served at the root path")
	assert.Contains(t, w.Header().Get("Content-Type"), "application/json")
}

// TestRootModelsMatchesLMStudioShape checks the key set equals the
// recorded fixture's, with no key added, dropped or renamed.
func TestRootModelsMatchesLMStudioShape(t *testing.T) {
	fixture, err := fakelmstudio.LoadFixture("models.json")
	require.NoError(t, err, "the recorded LM Studio fixture is the reference for this test")

	app := rootOpenAITestApp(t, "qwen2.5-7b-instruct", "llama-3.2-3b-instruct")

	w := httptest.NewRecorder()
	app.rootOpenAIModelsHandler(w, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	require.Equal(t, http.StatusOK, w.Code)

	report, err := fakelmstudio.CompareKeys(fixture, w.Body.Bytes(), fakelmstudio.Options{})
	require.NoError(t, err)

	if !report.OK() {
		t.Fatalf("GET /v1/models does not match the recorded LM Studio shape.\n"+
			"Offending fields: %v\n%s\n"+
			"Either the root listing regressed, or LM Studio's shape changed and the fixture needs re-recording.",
			report.Fields(), report)
	}
}

// TestRootModelsStripsExtraFields names each stripped field so a
// failure says which one came back.
func TestRootModelsStripsExtraFields(t *testing.T) {
	app := rootOpenAITestApp(t, "qwen2.5-7b-instruct")

	w := httptest.NewRecorder()
	app.rootOpenAIModelsHandler(w, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	require.Equal(t, http.StatusOK, w.Code)

	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))

	data, ok := body["data"].([]any)
	require.True(t, ok, "response has no data array")
	require.NotEmpty(t, data, "response listed no models, so the strip assertion would be vacuous")

	for _, field := range RootStrippedFields() {
		assert.NotContains(t, body, field,
			"stripped field %q reappeared at the top level of GET /v1/models", field)

		for i, entry := range data {
			elem, isObj := entry.(map[string]any)
			require.True(t, isObj, "data[%d] is not an object", i)
			assert.NotContains(t, elem, field,
				"stripped field %q reappeared in data[%d] of GET /v1/models", field, i)
		}
	}
}

// TestRootModelsConformanceCatchesRegression proves the comparator works. Rather than
// mutate production code, it feeds the comparator a response with available_on
// re-added and asserts the comparator both fails and names the field. Without
// this, a comparator that silently passed everything would look like a green
// conformance suite.
func TestRootModelsConformanceCatchesRegression(t *testing.T) {
	fixture, err := fakelmstudio.LoadFixture("models.json")
	require.NoError(t, err)

	regressed := []byte(`{"object":"list","data":[` +
		`{"id":"qwen2.5-7b-instruct","object":"model","owned_by":"olla","available_on":["node-1"]}]}`)

	report, err := fakelmstudio.CompareKeys(fixture, regressed, fakelmstudio.Options{})
	require.NoError(t, err)

	require.False(t, report.OK(), "the conformance comparator failed to notice a re-added field")
	assert.True(t, slices.Contains(report.Fields(), "data[].available_on"),
		"the failure must name available_on, got %v", report.Fields())
	assert.Contains(t, report.String(), "available_on")
}

// TestRootModelsIDsAreRoutable guards the interaction between the projection and
// routing: an id a client reads from the listing has to be one it can then request.
func TestRootModelsIDsAreRoutable(t *testing.T) {
	app := rootOpenAITestApp(t, "qwen2.5-7b-instruct")

	w := httptest.NewRecorder()
	app.rootOpenAIModelsHandler(w, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	require.Equal(t, http.StatusOK, w.Code)

	var resp lmStudioModelsResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Len(t, resp.Data, 1)

	assert.Equal(t, "model", resp.Data[0].Object)
	assert.NotEmpty(t, resp.Data[0].ID, "an empty id cannot be routed")
	assert.Equal(t, lmStudioOwnedBy, resp.Data[0].OwnedBy,
		"owned_by must be LM Studio's value, not %q", "olla")
}

// TestRootModelsIsOfflineOnly checks every address this suite
// touches is a recorder or loopback, so it stays CI-safe.
func TestRootModelsIsOfflineOnly(t *testing.T) {
	app := rootOpenAITestApp(t, "qwen2.5-7b-instruct")

	endpoints, err := app.repository.GetAll(context.Background())
	require.NoError(t, err)

	for _, ep := range endpoints {
		host := ep.URL.Hostname()
		assert.True(t, host == "127.0.0.1" || host == "localhost" || host == "::1",
			"conformance fixtures must not reference a non-loopback host, got %q", host)
	}
}

// TestProviderModelsPathKeepsFullShape checks the strip is scoped to the
// OpenAI-compatible root path, and the provider path's full view survives for
// debugging.
func TestProviderModelsPathKeepsFullShape(t *testing.T) {
	app := rootOpenAITestApp(t, "qwen2.5-7b-instruct")

	w := httptest.NewRecorder()
	app.lmstudioOpenAIModelsHandler(w, httptest.NewRequest(http.MethodGet, "/olla/lmstudio/v1/models", nil))
	require.Equal(t, http.StatusOK, w.Code)

	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))

	data, ok := body["data"].([]any)
	require.True(t, ok)
	require.NotEmpty(t, data)

	entry, ok := data[0].(map[string]any)
	require.True(t, ok)

	// `created` is exactly what the root path strips. Its presence here proves
	// the two paths really are shaped differently and that the provider path
	// was not accidentally narrowed too.
	assert.Contains(t, entry, "created",
		"the provider path must keep its full shape so it stays useful for debugging")
	assert.Equal(t, "olla", entry["owned_by"])
}

// TestRootErrorBodyIsOpenAIShaped: an OpenAI client cannot parse a text/plain
// error, which is what http.Error would have produced.
func TestRootErrorBodyIsOpenAIShaped(t *testing.T) {
	w := httptest.NewRecorder()
	writeOpenAIError(w, http.StatusInternalServerError, "Failed to list models.")

	assert.Contains(t, w.Header().Get("Content-Type"), "application/json")

	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))

	errObj, ok := body["error"].(map[string]any)
	require.True(t, ok, "error body must nest under an \"error\" object")
	assert.Contains(t, errObj, "message")
	assert.Contains(t, errObj, "type")
	assert.Contains(t, errObj, "code")
}

// TestRootErrorBodyLeaksNothing: an internal failure must not put
// node addresses or model names on the wire.
func TestRootErrorBodyLeaksNothing(t *testing.T) {
	app := &Application{
		// A registry that is not the unified implementation makes
		// getRoutableModels fail, which is the path under test.
		modelRegistry:    &mockModelRegistry{},
		repository:       &mockRepository{},
		converterFactory: converter.NewConverterFactory(),
		logger:           newQuietLogger(),
	}

	w := httptest.NewRecorder()
	app.rootOpenAIModelsHandler(w, httptest.NewRequest(http.MethodGet, "/v1/models", nil))

	require.Equal(t, http.StatusInternalServerError, w.Code)
	body := w.Body.String()
	assert.NotContains(t, strings.ToLower(body), "registry",
		"the internal error text must stay in the log, not the response")
	assert.NotContains(t, body, "127.0.0.1")
}

func newQuietLogger() logger.StyledLogger {
	log, _, _ := logger.New(&logger.Config{Level: "error", Theme: "default"})
	return logger.NewPlainStyledLogger(log)
}

// mockModelRegistry is a minimal ModelRegistry implementation that always fails
// GetUnifiedModels, which is the path under test in TestRootErrorBodyLeaksNothing.
type mockModelRegistry struct{}

func (m *mockModelRegistry) RegisterModel(ctx context.Context, endpointURL string, model *domain.ModelInfo) error {
	return nil
}
func (m *mockModelRegistry) RegisterModels(ctx context.Context, endpointURL string, models []*domain.ModelInfo) error {
	return nil
}
func (m *mockModelRegistry) GetModelsForEndpoint(ctx context.Context, endpointURL string) ([]*domain.ModelInfo, error) {
	return nil, nil
}
func (m *mockModelRegistry) GetEndpointsForModel(ctx context.Context, modelName string) ([]string, error) {
	return nil, nil
}
func (m *mockModelRegistry) IsModelAvailable(ctx context.Context, modelName string) bool {
	return false
}
func (m *mockModelRegistry) GetAllModels(ctx context.Context) (map[string][]*domain.ModelInfo, error) {
	return nil, nil
}
func (m *mockModelRegistry) GetEndpointModelMap(ctx context.Context) (map[string]*domain.EndpointModels, error) {
	return nil, nil
}
func (m *mockModelRegistry) RemoveEndpoint(ctx context.Context, endpointURL string) error { return nil }
func (m *mockModelRegistry) GetStats(ctx context.Context) (domain.RegistryStats, error) {
	return domain.RegistryStats{}, nil
}
func (m *mockModelRegistry) ModelsToString(models []*domain.ModelInfo) string    { return "" }
func (m *mockModelRegistry) ModelsToStrings(models []*domain.ModelInfo) []string { return nil }
func (m *mockModelRegistry) GetModelsByCapability(ctx context.Context, capability string) ([]*domain.UnifiedModel, error) {
	return nil, nil
}
func (m *mockModelRegistry) GetRoutableEndpointsForModel(ctx context.Context, modelName string, healthyEndpoints []*domain.Endpoint) ([]*domain.Endpoint, *domain.ModelRoutingDecision, error) {
	return nil, nil, nil
}
