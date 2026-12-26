package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/cooldown"
	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/router"
)

// coolRepo is the endpoint repository the cooldown tests need: the full list and
// the healthy subset. Anything else would panic, which is a useful tripwire.
type coolRepo struct {
	domain.EndpointRepository
	all     []*domain.Endpoint
	offline map[string]bool // endpoint name -> not healthy
}

func (r *coolRepo) GetAll(context.Context) ([]*domain.Endpoint, error) { return r.all, nil }

func (r *coolRepo) GetHealthy(context.Context) ([]*domain.Endpoint, error) {
	var out []*domain.Endpoint
	for _, ep := range r.all {
		if !r.offline[ep.Name] {
			out = append(out, ep)
		}
	}
	return out, nil
}

// coolWorld is boxes with named model lists over a real unified registry, for
// tests that call the selection functions directly (no inference backend).
type coolWorld struct {
	app   *Application
	store *cooldown.Store
	repo  *coolRepo
	eps   map[string]*domain.Endpoint
}

func newCoolWorld(t *testing.T, boxes map[string][]string) *coolWorld {
	t.Helper()
	log := &mockStyledLogger{}
	reg := registry.NewUnifiedMemoryModelRegistry(log, nil, nil, nil)
	repo := &coolRepo{offline: map[string]bool{}}
	eps := map[string]*domain.Endpoint{}

	i := 0
	for name, models := range boxes {
		i++
		raw := "http://192.168.1." + string(rune('0'+i)) + "0:1234"
		u, err := url.Parse(raw)
		require.NoError(t, err)
		ep := &domain.Endpoint{Name: name, URL: u, URLString: raw, Status: domain.StatusHealthy, Type: "lm-studio"}
		eps[name] = ep
		repo.all = append(repo.all, ep)

		infos := make([]*domain.ModelInfo, 0, len(models))
		for _, m := range models {
			infos = append(infos, &domain.ModelInfo{Name: m, LastSeen: time.Now()})
		}
		reg.RegisterEndpoint(ep)
		require.NoError(t, reg.RegisterModelsWithEndpoint(context.Background(), ep, infos))
	}

	store := cooldown.NewStore()
	app := &Application{
		logger:           log,
		modelRegistry:    reg,
		aliasResolver:    registry.NewAliasResolver(nil, log),
		repository:       repo,
		discoveryService: &mockDiscoveryServiceWithHealthy{endpoints: repo.all},
		cooldowns:        store,
	}
	return &coolWorld{app: app, store: store, repo: repo, eps: eps}
}

func (w *coolWorld) cool(node, model string) {
	w.store.Set(w.eps[node].URLString, model)
}

// route runs endpoint selection for a request naming model, over every box.
func (w *coolWorld) route(t *testing.T, model string) ([]string, *domain.RequestProfile) {
	t.Helper()
	profile := domain.NewRequestProfile("/v1/chat/completions")
	profile.ModelName = model
	got := w.app.filterEndpointsByProfile(w.repo.all, profile, &mockStyledLogger{})
	names := make([]string, 0, len(got))
	for _, ep := range got {
		names = append(names, ep.Name)
	}
	return names, profile
}

func rewriteOf(profile *domain.RequestProfile) map[string]string {
	raw, ok := profile.InspectionMeta.Load(constants.ContextModelAliasMapKey)
	if !ok {
		return nil
	}
	m, _ := raw.(map[string]string)
	return m
}

func TestCooldown_ModelOnTwoBoxes_OnlyTheOtherBoxIsChosen(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g", "model-h"}, "box-c": {"model-g"}})
	w.cool("box-b", "model-g")

	got, _ := w.route(t, "model-g")
	assert.Equal(t, []string{"box-c"}, got)

	// other models on the cooling box are untouched
	got, _ = w.route(t, "model-h")
	assert.Equal(t, []string{"box-b"}, got)
}

func TestCooldown_ModelOnlyOnCoolingBox_NoEndpoints(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g"}, "box-c": {"model-h"}})
	w.cool("box-b", "model-g")

	got, profile := w.route(t, "model-g")

	assert.Empty(t, got)
	require.NotNil(t, profile.RoutingDecision)
	assert.Equal(t, http.StatusNotFound, profile.RoutingDecision.StatusCode, "answers like a model no node has")
}

func TestCooldown_FamilyNameSkipsCoolingBoxBuild(t *testing.T) {
	// G on B, G' (another build of the family) on C
	w := newCoolWorld(t, map[string][]string{"box-b": {"Qwen4-35B-Unbound"}, "box-c": {"qwen4-35b-a3b-unbound"}})
	w.cool("box-b", "Qwen4-35B-Unbound")

	got, profile := w.route(t, "qwen4-35b")

	assert.Equal(t, []string{"box-c"}, got)
	assert.Equal(t, map[string]string{w.eps["box-c"].URLString: "qwen4-35b-a3b-unbound"}, rewriteOf(profile))
}

func TestCooldown_FamilyNameFallsThroughToNextBuildOnSameBox(t *testing.T) {
	// B holds G (sorts first, cooling) and G2
	w := newCoolWorld(t, map[string][]string{"box-b": {"Qwen4-35B-Unbound", "qwen4-35b-a3b-unbound"}, "box-c": {"Qwen4-35B-Unbound"}})
	w.cool("box-b", "Qwen4-35B-Unbound")

	got, profile := w.route(t, "qwen4-35b")

	assert.ElementsMatch(t, []string{"box-b", "box-c"}, got)
	rewrite := rewriteOf(profile)
	assert.Equal(t, "qwen4-35b-a3b-unbound", rewrite[w.eps["box-b"].URLString], "B gets its other build")
	assert.Equal(t, "Qwen4-35B-Unbound", rewrite[w.eps["box-c"].URLString])
}

func TestCooldown_FamilyNameWithEveryBuildCooling_NoEndpoints(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"Qwen4-35B-Unbound"}})
	w.cool("box-b", "Qwen4-35B-Unbound")

	got, _ := w.route(t, "qwen4-35b")

	assert.Empty(t, got)
}

func TestCooldown_ConfiguredAliasSkipsCoolingPair(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g", "model-g2"}, "box-c": {"model-g"}})
	w.app.aliasResolver = registry.NewAliasResolver(map[string][]string{"gee": {"model-g", "model-g2"}}, &mockStyledLogger{})
	w.cool("box-b", "model-g")

	got, profile := w.route(t, "gee")

	assert.ElementsMatch(t, []string{"box-b", "box-c"}, got)
	assert.Equal(t, "model-g2", rewriteOf(profile)[w.eps["box-b"].URLString])
}

func TestCooldown_FallbackPathsNeverReturnTheCoolingNode(t *testing.T) {
	endpoint1, _ := url.Parse("http://localhost:11434")
	endpoint2, _ := url.Parse("http://localhost:11435")
	endpoints := []*domain.Endpoint{
		{Name: "box-b", URL: endpoint1, URLString: "http://localhost:11434", Type: domain.ProfileOllama},
		{Name: "box-c", URL: endpoint2, URLString: "http://localhost:11435", Type: domain.ProfileOllama},
	}
	log := &mockStyledLogger{}
	store := cooldown.NewStore()
	store.Set("http://localhost:11434", "gpt-4")
	names := func(eps []*domain.Endpoint) []string {
		out := make([]string, 0, len(eps))
		for _, ep := range eps {
			out = append(out, ep.Name)
		}
		return out
	}

	t.Run("model not found falls back to every compatible endpoint", func(t *testing.T) {
		app := &Application{logger: log, cooldowns: store, modelRegistry: &mockSimpleModelRegistry{endpointsForModel: map[string][]string{}}}
		profile := &domain.RequestProfile{Path: "/v1/chat/completions", ModelName: "gpt-4", SupportedBy: []string{domain.ProfileOllama}}

		assert.Equal(t, []string{"box-c"}, names(app.filterEndpointsByProfile(endpoints, profile, log)))
	})

	t.Run("no compatible endpoint falls back to all endpoints", func(t *testing.T) {
		// no registry, so only the profile stage runs and it falls back to everything
		app := &Application{logger: log, cooldowns: store}
		profile := &domain.RequestProfile{Path: "/api/chat", ModelName: "gpt-4", SupportedBy: []string{domain.ProfileLmStudio}}

		assert.Equal(t, []string{"box-c"}, names(app.filterEndpointsByProfile(endpoints, profile, log)))
	})

	t.Run("no cooldowns leaves the list alone", func(t *testing.T) {
		app := &Application{logger: log, cooldowns: cooldown.NewStore()}
		profile := &domain.RequestProfile{Path: "/api/chat", ModelName: "gpt-4", SupportedBy: []string{domain.ProfileLmStudio}}

		assert.Len(t, app.filterEndpointsByProfile(endpoints, profile, log), 2)
	})
}

func TestCooldown_ListingsDropModelsNoHealthyNonCoolingBoxHas(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{
		"box-b": {"only-on-b", "on-b-and-c", "on-b-and-offline"},
		"box-c": {"on-b-and-c"},
		"box-d": {"on-b-and-offline"},
	})
	w.repo.offline["box-d"] = true
	w.cool("box-b", "only-on-b")
	w.cool("box-b", "on-b-and-c")
	w.cool("box-b", "on-b-and-offline")

	unified, err := w.app.modelRegistry.(*registry.UnifiedMemoryModelRegistry).GetUnifiedModels(context.Background())
	require.NoError(t, err)
	listed, err := w.app.filterModelsByHealth(context.Background(), unified)
	require.NoError(t, err)

	var ids []string
	for _, m := range listed {
		ids = append(ids, m.ID)
	}
	assert.Equal(t, []string{"on-b-and-c"}, ids,
		"G stays only while a healthy box that is not cooling it has it")
}

func TestCooldown_ListingsKeepEverythingWithoutMarks(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g", "model-h"}})

	unified, _ := w.app.modelRegistry.(*registry.UnifiedMemoryModelRegistry).GetUnifiedModels(context.Background())
	listed, err := w.app.filterModelsByHealth(context.Background(), unified)
	require.NoError(t, err)
	assert.Len(t, listed, 2)
}

func (w *coolWorld) call(method, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, CooldownPath, strings.NewReader(body))
	rec := httptest.NewRecorder()
	w.app.cooldownHandler(rec, req)
	return rec
}

func TestCooldownHandler_SetThenRepeatKeepsFirstSince(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g"}})
	body := `{"node":"box-b","model":"model-g"}`

	first := w.call(http.MethodPost, body)
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	var a, b cooldownMark
	require.NoError(t, json.Unmarshal(first.Body.Bytes(), &a))
	assert.Equal(t, "box-b", a.Node)
	assert.Equal(t, "model-g", a.Model)
	since, err := time.Parse(time.RFC3339, a.Since)
	require.NoError(t, err)
	assert.Equal(t, time.UTC, since.Location(), "since is UTC")

	time.Sleep(1100 * time.Millisecond) // RFC3339 has second resolution
	second := w.call(http.MethodPost, body)
	require.Equal(t, http.StatusOK, second.Code)
	require.NoError(t, json.Unmarshal(second.Body.Bytes(), &b))
	assert.Equal(t, a.Since, b.Since)
	assert.True(t, w.store.IsCooling(w.eps["box-b"].URLString, "model-g"))
}

func TestCooldownHandler_NotFoundAndBadRequest(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g"}})

	cases := []struct {
		name   string
		method string
		body   string
		status int
	}{
		{"unknown node", http.MethodPost, `{"node":"nope","model":"model-g"}`, http.StatusNotFound},
		{"model the node does not list", http.MethodPost, `{"node":"box-b","model":"model-typo"}`, http.StatusNotFound},
		{"bad json", http.MethodPost, `{`, http.StatusBadRequest},
		{"empty node", http.MethodPost, `{"node":"","model":"model-g"}`, http.StatusBadRequest},
		{"empty model", http.MethodPost, `{"node":"box-b"}`, http.StatusBadRequest},
		{"wrong method", http.MethodDelete, ``, http.StatusMethodNotAllowed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := w.call(tc.method, tc.body)
			assert.Equal(t, tc.status, rec.Code, rec.Body.String())
			assert.Equal(t, constants.ContentTypeJSON, rec.Header().Get(constants.HeaderContentType))
			var errBody map[string]string
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errBody))
			assert.NotEmpty(t, errBody["error"])
		})
	}
	assert.Zero(t, w.store.Len(), "a refused request marks nothing")
}

func TestCooldownHandler_ListIsEmptyArrayThenShowsMarks(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g"}})

	empty := w.call(http.MethodGet, "")
	require.Equal(t, http.StatusOK, empty.Code)
	assert.JSONEq(t, `{"cooldowns":[]}`, empty.Body.String(), "an empty list is [] and never null")

	require.Equal(t, http.StatusOK, w.call(http.MethodPost, `{"node":"box-b","model":"model-g"}`).Code)
	listed := w.call(http.MethodGet, "")
	var resp cooldownListResponse
	require.NoError(t, json.Unmarshal(listed.Body.Bytes(), &resp))
	require.Len(t, resp.Cooldowns, 1)
	assert.Equal(t, "box-b", resp.Cooldowns[0].Node)
	assert.Equal(t, "model-g", resp.Cooldowns[0].Model)
	assert.NotEmpty(t, resp.Cooldowns[0].Since)
}

func TestCooldownHandler_NoStoreIsUnavailable(t *testing.T) {
	app := &Application{logger: &mockStyledLogger{}}
	rec := httptest.NewRecorder()
	app.cooldownHandler(rec, httptest.NewRequest(http.MethodGet, CooldownPath, nil))
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
}

func TestNativeModelOn(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"phi4:latest"}, "box-c": {"other"}})
	ctx := context.Background()
	b, c := w.eps["box-b"].URLString, w.eps["box-c"].URLString

	assert.Equal(t, "phi4:latest", w.app.nativeModelOn(ctx, b, "phi4:latest"))
	assert.Empty(t, w.app.nativeModelOn(ctx, c, "phi4:latest"), "the other box does not have it")
	assert.Empty(t, w.app.nativeModelOn(ctx, b, "phi4"))
	assert.Empty(t, w.app.nativeModelOn(ctx, b, ""))
}

func TestCooldownRoute_IsRegisteredForGetAndPost(t *testing.T) {
	app := &Application{logger: &mockStyledLogger{}}
	app.routeRegistry = router.NewRouteRegistry(newQuietLogger())
	app.registerRoutes()

	mux := http.NewServeMux()
	app.routeRegistry.WireUp(mux)
	_, pattern := mux.Handler(httptest.NewRequest(http.MethodPost, CooldownPath, nil))
	assert.Equal(t, CooldownPath, pattern)
}

func TestCooldown_ConfiguredAliasWithEveryBuildCooling_NoEndpoints(t *testing.T) {
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g", "model-g2"}, "box-c": {"model-h"}})
	w.app.aliasResolver = registry.NewAliasResolver(map[string][]string{"gee": {"model-g", "model-g2"}}, &mockStyledLogger{})
	w.cool("box-b", "model-g")
	w.cool("box-b", "model-g2")

	got, profile := w.route(t, "gee")

	assert.Empty(t, got, "must not fall back to every box with the alias name as the model")
	require.NotNil(t, profile.RoutingDecision)
	assert.Equal(t, http.StatusNotFound, profile.RoutingDecision.StatusCode)
}

func TestCooldown_UnresolvableAliasKeepsOldFallback(t *testing.T) {
	// an alias whose builds no box serves is not a cooldown case; behaviour is unchanged
	w := newCoolWorld(t, map[string][]string{"box-b": {"model-g"}})
	w.app.aliasResolver = registry.NewAliasResolver(map[string][]string{"gee": {"model-nobody-has"}}, &mockStyledLogger{})
	w.cool("box-b", "model-g")

	got, _ := w.route(t, "gee")

	assert.Equal(t, []string{"box-b"}, got)
}
