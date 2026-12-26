package services

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/cooldown"
	"github.com/thushan/olla/internal/adapter/discovery"
	"github.com/thushan/olla/internal/adapter/health"
	"github.com/thushan/olla/internal/adapter/proxy/core"
	"github.com/thushan/olla/internal/config"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/core/ports"
)

// firstSelector always takes the first endpoint, so a test controls the order.
type firstSelector struct{}

func (firstSelector) Select(_ context.Context, eps []*domain.Endpoint) (*domain.Endpoint, error) {
	return eps[0], nil
}
func (firstSelector) Name() string                          { return "first" }
func (firstSelector) IncrementConnections(*domain.Endpoint) {}
func (firstSelector) DecrementConnections(*domain.Endpoint) {}

func staticRepoFor(t *testing.T, endpoints ...config.EndpointConfig) *discovery.StaticEndpointRepository {
	t.Helper()
	repo := discovery.NewStaticEndpointRepository()
	require.NoError(t, repo.LoadFromConfig(context.Background(), endpoints))
	return repo
}

// A refused connection on B, from a request for a different model, makes the proxy
// write B offline straight to the repository. That path never reaches the health
// checker's callback, so it must clear B's marks itself.
func TestProxyOfflineWrite_ClearsMarksOfThatBoxOnly(t *testing.T) {
	repo := staticRepoFor(t,
		config.EndpointConfig{Name: "box-b", URL: "http://127.0.0.1:19001", Type: "lm-studio"},
		config.EndpointConfig{Name: "box-c", URL: "http://127.0.0.1:19002", Type: "lm-studio"},
	)
	all, err := repo.GetAll(context.Background())
	require.NoError(t, err)
	byName := map[string]*domain.Endpoint{}
	for _, ep := range all {
		byName[ep.Name] = ep
	}
	b, c := byName["box-b"], byName["box-c"]

	store := cooldown.NewStore()
	store.Set(b.URLString, "model-g")
	store.Set(c.URLString, "model-g")

	adapter := &endpointRepositoryAdapter{repo: repo, cooldowns: store}
	retry := core.NewRetryHandler(adapter, newTestLogger())

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"model-h"}`))
	stats := &ports.RequestStats{Model: "model-h"} // not the cooling model
	proxyFunc := func(_ context.Context, w http.ResponseWriter, _ *http.Request, ep *domain.Endpoint, _ *ports.RequestStats) error {
		if ep.Name == "box-b" {
			return syscall.ECONNREFUSED
		}
		w.WriteHeader(http.StatusOK)
		return nil
	}

	rec := httptest.NewRecorder()
	err = retry.ExecuteWithRetry(context.Background(), rec, req, []*domain.Endpoint{b, c}, firstSelector{}, stats, proxyFunc)

	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, rec.Code, "the call failed over to the other box")
	assert.False(t, store.IsCooling(b.URLString, "model-g"), "B went offline, so its mark is dropped")
	assert.True(t, store.IsCooling(c.URLString, "model-g"), "C is still up and keeps its mark")
}

func TestProxyOfflineWrite_RoutableStatusKeepsMarks(t *testing.T) {
	repo := staticRepoFor(t, config.EndpointConfig{Name: "box-b", URL: "http://127.0.0.1:19001", Type: "lm-studio"})
	all, _ := repo.GetAll(context.Background())
	store := cooldown.NewStore()
	store.Set(all[0].URLString, "model-g")
	adapter := &endpointRepositoryAdapter{repo: repo, cooldowns: store}

	up := *all[0]
	up.Status = domain.StatusHealthy
	require.NoError(t, adapter.UpdateEndpointStatus(context.Background(), &up))
	assert.True(t, store.IsCooling(all[0].URLString, "model-g"))

	// no store wired: still writes, no panic
	bare := &endpointRepositoryAdapter{repo: repo}
	down := *all[0]
	down.Status = domain.StatusOffline
	require.NoError(t, bare.UpdateEndpointStatus(context.Background(), &down))
}

// The real health checker sees B go routable to offline and fires the callback the
// discovery service installs, which drops B's marks.
func TestHealthChecker_RoutableToOfflineDropsMarks(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(up.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))

	repo := staticRepoFor(t,
		config.EndpointConfig{Name: "box-b", URL: srv.URL, Type: "lm-studio", CheckInterval: 5 * time.Second, CheckTimeout: time.Second},
		config.EndpointConfig{Name: "box-c", URL: up.URL, Type: "lm-studio", CheckInterval: 5 * time.Second, CheckTimeout: time.Second},
	)
	all, _ := repo.GetAll(context.Background())
	urls := map[string]string{}
	for _, ep := range all {
		urls[ep.Name] = ep.URLString
	}

	store := cooldown.NewStore()
	svc := &DiscoveryService{logger: newTestLogger(), endpointRepo: repo}
	svc.SetCooldownStore(store)

	checker := health.NewHTTPHealthCheckerWithDefaults(repo, newTestLogger())
	checker.SetUnhealthyCallback(health.UnhealthyCallbackFunc(svc.onEndpointUnhealthy))
	ctx := context.Background()
	require.NoError(t, checker.StartChecking(ctx))
	t.Cleanup(func() { _ = checker.StopChecking(ctx) })

	// first pass: both boxes become routable
	require.NoError(t, checker.RunHealthCheck(ctx, true))
	require.Eventually(t, func() bool {
		routable, _ := repo.GetRoutable(ctx)
		return len(routable) == 2
	}, 5*time.Second, 20*time.Millisecond, "both boxes should become routable")

	store.Set(urls["box-b"], "model-g")
	store.Set(urls["box-c"], "model-g")

	// B stops answering; the next forced pass sees routable to not routable
	srv.Close()
	require.Eventually(t, func() bool {
		_ = checker.RunHealthCheck(ctx, true)
		return !store.IsCooling(urls["box-b"], "model-g")
	}, 10*time.Second, 100*time.Millisecond, "B's mark should drop once the health check sees it offline")
	assert.True(t, store.IsCooling(urls["box-c"], "model-g"), "C stayed up and keeps its mark")
}
