package discovery

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/thushan/olla/internal/adapter/cooldown"
	"github.com/thushan/olla/internal/core/domain"
)

// the mock client lists model-1 and model-2 on a good scan
func cooldownScanFixture(t *testing.T) (*ModelDiscoveryService, *mockDiscoveryClient, *mockModelRegistry, *cooldown.Store, *domain.Endpoint) {
	t.Helper()
	endpoint := createMockEndpoint("http://localhost:1234", "box-b")
	client := &mockDiscoveryClient{discoveryErrors: map[string]error{}}
	reg := &mockModelRegistry{}
	svc := NewModelDiscoveryService(client, &mockEndpointRepository{}, reg, DiscoveryConfig{Timeout: 5 * time.Second}, createTestLogger())
	store := cooldown.NewStore()
	svc.SetCooldownStore(store)
	return svc, client, reg, store, endpoint
}

func TestRescan_DropsMarkForModelNoLongerListed(t *testing.T) {
	svc, _, _, store, endpoint := cooldownScanFixture(t)
	store.Set(endpoint.URLString, "model-gone")

	assert.NoError(t, svc.DiscoverEndpoint(context.Background(), endpoint))

	assert.False(t, store.IsCooling(endpoint.URLString, "model-gone"), "G left B's list, so the mark is dropped")
}

func TestRescan_KeepsMarkWhileModelStillListed(t *testing.T) {
	svc, _, _, store, endpoint := cooldownScanFixture(t)
	// still listed (the box may report it as not loaded); unloading is not removal
	store.Set(endpoint.URLString, "model-1")

	assert.NoError(t, svc.DiscoverEndpoint(context.Background(), endpoint))

	assert.True(t, store.IsCooling(endpoint.URLString, "model-1"))
}

func TestRescan_LeavesOtherBoxesMarksAlone(t *testing.T) {
	svc, _, _, store, endpoint := cooldownScanFixture(t)
	store.Set("http://localhost:9999", "model-gone")

	assert.NoError(t, svc.DiscoverEndpoint(context.Background(), endpoint))

	assert.True(t, store.IsCooling("http://localhost:9999", "model-gone"))
}

func TestRescan_FailedScanKeepsMark(t *testing.T) {
	svc, client, _, store, endpoint := cooldownScanFixture(t)
	store.Set(endpoint.URLString, "model-gone")
	client.discoveryErrors[endpoint.URLString] = errors.New("connection refused")

	assert.Error(t, svc.DiscoverEndpoint(context.Background(), endpoint))

	assert.True(t, store.IsCooling(endpoint.URLString, "model-gone"), "a failed scan is not proof G is gone")
}

func TestRescan_FailedRegistrationKeepsMark(t *testing.T) {
	svc, _, reg, store, endpoint := cooldownScanFixture(t)
	store.Set(endpoint.URLString, "model-gone")
	reg.registerError = errors.New("registry down")

	assert.Error(t, svc.DiscoverEndpoint(context.Background(), endpoint))

	assert.True(t, store.IsCooling(endpoint.URLString, "model-gone"))
}
