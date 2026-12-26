package services

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/thushan/olla/internal/adapter/cooldown"
	"github.com/thushan/olla/internal/core/domain"
)

func TestDiscoveryService_ClearCooldownsDropsAllOfTheBoxOnly(t *testing.T) {
	store := cooldown.NewStore()
	store.Set("http://192.168.1.11:1234", "model-g")
	store.Set("http://192.168.1.11:1234", "model-h")
	store.Set("http://192.168.1.12:1234", "model-g")

	s := &DiscoveryService{logger: newTestLogger()}
	s.SetCooldownStore(store)

	s.clearCooldowns(&domain.Endpoint{Name: "b", URLString: "http://192.168.1.11:1234"})

	assert.False(t, store.IsCooling("http://192.168.1.11:1234", "model-g"))
	assert.False(t, store.IsCooling("http://192.168.1.11:1234", "model-h"))
	assert.True(t, store.IsCooling("http://192.168.1.12:1234", "model-g"), "another box keeps its mark")
}

func TestDiscoveryService_ClearCooldownsWithoutStoreIsNoOp(t *testing.T) {
	s := &DiscoveryService{logger: newTestLogger()}
	s.clearCooldowns(&domain.Endpoint{Name: "b", URLString: "http://192.168.1.11:1234"})
	s.clearCooldowns(nil)
}
