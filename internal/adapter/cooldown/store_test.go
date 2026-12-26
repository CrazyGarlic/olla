package cooldown

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	boxB = "http://192.168.1.11:1234"
	boxC = "http://192.168.1.12:1234"
)

func TestStore_SetKeepsFirstSince(t *testing.T) {
	s := NewStore()
	first := s.Set(boxB, "model-g")
	time.Sleep(2 * time.Millisecond)
	again := s.Set(boxB, "model-g")

	assert.Equal(t, first, again)
	assert.Equal(t, 1, s.Len())
	assert.Equal(t, time.UTC, first.Location())
}

func TestStore_IsCoolingIsPerBoxAndModel(t *testing.T) {
	s := NewStore()
	s.Set(boxB, "model-g")

	assert.True(t, s.IsCooling(boxB, "model-g"))
	assert.False(t, s.IsCooling(boxC, "model-g"), "another box is not cooling")
	assert.False(t, s.IsCooling(boxB, "model-h"), "another model on the box is not cooling")
}

func TestStore_ModelsOnAndList(t *testing.T) {
	s := NewStore()
	s.Set(boxB, "b-model")
	s.Set(boxB, "a-model")
	s.Set(boxC, "c-model")

	assert.Equal(t, []string{"a-model", "b-model"}, s.ModelsOn(boxB))
	assert.Empty(t, s.ModelsOn("http://192.168.1.99:1234"))

	list := s.List()
	require.Len(t, list, 3)
	for i := 1; i < len(list); i++ {
		assert.False(t, list[i].Since.Before(list[i-1].Since), "list must be oldest first")
	}
}

func TestStore_ClearEndpointOnlyDropsThatBox(t *testing.T) {
	s := NewStore()
	s.Set(boxB, "model-g")
	s.Set(boxB, "model-h")
	s.Set(boxC, "model-g")

	assert.Equal(t, 2, s.ClearEndpoint(boxB))
	assert.False(t, s.IsCooling(boxB, "model-g"))
	assert.True(t, s.IsCooling(boxC, "model-g"))
	assert.Equal(t, 0, s.ClearEndpoint(boxB))
}

func TestStore_RetainModelsDropsOnlyUnlisted(t *testing.T) {
	s := NewStore()
	s.Set(boxB, "model-g")
	s.Set(boxB, "model-h")
	s.Set(boxC, "model-g")

	dropped := s.RetainModels(boxB, []string{"model-h", "other"})

	assert.Equal(t, 1, dropped)
	assert.False(t, s.IsCooling(boxB, "model-g"), "g left B's list")
	assert.True(t, s.IsCooling(boxB, "model-h"), "h is still listed")
	assert.True(t, s.IsCooling(boxC, "model-g"), "another box is untouched")
}

func TestStore_RetainModelsWithEmptyListDropsAllOfTheBox(t *testing.T) {
	s := NewStore()
	s.Set(boxB, "model-g")
	assert.Equal(t, 1, s.RetainModels(boxB, nil))
	assert.Equal(t, 0, s.Len())
}

// run under -race (make ready)
func TestStore_ConcurrentUse(t *testing.T) {
	s := NewStore()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 200 {
				model := fmt.Sprintf("m-%d", j%10)
				s.Set(boxB, model)
				s.IsCooling(boxB, model)
				s.ModelsOn(boxB)
				s.List()
				if i%2 == 0 {
					s.RetainModels(boxB, []string{"m-1", "m-2"})
				} else if j%50 == 0 {
					s.ClearEndpoint(boxB)
				}
			}
		}()
	}
	wg.Wait()
	assert.GreaterOrEqual(t, s.Len(), 0)
}
