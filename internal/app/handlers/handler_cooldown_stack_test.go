package handlers

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/cooldown"
	"github.com/thushan/olla/internal/core/constants"
)

// coolStack is a familyStack (real engine, sticky wrapper, slot table and fake
// LM Studio boxes) with the cooldown store and a repository that knows the boxes.
func newCoolStack(t *testing.T, slotLimit int, holds []chan struct{}, boxModels ...string) (*familyStack, *cooldown.Store) {
	t.Helper()
	s := newFamilyStack(t, slotLimit, holds, boxModels...)
	store := cooldown.NewStore()
	s.app.cooldowns = store
	s.app.repository = &coolRepo{all: s.endpoints, offline: map[string]bool{}}
	return s, store
}

func TestCooldownStack_NewRequestsGoOnlyToTheOtherBox(t *testing.T) {
	s, store := newCoolStack(t, 0, nil, buildB, buildB)
	store.Set(s.nodes[0].URL(), buildB)

	for i := range 6 {
		w := s.chat(buildB, fmt.Sprintf("chat-%d", i))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, "box-b", served(w))
	}
	assert.Zero(t, s.nodes[0].ChatRequestCount(), "nothing reached the cooling box")
	assert.Equal(t, 6, s.nodes[1].ChatRequestCount())
}

func TestCooldownStack_OnlyBoxCoolingAnswersLikeUnknownModel(t *testing.T) {
	s, store := newCoolStack(t, 0, nil, buildB)
	store.Set(s.nodes[0].URL(), buildB)

	w := s.chat(buildB, "chat-1")

	assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	assert.Zero(t, s.nodes[0].ChatRequestCount())
}

func TestCooldownStack_FamilyNameMovesToTheOtherBuild(t *testing.T) {
	s, store := newCoolStack(t, 0, nil, buildA, buildB)
	store.Set(s.nodes[0].URL(), buildA)

	for i := range 4 {
		w := s.chat(family, fmt.Sprintf("chat-%d", i))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, "box-b", served(w))
	}
	assert.Zero(t, s.nodes[0].ChatRequestCount())
	for _, r := range s.nodes[1].Requests() {
		if r.Path == "/v1/chat/completions" {
			assert.Equal(t, buildB, r.Model, "the box gets its own build name")
		}
	}
}

func TestCooldownStack_StickyChatIsRepinnedToAnotherBox(t *testing.T) {
	s, store := newCoolStack(t, 1, nil, buildB, buildB)
	s.pin(t, buildB, "chat-1", 0)
	store.Set(s.nodes[0].URL(), buildB)

	moved := s.chat(buildB, "chat-1")
	require.Equal(t, http.StatusOK, moved.Code, moved.Body.String())
	assert.Equal(t, "box-b", served(moved))
	assert.Equal(t, "repin", moved.Header().Get(constants.HeaderXOllaStickySession))

	again := s.chat(buildB, "chat-1")
	require.Equal(t, http.StatusOK, again.Code, again.Body.String())
	assert.Equal(t, "box-b", served(again))
	assert.Equal(t, "hit", again.Header().Get(constants.HeaderXOllaStickySession))
}

func TestCooldownStack_QueuedCallStillGoesToTheBoxButNewCallsAreNeverQueued(t *testing.T) {
	hold := make(chan struct{})
	s, store := newCoolStack(t, 1, []chan struct{}{hold}, buildB)
	node := s.nodes[0]

	firstDone := make(chan *chatResult, 1)
	go func() { firstDone <- &chatResult{s.chat(buildB, "chat-1")} }()
	require.Eventually(t, func() bool { return node.ChatRequestCount() == 1 }, 3*time.Second, 5*time.Millisecond,
		"the first call never took the box's only slot")

	// the second call arrives before the mark and waits for the slot
	secondDone := make(chan *chatResult, 1)
	go func() { secondDone <- &chatResult{s.chat(buildB, "chat-2")} }()
	waiting := func() int {
		n := 0
		for _, c := range s.slots.Snapshot().Waiting {
			n += c
		}
		return n
	}
	require.Eventually(t, func() bool { return waiting() == 1 }, 3*time.Second, 5*time.Millisecond,
		"the second call should be queued for the slot")

	store.Set(node.URL(), buildB)

	// a call that arrives after the mark is refused and never queued
	late := s.chat(buildB, "chat-3")
	assert.Equal(t, http.StatusNotFound, late.Code, late.Body.String())
	assert.Equal(t, 1, waiting(), "the late call must not join the queue")

	// the queued call was sent before the mark, so it still goes to the box
	close(hold)
	for _, ch := range []chan *chatResult{firstDone, secondDone} {
		select {
		case r := <-ch:
			require.Equal(t, http.StatusOK, r.w.Code, r.w.Body.String())
			assert.Equal(t, "box-a", served(r.w))
		case <-time.After(5 * time.Second):
			t.Fatal("a call to the box never finished")
		}
	}
	assert.Equal(t, 2, node.ChatRequestCount(), "the running and the queued call were served; the late one was not")
}

type chatResult struct{ w *httptest.ResponseRecorder }

// The inspector lowercases the requested name, so a capitalised native name reaches
// routing as a different spelling and resolves through the family path. The mark is
// still by the box's own spelling and must hold.
func TestCooldownStack_RequestSpellingDifferentFromNativeName(t *testing.T) {
	s, store := newCoolStack(t, 0, nil, buildA, buildA)
	store.Set(s.nodes[0].URL(), buildA)

	for i := range 4 {
		w := s.chat(buildA, fmt.Sprintf("chat-%d", i))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, "box-b", served(w))
	}
	assert.Zero(t, s.nodes[0].ChatRequestCount())
}
