package discovery

import (
	"context"
	"testing"
	"time"

	"github.com/thushan/olla/internal/core/domain"
)

// nextWait is how long the background check waits before looking at a box again.
func nextWait(t *testing.T, svc *ModelDiscoveryService, endpointURL string) time.Duration {
	t.Helper()
	svc.checksMu.Lock()
	defer svc.checksMu.Unlock()
	c, ok := svc.checks[endpointURL]
	if !ok {
		t.Fatalf("box %s never checked", endpointURL)
	}
	return svc.waits[c.step]
}

func TestNoteCheck_BacksOffToSixtySecondsAndStays(t *testing.T) {
	svc := NewModelDiscoveryService(nil, nil, nil, DiscoveryConfig{}, createTestLogger())
	want := []time.Duration{5, 10, 20, 30, 40, 50, 60, 60, 60}
	for i, w := range want {
		svc.noteCheck("http://box", "same")
		if got := nextWait(t, svc, "http://box"); got != w*time.Second {
			t.Fatalf("check %d: wait %v, want %v", i+1, got, w*time.Second)
		}
	}
}

func TestNoteCheck_ChangeOrFailureGoesBackToFiveSeconds(t *testing.T) {
	svc := NewModelDiscoveryService(nil, nil, nil, DiscoveryConfig{}, createTestLogger())
	for range 4 {
		svc.noteCheck("http://box", "a")
	}
	svc.noteCheck("http://box", "b")
	if got := nextWait(t, svc, "http://box"); got != 5*time.Second {
		t.Fatalf("after change: wait %v, want 5s", got)
	}

	svc.noteCheck("http://box", "b")
	svc.noteCheck("http://box", "")
	if got := nextWait(t, svc, "http://box"); got != 5*time.Second {
		t.Fatalf("after failed check: wait %v, want 5s", got)
	}
	// Two failures in a row are not "the same": the box is unknown both times.
	svc.noteCheck("http://box", "")
	if got := nextWait(t, svc, "http://box"); got != 5*time.Second {
		t.Fatalf("after second failed check: wait %v, want 5s", got)
	}
}

func TestBoxSeen_ModelsLoadedStateAndSlots(t *testing.T) {
	loaded, notLoaded := "loaded", "not-loaded"
	a := &domain.ModelInfo{Name: "a"}
	b := &domain.ModelInfo{Name: "b"}
	base := boxSeen([]*domain.ModelInfo{a, b}, map[string]int{"a": 4})

	if got := boxSeen([]*domain.ModelInfo{b, a}, map[string]int{"a": 4}); got != base {
		t.Error("order of models should not count as a change")
	}
	for name, got := range map[string]string{
		"model removed":   boxSeen([]*domain.ModelInfo{a}, map[string]int{"a": 4}),
		"model unloaded":  boxSeen([]*domain.ModelInfo{a, b}, nil),
		"model loaded":    boxSeen([]*domain.ModelInfo{a, b}, map[string]int{"a": 4, "b": 1}),
		"slots changed":   boxSeen([]*domain.ModelInfo{a, b}, map[string]int{"a": 2}),
		"state reported":  boxSeen([]*domain.ModelInfo{{Name: "a", Details: &domain.ModelDetails{State: &loaded}}, b}, map[string]int{"a": 4}),
		"state differing": boxSeen([]*domain.ModelInfo{{Name: "a", Details: &domain.ModelDetails{State: &notLoaded}}, b}, map[string]int{"a": 4}),
	} {
		if got == base {
			t.Errorf("%s: should count as a change", name)
		}
	}
	if boxSeen(nil, nil) == "" {
		t.Error("a box with no models must not look like a failed check")
	}
}

// A real LM Studio box: loading a model, or changing how many requests it can
// run at once, sends the box back to 5 s.
func TestRescan_LoadedModelChangeGoesBackToFiveSeconds(t *testing.T) {
	a := newFakeBox(t, "alpha")
	f := newRefreshFixture(t, map[string]string{"a": a.srv.URL})
	endpoints, _ := f.svc.endpointRepo.GetAll(context.Background())
	rescan := func() {
		t.Helper()
		if err := f.svc.DiscoverEndpoint(context.Background(), endpoints[0]); err != nil {
			t.Fatal(err)
		}
	}

	rescan()
	rescan()
	if got := nextWait(t, f.svc, a.srv.URL); got != 10*time.Second {
		t.Fatalf("unchanged: wait %v, want 10s", got)
	}

	a.mu.Lock()
	a.loaded = map[string]int{"alpha": 4}
	a.mu.Unlock()
	rescan()
	if got := nextWait(t, f.svc, a.srv.URL); got != 5*time.Second {
		t.Fatalf("model loaded: wait %v, want 5s", got)
	}

	rescan()
	a.mu.Lock()
	a.loaded = map[string]int{"alpha": 2}
	a.mu.Unlock()
	rescan()
	if got := nextWait(t, f.svc, a.srv.URL); got != 5*time.Second {
		t.Fatalf("slots changed: wait %v, want 5s", got)
	}
}

func TestRefreshNow_PutsEveryBoxBackToFiveSeconds(t *testing.T) {
	a, b := newFakeBox(t, "alpha"), newFakeBox(t, "beta")
	f := newRefreshFixture(t, map[string]string{"a": a.srv.URL, "b": b.srv.URL})
	endpoints, _ := f.svc.endpointRepo.GetAll(context.Background())
	for range 3 {
		for _, ep := range endpoints {
			if err := f.svc.DiscoverEndpoint(context.Background(), ep); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := nextWait(t, f.svc, a.srv.URL); got != 20*time.Second {
		t.Fatalf("before refresh: wait %v, want 20s", got)
	}

	mustRefresh(t, f.svc)
	for _, url := range []string{a.srv.URL, b.srv.URL} {
		if got := nextWait(t, f.svc, url); got != 5*time.Second {
			t.Fatalf("%s after refresh: wait %v, want 5s", url, got)
		}
	}
}

// The running loop checks a box, backs off while it looks the same, and checks
// it again one first wait after a forced refresh.
func TestDiscoveryLoop_BacksOffAndForcedRefreshRestarts(t *testing.T) {
	client := &mockDiscoveryClient{}
	repo := &mockEndpointRepository{healthyEndpoints: []*domain.Endpoint{createMockEndpoint("http://localhost:11434", "box")}}
	svc := NewModelDiscoveryService(client, repo, &mockModelRegistry{}, DiscoveryConfig{Timeout: 5 * time.Second}, createTestLogger())
	svc.waits = []time.Duration{20 * time.Millisecond, time.Hour}
	checks := func() int {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.discoverCallCount
	}
	settlesAt := func(want int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for checks() < want && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(100 * time.Millisecond)
		if got := checks(); got != want {
			t.Fatalf("checks = %d, want %d", got, want)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := svc.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer svc.Stop(ctx)

	// First check, then a second 20 ms later that sees the same; the next is an hour away.
	settlesAt(2)

	if _, err := svc.RefreshNow(ctx); err != nil {
		t.Fatal(err)
	}
	// The refresh itself, then the loop's check 20 ms later.
	settlesAt(4)
}
