package core

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/adapter/proxy/slots"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/core/ports"
	"github.com/thushan/olla/internal/logger"
	"github.com/thushan/olla/test/fakelmstudio"
)

// slotTestSelector is a thread-safe EndpointSelector for the slot tests. It uses
// no table state, like the round-robin selector the plan relies on, and its
// connection counters are no-ops since slot availability is governed by the
// slots.Table here, not by the balancer.
type slotTestSelector struct {
	mu sync.Mutex
	n  int
}

func newSlotTestSelector() *slotTestSelector { return &slotTestSelector{} }

func (s *slotTestSelector) Select(_ context.Context, endpoints []*domain.Endpoint) (*domain.Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(endpoints) == 0 {
		return nil, fmt.Errorf("slots test: no endpoints available")
	}
	i := s.n % len(endpoints)
	s.n++
	return endpoints[i], nil
}

func (s *slotTestSelector) Name() string { return "round-robin" }

func (s *slotTestSelector) IncrementConnections(*domain.Endpoint) {}

func (s *slotTestSelector) DecrementConnections(*domain.Endpoint) {}

func quietLogger() logger.StyledLogger {
	log, _, _ := logger.New(&logger.Config{Level: "error"})
	return logger.NewPlainStyledLogger(log)
}

func testEndpoint(t *testing.T, name, urlStr string) *domain.Endpoint {
	t.Helper()
	u, err := url.Parse(urlStr)
	require.NoError(t, err)
	return &domain.Endpoint{Name: name, URL: u, URLString: urlStr, Status: domain.StatusHealthy, Type: "lm-studio"}
}

// sumInUse counts every key's in-flight total from a snapshot.
func sumInUse(s slots.Snapshot) int {
	n := 0
	for _, e := range s.Endpoints {
		for _, sl := range e.Slots {
			n += sl.InUse
		}
	}
	return n
}

// makeProxyFunc proxies one attempt to the selected box over real HTTP. When
// failURL matches, it returns a connection error so the retry loop drops that
// box; otherwise it reads the whole response, which blocks while the fake node
// holds the request and so keeps the slot busy until the test releases it.
func makeProxyFunc(stats *ports.RequestStats, failURL string) ProxyFunc {
	return func(ctx context.Context, w http.ResponseWriter, r *http.Request, endpoint *domain.Endpoint, s *ports.RequestStats) error {
		s.EndpointName = endpoint.Name

		if failURL != "" && endpoint.URLString == failURL {
			return fmt.Errorf("dial tcp %s: connect: connection refused", endpoint.URLString)
		}

		body, _ := io.ReadAll(r.Body)
		client := &http.Client{Timeout: 10 * time.Second}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.URLString+"/v1/chat/completions", bytes.NewReader(body))
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		if resp.StatusCode >= http.StatusBadRequest {
			return fmt.Errorf("upstream returned %d", resp.StatusCode)
		}
		return nil
	}
}

// runOnce fires one request on its own goroutine and reports the endpoint it
// finally landed on (empty when it never got a slot). The node's chat count is
// how the tests know a request has proceeded past selection.
func runOnce(t *testing.T, ctx context.Context, h *RetryHandler, sel domain.EndpointSelector,
	endpoints []*domain.Endpoint, model, failURL string) (<-chan string, *ports.RequestStats) {

	t.Helper()
	stats := &ports.RequestStats{Model: model}
	done := make(chan string, 1)
	go func() {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader([]byte(`{"model":"`+model+`"}`)))
		_ = h.ExecuteWithRetry(ctx, w, r, endpoints, sel, stats, makeProxyFunc(stats, failURL))
		done <- stats.EndpointName
	}()
	return done, stats
}

// T15: an alias request keys each box by the per-box actual name from the alias
// map; without an alias it falls back to stats.Model.
func TestT15_SlotKeysUseAliasMapPerBox(t *testing.T) {
	a, b := &domain.Endpoint{URLString: "http://a"}, &domain.Endpoint{URLString: "http://b"}
	cands := []*domain.Endpoint{a, b}

	keys := slotKeys(context.Background(), "qwen", cands)
	require.Equal(t, "qwen", keys["http://a"].Model)
	require.Equal(t, "qwen", keys["http://b"].Model)

	ctx := context.WithValue(context.Background(), constants.ContextModelAliasMapKey, map[string]string{
		"http://a": "actual-a",
		"http://b": "actual-b",
	})
	keys = slotKeys(ctx, "qwen", cands)
	require.Equal(t, "actual-a", keys["http://a"].Model)
	require.Equal(t, "actual-b", keys["http://b"].Model)

	ctx = context.WithValue(context.Background(), constants.ContextModelAliasMapKey, map[string]string{
		"http://a": "actual-a",
	})
	keys = slotKeys(ctx, "qwen", cands)
	require.Equal(t, "actual-a", keys["http://a"].Model)
	require.Equal(t, "qwen", keys["http://b"].Model)
}

// T10: with the table not wired (slots == nil), selection is plain round-robin
// even when a model name is set, and no slot timing is recorded.
func TestT10_SlotsNilUsesPlainSelectEvenWithModelSet(t *testing.T) {
	a := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-a", Models: []string{"m"}})
	endpoints := []*domain.Endpoint{testEndpoint(t, "box-a", a.URL())}
	h := NewRetryHandler(nil, quietLogger())
	sel := newSlotTestSelector()
	stats := &ports.RequestStats{Model: "m"}

	done, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", "")
	select {
	case got := <-done:
		require.Equal(t, "box-a", got)
	case <-time.After(3 * time.Second):
		t.Fatal("request not served with the table unwired")
	}
	require.Zero(t, stats.SlotWaitMs, "no slot timing recorded when the table is not wired")
}

// T5: a connection error on box A releases its slot; the retry lands on box B.
func TestT5_ConnectionErrorReleasesSlotAndRetriesToOtherBox(t *testing.T) {
	a := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-a", Models: []string{"m"}})
	b := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-b", Models: []string{"m"}})
	endpoints := []*domain.Endpoint{testEndpoint(t, "box-a", a.URL()), testEndpoint(t, "box-b", b.URL())}

	table := slots.New()
	table.SetBox(a.URL(), map[string]int{"m": 1})
	table.SetBox(b.URL(), map[string]int{"m": 1})
	h := NewRetryHandler(&testDiscoveryService{}, quietLogger())
	h.SetSlotTable(table)
	sel := newSlotTestSelector()

	done, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", a.URL())
	select {
	case got := <-done:
		require.Equal(t, "box-b", got, "retry must land on box b after box a's slot is released")
	case <-time.After(3 * time.Second):
		t.Fatal("request not served after retry")
	}
	require.Zero(t, sumInUse(table.Snapshot()), "the slot must be released on the connection error")
}

// T2: box A with 2 slots and box B with 1 take three calls; the fourth waits,
// then goes to B when B frees its slot. End-to-end through ExecuteWithRetry.
func TestT2_WaitsThenFreesToSmallestBox(t *testing.T) {
	aHold := make(chan struct{})
	bHold := make(chan struct{})
	a := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-a", Models: []string{"m"}, Slots: map[string]int{"m": 2}, HoldChat: aHold})
	b := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-b", Models: []string{"m"}, Slots: map[string]int{"m": 1}, HoldChat: bHold})
	endpoints := []*domain.Endpoint{testEndpoint(t, "box-a", a.URL()), testEndpoint(t, "box-b", b.URL())}

	table := slots.New()
	table.SetBox(a.URL(), map[string]int{"m": 2})
	table.SetBox(b.URL(), map[string]int{"m": 1})
	h := NewRetryHandler(nil, quietLogger())
	h.SetSlotTable(table)
	sel := newSlotTestSelector()

	var initialDone []<-chan string
	for i := range 3 {
		d, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", "")
		initialDone = append(initialDone, d)
		require.Eventually(t, func() bool {
			return a.ChatRequestCount()+b.ChatRequestCount() == i+1
		}, 3*time.Second, 5*time.Millisecond, "call %d did not proceed", i+1)
	}

	d4, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", "")
	require.Eventually(t, func() bool { return table.Snapshot().Waiting["m"] == 1 },
		3*time.Second, 5*time.Millisecond, "fourth call should be waiting")

	close(bHold) // free B's single slot; the waiter must go to B

	var final string
	select {
	case final = <-d4:
	case <-time.After(3 * time.Second):
		t.Fatal("fourth call not served after B freed its slot")
	}
	require.Equal(t, "box-b", final)

	close(aHold) // free A's two held calls
	for _, d := range initialDone {
		select {
		case <-d:
		case <-time.After(3 * time.Second):
			t.Fatal("a held call was not released")
		}
	}
	require.Zero(t, sumInUse(table.Snapshot()), "slots leaked after all calls completed")
}

// T3: a waiting caller that disconnects leaves the line and leaks no slot.
func TestT3_CancelledWaiterLeavesLine(t *testing.T) {
	aHold := make(chan struct{})
	a := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-a", Models: []string{"m"}, Slots: map[string]int{"m": 1}, HoldChat: aHold})
	endpoints := []*domain.Endpoint{testEndpoint(t, "box-a", a.URL())}

	table := slots.New()
	table.SetBox(a.URL(), map[string]int{"m": 1})
	h := NewRetryHandler(nil, quietLogger())
	h.SetSlotTable(table)
	sel := newSlotTestSelector()

	d0, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", "")
	require.Eventually(t, func() bool { return a.ChatRequestCount() == 1 },
		3*time.Second, 5*time.Millisecond, "first call did not take the slot")

	ctx, cancel := context.WithCancel(context.Background())
	d1, _ := runOnce(t, ctx, h, sel, endpoints, "m", "")
	require.Eventually(t, func() bool { return table.Snapshot().Waiting["m"] == 1 },
		3*time.Second, 5*time.Millisecond, "second call should be waiting")

	cancel() // the waiter disconnects
	require.Eventually(t, func() bool { return table.Snapshot().Waiting["m"] == 0 },
		3*time.Second, 5*time.Millisecond, "cancelled waiter should leave the line")

	close(aHold) // let the held call finish
	select {
	case <-d0:
	case <-time.After(3 * time.Second):
		t.Fatal("held call not released")
	}
	<-d1
	require.Zero(t, sumInUse(table.Snapshot()), "slots leaked after the waiter cancelled")
}

// T7: a streaming answer holds its box's slot until the stream ends (the proxy
// function returns). End-to-end through ExecuteWithRetry.
func TestT7_SlotHeldUntilStreamEnds(t *testing.T) {
	aHold := make(chan struct{})
	a := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-a", Models: []string{"m"}, Slots: map[string]int{"m": 1}, HoldChat: aHold})
	endpoints := []*domain.Endpoint{testEndpoint(t, "box-a", a.URL())}

	table := slots.New()
	table.SetBox(a.URL(), map[string]int{"m": 1})
	h := NewRetryHandler(nil, quietLogger())
	h.SetSlotTable(table)
	sel := newSlotTestSelector()

	d0, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", "")
	require.Eventually(t, func() bool { return a.ChatRequestCount() == 1 },
		3*time.Second, 5*time.Millisecond, "call did not reach the box")

	require.Equal(t, 1, sumInUse(table.Snapshot()), "the slot must stay held while the stream is in flight")

	close(aHold) // the stream ends
	select {
	case <-d0:
	case <-time.After(3 * time.Second):
		t.Fatal("call not released after the stream ended")
	}
	require.Eventually(t, func() bool { return sumInUse(table.Snapshot()) == 0 },
		3*time.Second, 5*time.Millisecond, "the slot must free once the stream ends")
}

// stickyTestSelector mimics the sticky wrapper for the retry tests: it exposes
// PinnedEndpoint for a fixed pin and otherwise selects the first candidate.
type stickyTestSelector struct {
	slotTestSelector
	pinURL string
}

func (s *stickyTestSelector) PinnedEndpoint(_ context.Context, endpoints []*domain.Endpoint) *domain.Endpoint {
	for _, e := range endpoints {
		if e.URLString == s.pinURL {
			return e
		}
	}
	return nil
}

// A pinned box at its slot limit is waited for, not swapped for a free box; once
// it frees, the call runs there. Without a pin among the candidates the call goes
// to whichever box is free.
func TestRetryWaitsForPinnedBoxInsteadOfMoving(t *testing.T) {
	aHold := make(chan struct{})
	a := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-a", Models: []string{"m"}, Slots: map[string]int{"m": 1}, HoldChat: aHold})
	b := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-b", Models: []string{"m"}, Slots: map[string]int{"m": 1}})
	endpoints := []*domain.Endpoint{testEndpoint(t, "box-a", a.URL()), testEndpoint(t, "box-b", b.URL())}

	table := slots.New()
	table.SetBox(a.URL(), map[string]int{"m": 1})
	table.SetBox(b.URL(), map[string]int{"m": 1})
	h := NewRetryHandler(&testDiscoveryService{}, quietLogger())
	h.SetSlotTable(table)
	sel := &stickyTestSelector{pinURL: a.URL()}

	d0, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", "")
	require.Eventually(t, func() bool { return a.ChatRequestCount() == 1 },
		3*time.Second, 5*time.Millisecond, "first call did not take the pinned box")

	d1, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", "")
	require.Eventually(t, func() bool { return table.Snapshot().Waiting["m"] == 1 },
		3*time.Second, 5*time.Millisecond, "second call should wait for the pinned box")
	require.Zero(t, b.ChatRequestCount(), "the call must not move to the free box")

	close(aHold)
	for _, d := range []<-chan string{d0, d1} {
		select {
		case got := <-d:
			require.Equal(t, "box-a", got)
		case <-time.After(3 * time.Second):
			t.Fatal("a call to the pinned box never finished")
		}
	}
	require.Equal(t, 2, a.ChatRequestCount())
	require.Zero(t, b.ChatRequestCount())

	// no pin among the candidates: any free box
	sel.pinURL = ""
	d2, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", "")
	select {
	case got := <-d2:
		require.NotEmpty(t, got)
	case <-time.After(3 * time.Second):
		t.Fatal("an unpinned call was not served")
	}
}

// A connection failure on the pinned box drops it from the candidates, so the
// retry has no pin and lands on the other box.
func TestRetryPinnedBoxConnectionFailureMovesToOtherBox(t *testing.T) {
	a := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-a", Models: []string{"m"}})
	b := fakelmstudio.New(t, fakelmstudio.Config{Name: "box-b", Models: []string{"m"}})
	endpoints := []*domain.Endpoint{testEndpoint(t, "box-a", a.URL()), testEndpoint(t, "box-b", b.URL())}

	table := slots.New()
	table.SetBox(a.URL(), map[string]int{"m": 1})
	table.SetBox(b.URL(), map[string]int{"m": 1})
	h := NewRetryHandler(&testDiscoveryService{}, quietLogger())
	h.SetSlotTable(table)
	sel := &stickyTestSelector{pinURL: a.URL()}

	done, _ := runOnce(t, context.Background(), h, sel, endpoints, "m", a.URL())
	select {
	case got := <-done:
		require.Equal(t, "box-b", got)
	case <-time.After(3 * time.Second):
		t.Fatal("request not served after the pinned box failed")
	}
	require.Zero(t, sumInUse(table.Snapshot()))
}
