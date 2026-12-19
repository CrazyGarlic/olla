package slots

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/thushan/olla/internal/core/domain"
)

const testModel = "m"

func mkEndpoint(url string) *domain.Endpoint {
	return &domain.Endpoint{URLString: url, Name: url}
}

// keysFor maps each candidate URL to a key for testModel.
func keysFor(urls ...string) map[string]Key {
	m := make(map[string]Key, len(urls))
	for _, u := range urls {
		m[u] = Key{EndpointURL: u, Model: testModel}
	}
	return m
}

// pickFirst returns the first free candidate. It uses no table state, like the
// round-robin selector the plan relies on.
func pickFirst(free []*domain.Endpoint) (*domain.Endpoint, error) {
	if len(free) == 0 {
		return nil, fmt.Errorf("slots: no free candidate")
	}
	return free[0], nil
}

// inUse sums every key's in-flight count from a snapshot.
func inUse(s Snapshot) int {
	n := 0
	for _, e := range s.Endpoints {
		for _, sl := range e.Slots {
			n += sl.InUse
		}
	}
	return n
}

func waitingFor(s Snapshot, model string) int {
	return s.Waiting[model]
}

// T2: box A with 2 slots and box B with 1 slot take three calls; the fourth
// waits, and when B's call ends it goes to B.
func TestT2_WaitsThenFreesToSmallestBox(t *testing.T) {
	tbl := New()
	a, b := mkEndpoint("http://a"), mkEndpoint("http://b")
	tbl.SetBox(a.URLString, map[string]int{testModel: 2})
	tbl.SetBox(b.URLString, map[string]int{testModel: 1})
	cands := []*domain.Endpoint{a, b}
	ks := keysFor(a.URLString, b.URLString)

	g1, err := tbl.Acquire(context.Background(), cands, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	g2, err := tbl.Acquire(context.Background(), cands, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire 2: %v", err)
	}
	g3, err := tbl.Acquire(context.Background(), cands, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire 3: %v", err)
	}

	done := make(chan Grant, 1)
	go func() {
		g, e := tbl.Acquire(context.Background(), cands, ks, pickFirst)
		if e == nil {
			done <- g
		}
	}()
	time.Sleep(5 * time.Millisecond)

	if w := waitingFor(tbl.Snapshot(), testModel); w != 1 {
		t.Fatalf("waiting = %d, want 1 (fourth call should wait)", w)
	}

	g3.Release() // free B's single slot

	select {
	case g4 := <-done:
		if g4.Endpoint.URLString != b.URLString {
			t.Errorf("fourth call went to %s, want %s", g4.Endpoint.URLString, b.URLString)
		}
		g4.Release()
	case <-time.After(time.Second):
		t.Fatal("fourth call was not served after B freed its slot")
	}

	g1.Release()
	g2.Release()
	if n := inUse(tbl.Snapshot()); n != 0 {
		t.Errorf("slots leaked: in-use = %d, want 0", n)
	}
}

// T3: a waiting caller that disconnects leaves the line and leaks no slot.
func TestT3_CancelledWaiterLeavesLine(t *testing.T) {
	tbl := New()
	a := mkEndpoint("http://a")
	tbl.SetBox(a.URLString, map[string]int{testModel: 1})
	ks := keysFor(a.URLString)

	g1, err := tbl.Acquire(context.Background(), []*domain.Endpoint{a}, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_, _ = tbl.Acquire(ctx, []*domain.Endpoint{a}, ks, pickFirst)
	}()
	time.Sleep(5 * time.Millisecond)

	cancel() // caller disconnects while waiting
	time.Sleep(5 * time.Millisecond)

	if w := waitingFor(tbl.Snapshot(), testModel); w != 0 {
		t.Errorf("waiting = %d, want 0 after cancel", w)
	}

	g1.Release()
	if n := inUse(tbl.Snapshot()); n != 0 {
		t.Errorf("slots leaked: in-use = %d, want 0", n)
	}
}

// waitForWaiting blocks until exactly `want` calls are queued for testModel.
func waitForWaiting(t *testing.T, tbl *Table, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if waitingFor(tbl.Snapshot(), testModel) == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("waiting = %d, want %d", waitingFor(tbl.Snapshot(), testModel), want)
}

// T4: three calls waiting on one model are served oldest first.
func TestT4_WaitersServedOldestFirst(t *testing.T) {
	tbl := New()
	a := mkEndpoint("http://a")
	tbl.SetBox(a.URLString, map[string]int{testModel: 1})
	ks := keysFor(a.URLString)

	g1, err := tbl.Acquire(context.Background(), []*domain.Endpoint{a}, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire holder: %v", err)
	}

	results := make(chan struct {
		idx int
		g   Grant
	}, 3)
	launch := func(idx int) {
		go func() {
			g, e := tbl.Acquire(context.Background(), []*domain.Endpoint{a}, ks, pickFirst)
			if e == nil {
				results <- struct {
					idx int
					g   Grant
				}{idx, g}
			}
		}()
	}

	// Register each waiter one at a time so the queue order is deterministic.
	launch(0)
	waitForWaiting(t, tbl, 1)
	launch(1)
	waitForWaiting(t, tbl, 2)
	launch(2)
	waitForWaiting(t, tbl, 3)

	order := []int{}
	cur := g1
	for i := 0; i < 3 && len(order) < 3; i++ {
		cur.Release() // free the slot; serves the oldest remaining waiter
		s := <-results
		order = append(order, s.idx)
		cur = s.g // it now holds the slot for the next release
	}
	cur.Release()

	if len(order) != 3 || order[0] != 0 || order[1] != 1 || order[2] != 2 {
		t.Fatalf("serve order = %v, want [0 1 2]", order)
	}
}

// T6: loading the model on another known candidate box serves a waiting call.
func TestT6_RefreshLoadsModelOnAnotherBoxServesWaiter(t *testing.T) {
	tbl := New()
	a, b := mkEndpoint("http://a"), mkEndpoint("http://b")
	// A loads m; B is known but lists only a different model (m not loaded).
	tbl.SetBox(a.URLString, map[string]int{testModel: 1})
	tbl.SetBox(b.URLString, map[string]int{"text-embed": 1})
	cands := []*domain.Endpoint{a, b}
	ks := keysFor(a.URLString, b.URLString)

	g1, err := tbl.Acquire(context.Background(), cands, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	done := make(chan Grant, 1)
	go func() {
		g, e := tbl.Acquire(context.Background(), cands, ks, pickFirst)
		if e == nil {
			done <- g
		}
	}()
	time.Sleep(5 * time.Millisecond)

	if w := waitingFor(tbl.Snapshot(), testModel); w != 1 {
		t.Fatalf("waiting = %d, want 1 (B does not list m yet)", w)
	}

	tbl.SetBox(b.URLString, map[string]int{testModel: 1}) // B now loads m

	select {
	case g2 := <-done:
		if g2.Endpoint.URLString != b.URLString {
			t.Errorf("waiter went to %s, want %s", g2.Endpoint.URLString, b.URLString)
		}
		g2.Release()
	case <-time.After(time.Second):
		t.Fatal("waiter not served after B loaded the model")
	}
	g1.Release()
}

// T9: cancel racing with a grant never leaks a slot (run under -race).
func TestT9_CancelRacesGrant(t *testing.T) {
	tbl := New()
	a := mkEndpoint("http://a")
	tbl.SetBox(a.URLString, map[string]int{testModel: 1})
	ks := keysFor(a.URLString)

	var wg sync.WaitGroup
	for i := 0; i < 500; i++ {
		holder, _ := tbl.Acquire(context.Background(), []*domain.Endpoint{a}, ks, pickFirst) // occupy A
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{}, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			g, e := tbl.Acquire(ctx, []*domain.Endpoint{a}, ks, pickFirst)
			if e == nil {
				g.Release()
			}
			done <- struct{}{}
		}()

		time.Sleep(time.Millisecond) // let the waiter register before we act

		if i%2 == 0 {
			holder.Release() // free A; dispatch serves the waiter
			<-done
			cancel() // the waiter was served, so drop its now-unused context
		} else {
			cancel() // remove the waiter from the line
			<-done
			holder.Release()
		}
	}
	wg.Wait()

	if n := inUse(tbl.Snapshot()); n != 0 {
		t.Errorf("slots leaked: in-use = %d, want 0", n)
	}
}

// T11: a model loaded (full) on A but only downloaded on B makes the call wait
// for A; B gets nothing.
func TestT11_DownloadedOnlyBoxIsSkipped(t *testing.T) {
	tbl := New()
	a, b := mkEndpoint("http://a"), mkEndpoint("http://b")
	tbl.SetBox(a.URLString, map[string]int{testModel: 1})
	tbl.SetBox(b.URLString, map[string]int{"m-downloaded": 1}) // known, but m not loaded
	cands := []*domain.Endpoint{a, b}
	ks := keysFor(a.URLString, b.URLString)

	g1, err := tbl.Acquire(context.Background(), cands, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	done := make(chan Grant, 1)
	go func() {
		g, e := tbl.Acquire(context.Background(), cands, ks, pickFirst)
		if e == nil {
			done <- g
		}
	}()
	time.Sleep(5 * time.Millisecond)

	if w := waitingFor(tbl.Snapshot(), testModel); w != 1 {
		t.Fatalf("waiting = %d, want 1 (B lists only a downloaded model)", w)
	}

	g1.Release() // free A; the waiter must go to A, never B
	select {
	case g2 := <-done:
		if g2.Endpoint.URLString != a.URLString {
			t.Errorf("waiter went to %s, want %s (downloaded-only box must be skipped)", g2.Endpoint.URLString, a.URLString)
		}
		g2.Release()
	case <-time.After(time.Second):
		t.Fatal("waiter never served")
	}
}

// T12: a model loaded on no known box goes to any candidate with no limit.
func TestT12_NoBoxLoadsModelNoLimit(t *testing.T) {
	tbl := New()
	a, b := mkEndpoint("http://a"), mkEndpoint("http://b")
	// Both boxes known but list only other models; neither loads testModel.
	tbl.SetBox(a.URLString, map[string]int{"other": 1})
	tbl.SetBox(b.URLString, map[string]int{"other": 1})
	cands := []*domain.Endpoint{a, b}
	ks := keysFor(a.URLString, b.URLString)

	g1, err := tbl.Acquire(context.Background(), cands, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	g2, err := tbl.Acquire(context.Background(), cands, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire 2: %v", err)
	}

	if w := waitingFor(tbl.Snapshot(), testModel); w != 0 {
		t.Errorf("waiting = %d, want 0 (no box loads the model -> no limit)", w)
	}

	g1.Release()
	g2.Release()
}

// T16: releasing after the box's names changed frees exactly the granted key.
func TestT16_ReleaseAfterNamesChanged(t *testing.T) {
	tbl := New()
	a := mkEndpoint("http://a")
	tbl.SetBox(a.URLString, map[string]int{testModel: 1})
	ks := keysFor(a.URLString)

	g, err := tbl.Acquire(context.Background(), []*domain.Endpoint{a}, ks, pickFirst)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	tbl.SetBox(a.URLString, map[string]int{"m2": 1}) // box now lists a different model
	g.Release()                                      // frees the granted key regardless

	if n := inUse(tbl.Snapshot()); n != 0 {
		t.Errorf("in-use = %d, want 0 after release", n)
	}
}

// T17: a pick error skips that waiter but later waiters are still served.
func TestT17_PickErrorSkipsOneWaiter(t *testing.T) {
	tbl := New()
	a := mkEndpoint("http://a")
	tbl.SetBox(a.URLString, map[string]int{testModel: 1})

	pickErr := func([]*domain.Endpoint) (*domain.Endpoint, error) {
		return nil, fmt.Errorf("slots: pick failed")
	}

	g1, err := tbl.Acquire(context.Background(), []*domain.Endpoint{a}, keysFor(a.URLString), pickFirst)
	if err != nil {
		t.Fatalf("acquire holder: %v", err)
	}

	done0 := make(chan struct{}, 1) // waiter with a failing pick
	done1 := make(chan Grant, 1)    // waiter that can be picked
	go func() {
		_, e := tbl.Acquire(context.Background(), []*domain.Endpoint{a}, keysFor(a.URLString), pickErr)
		if e == nil {
			done0 <- struct{}{}
		}
	}()
	go func() {
		g, e := tbl.Acquire(context.Background(), []*domain.Endpoint{a}, keysFor(a.URLString), pickFirst)
		if e == nil {
			done1 <- g
		}
	}()
	time.Sleep(5 * time.Millisecond)

	if w := waitingFor(tbl.Snapshot(), testModel); w != 2 {
		t.Fatalf("waiting = %d, want 2", w)
	}

	g1.Release() // dispatch: waiter0 pick errors (kept), waiter1 served

	select {
	case g2 := <-done1:
		g2.Release()
	case <-time.After(time.Second):
		t.Fatal("second waiter not served after first pick failed")
	}

	time.Sleep(5 * time.Millisecond)
	if w := waitingFor(tbl.Snapshot(), testModel); w != 1 {
		t.Errorf("waiting = %d, want 1 (the pick-error waiter stays queued)", w)
	}
}
