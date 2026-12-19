// Package slots implements slot-aware dispatch: ollamod learns how many requests
// each LM Studio box can run at once and waits a call only when every slot for
// its model is busy, then sends it to whichever box frees a slot first.
package slots

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/thushan/olla/internal/adapter/registry/profile"
	"github.com/thushan/olla/internal/core/domain"
)

// Key is one model on one box. EndpointURL identifies the box; Model is the
// loaded-model name that must match what SetBox recorded for that box.
type Key struct {
	EndpointURL string
	Model       string
}

// Grant is a slot on one box. Release frees exactly the key that was granted
// and is safe to call more than once.
type Grant struct {
	Endpoint *domain.Endpoint
	Key      Key
	Release  func()
}

// Table tracks, per box, how many calls each loaded model may run at once, plus
// the in-flight count for every key and a single oldest-first waiting line.
type Table struct {
	mu        sync.Mutex
	boxes     map[string]map[string]int                   // endpoint URL -> loaded model -> slots (0 = no limit); missing box = unknown
	unmatched map[string][]string                         // endpoint URL -> loaded names not matched to any discovered /v1/models name
	facts     map[string]map[string]profile.LMStudioFacts // endpoint URL -> model -> what LM Studio says about it; missing box = not described
	used      map[Key]int                                 // in-flight calls, counted for every key
	waiting   []*waiter                                   // oldest first
}

type waiter struct {
	cands []*domain.Endpoint
	keys  map[string]Key // endpoint URL -> key, computed once before locking
	pick  func([]*domain.Endpoint) (*domain.Endpoint, error)
	grant chan Grant // buffered, size 1
	model string     // the model this waiter wants, for status counting
}

// New returns an empty table. Methods guard on a nil receiver so the retry
// handler's nil Table (slots == nil) stays safe to call.
func New() *Table {
	return &Table{
		boxes:     make(map[string]map[string]int),
		unmatched: make(map[string][]string),
		facts:     make(map[string]map[string]profile.LMStudioFacts),
		used:      make(map[Key]int),
	}
}

// SetBox records a successful read for one box (known state), then hands any
// newly eligible or free slots to waiting calls.
func (t *Table) SetBox(endpointURL string, loaded map[string]int) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.boxes[endpointURL] = loaded
	t.dispatch()
	t.mu.Unlock()
}

// ForgetBox puts a box back to unknown (no limits, no facts), then dispatches.
func (t *Table) ForgetBox(endpointURL string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.boxes, endpointURL)
	delete(t.facts, endpointURL)
	t.dispatch()
	t.mu.Unlock()
}

// Acquire returns a box with a free slot among cands, waiting if none is free.
// keys maps each candidate's endpoint URL to its key. pick is the balancer,
// called on the free eligible candidates only.
func (t *Table) Acquire(ctx context.Context, cands []*domain.Endpoint, keys map[string]Key,
	pick func([]*domain.Endpoint) (*domain.Endpoint, error)) (Grant, error) {

	if t == nil {
		return Grant{}, fmt.Errorf("slots: table not configured")
	}
	if len(cands) == 0 {
		return Grant{}, fmt.Errorf("slots: no candidate boxes")
	}

	t.mu.Lock()

	free := t.freeEligible(cands, keys)

	var grant Grant
	if len(free) > 0 {
		if endpoint, err := pick(free); err == nil {
			k := keys[endpoint.URLString]
			t.used[k]++
			grant = Grant{Endpoint: endpoint, Key: k, Release: t.releaseFunc(k)}
		}
	}

	if grant.Endpoint != nil {
		t.mu.Unlock()
		return grant, nil
	}

	// No free candidate, or pick failed: wait for a later SetBox/Release.
	w := t.enqueue(cands, keys, pick)
	t.mu.Unlock()

	select {
	case <-ctx.Done():
		return Grant{}, t.cancel(w, ctx.Err())
	case g := <-w.grant:
		return g, nil
	}
}

// enqueue appends a waiter for the given candidates and returns it. The caller
// holds t.mu.
func (t *Table) enqueue(cands []*domain.Endpoint, keys map[string]Key,
	pick func([]*domain.Endpoint) (*domain.Endpoint, error)) *waiter {

	w := &waiter{
		cands: cands,
		keys:  keys,
		pick:  pick,
		grant: make(chan Grant, 1),
		model: modelFor(keys, cands),
	}
	t.waiting = append(t.waiting, w)
	return w
}

// freeEligible returns the candidates that may take a call now, following the
// design rules: skip known boxes that do not list the model when some box does;
// otherwise treat every candidate as eligible with no limit. A box is free when
// it has no limit or fewer in-flight calls than its slots.
func (t *Table) freeEligible(cands []*domain.Endpoint, keys map[string]Key) []*domain.Endpoint {

	anyLoaded := false
	for _, c := range cands {
		box, known := t.boxes[c.URLString]
		if !known {
			continue
		}
		if _, loaded := box[keys[c.URLString].Model]; loaded {
			anyLoaded = true
			break
		}
	}

	var free []*domain.Endpoint
	for _, c := range cands {
		url := c.URLString
		box, known := t.boxes[url]
		if !known {
			free = append(free, c) // unknown box: eligible, no limit
			continue
		}
		limit, loaded := box[keys[url].Model]
		if !loaded {
			if anyLoaded {
				continue // known box without the model: skip (rule 1)
			}
			// No known box lists the model: eligible with no limit (rule 2).
			free = append(free, c)
			continue
		}
		inUse := t.used[Key{url, keys[url].Model}]
		if limit != 0 && inUse >= limit {
			continue // busy
		}
		free = append(free, c)
	}
	return free
}

// dispatch serves waiting calls oldest first. Runs under t.mu. A waiter whose
// pick errors is kept so later waiters are still served (T17).
func (t *Table) dispatch() {
	kept := t.waiting[:0]
	for _, w := range t.waiting {
		free := t.freeEligible(w.cands, w.keys)
		if len(free) == 0 {
			kept = append(kept, w)
			continue
		}
		endpoint, err := w.pick(free)
		if err != nil {
			kept = append(kept, w) // skip this waiter, keep walking
			continue
		}
		k := w.keys[endpoint.URLString]
		t.used[k]++
		w.grant <- Grant{Endpoint: endpoint, Key: k, Release: t.releaseFunc(k)}
	}
	t.waiting = kept
	t.cleanup()
}

// cleanup drops in-flight counts that no longer correspond to a loaded model so
// the maps do not grow without bound. Runs under t.mu.
func (t *Table) cleanup() {
	for k, n := range t.used {
		if n != 0 {
			continue
		}
		box, ok := t.boxes[k.EndpointURL]
		if !ok {
			delete(t.used, k)
			continue
		}
		if _, loaded := box[k.Model]; !loaded {
			delete(t.used, k)
		}
	}
}

// releaseKey subtracts one from the in-flight count for ks (never below 0), then
// dispatches. Wrapped in sync.Once per grant so a double Release never frees
// twice. Runs under t.mu.
func (t *Table) releaseKey(ks Key) {
	t.mu.Lock()
	if t.used[ks] > 0 {
		t.used[ks]--
	}
	t.dispatch()
	t.mu.Unlock()
}

// releaseFunc returns a once-guarded Release for the granted key.
func (t *Table) releaseFunc(ks Key) func() {
	var once sync.Once
	return func() {
		once.Do(func() { t.releaseKey(ks) })
	}
}

// modelFor reports the model a waiter wants, from its first candidate's key. All
// candidates share one request model; this is only for status counting.
func modelFor(keys map[string]Key, cands []*domain.Endpoint) string {
	if len(cands) == 0 {
		return ""
	}
	return keys[cands[0].URLString].Model
}

// cancel removes w from the waiting line, or takes back a grant that was already
// sent so no slot leaks. It locks on its own because Acquire calls it after
// releasing t.mu.
func (t *Table) cancel(w *waiter, cause error) error {
	t.mu.Lock()
	for i := range t.waiting {
		if t.waiting[i] == w {
			t.waiting = append(t.waiting[:i], t.waiting[i+1:]...)
			break
		}
	}
	var g Grant
	select {
	case g = <-w.grant: // grant already delivered; free it after unlocking
	default:
	}
	t.mu.Unlock()

	if g.Endpoint != nil {
		g.Release()
	}
	return cause
}

// SetUnmatched records loaded model names on a box that did not match any
// discovered /v1/models name, so the status page can flag them.
func (t *Table) SetUnmatched(endpointURL string, names []string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.unmatched[endpointURL] = names
	t.mu.Unlock()
}

// SetFacts records what LM Studio says about each model on one box.
func (t *Table) SetFacts(endpointURL string, facts map[string]profile.LMStudioFacts) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.facts[endpointURL] = facts
	t.mu.Unlock()
}

// ForgetFacts drops a box's facts, keeping its slots for dispatch.
func (t *Table) ForgetFacts(endpointURL string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.facts, endpointURL)
	t.mu.Unlock()
}

// Facts returns the facts for one box sorted by model, or nil when the box's
// models have not been described.
func (t *Table) Facts(endpointURL string) []profile.LMStudioFacts {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	box, ok := t.facts[endpointURL]
	if !ok {
		return nil
	}
	out := make([]profile.LMStudioFacts, 0, len(box))
	for _, f := range box {
		out = append(out, f)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Model < out[j].Model })
	return out
}

// Snapshot is for the status page: slots and in use per key, how many calls
// wait per model, and unmatched loaded instances per box.
func (t *Table) Snapshot() Snapshot {
	if t == nil {
		return Snapshot{Endpoints: map[string]EndpointSlots{}, Waiting: map[string]int{}}
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	endpoints := make(map[string]EndpointSlots, len(t.boxes))
	for url, loaded := range t.boxes {
		es := EndpointSlots{URL: url, Slots: []SlotInfo{}, Unmatched: t.unmatched[url]}
		for model, limit := range loaded {
			es.Slots = append(es.Slots, SlotInfo{Model: model, Capacity: limit, InUse: t.used[Key{url, model}]})
		}
		endpoints[url] = es
	}

	waiting := make(map[string]int)
	for _, w := range t.waiting {
		waiting[w.model]++
	}

	return Snapshot{Endpoints: endpoints, Waiting: waiting}
}

// SlotInfo is one loaded model's capacity (0 = no limit) and in-flight count.
type SlotInfo struct {
	Model    string `json:"model"`
	Capacity int    `json:"capacity"`
	InUse    int    `json:"in_use"`
}

// EndpointSlots holds the slots and unmatched names for one box.
type EndpointSlots struct {
	URL       string     `json:"url"`
	Slots     []SlotInfo `json:"slots"`
	Unmatched []string   `json:"unmatched,omitempty"`
}

// Snapshot is a point-in-time view of the table for the status page.
type Snapshot struct {
	Endpoints map[string]EndpointSlots `json:"endpoints"`
	Waiting   map[string]int           `json:"waiting"`
}
