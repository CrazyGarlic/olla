// Package cooldown keeps the operator's "stop sending new requests for model G
// to box B" marks in memory.
package cooldown

import (
	"sort"
	"time"

	"github.com/puzpuzpuz/xsync/v4"

	"github.com/thushan/olla/internal/core/ports"
)

type key struct {
	endpointURL string
	model       string
}

// Store is the in-memory ports.CooldownStore.
type Store struct {
	marks *xsync.Map[key, time.Time]
}

var _ ports.CooldownStore = (*Store)(nil)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{marks: xsync.NewMap[key, time.Time]()}
}

// Set marks model on the box and returns when the mark was first set.
func (s *Store) Set(endpointURL, model string) time.Time {
	// LoadOrStore keeps the first time when two callers race on the same mark
	since, _ := s.marks.LoadOrStore(key{endpointURL, model}, time.Now().UTC())
	return since
}

// IsCooling reports whether model is marked on the box.
func (s *Store) IsCooling(endpointURL, model string) bool {
	_, ok := s.marks.Load(key{endpointURL, model})
	return ok
}

// ModelsOn returns the model names marked on one box, sorted.
func (s *Store) ModelsOn(endpointURL string) []string {
	var models []string
	s.marks.Range(func(k key, _ time.Time) bool {
		if k.endpointURL == endpointURL {
			models = append(models, k.model)
		}
		return true
	})
	sort.Strings(models)
	return models
}

// List returns every mark, oldest first.
func (s *Store) List() []ports.CooldownEntry {
	entries := make([]ports.CooldownEntry, 0, s.marks.Size())
	s.marks.Range(func(k key, since time.Time) bool {
		entries = append(entries, ports.CooldownEntry{EndpointURL: k.endpointURL, Model: k.model, Since: since})
		return true
	})
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].Since.Equal(entries[j].Since) {
			return entries[i].Since.Before(entries[j].Since)
		}
		if entries[i].EndpointURL != entries[j].EndpointURL {
			return entries[i].EndpointURL < entries[j].EndpointURL
		}
		return entries[i].Model < entries[j].Model
	})
	return entries
}

// Len is the number of marks.
func (s *Store) Len() int {
	return s.marks.Size()
}

// ClearEndpoint drops every mark on one box.
func (s *Store) ClearEndpoint(endpointURL string) int {
	return s.drop(func(k key) bool { return k.endpointURL == endpointURL })
}

// RetainModels drops the box's marks whose model is not in listed.
func (s *Store) RetainModels(endpointURL string, listed []string) int {
	keep := make(map[string]struct{}, len(listed))
	for _, m := range listed {
		keep[m] = struct{}{}
	}
	return s.drop(func(k key) bool {
		if k.endpointURL != endpointURL {
			return false
		}
		_, still := keep[k.model]
		return !still
	})
}

// drop deletes the marks match selects. Deleting during Range is safe for xsync maps.
func (s *Store) drop(match func(key) bool) int {
	n := 0
	s.marks.Range(func(k key, _ time.Time) bool {
		if match(k) {
			s.marks.Delete(k)
			n++
		}
		return true
	})
	return n
}
