package ports

import "time"

// CooldownEntry is one mark: stop routing new requests for Model to the box at
// EndpointURL. Model is the name that box lists (its native name).
type CooldownEntry struct {
	Since       time.Time
	EndpointURL string
	Model       string
}

// CooldownStore holds the operator's cooldown marks. It is memory only: marks
// do not survive a restart, and each one clears itself (see ClearEndpoint and
// RetainModels) rather than on a timer. Implementations are safe for
// concurrent use.
type CooldownStore interface {
	// Set marks model on the box. A repeat Set keeps the first time and
	// returns it.
	Set(endpointURL, model string) time.Time
	// IsCooling reports whether model, by the name the box lists it under,
	// is marked on the box.
	IsCooling(endpointURL, model string) bool
	// ModelsOn returns the model names marked on one box.
	ModelsOn(endpointURL string) []string
	// List returns every mark, oldest first.
	List() []CooldownEntry
	// Len is the number of marks.
	Len() int
	// ClearEndpoint drops every mark on one box and returns how many it dropped.
	ClearEndpoint(endpointURL string) int
	// RetainModels drops the box's marks whose model is not in listed and
	// returns how many it dropped.
	RetainModels(endpointURL string, listed []string) int
}
