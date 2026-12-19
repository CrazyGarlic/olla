package discovery

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/thushan/olla/internal/adapter/registry/profile"
	"github.com/thushan/olla/internal/core/domain"
)

// lmstudioSlotsHTTPClient is separate from http.DefaultClient so the slot read
// does not share connection state with the proxy path. The request still carries
// discoveryCtx, so its timeout and cancellation govern the call.
var lmstudioSlotsHTTPClient = &http.Client{}

// LMStudioSlotRead is the result of reading /api/v1/models for slot counting.
type LMStudioSlotRead struct {
	// OK means the read succeeded and Loaded holds the parsed slot counts.
	OK bool
	// NotFound means HTTP 404: LM Studio is older than 0.4, which has no
	// loaded_instances field, so the box carries no limits.
	NotFound bool
	// Loaded maps each loaded model name to its slot count (0 = no limit).
	Loaded map[string]int
	// Facts is what LM Studio says about each model on the box, loaded or not.
	Facts map[string]profile.LMStudioFacts
}

// readLMStudioSlots calls GET {endpoint}/api/v1/models under ctx with the same
// headers and auth as model discovery, and returns the parsed slot counts. A
// 404 reports NotFound. Any other failure (transport error, non-200 status, bad
// JSON) returns a non-nil error so the caller keeps the last known state.
func readLMStudioSlots(ctx context.Context, endpoint *domain.Endpoint) (LMStudioSlotRead, error) {
	url := strings.TrimRight(endpoint.URLString, "/") + "/api/v1/models"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return LMStudioSlotRead{}, err
	}
	req.Header.Set("Accept", "application/json")
	for name, value := range endpoint.Headers {
		req.Header.Set(name, value)
	}
	if endpoint.AuthHeaderName != "" {
		req.Header.Set(endpoint.AuthHeaderName, endpoint.AuthHeaderValue)
	}

	resp, err := lmstudioSlotsHTTPClient.Do(req)
	if err != nil {
		return LMStudioSlotRead{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return LMStudioSlotRead{NotFound: true}, nil
	}
	if resp.StatusCode != http.StatusOK {
		return LMStudioSlotRead{}, fmt.Errorf("lmstudio slots: HTTP %d from %s", resp.StatusCode, url)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseSize))
	if err != nil {
		return LMStudioSlotRead{}, err
	}

	loaded, err := profile.ParseLMStudioSlots(body)
	if err != nil {
		return LMStudioSlotRead{}, fmt.Errorf("lmstudio slots: parse %s: %w", url, err)
	}
	facts, err := profile.ParseLMStudioFacts(body)
	if err != nil {
		return LMStudioSlotRead{}, fmt.Errorf("lmstudio facts: parse %s: %w", url, err)
	}
	return LMStudioSlotRead{OK: true, Loaded: loaded, Facts: facts}, nil
}

// unmatchedLoadedNames returns loaded model names that did not match any
// discovered /v1/models name. A loaded model whose name differs from its
// /v1/models id cannot be matched to calls, so it is reported as unmatched.
func unmatchedLoadedNames(loaded map[string]int, discovered []*domain.ModelInfo) []string {
	known := make(map[string]bool, len(discovered))
	for _, m := range discovered {
		if m != nil && m.Name != "" {
			known[m.Name] = true
		}
	}

	var unmatched []string
	for name := range loaded {
		if !known[name] {
			unmatched = append(unmatched, name)
		}
	}
	sort.Strings(unmatched)
	return unmatched
}
