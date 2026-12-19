package handlers

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/thushan/olla/internal/adapter/discovery"
	"github.com/thushan/olla/internal/core/constants"
)

// ModelsRefreshPath rescans every box on demand (POST). Registered as an exact
// pattern, so it wins over the /v1/ proxy subtree.
const ModelsRefreshPath = "/v1/models/refresh"

// modelsRefresher is the discovery service's on-demand rescan.
type modelsRefresher interface {
	RefreshNow(ctx context.Context) ([]discovery.EndpointRefresh, error)
}

// modelsRefreshResponse is the result per box; a box that could not be
// rescanned keeps its models as of its last good scan.
type modelsRefreshResponse struct {
	Endpoints []discovery.EndpointRefresh `json:"endpoints"`
}

// modelsRefreshHandler rescans every box now and answers once the combined
// model list (/olla/models) is updated.
func (a *Application) modelsRefreshHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeOpenAIError(w, http.StatusMethodNotAllowed, "Use POST to refresh the model list.")
		return
	}

	refresher, ok := a.discoveryService.(modelsRefresher)
	if !ok || refresher == nil {
		writeOpenAIError(w, http.StatusServiceUnavailable, "Model refresh is not available.")
		return
	}

	results, err := refresher.RefreshNow(r.Context())
	if err != nil {
		a.logger.Error("Model refresh failed", "error", err)
		writeOpenAIError(w, http.StatusInternalServerError, "Model refresh failed: "+err.Error())
		return
	}

	w.Header().Set(constants.HeaderContentType, constants.ContentTypeJSON)
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(modelsRefreshResponse{Endpoints: results})
}
