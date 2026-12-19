package handlers

// Olla serves its OpenAI-compatible model listing under /olla/proxy/v1/models
// and /olla/{provider}/v1/models, and the listing carries fields LM Studio never
// emits. Serving /v1/* at the root lets an existing OpenAI client switch from a
// single LM Studio node to Olla by changing only its base URL. A prefixed path
// breaks that, and an extra key in data[] breaks clients that round-trip the
// listing.
//
// The root listing is projected down to exactly the key set LM Studio returns.
// The projection narrows the existing OpenAI converter output rather than adding
// a second model pipeline: model id selection, health filtering and
// de-duplication stay in one place, so this file only has to agree about the
// key set.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/thushan/olla/internal/adapter/converter"
	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
)

// RootOpenAICompatPrefix is the root path OpenAI traffic is served on, so a
// client configured with base URL http://router:port/v1 works unmodified.
const RootOpenAICompatPrefix = "/v1/"

// RootOpenAIModelsPath is the root model listing.
const RootOpenAIModelsPath = "/v1/models"

// lmStudioModelEntry is one element of LM Studio's GET /v1/models data array.
//
// The key set here is the contract. It is asserted against the recorded fixture
// by TestRootModelsMatchesLMStudioShape, so adding a field here without
// re-recording the fixture fails the build rather than silently shipping.
type lmStudioModelEntry struct {
	ID      string `json:"id"`
	Object  string `json:"object"`
	OwnedBy string `json:"owned_by"`
}

// lmStudioModelsResponse is LM Studio's GET /v1/models envelope.
type lmStudioModelsResponse struct {
	Data   []lmStudioModelEntry `json:"data"`
	Object string               `json:"object"`
}

// lmStudioOwnedBy is the owner string LM Studio reports. The prefixed listing
// reports "olla", which is a value change a strict client can see, so the root
// listing restores LM Studio's.
const lmStudioOwnedBy = "organization_owner"

// rootStrippedFields documents the keys the projection removes relative to the
// prefixed OpenAI listing and the wider unified listing. Named explicitly so the
// conformance test can assert their absence by name and produce a failure
// message that says which one came back.
var rootStrippedFields = []string{"root", "parent", "max_context_length", "available_on", "created"}

// RootStrippedFields exposes the stripped-field list to the conformance test.
func RootStrippedFields() []string {
	return append([]string(nil), rootStrippedFields...)
}

// registerRootOpenAIRoutes adds the root-level OpenAI-compatible surface.
//
// The order matters. /v1/models is registered as an exact pattern and /v1/ as a
// subtree, so Go's ServeMux prefers the exact match for the listing and falls
// through to the proxy for everything else under /v1 (chat/completions,
// embeddings, completions). That avoids enumerating and then chasing the set of
// proxied OpenAI paths.
func (a *Application) registerRootOpenAIRoutes() {
	a.routeRegistry.RegisterWithMethod(
		RootOpenAIModelsPath,
		a.rootOpenAIModelsHandler,
		"LM Studio-shaped models",
		"GET",
	)

	// Registered without RegisterProxyRoute on purpose. RegisterProxyRoute
	// would put "/v1/" in the context as a strip prefix and the proxy would
	// forward /chat/completions to the node instead of /v1/chat/completions.
	// Root paths need no stripping, and stripRoutePrefix is a no-op when the
	// context key is absent.
	a.routeRegistry.RegisterWithMethod(
		RootOpenAICompatPrefix,
		a.proxyHandler,
		"OpenAI-compatible proxy at root",
		"POST",
	)
}

// rootOpenAIModelsHandler serves GET /v1/models in LM Studio's exact shape.
func (a *Application) rootOpenAIModelsHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	models, err := a.getRoutableModels(ctx)
	if err != nil {
		a.logger.Error("Root models listing failed", "error", err)
		writeOpenAIError(w, http.StatusInternalServerError, "Failed to list models.")
		return
	}

	upstream, err := a.convertModelsToProviderFormat(models, "openai")
	if err != nil {
		a.logger.Error("Root models conversion failed", "error", err)
		writeOpenAIError(w, http.StatusInternalServerError, "Failed to list models.")
		return
	}

	oai, ok := upstream.(converter.OpenAIModelResponse)
	if !ok {
		// A change to the converter's return type must not silently degrade to
		// a wrong-shaped listing; fail loudly instead.
		a.logger.Error("Root models projection failed: unexpected converter type",
			"type", fmt.Sprintf("%T", upstream))
		writeOpenAIError(w, http.StatusInternalServerError, "Failed to list models.")
		return
	}

	w.Header().Set(constants.HeaderContentType, constants.ContentTypeJSON)
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(projectToLMStudioShape(oai))
}

// projectToLMStudioShape narrows the OpenAI listing to LM Studio's keys.
func projectToLMStudioShape(in converter.OpenAIModelResponse) lmStudioModelsResponse {
	out := lmStudioModelsResponse{
		Object: "list",
		Data:   make([]lmStudioModelEntry, 0, len(in.Data)),
	}
	for _, m := range in.Data {
		out.Data = append(out.Data, lmStudioModelEntry{
			ID:      m.ID,
			Object:  "model",
			OwnedBy: lmStudioOwnedBy,
		})
	}
	return out
}

// getRoutableModels returns every model reachable through the router right now.
//
// Same pipeline as getProviderModels minus the provider constraint, because the
// root path is not scoped to one backend type. Health filtering is kept: a model
// on an unreachable node must drop out of the catalogue.
func (a *Application) getRoutableModels(ctx context.Context) ([]*domain.UnifiedModel, error) {
	unifiedRegistry, ok := a.modelRegistry.(*registry.UnifiedMemoryModelRegistry)
	if !ok {
		return nil, errors.New("unified models not supported by the configured registry")
	}

	unifiedModels, err := unifiedRegistry.GetUnifiedModels(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get unified models: %w", err)
	}

	healthyModels, err := a.filterModelsByHealth(ctx, unifiedModels)
	if err != nil {
		return nil, fmt.Errorf("failed to filter models by health: %w", err)
	}

	return healthyModels, nil
}

// writeOpenAIError emits an OpenAI-shaped error body.
//
// http.Error would emit text/plain, which an OpenAI client cannot parse. The
// message is a fixed string: the underlying error is logged, not returned, so
// an internal failure cannot leak node addresses or model names to a client.
func writeOpenAIError(w http.ResponseWriter, status int, message string) {
	w.Header().Set(constants.HeaderContentType, constants.ContentTypeJSON)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    "api_error",
			"param":   nil,
			"code":    nil,
		},
	})
}
