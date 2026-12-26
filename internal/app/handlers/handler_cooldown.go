package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"time"

	"github.com/thushan/olla/internal/adapter/registry"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/core/ports"
)

// CooldownPath is the cooldown route: POST marks a model on a node, GET lists the
// marks. A mark stops new requests for the model going to that node; nothing
// else happens to the model or to requests already running or queued.
const CooldownPath = "/internal/cooldown"

type cooldownRequest struct {
	Node  string `json:"node"`
	Model string `json:"model"`
}

type cooldownMark struct {
	Node  string `json:"node"`
	Model string `json:"model"`
	Since string `json:"since"`
}

type cooldownListResponse struct {
	Cooldowns []cooldownMark `json:"cooldowns"`
}

func (a *Application) cooldownHandler(w http.ResponseWriter, r *http.Request) {
	if a.cooldowns == nil {
		writeCooldownError(w, http.StatusServiceUnavailable, "cooldown is not available")
		return
	}

	switch r.Method {
	case http.MethodPost:
		a.cooldownSet(w, r)
	case http.MethodGet:
		a.cooldownList(w, r)
	default:
		w.Header().Set("Allow", "GET, POST")
		writeCooldownError(w, http.StatusMethodNotAllowed, "use POST to set a cooldown or GET to list them")
	}
}

func (a *Application) cooldownSet(w http.ResponseWriter, r *http.Request) {
	var req cooldownRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeCooldownError(w, http.StatusBadRequest, "body must be JSON like {\"node\":\"...\",\"model\":\"...\"}")
		return
	}
	if req.Node == "" || req.Model == "" {
		writeCooldownError(w, http.StatusBadRequest, "node and model are both required")
		return
	}

	ctx := r.Context()
	endpoints, err := a.repository.GetAll(ctx)
	if err != nil {
		writeCooldownError(w, http.StatusInternalServerError, "failed to read endpoints")
		return
	}
	var node *domain.Endpoint
	for _, ep := range endpoints {
		if ep.Name == req.Node {
			node = ep
			break
		}
	}
	if node == nil {
		writeCooldownError(w, http.StatusNotFound, "no node named "+req.Node)
		return
	}

	// The mark is keyed by the name the node lists, so a typo is refused here
	// rather than silently doing nothing.
	native := a.nativeModelOn(ctx, node.URLString, req.Model)
	if native == "" {
		writeCooldownError(w, http.StatusNotFound, "node "+req.Node+" does not list model "+req.Model)
		return
	}

	since := a.cooldowns.Set(node.URLString, native)
	a.logger.Info("Cooldown set", "node", node.Name, "model", native)

	w.Header().Set(constants.HeaderContentType, constants.ContentTypeJSON)
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(cooldownMark{Node: node.Name, Model: native, Since: since.UTC().Format(time.RFC3339)})
}

func (a *Application) cooldownList(w http.ResponseWriter, r *http.Request) {
	names := make(map[string]string)
	if endpoints, err := a.repository.GetAll(r.Context()); err == nil {
		for _, ep := range endpoints {
			names[ep.URLString] = ep.Name
		}
	}

	// never nil, so the JSON is [] and not null
	marks := make([]cooldownMark, 0)
	for _, e := range a.cooldowns.List() {
		node := names[e.EndpointURL]
		if node == "" {
			node = e.EndpointURL
		}
		marks = append(marks, cooldownMark{Node: node, Model: e.Model, Since: e.Since.UTC().Format(time.RFC3339)})
	}

	w.Header().Set(constants.HeaderContentType, constants.ContentTypeJSON)
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(cooldownListResponse{Cooldowns: marks})
}

func writeCooldownError(w http.ResponseWriter, status int, message string) {
	w.Header().Set(constants.HeaderContentType, constants.ContentTypeJSON)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}

// nativeModelOn returns the name the box lists for a requested model name, or ""
// when the box does not have it. The request may carry the box's own name, the
// unified model id, or a unified alias; all of them are the same model on the box.
func (a *Application) nativeModelOn(ctx context.Context, endpointURL, requested string) string {
	if a.modelRegistry == nil || requested == "" {
		return ""
	}

	if models, err := a.modelRegistry.GetModelsForEndpoint(ctx, endpointURL); err == nil {
		for _, m := range models {
			if m != nil && m.Name == requested {
				return requested
			}
		}
	}

	if unifiedRegistry, ok := a.modelRegistry.(*registry.UnifiedMemoryModelRegistry); ok {
		if unified, err := unifiedRegistry.GetUnifiedModel(ctx, requested); err == nil && unified != nil {
			if source := unified.GetEndpointByURL(endpointURL); source != nil {
				return source.NativeName
			}
		}
	}
	return ""
}

// isCooling reports whether the box's own model name is marked on the box.
func (a *Application) isCooling(endpointURL, native string) bool {
	return a.cooldowns != nil && a.cooldowns.IsCooling(endpointURL, native)
}

// hasCooldowns is the cheap test that lets routing skip all cooldown work when
// the operator has marked nothing.
func (a *Application) hasCooldowns() bool {
	return a.cooldowns != nil && a.cooldowns.Len() > 0
}

// modelCoolingOn reports whether a requested model name resolves, on the box, to
// a model that is cooling there.
func (a *Application) modelCoolingOn(ctx context.Context, endpointURL, requested string) bool {
	if !a.hasCooldowns() || requested == "" {
		return false
	}
	cooling := a.cooldowns.ModelsOn(endpointURL)
	if len(cooling) == 0 {
		return false
	}
	if slices.Contains(cooling, requested) {
		return true
	}
	native := a.nativeModelOn(ctx, endpointURL, requested)
	return native != "" && slices.Contains(cooling, native)
}

// cooldownSkip is the check family and alias resolution use to leave cooling
// (box, model) pairs out; nil when there is nothing to leave out.
func (a *Application) cooldownSkip(ctx context.Context) registry.SkipFunc {
	if !a.hasCooldowns() {
		return nil
	}
	return func(endpointURL, modelName string) bool {
		return a.modelCoolingOn(ctx, endpointURL, modelName)
	}
}

// dropCoolingEndpoints is the last pass of endpoint selection. It removes every
// endpoint whose model for this request is cooling there, whichever path produced
// the list (including the fall-back-to-everything paths). The model for an
// endpoint is its entry in the alias or family rewrite map when there is one,
// otherwise the model the request names.
func (a *Application) dropCoolingEndpoints(ctx context.Context, endpoints []*domain.Endpoint, profile *domain.RequestProfile) []*domain.Endpoint {
	if profile == nil || profile.ModelName == "" || len(endpoints) == 0 || !a.hasCooldowns() {
		return endpoints
	}

	var rewrite map[string]string
	if profile.InspectionMeta != nil {
		if raw, ok := profile.InspectionMeta.Load(constants.ContextModelAliasMapKey); ok {
			rewrite, _ = raw.(map[string]string)
		}
	}

	kept := make([]*domain.Endpoint, 0, len(endpoints))
	for _, ep := range endpoints {
		model := profile.ModelName
		if mapped, ok := rewrite[ep.GetURLString()]; ok && mapped != "" {
			model = mapped
		}
		if a.modelCoolingOn(ctx, ep.GetURLString(), model) {
			continue
		}
		kept = append(kept, ep)
	}

	if len(kept) == 0 && len(endpoints) > 0 {
		// answer like a model no node has, rather than a bare empty list
		profile.RoutingDecision = ports.NewRoutingDecision("cooldown", ports.RoutingActionRejected, constants.RoutingReasonModelNotFound)
	}
	return kept
}
