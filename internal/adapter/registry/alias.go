package registry

import (
	"context"
	"regexp"
	"sort"
	"strings"

	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/logger"
)

// AliasResolver resolves model aliases to actual model names and their endpoints.
// It sits between the handler and the model registry to transparently expand aliases
// into the concrete model names that backends recognise.
//
// Besides the configured aliases it resolves model families from the live registry:
// a requested name that no endpoint serves exactly but that shares a family with
// served models behaves like an alias over those models. Families are never stored;
// they are derived from the registry on each request so they follow every rescan.
type AliasResolver struct {
	// aliases maps a virtual model name to a list of actual model names
	aliases map[string][]string
	logger  logger.StyledLogger
}

// NewAliasResolver creates a new AliasResolver from the configured alias map.
// It is never nil: family resolution needs it even when no aliases are configured.
func NewAliasResolver(aliases map[string][]string, logger logger.StyledLogger) *AliasResolver {
	return &AliasResolver{
		aliases: aliases,
		logger:  logger,
	}
}

// sizeToken matches a parameter-count token such as "35b", "8b" or "0.6b".
var sizeToken = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?b$`)

// FamilyOf returns the family of a model name. The name is lowercased, any
// publisher prefix (everything up to the last "/") is dropped, and it is split on
// "-" and "_". The family is the tokens up to and including the first size token,
// joined with "-". A name with no size token is its own family.
//
// Callers that list family names apply the identical rule so both sides agree on
// what a family is; change them together.
func FamilyOf(modelName string) string {
	name := strings.ToLower(modelName)
	if i := strings.LastIndex(name, "/"); i >= 0 {
		name = name[i+1:]
	}

	tokens := strings.FieldsFunc(name, func(r rune) bool { return r == '-' || r == '_' })
	for i, tok := range tokens {
		if sizeToken.MatchString(tok) {
			return strings.Join(tokens[:i+1], "-")
		}
	}
	return name
}

// IsAlias returns true if the given model name is a configured alias
func (r *AliasResolver) IsAlias(modelName string) bool {
	_, ok := r.aliases[modelName]
	return ok
}

// GetActualModels returns the list of actual model names for an alias.
// Returns nil if the model name is not an alias.
func (r *AliasResolver) GetActualModels(aliasName string) []string {
	return r.aliases[aliasName]
}

// SkipFunc reports whether a (box, model) pair must not be offered when an alias
// or family is resolved, for example because the operator has put that model on
// cooldown for that box. A nil SkipFunc skips nothing.
type SkipFunc func(endpointURL, modelName string) bool

// EndpointModelMapping maps an endpoint URL to the actual model name it should receive
type EndpointModelMapping struct {
	EndpointURL string
	ModelName   string
}

// ResolveEndpoints queries the registry for all endpoints that serve any of the aliased
// model names. It returns the combined endpoint list and a mapping from endpoint URL to
// the actual model name that endpoint knows, so the proxy can rewrite the request body.
// Pairs that skip reports are left out, so a box maps to its next model instead.
func (r *AliasResolver) ResolveEndpoints(
	ctx context.Context,
	aliasName string,
	registry domain.ModelRegistry,
	skip SkipFunc,
) (map[string]string, error) {
	actualModels := r.aliases[aliasName]
	if len(actualModels) == 0 {
		return nil, nil
	}
	return r.resolveModels(ctx, aliasName, actualModels, registry, skip), nil
}

// resolveModels maps each endpoint serving any of actualModels to the first of
// them (in list order) that it serves and that skip does not rule out.
func (r *AliasResolver) resolveModels(
	ctx context.Context,
	aliasName string,
	actualModels []string,
	registry domain.ModelRegistry,
	skip SkipFunc,
) map[string]string {
	// endpointToModel maps endpoint URL → actual model name for that endpoint
	endpointToModel := make(map[string]string)

	for _, modelName := range actualModels {
		endpoints, err := registry.GetEndpointsForModel(ctx, modelName)
		if err != nil {
			r.logger.Debug("Failed to get endpoints for aliased model",
				"alias", aliasName,
				"model", modelName,
				"error", err)
			continue
		}

		for _, endpointURL := range endpoints {
			// A skipped pair falls through to the box's next model in the list
			if skip != nil && skip(endpointURL, modelName) {
				continue
			}

			// First model found for an endpoint wins - this ensures deterministic
			// behaviour when multiple aliased names resolve to the same endpoint
			if _, exists := endpointToModel[endpointURL]; !exists {
				endpointToModel[endpointURL] = modelName
			}
		}
	}

	if len(endpointToModel) > 0 {
		r.logger.Debug("Resolved model alias to endpoints",
			"alias", aliasName,
			"actual_models", actualModels,
			"endpoint_count", len(endpointToModel))
	}

	return endpointToModel
}

// FamilyModels returns the registry model names in the same family as modelName,
// sorted ascending, or nil when modelName is a configured alias, is served exactly
// by some endpoint, or has no family members. Names come from the registry as the
// backends report them, so they are the names GetEndpointsForModel accepts and the
// ones to write into the request body.
func (r *AliasResolver) FamilyModels(ctx context.Context, modelName string, registry domain.ModelRegistry) []string {
	if modelName == "" || r.IsAlias(modelName) {
		return nil
	}

	// An exactly served name keeps the standard single-model path, so a client that
	// pins a build never gets another one.
	if exact, err := registry.GetEndpointsForModel(ctx, modelName); err == nil && len(exact) > 0 {
		return nil
	}

	all, err := registry.GetAllModels(ctx)
	if err != nil {
		r.logger.Debug("Failed to list models for family resolution",
			"model", modelName,
			"error", err)
		return nil
	}

	family := FamilyOf(modelName)
	seen := make(map[string]struct{})
	var members []string
	for _, models := range all {
		for _, m := range models {
			if m == nil || m.Name == "" {
				continue
			}
			if _, dup := seen[m.Name]; dup {
				continue
			}
			if FamilyOf(m.Name) != family {
				continue
			}
			seen[m.Name] = struct{}{}
			members = append(members, m.Name)
		}
	}

	// Sorted so an endpoint serving several builds always gets the same one,
	// which keeps a chat on one build rather than flipping between them.
	sort.Strings(members)
	return members
}

// ResolveFamilyEndpoints resolves a family name like an alias whose actual models
// are the family's members. It returns nil when modelName is not a family request
// (see FamilyModels). Pairs that skip reports are left out, as in ResolveEndpoints.
func (r *AliasResolver) ResolveFamilyEndpoints(
	ctx context.Context,
	modelName string,
	registry domain.ModelRegistry,
	skip SkipFunc,
) (map[string]string, error) {
	members := r.FamilyModels(ctx, modelName, registry)
	if len(members) == 0 {
		return nil, nil
	}
	return r.resolveModels(ctx, modelName, members, registry, skip), nil
}
