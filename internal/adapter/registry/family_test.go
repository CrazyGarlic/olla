package registry

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thushan/olla/internal/core/domain"
)

func TestFamilyOf(t *testing.T) {
	tests := []struct {
		name string
		want string
	}{
		{"Qwen4-35B-Unbound", "qwen4-35b"},
		{"qwen4-35b-a3b-unbound", "qwen4-35b"},
		{"gemma4-26b-a4b-qat-balanced-mtp", "gemma4-26b"},
		{"qwen/qwen3.6-35b-a3b", "qwen3.6-35b"},
		{"qwen3-vl-8b", "qwen3-vl-8b"},
		{"gemma-4-26b-a4b-it-mlx-4bit", "gemma-4-26b"},
		{"text-embedding-nomic", "text-embedding-nomic"},
		// underscores split like dashes, and the family is joined with dashes
		{"Llama_3_8B_Instruct", "llama-3-8b"},
		// decimal sizes count as size tokens
		{"qwen3-0.6b-base", "qwen3-0.6b"},
		// only the part after the last slash is used
		{"org/sub/Model-7B-x", "model-7b"},
		// a trailing slash leaves nothing; the family is then empty rather than a panic
		{"org/", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, FamilyOf(tt.name))
		})
	}
}

func familyTestRegistry(t *testing.T) *MemoryModelRegistry {
	t.Helper()
	ctx := context.Background()
	reg := NewMemoryModelRegistry(createTestLogger())
	require.NoError(t, reg.RegisterModel(ctx, "http://192.168.1.10:1234", &domain.ModelInfo{Name: "Qwen4-35B-Unbound"}))
	require.NoError(t, reg.RegisterModel(ctx, "http://192.168.1.11:1234", &domain.ModelInfo{Name: "qwen4-35b-a3b-unbound"}))
	require.NoError(t, reg.RegisterModel(ctx, "http://192.168.1.12:1234", &domain.ModelInfo{Name: "gemma4-26b-a4b-it"}))
	return reg
}

func TestFamilyModels_MembersSortedAndExactNameExcluded(t *testing.T) {
	ctx := context.Background()
	reg := familyTestRegistry(t)
	r := NewAliasResolver(nil, createTestLogger())

	assert.Equal(t, []string{"Qwen4-35B-Unbound", "qwen4-35b-a3b-unbound"},
		r.FamilyModels(ctx, "qwen4-35b", reg))

	// an exactly served name is not a family request, even though it has siblings
	assert.Nil(t, r.FamilyModels(ctx, "qwen4-35b-a3b-unbound", reg))
	// unknown family
	assert.Nil(t, r.FamilyModels(ctx, "mistral-7b", reg))
	assert.Nil(t, r.FamilyModels(ctx, "", reg))
}

func TestFamilyModels_ConfiguredAliasWins(t *testing.T) {
	ctx := context.Background()
	reg := familyTestRegistry(t)
	r := NewAliasResolver(map[string][]string{"qwen4-35b": {"gemma4-26b-a4b-it"}}, createTestLogger())

	assert.Nil(t, r.FamilyModels(ctx, "qwen4-35b", reg))
}

func TestResolveFamilyEndpoints_RewritesPerEndpoint(t *testing.T) {
	ctx := context.Background()
	reg := familyTestRegistry(t)
	// a box that serves both builds gets the first by sorted name
	require.NoError(t, reg.RegisterModels(ctx, "http://192.168.1.13:1234", []*domain.ModelInfo{
		{Name: "qwen4-35b-a3b-unbound"}, {Name: "Qwen4-35B-Unbound"},
	}))
	r := NewAliasResolver(nil, createTestLogger())

	got, err := r.ResolveFamilyEndpoints(ctx, "qwen4-35b", reg, nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"http://192.168.1.10:1234": "Qwen4-35B-Unbound",
		"http://192.168.1.11:1234": "qwen4-35b-a3b-unbound",
		"http://192.168.1.13:1234": "Qwen4-35B-Unbound",
	}, got)

	// not a family request: nil map
	got, err = r.ResolveFamilyEndpoints(ctx, "mistral-7b", reg, nil)
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestResolveFamilyEndpoints_FollowsRescan(t *testing.T) {
	ctx := context.Background()
	reg := familyTestRegistry(t)
	r := NewAliasResolver(nil, createTestLogger())

	require.NoError(t, reg.RemoveEndpoint(ctx, "http://192.168.1.11:1234"))
	got, _ := r.ResolveFamilyEndpoints(ctx, "qwen4-35b", reg, nil)
	assert.Equal(t, map[string]string{"http://192.168.1.10:1234": "Qwen4-35B-Unbound"}, got)
}

func TestResolveFamilyEndpoints_SkipFallsThroughToNextBuild(t *testing.T) {
	ctx := context.Background()
	reg := familyTestRegistry(t)
	// 192.168.1.13 holds both builds; the first by sorted name is cooling there
	require.NoError(t, reg.RegisterModels(ctx, "http://192.168.1.13:1234", []*domain.ModelInfo{
		{Name: "qwen4-35b-a3b-unbound"}, {Name: "Qwen4-35B-Unbound"},
	}))
	r := NewAliasResolver(nil, createTestLogger())
	skip := func(url, model string) bool {
		return url == "http://192.168.1.13:1234" && model == "Qwen4-35B-Unbound"
	}

	got, err := r.ResolveFamilyEndpoints(ctx, "qwen4-35b", reg, skip)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"http://192.168.1.10:1234": "Qwen4-35B-Unbound",
		"http://192.168.1.11:1234": "qwen4-35b-a3b-unbound",
		"http://192.168.1.13:1234": "qwen4-35b-a3b-unbound",
	}, got, "the box with a cooling build maps to its other build")
}

func TestResolveFamilyEndpoints_SkipDropsBoxWithOnlyThatBuild(t *testing.T) {
	ctx := context.Background()
	reg := familyTestRegistry(t)
	r := NewAliasResolver(nil, createTestLogger())
	skip := func(url, _ string) bool { return url == "http://192.168.1.10:1234" }

	got, err := r.ResolveFamilyEndpoints(ctx, "qwen4-35b", reg, skip)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"http://192.168.1.11:1234": "qwen4-35b-a3b-unbound"}, got)
}
