package profile_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/thushan/olla/internal/adapter/discovery"
	"github.com/thushan/olla/internal/adapter/proxy/common"
	"github.com/thushan/olla/internal/adapter/registry/profile"
	"github.com/thushan/olla/internal/config"
	"github.com/thushan/olla/internal/core/domain"
)

// magnitudeTestFactory creates a factory for tests, using built-in profiles
// (empty directory skips the YAML dir so only built-ins load).
func magnitudeTestFactory(t *testing.T) *profile.Factory {
	t.Helper()
	factory, err := profile.NewFactory("")
	if err != nil {
		t.Fatalf("Failed to create test factory: %v", err)
	}
	return factory
}

func TestMagnitudeProfileLoads(t *testing.T) {
	factory := magnitudeTestFactory(t)

	if !factory.ValidateProfileType(domain.ProfileMagnitude) {
		t.Error("magnitude should be a valid profile type")
	}

	p, err := factory.GetProfile(domain.ProfileMagnitude)
	if err != nil {
		t.Fatalf("Failed to get magnitude profile: %v", err)
	}
	if p.GetName() != domain.ProfileMagnitude {
		t.Errorf("Expected profile name %q, got %q", domain.ProfileMagnitude, p.GetName())
	}

	found := false
	for _, name := range factory.GetAvailableProfiles() {
		if name == domain.ProfileMagnitude {
			found = true
			break
		}
	}
	if !found {
		t.Error("magnitude not listed in GetAvailableProfiles")
	}
}

func TestMagnitudeProfileFields(t *testing.T) {
	factory := magnitudeTestFactory(t)

	p, err := factory.GetProfile(domain.ProfileMagnitude)
	if err != nil {
		t.Fatalf("Failed to get magnitude profile: %v", err)
	}

	cfg := p.GetConfig()
	if cfg == nil {
		t.Fatal("magnitude profile has no config")
	}

	if !cfg.API.OpenAICompatible {
		t.Error("magnitude profile should be OpenAI compatible")
	}

	wantPaths := []string{"/v1/models", "/v1/chat/completions", "/v1/responses"}
	if len(cfg.API.Paths) != len(wantPaths) {
		t.Fatalf("Expected paths %v, got %v", wantPaths, cfg.API.Paths)
	}
	for i, want := range wantPaths {
		if cfg.API.Paths[i] != want {
			t.Errorf("Paths[%d]: expected %q, got %q", i, want, cfg.API.Paths[i])
		}
	}

	if cfg.API.ModelDiscoveryPath != "/v1/models" {
		t.Errorf("ModelDiscoveryPath: expected %q, got %q", "/v1/models", cfg.API.ModelDiscoveryPath)
	}
	if cfg.API.HealthCheckPath != "/v1/models" {
		t.Errorf("HealthCheckPath: expected %q, got %q", "/v1/models", cfg.API.HealthCheckPath)
	}

	as := cfg.API.AnthropicSupport
	if as == nil {
		t.Fatal("magnitude profile should declare Anthropic support")
	}
	if !as.Enabled {
		t.Error("Anthropic support should be enabled")
	}
	if as.MessagesPath != "/anthropic/v1/messages" {
		t.Errorf("Anthropic MessagesPath: expected %q, got %q", "/anthropic/v1/messages", as.MessagesPath)
	}
	if !as.TokenCount {
		t.Error("Anthropic token count should be enabled")
	}
}

func TestMagnitudeEndpointURLs(t *testing.T) {
	factory := magnitudeTestFactory(t)

	repo := discovery.NewStaticEndpointRepositoryWithFactory(factory)
	err := repo.LoadFromConfig(context.Background(), []config.EndpointConfig{
		{
			Name:         "magnitude-1",
			Type:         "magnitude",
			URL:          "http://127.0.0.1:10100/inference",
			PreservePath: true,
		},
	})
	if err != nil {
		t.Fatalf("LoadFromConfig failed: %v", err)
	}

	endpoints, err := repo.GetAll(context.Background())
	if err != nil {
		t.Fatalf("GetAll failed: %v", err)
	}
	if len(endpoints) != 1 {
		t.Fatalf("Expected 1 endpoint, got %d", len(endpoints))
	}

	ep := endpoints[0]
	want := "http://127.0.0.1:10100/inference/v1/models"
	if ep.HealthCheckURLString != want {
		t.Errorf("HealthCheckURLString: expected %q, got %q", want, ep.HealthCheckURLString)
	}
	if ep.ModelURLString != want {
		t.Errorf("ModelURLString: expected %q, got %q", want, ep.ModelURLString)
	}
}

func TestMagnitudeBuildTargetURL(t *testing.T) {
	endpointURL, err := url.Parse("http://127.0.0.1:10100/inference")
	if err != nil {
		t.Fatalf("Failed to parse endpoint URL: %v", err)
	}
	endpoint := &domain.Endpoint{
		URL:          endpointURL,
		PreservePath: true,
	}

	tests := []struct {
		name     string
		path     string
		expected string
	}{
		{"chat completions", "/olla/proxy/v1/chat/completions", "/inference/v1/chat/completions"},
		{"anthropic messages", "/olla/proxy/anthropic/v1/messages", "/inference/anthropic/v1/messages"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, tt.path, nil)
			got := common.BuildTargetURL(r, endpoint, "/olla/proxy")
			if got.Path != tt.expected {
				t.Errorf("BuildTargetURL path: expected %q, got %q", tt.expected, got.Path)
			}
		})
	}
}
