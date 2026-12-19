package profile

import (
	"os"
	"testing"
)

func TestParseLMStudioFacts_Fixture(t *testing.T) {
	body, err := os.ReadFile("../../../../test/fixtures/lmstudio/api_v1_models.json")
	if err != nil {
		t.Fatal(err)
	}
	facts, err := ParseLMStudioFacts(body)
	if err != nil {
		t.Fatal(err)
	}
	f, ok := facts["qwen3.6-35b-a3b-claude-4.6-opus-reasoning-distilled"]
	if !ok {
		t.Fatalf("model missing: %v", facts)
	}
	want := LMStudioFacts{
		Model:        "qwen3.6-35b-a3b-claude-4.6-opus-reasoning-distilled",
		DisplayName:  "Qwen3.6 35B A3B Claude 4.6 Opus Reasoning Distilled",
		Architecture: "qwen35moe",
		Params:       "35B-A3B",
		Quantization: "Q8_0",
		MaxContext:   262144,
		ToolUse:      true,
		Reasoning:    true,
	}
	if f != want {
		t.Fatalf("got %+v\nwant %+v", f, want)
	}
}

func TestParseLMStudioFacts_VisionAndInstanceID(t *testing.T) {
	body := []byte(`{"models":[{"key":"vl","capabilities":{"vision":true,"trained_for_tool_use":false},
		"loaded_instances":[{"id":"vl:2"}]},{"key":"plain"}]}`)
	facts, err := ParseLMStudioFacts(body)
	if err != nil {
		t.Fatal(err)
	}
	if !facts["vl"].Vision || facts["vl"].Reasoning {
		t.Fatalf("vl: %+v", facts["vl"])
	}
	if f := facts["vl:2"]; f.Model != "vl:2" || !f.Vision {
		t.Fatalf("instance: %+v", f)
	}
	if f := facts["plain"]; f.Model != "plain" || f.Vision || f.ToolUse || f.Reasoning {
		t.Fatalf("plain: %+v", f)
	}
}
