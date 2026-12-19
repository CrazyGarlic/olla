package profile

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// packageDir is this test file's directory, found at runtime so the fixture
// path does not depend on the working directory tests run from.
func packageDir(t *testing.T) string {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	return filepath.Dir(filepath.Clean(file))
}

func fixturePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(packageDir(t), "..", "..", "..", "..", "test", "fixtures", "lmstudio", "api_v1_models.json")
}

func readFixture(t *testing.T) []byte {
	t.Helper()
	body, err := os.ReadFile(fixturePath(t))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	return body
}

// T1: the loaded model reports parallel 4; the unloaded embedding model is absent.
func TestParseLMStudioSlots_FromFixture(t *testing.T) {
	slots, err := ParseLMStudioSlots(readFixture(t))
	if err != nil {
		t.Fatalf("ParseLMStudioSlots: %v", err)
	}

	want := map[string]int{
		"qwen3.6-35b-a3b-claude-4.6-opus-reasoning-distilled": 4,
	}
	if len(slots) != len(want) {
		t.Fatalf("got %d entries, want %d: %v", len(slots), len(want), slots)
	}
	for model, n := range want {
		if slots[model] != n {
			t.Errorf("slots[%q] = %d, want %d", model, slots[model], n)
		}
	}
	if _, ok := slots["text-embedding-nomic-embed-text-v1.5"]; ok {
		t.Errorf("unloaded embedding model should be absent, got %d", slots["text-embedding-nomic-embed-text-v1.5"])
	}
}

func TestParseLMStudioSlots_BadJSON(t *testing.T) {
	if _, err := ParseLMStudioSlots([]byte("{not json")); err == nil {
		t.Fatal("expected error for malformed JSON")
	}
}

// A key with one instance missing parallel is no limit (0), matching the rule
// that a below-1 or absent parallel removes the cap.
func TestParseLMStudioSlots_NoLimitWhenInstanceMissingParallel(t *testing.T) {
	body := []byte(`{"models":[{"key":"m","loaded_instances":[
		{"id":"m:1","config":{"parallel":2}},
		{"id":"m:2","config":{}}
	]}]}`)
	slots, err := ParseLMStudioSlots(body)
	if err != nil {
		t.Fatalf("ParseLMStudioSlots: %v", err)
	}
	if slots["m"] != 0 {
		t.Errorf("slots[m] = %d, want 0 (no limit)", slots["m"])
	}
	if slots["m:2"] != 0 {
		t.Errorf("slots[m:2] = %d, want 0", slots["m:2"])
	}
}
