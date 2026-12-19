package profile

// LMStudioResponse is the response structure from LM Studio's /api/v0/models endpoint
// LM Studio's beta API gives us way more model metadata than the OpenAI endpoints.
// It tells us quantization levels, architecture, and whether models are loaded
// into memory - pretty handy for smart routing decisions.
type LMStudioResponse struct {
	Object string          `json:"object"`
	Data   []LMStudioModel `json:"data"`
}

// LMStudioModel represents a model in LM Studio's response
type LMStudioModel struct {
	Type              *string `json:"type,omitempty"`
	Publisher         *string `json:"publisher,omitempty"`
	Arch              *string `json:"arch,omitempty"`
	CompatibilityType *string `json:"compatibility_type,omitempty"`
	Quantization      *string `json:"quantization,omitempty"`
	State             *string `json:"state,omitempty"`
	MaxContextLength  *int64  `json:"max_context_length,omitempty"`
	ID                string  `json:"id"`
	Object            string  `json:"object"`
}

// LMStudioV1Models is LM Studio's GET /api/v1/models (0.4+). Only the fields
// slot counting needs are declared.
type LMStudioV1Models struct {
	Models []struct {
		Key             string `json:"key"`
		LoadedInstances []struct {
			ID     string `json:"id"`
			Config struct {
				Parallel *int `json:"parallel"`
			} `json:"config"`
		} `json:"loaded_instances"`
	} `json:"models"`
}

// ParseLMStudioSlots returns, for each loaded model, its slot count: 0 means
// loaded with no parallel value (no limit). Models with no loaded instance
// are absent.
func ParseLMStudioSlots(body []byte) (map[string]int, error) {
	var payload LMStudioV1Models
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}

	slots := make(map[string]int)
	for _, m := range payload.Models {
		if len(m.LoadedInstances) == 0 {
			continue
		}

		sum := 0
		noLimit := false
		for _, inst := range m.LoadedInstances {
			if inst.Config.Parallel == nil || *inst.Config.Parallel < 1 {
				noLimit = true
			} else {
				sum += *inst.Config.Parallel
			}
			if inst.ID != "" && inst.ID != m.Key {
				if inst.Config.Parallel != nil && *inst.Config.Parallel >= 1 {
					slots[inst.ID] = *inst.Config.Parallel
				} else {
					slots[inst.ID] = 0
				}
			}
		}

		if noLimit {
			slots[m.Key] = 0
		} else {
			slots[m.Key] = sum
		}
	}

	return slots, nil
}

// LMStudioFacts is what LM Studio says about one model: what it is and what it
// can do. Reported per box on the status page.
type LMStudioFacts struct {
	Model        string `json:"model"`
	DisplayName  string `json:"display_name,omitempty"`
	Architecture string `json:"architecture,omitempty"`
	Params       string `json:"params,omitempty"`
	Quantization string `json:"quantization,omitempty"`
	MaxContext   int64  `json:"max_context_length,omitempty"`
	Vision       bool   `json:"vision"`
	ToolUse      bool   `json:"tool_use"`
	Reasoning    bool   `json:"reasoning"`
}

// lmStudioV1Facts is the part of GET /api/v1/models the facts come from.
type lmStudioV1Facts struct {
	Models []struct {
		Key          string `json:"key"`
		DisplayName  string `json:"display_name"`
		Architecture string `json:"architecture"`
		Params       string `json:"params_string"`
		Quantization *struct {
			Name string `json:"name"`
		} `json:"quantization"`
		MaxContext   int64 `json:"max_context_length"`
		Capabilities *struct {
			Vision    bool        `json:"vision"`
			ToolUse   bool        `json:"trained_for_tool_use"`
			Reasoning interface{} `json:"reasoning"`
		} `json:"capabilities"`
		LoadedInstances []struct {
			ID string `json:"id"`
		} `json:"loaded_instances"`
	} `json:"models"`
}

// ParseLMStudioFacts returns the facts for every model in a GET /api/v1/models
// body, keyed by model key. A loaded instance whose ID differs from its key gets
// the same facts under that ID, since that is the name calls use.
func ParseLMStudioFacts(body []byte) (map[string]LMStudioFacts, error) {
	var payload lmStudioV1Facts
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}

	facts := make(map[string]LMStudioFacts, len(payload.Models))
	for _, m := range payload.Models {
		if m.Key == "" {
			continue
		}
		f := LMStudioFacts{
			Model:        m.Key,
			DisplayName:  m.DisplayName,
			Architecture: m.Architecture,
			Params:       m.Params,
			MaxContext:   m.MaxContext,
		}
		if m.Quantization != nil {
			f.Quantization = m.Quantization.Name
		}
		if c := m.Capabilities; c != nil {
			f.Vision = c.Vision
			f.ToolUse = c.ToolUse
			// An object (allowed options) or true means the model can reason.
			f.Reasoning = c.Reasoning != nil && c.Reasoning != false
		}
		facts[m.Key] = f
		for _, inst := range m.LoadedInstances {
			if inst.ID != "" && inst.ID != m.Key {
				alias := f
				alias.Model = inst.ID
				facts[inst.ID] = alias
			}
		}
	}
	return facts, nil
}
