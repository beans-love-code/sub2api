package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"

	"github.com/Wei-Shaw/sub2api/internal/pkg/claude"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Compatibility is opt-in per API-key account. Other upstreams retain the
// existing strict model validation. ReplaceBody refreshes parsed effort and
// JSON ranges so scheduling, forwarding and accounting see the same request.
func validateClaude55AccountRequest(account *Account, parsed *ParsedRequest, model string) error {
	if account != nil && account.Platform == PlatformAnthropic && account.Type == AccountTypeAPIKey &&
		account.getExtraBool("claude_haiku55_sampling_compat") && claude.IsHaiku55(model) {
		body := parsed.Body.Bytes()
		for _, key := range []string{"temperature", "top_p", "top_k"} {
			var err error
			body, err = sjson.DeleteBytes(body, key)
			if err != nil {
				return err
			}
		}
		if !bytes.Equal(body, parsed.Body.Bytes()) {
			if err := parsed.ReplaceBody(body); err != nil {
				return fmt.Errorf("normalize Haiku 5.5 sampling: %w", err)
			}
		}
	}
	if account != nil && account.Platform == PlatformAnthropic && account.Type == AccountTypeAPIKey &&
		account.getExtraBool("claude_legacy_thinking_compat") && claude.IsOpus55(model) {
		body, err := normalizeAccountOpus55Thinking(parsed.Body.Bytes())
		if err != nil {
			return err
		}
		if !bytes.Equal(body, parsed.Body.Bytes()) {
			if err := parsed.ReplaceBody(body); err != nil {
				return fmt.Errorf("normalize Opus 5.5 thinking: %w", err)
			}
		}
	}
	return validateClaude55Request(parsed.Body.Bytes(), model)
}

func normalizeAccountOpus55Thinking(body []byte) ([]byte, error) {
	value := gjson.GetBytes(body, "thinking")
	if !value.Exists() {
		return body, nil
	}
	if value.Type == gjson.Null {
		return sjson.DeleteBytes(body, "thinking")
	}
	if !value.IsObject() {
		return nil, fmt.Errorf("thinking must be an object")
	}
	var thinking map[string]any
	if err := json.Unmarshal([]byte(value.Raw), &thinking); err != nil {
		return nil, fmt.Errorf("invalid thinking object")
	}
	kind, _ := thinking["type"].(string)
	switch kind {
	case "adaptive", "enabled", "disabled", "between_tools":
	default:
		return nil, fmt.Errorf("claude-opus-5-5 thinking.type must be adaptive")
	}
	output := map[string]any{}
	if value := gjson.GetBytes(body, "output_config"); value.Exists() && value.Type != gjson.Null {
		if !value.IsObject() {
			return nil, fmt.Errorf("output_config must be an object")
		}
		if err := json.Unmarshal([]byte(value.Raw), &output); err != nil {
			return nil, fmt.Errorf("invalid output_config object")
		}
	}
	if effort, exists := output["effort"]; exists {
		switch effort {
		case "low", "medium", "high", "xhigh", "max":
		case "none", "minimal":
			output["effort"] = "low"
		default:
			return nil, fmt.Errorf("claude-opus-5-5 output_config.effort must be low, medium, high, xhigh or max")
		}
	} else if kind == "disabled" || kind == "between_tools" {
		output["effort"] = "low"
	} else if kind == "enabled" {
		effort := "medium"
		if value, exists := thinking["budget_tokens"]; exists {
			budget, ok := value.(float64)
			if !ok || math.IsNaN(budget) || math.IsInf(budget, 0) || budget < 0 || math.Trunc(budget) != budget {
				return nil, fmt.Errorf("thinking.budget_tokens must be a non-negative integer")
			}
			switch {
			case budget <= 1024:
				effort = "low"
			case budget <= 4096:
				effort = "medium"
			case budget <= 10240:
				effort = "high"
			default:
				effort = "max"
			}
		}
		output["effort"] = effort
	}
	thinking["type"] = "adaptive"
	delete(thinking, "budget_tokens")
	encoded, err := json.Marshal(thinking)
	if err != nil {
		return nil, err
	}
	result, err := sjson.SetRawBytes(body, "thinking", encoded)
	if err != nil {
		return nil, err
	}
	if len(output) > 0 {
		encoded, err = json.Marshal(output)
		if err != nil {
			return nil, err
		}
		result, err = sjson.SetRawBytes(result, "output_config", encoded)
	}
	return result, err
}
