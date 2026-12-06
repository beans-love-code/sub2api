package service

import "github.com/tidwall/gjson"

// observeAnthropicZeroOutputRefusal uses the upstream stop reason and final
// meter, never response text, to identify refusals that should not be billed.
func observeAnthropicZeroOutputRefusal(parsed gjson.Result, usage *ClaudeUsage) {
	if usage == nil {
		return
	}

	var reason gjson.Result
	switch parsed.Get("type").String() {
	case "message_start":
		usage.ZeroOutputRefusal = false
		return
	case "message_delta":
		reason = parsed.Get("delta.stop_reason")
	case "message":
		reason = parsed.Get("stop_reason")
	default:
		return
	}
	if reason.Type != gjson.String || reason.Str == "" {
		return
	}

	output := parsed.Get("usage.output_tokens")
	usage.ZeroOutputRefusal = reason.Str == "refusal" &&
		output.Type == gjson.Number && output.Float() == 0
}
