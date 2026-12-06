package requestaudit

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	RecordSchemaVersionV2     = 2
	DerivationVersionV2       = 2
	maxSessionIdentifierRunes = 191
)

type PayloadEncoding string

const (
	PayloadEncodingJSON   PayloadEncoding = "json"
	PayloadEncodingBase64 PayloadEncoding = "base64"
)

type UpstreamPayloadMode string

const (
	UpstreamPayloadSameAsRaw   UpstreamPayloadMode = "same_as_raw"
	UpstreamPayloadObjectDelta UpstreamPayloadMode = "object_delta"
	UpstreamPayloadFull        UpstreamPayloadMode = "full"
)

type FinalTextMode string

const (
	FinalTextDerived FinalTextMode = "derived"
	FinalTextFull    FinalTextMode = "full"

	FinalTextSourceStreamEvents = "stream_events"
	FinalTextSourceResponseRaw  = "response.raw"

	TruncationReasonSizeLimit = "size_limit"
)

// RecordV2 is the durable representation written by the finalizer. Header
// fields are intentionally absent: request metadata must never become an
// accidental path for credentials into an audit file.
type RecordV2 struct {
	SchemaVersion     int `json:"schema_version"`
	DerivationVersion int `json:"derivation_version"`
	MetadataV2
	Identity IdentityV2 `json:"identity"`
	Route    RouteV2    `json:"route"`
	Request  RequestV2  `json:"request"`
	Response ResponseV2 `json:"response"`
	Usage    UsageV2    `json:"usage"`
	Runtime  RuntimeV2  `json:"runtime"`
}

type MetadataV2 struct {
	RequestID          string    `json:"request_id"`
	SessionID          string    `json:"session_id,omitempty"`
	SessionSource      string    `json:"session_source,omitempty"`
	PromptCacheKey     string    `json:"prompt_cache_key,omitempty"`
	PreviousResponseID string    `json:"previous_response_id,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
	NodeID             string    `json:"node_id,omitempty"`
	NodeName           string    `json:"node_name,omitempty"`
	NodeIP             string    `json:"node_ip,omitempty"`
	StorageNodeID      string    `json:"storage_node_id,omitempty"`
	StorageVolumeID    string    `json:"storage_volume_id,omitempty"`
}

type IdentityV2 struct {
	UserID   int64 `json:"user_id"`
	APIKeyID int64 `json:"api_key_id"`
	GroupID  int64 `json:"group_id,omitempty"`
}

type RouteV2 struct {
	Protocol       string `json:"protocol"`
	Endpoint       string `json:"endpoint"`
	RequestedModel string `json:"requested_model"`
	UpstreamModel  string `json:"upstream_model,omitempty"`
	IsStream       bool   `json:"is_stream"`
}

type RequestV2 struct {
	Raw              *EncodedPayloadV2   `json:"raw,omitempty"`
	UpstreamAttempts []UpstreamAttemptV2 `json:"upstream_attempts,omitempty"`
}

type UpstreamAttemptV2 struct {
	Attempt           int                `json:"attempt"`
	AccountID         int64              `json:"account_id,omitempty"`
	UpstreamModel     string             `json:"upstream_model,omitempty"`
	RequestBody       *UpstreamPayloadV2 `json:"request_body,omitempty"`
	StartedAt         *time.Time         `json:"started_at,omitempty"`
	FinishedAt        *time.Time         `json:"finished_at,omitempty"`
	StatusCode        int                `json:"status_code,omitempty"`
	UpstreamRequestID string             `json:"upstream_request_id,omitempty"`
	Outcome           string             `json:"outcome,omitempty"`
	ErrorCategory     string             `json:"error_category,omitempty"`
}

type ResponseV2 struct {
	Raw          *EncodedPayloadV2 `json:"raw,omitempty"`
	StreamEvents []SSEEventV2      `json:"stream_events,omitempty"`
	FinalText    FinalTextV2       `json:"final_text,omitempty"`
}

type UsageV2 struct {
	InputTokens         int64   `json:"input_tokens,omitempty"`
	OutputTokens        int64   `json:"output_tokens,omitempty"`
	CacheCreationTokens int64   `json:"cache_creation_tokens,omitempty"`
	CacheReadTokens     int64   `json:"cache_read_tokens,omitempty"`
	ReasoningTokens     int64   `json:"reasoning_tokens,omitempty"`
	TotalTokens         int64   `json:"total_tokens,omitempty"`
	InputCost           float64 `json:"input_cost,omitempty"`
	OutputCost          float64 `json:"output_cost,omitempty"`
	CacheCreationCost   float64 `json:"cache_creation_cost,omitempty"`
	CacheReadCost       float64 `json:"cache_read_cost,omitempty"`
	TotalCost           float64 `json:"total_cost,omitempty"`
}

type RuntimeV2 struct {
	Complete           bool   `json:"complete"`
	CompletionReason   string `json:"completion_reason,omitempty"`
	StatusCode         int    `json:"status_code,omitempty"`
	Interrupted        bool   `json:"interrupted,omitempty"`
	InterruptionReason string `json:"interruption_reason,omitempty"`
	Truncated          bool   `json:"truncated,omitempty"`
	TruncationReason   string `json:"truncation_reason,omitempty"`
	StreamEndReason    string `json:"stream_end_reason,omitempty"`
	StreamEndError     string `json:"stream_end_error,omitempty"`
	StreamSoftErrors   int    `json:"stream_soft_errors,omitempty"`
}

type EncodedPayloadV2 struct {
	Encoding         PayloadEncoding `json:"encoding"`
	Value            json.RawMessage `json:"value,omitempty"`
	Data             string          `json:"data,omitempty"`
	ParseError       string          `json:"parse_error,omitempty"`
	Truncated        bool            `json:"truncated,omitempty"`
	OriginalBytes    int             `json:"original_bytes,omitempty"`
	CapturedBytes    int             `json:"captured_bytes,omitempty"`
	TruncationReason string          `json:"truncation_reason,omitempty"`
}

type UpstreamPayloadV2 struct {
	Mode  UpstreamPayloadMode   `json:"mode"`
	Full  *EncodedPayloadV2     `json:"full,omitempty"`
	Delta *ObjectDeltaPayloadV2 `json:"delta,omitempty"`
}

type ObjectDeltaPayloadV2 struct {
	Remove []string                   `json:"remove,omitempty"`
	Set    map[string]json.RawMessage `json:"set,omitempty"`
}

type SSEEventV2 struct {
	Event string           `json:"event,omitempty"`
	ID    string           `json:"id,omitempty"`
	Data  EncodedPayloadV2 `json:"data"`
}

type FinalTextV2 struct {
	Mode   FinalTextMode `json:"mode,omitempty"`
	Source string        `json:"source,omitempty"`
	Value  string        `json:"value,omitempty"`
}

func NewRecordV2(metadata MetadataV2) RecordV2 {
	return RecordV2{
		SchemaVersion:     RecordSchemaVersionV2,
		DerivationVersion: DerivationVersionV2,
		MetadataV2:        metadata,
	}
}

func normalizeAuditIdentifier(value string) string {
	if value == "" || !utf8.ValidString(value) || utf8.RuneCountInString(value) > maxSessionIdentifierRunes {
		return ""
	}
	if strings.IndexFunc(value, unicode.IsControl) >= 0 {
		return ""
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	return value
}

// AppendUpstreamAttempt assigns the wire-order sequence number. The slice
// order is significant because a request may fail over through many accounts.
func (r *RecordV2) AppendUpstreamAttempt(attempt UpstreamAttemptV2) {
	attempt.Attempt = len(r.Request.UpstreamAttempts) + 1
	r.Request.UpstreamAttempts = append(r.Request.UpstreamAttempts, attempt)
}

func EncodePayload(data []byte, maxBytes int) EncodedPayloadV2 {
	captured := data
	truncated := maxBytes > 0 && len(data) > maxBytes
	if truncated {
		captured = data[:maxBytes]
	}

	payload := EncodedPayloadV2{}
	if truncated {
		payload.Truncated = true
		payload.OriginalBytes = len(data)
		payload.CapturedBytes = len(captured)
		payload.TruncationReason = TruncationReasonSizeLimit
	}

	canonical, err := canonicalJSON(captured)
	if err != nil {
		payload.Encoding = PayloadEncodingBase64
		payload.Data = base64.StdEncoding.EncodeToString(captured)
		payload.ParseError = err.Error()
		return payload
	}
	payload.Encoding = PayloadEncodingJSON
	payload.Value = canonical
	return payload
}

func canonicalJSON(data []byte) (json.RawMessage, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("payload is not valid UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return nil, errors.New("payload contains more than one JSON value")
		}
		return nil, err
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(canonical), nil
}

func BuildUpstreamPayload(rawBody, upstreamBody []byte, maxBytes int) (UpstreamPayloadV2, error) {
	raw := EncodePayload(rawBody, maxBytes)
	upstream := EncodePayload(upstreamBody, maxBytes)
	if bytes.Equal(rawBody, upstreamBody) || (!raw.Truncated && !upstream.Truncated && encodedPayloadsEqual(raw, upstream)) {
		return UpstreamPayloadV2{Mode: UpstreamPayloadSameAsRaw}, nil
	}

	if !raw.Truncated && !upstream.Truncated && raw.Encoding == PayloadEncodingJSON && upstream.Encoding == PayloadEncodingJSON {
		delta, ok := buildObjectDelta(raw.Value, upstream.Value)
		if ok {
			deltaJSON, err := json.Marshal(delta)
			if err != nil {
				return UpstreamPayloadV2{}, err
			}
			fullJSON, err := json.Marshal(upstream)
			if err != nil {
				return UpstreamPayloadV2{}, err
			}
			if len(deltaJSON) < len(fullJSON) {
				return UpstreamPayloadV2{Mode: UpstreamPayloadObjectDelta, Delta: &delta}, nil
			}
		}
	}
	return UpstreamPayloadV2{Mode: UpstreamPayloadFull, Full: &upstream}, nil
}

func encodedPayloadsEqual(left, right EncodedPayloadV2) bool {
	if left.Encoding != right.Encoding || left.Truncated != right.Truncated || left.OriginalBytes != right.OriginalBytes {
		return false
	}
	if left.Encoding == PayloadEncodingJSON {
		return bytes.Equal(left.Value, right.Value)
	}
	return left.Data == right.Data && left.ParseError == right.ParseError
}

func buildObjectDelta(raw, upstream json.RawMessage) (ObjectDeltaPayloadV2, bool) {
	var rawObject map[string]json.RawMessage
	if err := json.Unmarshal(raw, &rawObject); err != nil || rawObject == nil {
		return ObjectDeltaPayloadV2{}, false
	}
	var upstreamObject map[string]json.RawMessage
	if err := json.Unmarshal(upstream, &upstreamObject); err != nil || upstreamObject == nil {
		return ObjectDeltaPayloadV2{}, false
	}

	delta := ObjectDeltaPayloadV2{Set: make(map[string]json.RawMessage)}
	for key := range rawObject {
		if _, exists := upstreamObject[key]; !exists {
			delta.Remove = append(delta.Remove, key)
		}
	}
	for key, upstreamValue := range upstreamObject {
		rawValue, exists := rawObject[key]
		if !exists || !bytes.Equal(rawValue, upstreamValue) {
			delta.Set[key] = append(json.RawMessage(nil), upstreamValue...)
		}
	}
	sort.Strings(delta.Remove)
	if len(delta.Set) == 0 {
		delta.Set = nil
	}
	return delta, true
}

func MaterializeUpstreamPayload(raw *EncodedPayloadV2, upstream UpstreamPayloadV2) (EncodedPayloadV2, error) {
	switch upstream.Mode {
	case UpstreamPayloadSameAsRaw:
		if raw == nil {
			return EncodedPayloadV2{}, errors.New("upstream references a missing raw request")
		}
		return cloneEncodedPayload(*raw), nil
	case UpstreamPayloadFull:
		if upstream.Full == nil {
			return EncodedPayloadV2{}, errors.New("full upstream payload is missing")
		}
		return cloneEncodedPayload(*upstream.Full), nil
	case UpstreamPayloadObjectDelta:
		if raw == nil || raw.Encoding != PayloadEncodingJSON || raw.Truncated || upstream.Delta == nil {
			return EncodedPayloadV2{}, errors.New("object delta upstream payload is incomplete")
		}
		var object map[string]json.RawMessage
		if err := json.Unmarshal(raw.Value, &object); err != nil || object == nil {
			return EncodedPayloadV2{}, errors.New("raw request for object delta is not an object")
		}
		for _, key := range upstream.Delta.Remove {
			delete(object, key)
		}
		for key, value := range upstream.Delta.Set {
			object[key] = append(json.RawMessage(nil), value...)
		}
		value, err := json.Marshal(object)
		if err != nil {
			return EncodedPayloadV2{}, err
		}
		return EncodedPayloadV2{Encoding: PayloadEncodingJSON, Value: value}, nil
	default:
		return EncodedPayloadV2{}, fmt.Errorf("unsupported upstream payload mode %q", upstream.Mode)
	}
}

func cloneEncodedPayload(payload EncodedPayloadV2) EncodedPayloadV2 {
	payload.Value = append(json.RawMessage(nil), payload.Value...)
	return payload
}

// ParseSSEEvents parses protocol events rather than HTTP write chunks. A
// final unterminated event is retained so interrupted streams remain useful.
func ParseSSEEvents(data []byte, maxEventBytes int) []SSEEventV2 {
	normalized := strings.ReplaceAll(string(data), "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	lines := strings.Split(normalized, "\n")

	events := make([]SSEEventV2, 0)
	var eventType, eventID string
	var dataLines []string
	hasFields := false
	flush := func() {
		if !hasFields {
			return
		}
		events = append(events, SSEEventV2{
			Event: eventType,
			ID:    eventID,
			Data:  EncodePayload([]byte(strings.Join(dataLines, "\n")), maxEventBytes),
		})
		eventType = ""
		eventID = ""
		dataLines = nil
		hasFields = false
	}

	for _, line := range lines {
		if line == "" {
			flush()
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, found := strings.Cut(line, ":")
		if !found {
			value = ""
		}
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "event":
			eventType = value
			hasFields = true
		case "id":
			eventID = value
			hasFields = true
		case "data":
			dataLines = append(dataLines, value)
			hasFields = true
		}
	}
	flush()
	return events
}

func DeriveFinalText(response *EncodedPayloadV2, events []SSEEventV2) (string, string) {
	var streamText strings.Builder
	parts := 0
	for _, event := range events {
		value, ok := decodeJSONPayload(event.Data)
		if !ok {
			continue
		}
		for _, part := range streamTextParts(value) {
			if part == "" {
				continue
			}
			streamText.WriteString(part)
			parts++
		}
	}
	if parts > 0 {
		return streamText.String(), FinalTextSourceStreamEvents
	}
	if response != nil {
		if value, ok := decodeJSONPayload(*response); ok {
			if text := responseText(value); text != "" {
				return text, FinalTextSourceResponseRaw
			}
		}
	}
	return "", ""
}

func BuildFinalText(actual string, response *EncodedPayloadV2, events []SSEEventV2) FinalTextV2 {
	if actual == "" {
		return FinalTextV2{}
	}
	derived, source := DeriveFinalText(response, events)
	if source != "" && derived == actual {
		return FinalTextV2{Mode: FinalTextDerived, Source: source}
	}
	return FinalTextV2{Mode: FinalTextFull, Value: actual}
}

func decodeJSONPayload(payload EncodedPayloadV2) (any, bool) {
	if payload.Encoding != PayloadEncodingJSON || payload.Truncated {
		return nil, false
	}
	var value any
	if err := json.Unmarshal(payload.Value, &value); err != nil {
		return nil, false
	}
	return value, true
}

func streamTextParts(value any) []string {
	root, ok := value.(map[string]any)
	if !ok {
		return nil
	}

	switch stringValue(root["type"]) {
	case "response.output_text.delta":
		if delta := stringValue(root["delta"]); delta != "" {
			return []string{delta}
		}
	case "content_block_delta":
		if delta, ok := root["delta"].(map[string]any); ok && stringValue(delta["type"]) == "text_delta" {
			if text := stringValue(delta["text"]); text != "" {
				return []string{text}
			}
		}
	}

	if choices, ok := root["choices"].([]any); ok {
		var parts []string
		for _, choice := range choices {
			choiceMap, ok := choice.(map[string]any)
			if !ok {
				continue
			}
			delta, ok := choiceMap["delta"].(map[string]any)
			if ok {
				if text := stringValue(delta["content"]); text != "" {
					parts = append(parts, text)
				}
			}
		}
		if len(parts) > 0 {
			return parts
		}
	}
	return geminiTextParts(root)
}

func responseText(value any) string {
	root, ok := value.(map[string]any)
	if !ok {
		return ""
	}
	if text := stringValue(root["output_text"]); text != "" {
		return text
	}

	var text strings.Builder
	if output, ok := root["output"].([]any); ok {
		appendContentText(&text, output)
		if text.Len() > 0 {
			return text.String()
		}
	}
	if content, ok := root["content"].([]any); ok {
		appendContentText(&text, content)
		if text.Len() > 0 {
			return text.String()
		}
	}
	if choices, ok := root["choices"].([]any); ok {
		for _, choice := range choices {
			choiceMap, ok := choice.(map[string]any)
			if !ok {
				continue
			}
			message, ok := choiceMap["message"].(map[string]any)
			if ok {
				text.WriteString(stringValue(message["content"]))
			}
		}
		if text.Len() > 0 {
			return text.String()
		}
	}
	for _, part := range geminiTextParts(root) {
		text.WriteString(part)
	}
	return text.String()
}

func appendContentText(dst *strings.Builder, items []any) {
	for _, item := range items {
		itemMap, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if text := stringValue(itemMap["text"]); text != "" {
			dst.WriteString(text)
		}
		if content, ok := itemMap["content"].([]any); ok {
			appendContentText(dst, content)
		}
	}
}

func geminiTextParts(root map[string]any) []string {
	var result []string
	candidates, ok := root["candidates"].([]any)
	if !ok {
		return nil
	}
	for _, candidate := range candidates {
		candidateMap, ok := candidate.(map[string]any)
		if !ok {
			continue
		}
		content, ok := candidateMap["content"].(map[string]any)
		if !ok {
			continue
		}
		parts, ok := content["parts"].([]any)
		if !ok {
			continue
		}
		for _, part := range parts {
			partMap, ok := part.(map[string]any)
			if !ok {
				continue
			}
			if text := stringValue(partMap["text"]); text != "" {
				result = append(result, text)
			}
		}
	}
	return result
}

func stringValue(value any) string {
	text, _ := value.(string)
	return text
}
