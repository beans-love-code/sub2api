package requestaudit

import (
	"encoding/base64"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestRecordV2EncodePayloadCanonicalJSON(t *testing.T) {
	payload := EncodePayload([]byte(` { "z": 1, "a": [true, {"b": 2, "a": 1}] } `), 0)

	if payload.Encoding != PayloadEncodingJSON {
		t.Fatalf("encoding = %q, want %q", payload.Encoding, PayloadEncodingJSON)
	}
	if got, want := string(payload.Value), `{"a":[true,{"a":1,"b":2}],"z":1}`; got != want {
		t.Fatalf("canonical JSON = %s, want %s", got, want)
	}
	if payload.ParseError != "" || payload.Truncated {
		t.Fatalf("unexpected payload metadata: %+v", payload)
	}
}

func TestRecordV2EncodePayloadInvalidJSONAsBase64(t *testing.T) {
	raw := []byte{'{', '"', 'x', '"', ':', 0xff, '}'}
	payload := EncodePayload(raw, 0)

	if payload.Encoding != PayloadEncodingBase64 {
		t.Fatalf("encoding = %q, want %q", payload.Encoding, PayloadEncodingBase64)
	}
	if payload.Data != base64.StdEncoding.EncodeToString(raw) {
		t.Fatalf("base64 data = %q", payload.Data)
	}
	if payload.ParseError == "" {
		t.Fatal("invalid JSON must include a parse error")
	}
	if len(payload.Value) != 0 {
		t.Fatalf("base64 payload unexpectedly has JSON value: %s", payload.Value)
	}
}

func TestRecordV2BuildUpstreamPayloadSameAsRaw(t *testing.T) {
	raw := []byte(`{"model":"gpt-5","input":"hello"}`)
	upstream := []byte(" {\n  \"input\": \"hello\", \"model\": \"gpt-5\"\n}")

	encoded, err := BuildUpstreamPayload(raw, upstream, 0)
	if err != nil {
		t.Fatalf("BuildUpstreamPayload() error = %v", err)
	}
	if encoded.Mode != UpstreamPayloadSameAsRaw {
		t.Fatalf("mode = %q, want %q", encoded.Mode, UpstreamPayloadSameAsRaw)
	}
	if encoded.Full != nil || encoded.Delta != nil {
		t.Fatalf("same-as-raw must not duplicate the body: %+v", encoded)
	}
}

func TestRecordV2BuildUpstreamPayloadUsesSmallerObjectDelta(t *testing.T) {
	raw := []byte(`{"model":"gpt-5","instructions":"a deliberately long unchanged instruction value","input":"hello","stream":true}`)
	upstream := []byte(`{"model":"gpt-5-mini","instructions":"a deliberately long unchanged instruction value","input":"hello","stream":true}`)

	encoded, err := BuildUpstreamPayload(raw, upstream, 0)
	if err != nil {
		t.Fatalf("BuildUpstreamPayload() error = %v", err)
	}
	if encoded.Mode != UpstreamPayloadObjectDelta || encoded.Delta == nil {
		t.Fatalf("upstream payload = %+v, want object delta", encoded)
	}
	if got := string(encoded.Delta.Set["model"]); got != `"gpt-5-mini"` {
		t.Fatalf("delta model = %s", got)
	}

	rawPayload := EncodePayload(raw, 0)
	materialized, err := MaterializeUpstreamPayload(&rawPayload, encoded)
	if err != nil {
		t.Fatalf("MaterializeUpstreamPayload() error = %v", err)
	}
	if got, want := string(materialized.Value), string(EncodePayload(upstream, 0).Value); got != want {
		t.Fatalf("materialized payload = %s, want %s", got, want)
	}
}

func TestRecordV2BuildUpstreamPayloadFallsBackToFullPayload(t *testing.T) {
	raw := []byte(`{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8}`)
	upstream := []byte(`{}`)

	encoded, err := BuildUpstreamPayload(raw, upstream, 0)
	if err != nil {
		t.Fatalf("BuildUpstreamPayload() error = %v", err)
	}
	if encoded.Mode != UpstreamPayloadFull || encoded.Full == nil {
		t.Fatalf("upstream payload = %+v, want full payload", encoded)
	}
	if got := string(encoded.Full.Value); got != `{}` {
		t.Fatalf("full payload = %s", got)
	}
}

func TestRecordV2SSEEventsAndFinalTextDerivation(t *testing.T) {
	raw := []byte("event: response.output_text.delta\n" +
		"id: evt-1\n" +
		"data: {\"type\":\"response.output_text.delta\",\"delta\":\"Hel\"}\n\n" +
		"data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n" +
		"data: [DONE]\n\n")

	events := ParseSSEEvents(raw, 0)
	if len(events) != 3 {
		t.Fatalf("event count = %d, want 3", len(events))
	}
	if events[0].Event != "response.output_text.delta" || events[0].ID != "evt-1" {
		t.Fatalf("first event metadata = %+v", events[0])
	}
	if events[2].Data.Encoding != PayloadEncodingBase64 {
		t.Fatalf("[DONE] encoding = %q, want base64", events[2].Data.Encoding)
	}

	text, source := DeriveFinalText(nil, events)
	if text != "Hello" || source != FinalTextSourceStreamEvents {
		t.Fatalf("derived final text = (%q, %q)", text, source)
	}
	derived := BuildFinalText("Hello", nil, events)
	if derived.Mode != FinalTextDerived || derived.Source != FinalTextSourceStreamEvents || derived.Value != "" {
		t.Fatalf("derived final text payload = %+v", derived)
	}
	full := BuildFinalText("different", nil, events)
	if full.Mode != FinalTextFull || full.Value != "different" {
		t.Fatalf("full final text payload = %+v", full)
	}
}

func TestRecordV2DeriveFinalTextAcrossSupportedStreamProtocols(t *testing.T) {
	tests := []struct {
		name string
		data []string
		want string
	}{
		{
			name: "anthropic",
			data: []string{
				`{"type":"content_block_delta","delta":{"type":"text_delta","text":"foo"}}`,
				`{"type":"content_block_delta","delta":{"type":"text_delta","text":"bar"}}`,
			},
			want: "foobar",
		},
		{
			name: "gemini",
			data: []string{
				`{"candidates":[{"content":{"parts":[{"text":"one"}]}}]}`,
				`{"candidates":[{"content":{"parts":[{"text":" two"}]}}]}`,
			},
			want: "one two",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			events := make([]SSEEventV2, 0, len(tt.data))
			for _, data := range tt.data {
				events = append(events, SSEEventV2{Data: EncodePayload([]byte(data), 0)})
			}
			got, source := DeriveFinalText(nil, events)
			if got != tt.want || source != FinalTextSourceStreamEvents {
				t.Fatalf("DeriveFinalText() = (%q, %q), want (%q, %q)", got, source, tt.want, FinalTextSourceStreamEvents)
			}
		})
	}
}

func TestRecordV2EncodePayloadMarksTruncation(t *testing.T) {
	raw := []byte(`{"input":"long"}`)
	payload := EncodePayload(raw, 7)

	if !payload.Truncated || payload.TruncationReason != TruncationReasonSizeLimit {
		t.Fatalf("truncation metadata = %+v", payload)
	}
	if payload.OriginalBytes != len(raw) || payload.CapturedBytes != 7 {
		t.Fatalf("byte metadata = original %d captured %d", payload.OriginalBytes, payload.CapturedBytes)
	}
	decoded, err := base64.StdEncoding.DecodeString(payload.Data)
	if err != nil {
		t.Fatalf("decode truncated payload: %v", err)
	}
	if got, want := string(decoded), string(raw[:7]); got != want {
		t.Fatalf("captured bytes = %q, want %q", got, want)
	}
}

func TestRecordV2PreservesOrderedUpstreamAttempts(t *testing.T) {
	record := NewRecordV2(MetadataV2{
		RequestID: "req-1",
		CreatedAt: time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC),
	})
	for _, accountID := range []int64{31, 7, 19} {
		record.AppendUpstreamAttempt(UpstreamAttemptV2{AccountID: accountID})
	}

	body, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}
	var decoded RecordV2
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	if decoded.SchemaVersion != RecordSchemaVersionV2 {
		t.Fatalf("schema version = %d", decoded.SchemaVersion)
	}
	for i, attempt := range decoded.Request.UpstreamAttempts {
		if attempt.Attempt != i+1 {
			t.Fatalf("attempt[%d].attempt = %d, want %d", i, attempt.Attempt, i+1)
		}
		if attempt.AccountID != []int64{31, 7, 19}[i] {
			t.Fatalf("attempt[%d].account_id = %d", i, attempt.AccountID)
		}
	}
}

func TestRecordV2TypesExposeNoHeaderCapture(t *testing.T) {
	types := []reflect.Type{
		reflect.TypeOf(RecordV2{}),
		reflect.TypeOf(MetadataV2{}),
		reflect.TypeOf(IdentityV2{}),
		reflect.TypeOf(RouteV2{}),
		reflect.TypeOf(RequestV2{}),
		reflect.TypeOf(UpstreamAttemptV2{}),
		reflect.TypeOf(ResponseV2{}),
	}
	for _, typ := range types {
		for i := 0; i < typ.NumField(); i++ {
			name := strings.ToLower(typ.Field(i).Name)
			if strings.Contains(name, "header") || strings.Contains(name, "authorization") || strings.Contains(name, "cookie") {
				t.Fatalf("%s exposes unsafe field %s", typ.Name(), typ.Field(i).Name)
			}
		}
	}
}
