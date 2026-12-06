package service

import (
	"bytes"
	"context"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestForwardOpenAIImagesSyncViaStream(t *testing.T) {
	gin.SetMode(gin.TestMode)
	partial := "event: image_generation.partial_image\n" +
		"data: {\"type\":\"image_generation.partial_image\",\"b64_json\":\"cHJldmlldw==\"}\n\n"
	complete := "event: image_generation.completed\n" +
		"data: {\"type\":\"image_generation.completed\",\n" +
		"data: \"created_at\":1710000007,\"b64_json\":\"ZmluYWw=\",\"output_format\":\"png\",\"revised_prompt\":\"a cat\",\"usage\":{\"input_tokens\":11,\"output_tokens\":19}}\n\n"
	const requested = `{"model":"gpt-image-2","prompt":"draw a cat","response_format":"b64_json","stream":false,"partial_images":0}`
	const jsonFallback = `{"created":1710000010,"data":[{"b64_json":"ZmluYWw="}],"usage":{"input_tokens":11,"output_tokens":19}}`

	tests := []struct {
		name         string
		enabled      bool
		contentType  string
		upstreamBody string
		wantStream   bool
		wantError    bool
	}{
		{"returns terminal image and usage", true, "text/event-stream", partial + complete, true, false},
		{"rejects preview without terminal image", true, "text/event-stream", partial + "data: [DONE]\n\n", true, true},
		{"accepts nonstream fallback", true, "application/json", jsonFallback, true, false},
		{"preserves request unless enabled", false, "application/json", jsonFallback, false, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			body := []byte(requested)
			req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Accept", "application/json")
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = req
			upstream := &httpUpstreamRecorder{resp: &http.Response{
				StatusCode: http.StatusOK,
				Header: http.Header{
					"Content-Type": []string{test.contentType},
					"X-Request-Id": []string{"req_bridge"},
				},
				Body: io.NopCloser(strings.NewReader(test.upstreamBody)),
			}}
			svc := &OpenAIGatewayService{cfg: &config.Config{}, httpUpstream: upstream}
			account := &Account{
				Type: AccountTypeAPIKey, Platform: PlatformOpenAI,
				Credentials: map[string]any{"api_key": "test-key", "base_url": "https://image-upstream.example"},
				Extra:       map[string]any{openAIImagesSyncViaStreamKey: test.enabled},
			}
			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)
			result, err := svc.ForwardImages(context.Background(), c, account, body, parsed, "gpt-image-1")
			require.Equal(t, "gpt-image-1", gjson.GetBytes(upstream.lastBody, "model").String())
			require.Equal(t, test.wantStream, gjson.GetBytes(upstream.lastBody, "stream").Bool())
			if test.wantStream {
				require.Equal(t, "text/event-stream", upstream.lastReq.Header.Get("Accept"))
				require.EqualValues(t, 1, gjson.GetBytes(upstream.lastBody, "partial_images").Int())
			} else {
				require.EqualValues(t, 0, gjson.GetBytes(upstream.lastBody, "partial_images").Int())
			}
			require.False(t, parsed.Stream)
			if test.wantError {
				require.ErrorContains(t, err, "without a completed image")
				require.Nil(t, result)
				require.False(t, c.Writer.Written())
				require.Empty(t, rec.Body.String())
				return
			}
			require.NoError(t, err)
			require.Equal(t, "req_bridge", result.RequestID)
			require.False(t, result.Stream)
			require.Equal(t, 1, result.ImageCount)
			require.Equal(t, 11, result.Usage.InputTokens)
			require.Equal(t, 19, result.Usage.OutputTokens)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
			require.Equal(t, "ZmluYWw=", gjson.Get(rec.Body.String(), "data.0.b64_json").String())
			require.EqualValues(t, 19, gjson.Get(rec.Body.String(), "usage.output_tokens").Int())
			require.NotContains(t, rec.Body.String(), "cHJldmlldw==")
			if test.contentType == "text/event-stream" {
				require.EqualValues(t, 1710000007, gjson.Get(rec.Body.String(), "created").Int())
				require.Equal(t, "a cat", gjson.Get(rec.Body.String(), "data.0.revised_prompt").String())
			}
		})
	}
}

func TestRewriteOpenAIImagesRequestBridgePreservesEditUploads(t *testing.T) {
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	require.NoError(t, w.WriteField("model", "gpt-image-2"))
	require.NoError(t, w.WriteField("stream", "false"))
	require.NoError(t, w.WriteField("partial_images", "0"))
	require.NoError(t, w.WriteField("prompt", "draw a cat"))
	file, err := w.CreateFormFile("image[]", "input.png")
	require.NoError(t, err)
	_, err = file.Write([]byte{0, 10, 13, 255})
	require.NoError(t, err)
	require.NoError(t, w.Close())

	rewritten, contentType, err := rewriteOpenAIImagesRequest(body.Bytes(), w.FormDataContentType(), "gpt-image-1", true)
	require.NoError(t, err)
	_, params, err := mime.ParseMediaType(contentType)
	require.NoError(t, err)
	form, err := multipart.NewReader(bytes.NewReader(rewritten), params["boundary"]).ReadForm(1024)
	require.NoError(t, err)
	t.Cleanup(func() { _ = form.RemoveAll() })
	require.Equal(t, []string{"gpt-image-1"}, form.Value["model"])
	require.Equal(t, []string{"true"}, form.Value["stream"])
	require.Equal(t, []string{"1"}, form.Value["partial_images"])
	require.Equal(t, []string{"draw a cat"}, form.Value["prompt"])
	require.Len(t, form.File["image[]"], 1)
	require.Equal(t, "input.png", form.File["image[]"][0].Filename)
	upload, err := form.File["image[]"][0].Open()
	require.NoError(t, err)
	defer upload.Close()
	data, err := io.ReadAll(upload)
	require.NoError(t, err)
	require.Equal(t, []byte{0, 10, 13, 255}, data)
}
