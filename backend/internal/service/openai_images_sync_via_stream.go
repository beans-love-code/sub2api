package service

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/tidwall/gjson"
)

const openAIImagesSyncViaStreamKey = "openai_images_sync_via_stream"

// A provider can flush image previews while it works. The client still receives
// one normal Images API response containing the completed image.
func shouldBridgeOpenAIImagesSyncViaStream(account *Account, parsed *OpenAIImagesRequest) bool {
	return account != nil && account.IsOpenAIApiKey() &&
		account.Extra[openAIImagesSyncViaStreamKey] == true && parsed != nil && !parsed.Stream && parsed.N == 1
}

type openAIImagesBridgedItem struct {
	Base64        string `json:"b64_json,omitempty"`
	URL           string `json:"url,omitempty"`
	RevisedPrompt string `json:"revised_prompt,omitempty"`
}

type openAIImagesBridgedResponse struct {
	Created      int64                     `json:"created"`
	Data         []openAIImagesBridgedItem `json:"data"`
	Usage        json.RawMessage           `json:"usage,omitempty"`
	Background   string                    `json:"background,omitempty"`
	OutputFormat string                    `json:"output_format,omitempty"`
	Quality      string                    `json:"quality,omitempty"`
	Size         string                    `json:"size,omitempty"`
	Model        string                    `json:"model,omitempty"`
}

func (s *OpenAIGatewayService) bridgeOpenAIImagesSSEResponse(resp *http.Response, parsed *OpenAIImagesRequest) (*http.Response, error) {
	reader := newBoundedSSELineReader(resp.Body, s.cfg)
	var acc openAISSEDataAccumulator
	var image *openAIImagesBridgedResponse
	var streamErr error
	done := false
	consume := func(data []byte) {
		if done || image != nil || streamErr != nil {
			return
		}
		if bytes.Equal(bytes.TrimSpace(data), []byte("[DONE]")) {
			done = true
			return
		}
		if upstreamErr := openAIImagesUpstreamErrorFromSSEPayload(data); upstreamErr != nil {
			streamErr = upstreamErr
			return
		}
		if !gjson.ValidBytes(data) {
			streamErr = errors.New("invalid upstream image stream JSON")
			return
		}
		root := gjson.ParseBytes(data)
		switch root.Get("type").String() {
		case "image_generation.completed", "image_edit.completed":
			image, streamErr = completedOpenAIImagesBridgeResponse(root, parsed)
		}
	}
	for image == nil && streamErr == nil && !done {
		line, err := reader.ReadLineString()
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("read upstream image stream: %w", err)
		}
		acc.AddLine(line, consume)
		if errors.Is(err, io.EOF) {
			acc.Flush(consume)
			break
		}
	}
	if streamErr != nil {
		return nil, streamErr
	}
	if image == nil {
		return nil, errors.New("upstream image stream ended without a completed image")
	}
	body, err := json.Marshal(image)
	if err != nil {
		return nil, fmt.Errorf("encode completed image response: %w", err)
	}
	header := resp.Header.Clone()
	header.Set("Content-Type", "application/json")
	header.Del("Content-Length")
	header.Del("Content-Encoding")
	header.Del("Transfer-Encoding")
	return &http.Response{
		StatusCode:    resp.StatusCode,
		Header:        header,
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
	}, nil
}

func completedOpenAIImagesBridgeResponse(root gjson.Result, parsed *OpenAIImagesRequest) (*openAIImagesBridgedResponse, error) {
	item := openAIImagesBridgedItem{
		Base64:        strings.TrimSpace(root.Get("b64_json").String()),
		URL:           strings.TrimSpace(root.Get("url").String()),
		RevisedPrompt: root.Get("revised_prompt").String(),
	}
	if item.Base64 == "" && item.URL == "" {
		return nil, errors.New("upstream image completion did not include an image")
	}
	outputFormat := strings.TrimSpace(root.Get("output_format").String())
	if outputFormat == "" {
		outputFormat = parsed.OutputFormat
	}
	if strings.EqualFold(strings.TrimSpace(parsed.ResponseFormat), "url") {
		if item.URL == "" {
			item.URL = "data:" + openAIImageOutputMIMEType(outputFormat) + ";base64," + item.Base64
		}
		item.Base64 = ""
	} else if item.Base64 != "" {
		item.URL = ""
	}
	created := root.Get("created_at").Int()
	if created <= 0 {
		created = root.Get("created").Int()
	}
	if created <= 0 {
		created = time.Now().Unix()
	}
	var usage json.RawMessage
	if rawUsage := root.Get("usage"); rawUsage.IsObject() {
		usage = json.RawMessage(rawUsage.Raw)
	}
	return &openAIImagesBridgedResponse{
		Created:      created,
		Data:         []openAIImagesBridgedItem{item},
		Usage:        usage,
		Background:   root.Get("background").String(),
		OutputFormat: outputFormat,
		Quality:      root.Get("quality").String(),
		Size:         root.Get("size").String(),
		Model:        root.Get("model").String(),
	}, nil
}
