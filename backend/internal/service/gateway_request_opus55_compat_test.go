package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestAccountOpus55LegacyThinkingCompatibility(t *testing.T) {
	for _, tc := range []struct{ thinking, output, effort string }{
		{`{"type":"enabled","budget_tokens":1024}`, ``, "low"},
		{`{"type":"enabled","budget_tokens":4096}`, ``, "medium"},
		{`{"type":"enabled","budget_tokens":8192,"display":"summarized"}`, ``, "high"},
		{`{"type":"enabled","budget_tokens":16000}`, ``, "max"},
		{`{"type":"disabled"}`, ``, "low"},
		{`{"type":"between_tools"}`, ``, "low"},
		{`{"type":"adaptive","budget_tokens":8192}`, `,"output_config":{"effort":"xhigh"}`, "xhigh"},
		{`{"type":"enabled","budget_tokens":8192}`, `,"output_config":{"effort":"low","format":{"type":"json_schema","schema":{"type":"object"}}}`, "low"},
		{`{"type":"enabled","budget_tokens":8192}`, `,"output_config":{"effort":"none"}`, "low"},
	} {
		t.Run(tc.thinking+tc.output, func(t *testing.T) {
			body := []byte(fmt.Sprintf(`{"model":"claude-opus-5-5","max_tokens":1234,"system":[{"type":"text","text":"prefix","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"hi"},{"role":"system","content":"inline"},{"role":"assistant","content":[{"type":"thinking","thinking":"signed history","signature":"signature-fixture"},{"type":"text","text":"answer"}]},{"role":"user","content":"next"}],"thinking":%s%s}`, tc.thinking, tc.output))
			parsed, err := ParseGatewayRequest(NewRequestBodyRef(body), PlatformAnthropic)
			require.NoError(t, err)
			account := newAnthropicAPIKeyAccountForTest()
			account.Extra["claude_legacy_thinking_compat"] = true
			require.NoError(t, validateClaude55AccountRequest(account, parsed, parsed.Model))
			next := parsed.Body.Bytes()
			require.Equal(t, "adaptive", gjson.GetBytes(next, "thinking.type").String())
			require.False(t, gjson.GetBytes(next, "thinking.budget_tokens").Exists())
			require.Equal(t, tc.effort, parsed.OutputEffort)
			require.Equal(t, 1234, parsed.MaxTokens)
			require.Equal(t, gjson.GetBytes(body, "messages").Raw, string(parsed.MessagesRaw()))
			require.Equal(t, gjson.GetBytes(body, "system").Raw, string(parsed.SystemRaw()))
			if gjson.GetBytes(body, "output_config.format").Exists() {
				require.JSONEq(t, gjson.GetBytes(body, "output_config.format").Raw, gjson.GetBytes(next, "output_config.format").Raw)
			}
			require.NoError(t, validateClaude55AccountRequest(account, parsed, parsed.Model))
			require.Equal(t, string(next), string(parsed.Body.Bytes()))
		})
	}
}

func TestAccountOpus55CompatibilityIsOptInAndScoped(t *testing.T) {
	for _, tc := range []struct{ platform, kind, model string; enabled bool }{
		{PlatformAnthropic, AccountTypeAPIKey, "claude-opus-5-5", false},
		{PlatformAnthropic, AccountTypeOAuth, "claude-opus-5-5", true},
		{PlatformAnthropic, AccountTypeAPIKey, "claude-sonnet-5-5", true},
		{PlatformAnthropic, AccountTypeAPIKey, "claude-sonnet-5", true},
	} {
		body := []byte(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"thinking":{"type":"enabled","budget_tokens":8192}}`, tc.model))
		parsed, err := ParseGatewayRequest(NewRequestBodyRef(body), PlatformAnthropic)
		require.NoError(t, err)
		account := &Account{Platform: tc.platform, Type: tc.kind, Extra: map[string]any{"claude_legacy_thinking_compat": tc.enabled}}
		err = validateClaude55AccountRequest(account, parsed, tc.model)
		if tc.model == "claude-sonnet-5" { require.NoError(t, err) } else { require.Error(t, err) }
		require.Equal(t, string(body), string(parsed.Body.Bytes()))
	}
}

func TestAccountOpus55CompatibilityForwarding(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, stream := range []bool{false, true} {
		for _, count := range []bool{false, true} {
			t.Run(fmt.Sprintf("stream=%v/count=%v", stream, count), func(t *testing.T) {
				payload := fmt.Sprintf(`{"model":"legacy-client-alias","stream":%v,"max_tokens":2048,"messages":[{"role":"user","content":"hi"},{"role":"system","content":"inline"}],"thinking":{"type":"enabled","budget_tokens":8192}}`, stream)
				parsed, err := ParseGatewayRequest(NewRequestBodyRef([]byte(payload)), PlatformAnthropic)
				require.NoError(t, err)
				account := newAnthropicAPIKeyAccountForTest()
				account.Extra["claude_legacy_thinking_compat"] = true
				account.Credentials["model_mapping"] = map[string]any{"legacy-client-alias":"claude-opus-5-5"}
				response, contentType := `{"id":"msg_mock","type":"message","role":"assistant","model":"claude-opus-5-5","content":[{"type":"text","text":"OK"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}`, "application/json"
				if stream {
					response = "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":3}}}\n\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":1}}\n\ndata: {\"type\":\"message_stop\"}\n\n"
					contentType = "text/event-stream"
				}
				if count { response, contentType = `{"input_tokens":3}`, "application/json" }
				upstream := &anthropicHTTPUpstreamRecorder{resp:&http.Response{StatusCode:200,Header:http.Header{"Content-Type":[]string{contentType}},Body:io.NopCloser(strings.NewReader(response))}}
				cfg := &config.Config{Gateway:config.GatewayConfig{MaxLineSize:defaultMaxLineSize}}
				svc := &GatewayService{cfg:cfg,responseHeaderFilter:compileResponseHeaderFilter(cfg),httpUpstream:upstream,rateLimitService:&RateLimitService{},deferredService:&DeferredService{}}
				rec := httptest.NewRecorder(); c,_ := gin.CreateTestContext(rec)
				c.Request = httptest.NewRequest(http.MethodPost,"/v1/messages",nil)
				if count { err = svc.ForwardCountTokens(context.Background(),c,account,parsed) } else { _,err = svc.Forward(context.Background(),c,account,parsed) }
				require.NoError(t,err)
				require.Equal(t,200,rec.Code)
				require.Equal(t,"claude-opus-5-5",gjson.GetBytes(upstream.lastBody,"model").String())
				require.Equal(t,"system",gjson.GetBytes(upstream.lastBody,"messages.1.role").String())
				if !count {
					require.Equal(t,"adaptive",gjson.GetBytes(upstream.lastBody,"thinking.type").String())
					require.Equal(t,"high",gjson.GetBytes(upstream.lastBody,"output_config.effort").String())
				}
			})
		}
	}
}

func TestAccountHaiku55SamplingCompatibilityIsScoped(t *testing.T) {
	for _, tc := range []struct{ model,kind string; enabled bool }{
		{"claude-haiku-5-5",AccountTypeAPIKey,true},
		{"claude-haiku-5-5",AccountTypeAPIKey,false},
		{"claude-haiku-5-5",AccountTypeOAuth,true},
		{"claude-sonnet-5-5",AccountTypeAPIKey,true},
		{"claude-haiku-4-5",AccountTypeAPIKey,true},
	} {
		body:=[]byte(fmt.Sprintf(`{"model":%q,"temperature":0.7,"top_p":1,"top_k":40,"max_tokens":2048,"system":[{"type":"text","text":"prefix","cache_control":{"type":"ephemeral","ttl":"5m"}}],"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"","signature":"fixture"}]},{"role":"user","content":"next"}]}`,tc.model))
		parsed,err:=ParseGatewayRequest(NewRequestBodyRef(body),PlatformAnthropic);require.NoError(t,err)
		account:=newAnthropicAPIKeyAccountForTest();account.Type=tc.kind;account.Extra["claude_haiku55_sampling_compat"]=tc.enabled
		err=validateClaude55AccountRequest(account,parsed,tc.model)
		if tc.model=="claude-haiku-5-5"&&tc.kind==AccountTypeAPIKey&&tc.enabled {
			require.NoError(t,err)
			for _,key:=range []string{"temperature","top_p","top_k"}{require.False(t,gjson.GetBytes(parsed.Body.Bytes(),key).Exists())}
			require.Equal(t,gjson.GetBytes(body,"messages").Raw,string(parsed.MessagesRaw()))
			require.Equal(t,gjson.GetBytes(body,"system").Raw,string(parsed.SystemRaw()))
			require.NoError(t,validateClaude55AccountRequest(account,parsed,tc.model))
		} else {
			if tc.model=="claude-haiku-4-5"{require.NoError(t,err)}else{require.Error(t,err)}
			require.Equal(t,string(body),string(parsed.Body.Bytes()))
		}
	}
}

func TestAccountHaiku55SamplingCompatibilityForwarding(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _,stream:=range []bool{false,true}{for _,count:=range []bool{false,true}{
		t.Run(fmt.Sprintf("stream=%v/count=%v",stream,count),func(t *testing.T){
			body:=[]byte(fmt.Sprintf(`{"model":"legacy-haiku-alias","temperature":0.7,"top_p":1,"top_k":40,"max_tokens":2048,"stream":%v,"messages":[{"role":"user","content":"hi"}]}`,stream))
			parsed,err:=ParseGatewayRequest(NewRequestBodyRef(body),PlatformAnthropic);require.NoError(t,err)
			account:=newAnthropicAPIKeyAccountForTest();account.Extra["claude_haiku55_sampling_compat"]=true;account.Credentials["model_mapping"]=map[string]any{"legacy-haiku-alias":"claude-haiku-5-5"}
			response,kind:=`{"id":"msg_mock","type":"message","role":"assistant","model":"claude-haiku-5-5","content":[{"type":"text","text":"OK"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}`,"application/json"
			if stream{response="data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":3}}}\n\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":1}}\n\ndata: {\"type\":\"message_stop\"}\n\n";kind="text/event-stream"}
			if count{response,kind=`{"input_tokens":3}`,"application/json"}
			upstream:=&anthropicHTTPUpstreamRecorder{resp:&http.Response{StatusCode:200,Header:http.Header{"Content-Type":[]string{kind}},Body:io.NopCloser(strings.NewReader(response))}}
			cfg:=&config.Config{Gateway:config.GatewayConfig{MaxLineSize:defaultMaxLineSize}}
			svc:=&GatewayService{cfg:cfg,responseHeaderFilter:compileResponseHeaderFilter(cfg),httpUpstream:upstream,rateLimitService:&RateLimitService{},deferredService:&DeferredService{}}
			rec:=httptest.NewRecorder();c,_:=gin.CreateTestContext(rec);c.Request=httptest.NewRequest(http.MethodPost,"/v1/messages",nil)
			if count{err=svc.ForwardCountTokens(context.Background(),c,account,parsed)}else{_,err=svc.Forward(context.Background(),c,account,parsed)}
			require.NoError(t,err);require.Equal(t,200,rec.Code)
			require.Equal(t,"claude-haiku-5-5",gjson.GetBytes(upstream.lastBody,"model").String())
			for _,key:=range []string{"temperature","top_p","top_k"}{require.False(t,gjson.GetBytes(upstream.lastBody,key).Exists(),key)}
		})
	}}
}
