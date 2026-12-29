package llm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
)

const testKey = "secret-test-key"

var testSchema = json.RawMessage(`{"type":"object","properties":{"action":{"type":"string"},"maximum":{"type":"number","minimum":0,"maximum":1}},"required":["action","maximum"],"additionalProperties":false}`)

func testRequest() StructuredRequest {
	return StructuredRequest{System: "sys-prompt", User: "user-prompt", SchemaName: "answer", Schema: testSchema, MaxTokens: 128}
}

type provider struct {
	apiType, path                                                 string
	ok, truncated, refused, noUsage, overLimitBody, errorEnvelope string
}

var providers = []provider{
	{
		apiType: "anthropic", path: "/v1/messages",
		ok:        `{"type":"message","model":"served","content":[{"type":"thinking","thinking":""},{"type":"text","text":"{\"a\":1}"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":4,"cache_read_input_tokens":20,"cache_creation_input_tokens":5}}`,
		truncated: `{"model":"served","content":[{"type":"text","text":"{\"a\":"}],"stop_reason":"max_tokens","usage":{"input_tokens":1,"output_tokens":1}}`,
		refused:   `{"model":"served","content":[{"type":"text","text":"partial"}],"stop_reason":"refusal","stop_details":{"type":"refusal","category":null},"usage":{"input_tokens":1,"output_tokens":1}}`,
		noUsage:   `{"model":"served","content":[{"type":"text","text":"{}"}],"stop_reason":"end_turn"}`,
	},
	{
		apiType: "openai", path: "/v1/chat/completions",
		ok:        `{"model":"served","choices":[{"message":{"content":"{\"a\":1}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":35,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":20}}}`,
		truncated: `{"model":"served","choices":[{"message":{"content":"{\"a\":"},"finish_reason":"length"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`,
		refused:   `{"model":"served","choices":[{"message":{"content":null,"refusal":"no"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`,
		noUsage:   `{"model":"served","choices":[{"message":{"content":"{}"},"finish_reason":"stop"}]}`,
	},
	{
		apiType: "glm-plan", path: "/v1/chat/completions",
		ok:        `{"model":"served","choices":[{"message":{"content":"{\"a\":1}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":35,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":20}}}`,
		truncated: `{"model":"served","choices":[{"message":{"content":"{\"a\":"},"finish_reason":"length"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`,
		refused:   `{"model":"served","choices":[{"message":{"content":"x"},"finish_reason":"sensitive"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`,
		noUsage:   `{"model":"served","choices":[{"message":{"content":"{}"},"finish_reason":"stop"}]}`,
	},
}

// call runs one request against a fake that answers with status and body and returns the decoded request.
func call(t *testing.T, p provider, entry config.LLMModelConfig, status int, body string) (StructuredReply, map[string]any, error) {
	t.Helper()
	var sent map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != p.path {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if p.apiType == "anthropic" {
			if r.Header.Get("x-api-key") != testKey || r.Header.Get("anthropic-version") == "" || r.Header.Get("content-type") != "application/json" {
				t.Errorf("unexpected headers: %v", r.Header)
			}
		} else if r.Header.Get("Authorization") != "Bearer "+testKey {
			t.Error("API key was not forwarded")
		}
		if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
			t.Error(err)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()
	entry.APIType, entry.Name, entry.APIKey, entry.BaseURL = p.apiType, "test-model", testKey, server.URL+"/v1"
	caller, err := NewStructuredCaller(&entry)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := caller.CallStructured(context.Background(), testRequest())
	return reply, sent, err
}

func TestStructuredCall(t *testing.T) {
	temperature := 0.7
	for _, p := range providers {
		t.Run(p.apiType, func(t *testing.T) {
			entry := config.LLMModelConfig{Temperature: &temperature, Payload: map[string]any{"extra": "kept", "model": "other", "tool_choice": "required"}}
			reply, sent, err := call(t, p, entry, 200, p.ok)
			if err != nil {
				t.Fatal(err)
			}
			want := StructuredReply{Text: `{"a":1}`, Model: "served", StopReason: "stop", InTokens: 35, OutTokens: 4, CacheReadTokens: 20, UsageKnown: true}
			if reply != want {
				t.Fatalf("reply = %+v", reply)
			}
			if sent["model"] != "test-model" || sent["extra"] != "kept" {
				t.Errorf("model or payload lost: %v", sent)
			}
			for _, key := range []string{"tool_choice", "tools", "temperature", "top_p", "top_k"} {
				if _, ok := sent[key]; ok {
					t.Errorf("request carries %s: %v", key, sent)
				}
			}
			raw, _ := json.Marshal(sent)
			switch p.apiType {
			case "anthropic":
				if sent["max_tokens"] != float64(128) || sent["system"] != "sys-prompt" ||
					!strings.Contains(string(raw), `"format":{"schema":{`) || !strings.Contains(string(raw), `"type":"json_schema"`) {
					t.Errorf("unexpected request: %s", raw)
				}
				if strings.Contains(string(raw), `"minimum"`) || !strings.Contains(string(raw), `"maximum":{"type":"number"}`) {
					t.Errorf("unsupported keywords must go, property names must stay: %s", raw)
				}
			case "openai":
				if sent["max_completion_tokens"] != float64(128) || !strings.Contains(string(raw), `"strict":true`) ||
					!strings.Contains(string(raw), `"type":"json_schema"`) {
					t.Errorf("unexpected request: %s", raw)
				}
			case "glm-plan":
				if sent["max_tokens"] != float64(128) || !strings.Contains(string(raw), `"response_format":{"type":"json_object"}`) ||
					!strings.Contains(string(raw), "additionalProperties") {
					t.Errorf("unexpected request: %s", raw)
				}
			}

			reply, _, err = call(t, p, config.LLMModelConfig{}, 200, p.truncated)
			if err != nil || reply.StopReason != "length" || reply.Text == "" {
				t.Errorf("truncated: %+v, %v", reply, err)
			}
			reply, _, err = call(t, p, config.LLMModelConfig{}, 200, p.refused)
			if err != nil || reply.StopReason != "refusal" || reply.Text != "" {
				t.Errorf("refusal: %+v, %v", reply, err)
			}
			reply, _, err = call(t, p, config.LLMModelConfig{}, 200, p.noUsage)
			if err != nil || reply.UsageKnown || reply.InTokens != 0 {
				t.Errorf("no usage: %+v, %v", reply, err)
			}

			limited := `{"type":"error","error":{"type":"rate_limit_error","message":"slow down ` + testKey + " " + strings.Repeat("x", 500) + `"}}`
			_, _, err = call(t, p, config.LLMModelConfig{}, 429, limited)
			if err == nil || !strings.Contains(err.Error(), "429") || !strings.Contains(err.Error(), "rate_limit_error") ||
				strings.Contains(err.Error(), testKey) || strings.Contains(err.Error(), "user-prompt") || len(err.Error()) > 320 {
				t.Errorf("429: %v", err)
			}
			for name, body := range map[string]string{
				"not json":       `<html>`,
				"empty object":   `{}`,
				"over the limit": `{"pad":"` + strings.Repeat("x", maxResponseBytes) + `"}`,
			} {
				if _, _, err := call(t, p, config.LLMModelConfig{}, 200, body); err == nil {
					t.Errorf("%s: want error", name)
				}
			}
		})
	}
}

func TestStructuredPayloadKeys(t *testing.T) {
	_, sent, err := call(t, providers[0], config.LLMModelConfig{Payload: map[string]any{
		"temperature": 1, "output_config": map[string]any{"effort": "low"},
	}}, 200, providers[0].ok)
	if err != nil {
		t.Fatal(err)
	}
	out, _ := sent["output_config"].(map[string]any)
	if _, ok := sent["temperature"]; ok || out["effort"] != "low" || out["format"] == nil {
		t.Errorf("unexpected request: %v", sent)
	}
	_, sent, err = call(t, providers[1], config.LLMModelConfig{Payload: map[string]any{"max_tokens": 9999}}, 200, providers[1].ok)
	if err != nil || sent["max_tokens"] != float64(128) || sent["max_completion_tokens"] != nil {
		t.Errorf("legacy max_tokens: %v, %v", sent, err)
	}
}

func TestStructuredTimeoutAndRedirect(t *testing.T) {
	release := make(chan struct{})
	followed := false
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed = true }))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/redirect") {
			http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
			return
		}
		<-release
	}))
	defer server.Close()
	defer close(release)
	for _, p := range providers {
		caller, err := NewStructuredCaller(&config.LLMModelConfig{APIType: p.apiType, Name: "m", APIKey: testKey, BaseURL: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_, err = caller.CallStructured(ctx, testRequest())
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), server.URL) {
			t.Errorf("%s deadline: %v", p.apiType, err)
		}
		caller, _ = NewStructuredCaller(&config.LLMModelConfig{APIType: p.apiType, Name: "m", APIKey: testKey, BaseURL: server.URL, Timeout: 1})
		_, err = caller.CallStructured(context.Background(), testRequest())
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Errorf("%s client timeout: %v", p.apiType, err)
		}
		caller, _ = NewStructuredCaller(&config.LLMModelConfig{APIType: p.apiType, Name: "m", APIKey: testKey, BaseURL: server.URL + "/redirect"})
		if _, err = caller.CallStructured(context.Background(), testRequest()); err == nil || followed {
			t.Errorf("%s redirect followed: %v", p.apiType, err)
		}
	}
}

func TestNewCallerAndChatModelErrors(t *testing.T) {
	t.Setenv("ZAI_API_KEY", "")
	t.Setenv("ZAI_CODING_API_KEY", "")
	t.Setenv("GLM_API_KEY", "")
	for _, cfg := range []*config.LLMModelConfig{nil, {APIType: "anthropic", Name: "m"}, {APIType: "anthropic", APIKey: "k"}, {APIType: "glm-plan"}, {}} {
		if _, err := NewStructuredCaller(cfg); err == nil {
			t.Errorf("%+v: want error", cfg)
		}
	}
	_, err := NewToolCallingChatModel(&config.LLMModelConfig{APIType: "anthropic", Name: "m", APIKey: "k"})
	if err == nil || !strings.Contains(err.Error(), "does not support chat models") {
		t.Errorf("chat model: %v", err)
	}
}

func TestCostUSD(t *testing.T) {
	in, out, cache := 2.0, 10.0, 0.5
	reply := StructuredReply{InTokens: 1_000_000, CacheReadTokens: 400_000, OutTokens: 100_000, UsageKnown: true}
	for _, c := range []struct {
		cfg   *config.LLMModelConfig
		reply StructuredReply
		usd   float64
		known bool
	}{
		{&config.LLMModelConfig{PriceIn: &in, PriceOut: &out, PriceCacheRead: &cache}, reply, 2.4, true},
		{&config.LLMModelConfig{PriceIn: &in, PriceOut: &out}, reply, 3, true},
		{&config.LLMModelConfig{PriceIn: &in}, reply, 0, false},
		{&config.LLMModelConfig{PriceIn: &in, PriceOut: &out}, StructuredReply{}, 0, false},
		{nil, reply, 0, false},
	} {
		usd, known := CostUSD(c.cfg, c.reply)
		if known != c.known || math.Abs(usd-c.usd) > 1e-9 {
			t.Errorf("CostUSD(%+v) = %v, %v", c.cfg, usd, known)
		}
	}
}

// Why a call failed has a stable code; its text names neither key nor address, and only a request the provider cannot
// have run counts as unprocessed.
func TestCallErrors(t *testing.T) {
	status := func(status int, body string) func(*testing.T) error {
		return func(t *testing.T) error {
			_, _, err := call(t, providers[1], config.LLMModelConfig{}, status, body)
			return err
		}
	}
	to := func(base string, seconds int) func(*testing.T) error {
		return func(t *testing.T) error {
			c, err := NewStructuredCaller(&config.LLMModelConfig{Name: "m", APIKey: testKey, BaseURL: base, Timeout: seconds})
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.CallStructured(context.Background(), testRequest())
			return err
		}
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	gone := closed.URL
	closed.Close()
	cut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasPrefix(r.URL.Path, "/slow") {
			<-r.Context().Done()
			return
		}
		panic(http.ErrAbortHandler)
	}))
	defer cut.Close()
	private := httptest.NewTLSServer(http.NotFoundHandler())
	private.Config.ErrorLog = log.New(io.Discard, "", 0)
	defer private.Close()
	const usage = `,"usage":{"prompt_tokens":9}`
	for _, tc := range []struct {
		name, code, text string
		unprocessed      bool
		call             func(*testing.T) error
	}{
		{"model", CallModelNotFound, "not supported by any", true, status(404, `{"error":{"code":"model_not_found","type":"x","message":"Model \"y\" is not supported by any configured account"}}`)},
		{"model by message", CallModelNotFound, "Not Exist", true, status(400, `{"error":{"code":"invalid_request_error","message":"Model Not Exist"}}`)},
		{"path", CallNotFound, "404", true, status(404, `404 page not found`)},
		{"key", CallUnauthorized, "api_key was rejected", true, status(401, `{"error":{"message":"Incorrect API key provided: secr***-key"}}`)},
		{"region", CallForbidden, "403", true, status(403, `{}`)},
		{"balance", CallPaymentRequired, "402", true, status(402, `{"error":{"message":"Insufficient Balance"}}`)},
		{"rate", CallRateLimited, "slow down", true, status(429, `{"error":{"code":1302,"message":"slow down, see https://gateway.example/limits?k=1"}}`)},
		{"format", CallBadRequest, "json_schema is not supported by this model", true, status(400, `{"error":{"message":"response_format type json_schema is not supported by this model"}}`)},
		{"billed rejection", CallBadRequest, "400", false, status(400, `{"error":{"message":"no"}`+usage+`}`)},
		{"redirect", CallBadRequest, "redirects", true, status(307, ``)},
		{"request timeout", CallTimeout, "408", false, status(408, ``)},
		{"server", CallProviderError, "502", false, status(502, `<html>`)},
		{"no json", CallBadResponse, "malformed", false, status(200, `<html>`)},
		{"no choice", CallBadResponse, "malformed", false, status(200, `{}`)},
		{"refused", CallUnreachable, "connection refused", true, to(gone, 5)},
		{"no host", CallUnreachable, "cannot be resolved", true, to("http://nowhere.invalid", 5)},
		{"certificate", CallUnreachable, "certificate", true, to(private.URL, 5)},
		{"broken off", CallBadResponse, "request failed", false, to(cut.URL, 5)},
		{"slow", CallTimeout, "no answer in time", false, to(cut.URL+"/slow", 1)},
	} {
		err := tc.call(t)
		var failed *CallError
		if !errors.As(err, &failed) {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if failed.Code != tc.code || failed.Unprocessed != tc.unprocessed || !strings.Contains(err.Error(), tc.text) {
			t.Errorf("%s: %s, unprocessed %v: %v", tc.name, failed.Code, failed.Unprocessed, err)
		}
		for _, leak := range []string{testKey, "secr***", "127.0.0.1", "nowhere", "://", "gateway"} {
			if strings.Contains(err.Error(), leak) {
				t.Errorf("%s: %q in %v", tc.name, leak, err)
			}
		}
	}
}
