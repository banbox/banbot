package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"

	"github.com/banbox/banbot/config"
)

const (
	apiAnthropic = "anthropic"
	apiGLMPlan   = "glm-plan"

	defaultStructuredTimeout = 90 * time.Second
	maxResponseBytes         = 1 << 20
	maxErrorMessageRunes     = 200
)

// Normalized values of StructuredReply.StopReason; other provider values pass through unchanged.
const (
	stopDone    = "stop"
	stopLength  = "length"
	stopRefusal = "refusal"
)

// StructuredRequest asks for one JSON object that follows Schema.
type StructuredRequest struct {
	System, User string
	SchemaName   string
	// Schema is a JSON Schema with an object root and additionalProperties=false. OpenAI strict mode also
	// requires every property to be listed in required (use a ["T","null"] type for optional values).
	Schema    json.RawMessage
	MaxTokens int // output token cap; <= 0 leaves the provider default (4096 for anthropic)
}

// StructuredReply is the raw model answer. The caller decodes and validates Text, and must check
// StopReason first.
type StructuredReply struct {
	Text       string // model text; empty on refusal and on a schema enforcement failure
	Model      string // model name reported by the response
	StopReason string // stop | length | refusal | other provider values unchanged

	// InTokens counts all input tokens, CacheReadTokens the part of them served from cache.
	InTokens, OutTokens, CacheReadTokens int
	UsageKnown                           bool // false = the provider sent no usage
}

// StructuredCaller performs one non-streaming structured call. It never retries.
type StructuredCaller interface {
	CallStructured(ctx context.Context, r StructuredRequest) (StructuredReply, error)
}

// NewStructuredCaller builds a caller for an llm_models entry: api_type anthropic, glm-plan, or any other
// value (OpenAI-compatible).
func NewStructuredCaller(cfg *config.LLMModelConfig) (StructuredCaller, error) {
	if cfg == nil {
		return nil, errors.New("llm: nil model config")
	}
	switch cfg.APIType {
	case apiAnthropic:
		return newAnthropicCaller(cfg)
	case apiGLMPlan:
		return newGLMCaller(cfg)
	default:
		return newOpenAICaller(cfg)
	}
}

// jsonClient posts one JSON request with a timeout and a response size cap. Errors never carry the API key,
// the request URL or the request body.
type jsonClient struct {
	provider string
	url      string
	apiKey   string
	headers  map[string]string
	http     *http.Client
}

func newJSONClient(cfg *config.LLMModelConfig, provider, endpoint, apiKey string, headers map[string]string) jsonClient {
	timeout := defaultStructuredTimeout
	if cfg.Timeout > 0 {
		timeout = time.Duration(cfg.Timeout) * time.Second
	}
	return jsonClient{provider: provider, url: endpoint, apiKey: apiKey, headers: headers, http: &http.Client{
		Timeout: timeout,
		// A redirect would forward custom auth headers such as x-api-key to another host.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c jsonClient) post(ctx context.Context, body map[string]any, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("llm: encode %s request: %w", c.provider, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("llm: invalid %s base_url", c.provider)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return c.transportError(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return c.transportError(err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return c.statusError(resp.StatusCode, data)
	}
	if len(data) > maxResponseBytes {
		return fmt.Errorf("llm: %s response exceeds %d bytes", c.provider, maxResponseBytes)
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("llm: malformed %s response: %w", c.provider, err)
	}
	return nil
}

func (c jsonClient) transportError(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err // the URL may embed credentials
	}
	return fmt.Errorf("llm: %s request failed: %w", c.provider, err)
}

func (c jsonClient) statusError(status int, data []byte) error {
	var body struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(data, &body)
	msg := fmt.Sprintf("llm: %s API status %d", c.provider, status)
	if t := c.clean(body.Error.Type); t != "" {
		msg += " (" + t + ")"
	}
	if m := c.clean(body.Error.Message); m != "" {
		msg += ": " + m
	}
	return errors.New(msg)
}

// clean makes provider-supplied error text safe to log.
func (c jsonClient) clean(s string) string {
	if c.apiKey != "" {
		s = strings.ReplaceAll(s, c.apiKey, "***")
	}
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	if runes := []rune(s); len(runes) > maxErrorMessageRunes {
		s = string(runes[:maxErrorMessageRunes]) + "..."
	}
	return s
}

// mergePayload adds the entry's extra request fields, never replacing the ones listed in reserved.
func mergePayload(body, payload map[string]any, reserved ...string) {
next:
	for k, v := range payload {
		for _, r := range reserved {
			if k == r {
				continue next
			}
		}
		body[k] = v
	}
}

// finishReply drops text that must not be used.
func finishReply(reply StructuredReply) StructuredReply {
	if reply.StopReason == stopRefusal || reply.StopReason == "schema_enforcement_failed" {
		reply.Text = ""
	}
	return reply
}
