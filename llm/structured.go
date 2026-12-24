package llm

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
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

// Codes of a CallError.
const (
	CallUnreachable     = "unreachable"      // no connection to the endpoint
	CallTimeout         = "timeout"          // no complete answer in time
	CallUnauthorized    = "unauthorized"     // 401
	CallForbidden       = "forbidden"        // 403
	CallPaymentRequired = "payment_required" // 402
	CallModelNotFound   = "model_not_found"
	CallNotFound        = "not_found" // 404 that does not speak of the model: most likely a wrong base_url
	CallRateLimited     = "rate_limited"
	CallBadRequest      = "bad_request"    // any other 4xx, and an endpoint that redirects
	CallProviderError   = "provider_error" // 5xx
	CallBadResponse     = "bad_response"   // success with a body that is no reply, or a connection that broke off
)

// CallError is why a call brought no reply. Its text holds no key, address or URL.
type CallError struct {
	Code   string
	Status int // HTTP status, 0 without an answer
	// Unprocessed means that the provider cannot have run the model: no connection was made, or it turned the request
	// down and reported no usage. Everything else may be billed.
	Unprocessed bool
	msg         string
	cause       error
}

func (e *CallError) Error() string { return e.msg }
func (e *CallError) Unwrap() error { return e.cause }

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
	var connected atomic.Bool // the transport may still be dialling when the call is given up
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(raw))
	if err != nil {
		return &CallError{Code: CallUnreachable, Unprocessed: true, msg: fmt.Sprintf("llm: invalid %s base_url", c.provider)}
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return c.transportError(err, connected.Load())
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return c.transportError(err, true)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return c.statusError(resp.StatusCode, data)
	}
	if len(data) > maxResponseBytes {
		return &CallError{Code: CallBadResponse, msg: fmt.Sprintf("llm: %s response exceeds %d bytes", c.provider, maxResponseBytes)}
	}
	if err := json.Unmarshal(data, out); err != nil {
		return malformed(c.provider, err.Error())
	}
	return nil
}

func malformed(provider, detail string) error {
	return &CallError{Code: CallBadResponse, msg: "llm: malformed " + provider + " response: " + detail}
}

// transportError describes a call without a complete answer; connected tells whether the request may have been sent.
func (c jsonClient) transportError(err error, connected bool) error {
	out := &CallError{Code: CallUnreachable, Unprocessed: !connected, cause: err}
	if connected {
		out.Code = CallBadResponse
	}
	var netErr net.Error
	detail := c.transportCause(err)
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
		out.Code, detail = CallTimeout, "no answer in time"
		if !connected {
			detail = "no connection in time"
		}
	}
	out.msg = fmt.Sprintf("llm: %s request failed: %s", c.provider, detail)
	return out
}

// transportCause is the reason of a transport error without the address, which may be private.
func (c jsonClient) transportCause(err error) string {
	var dns *net.DNSError
	var cert *tls.CertificateVerificationError
	var op *net.OpError
	var urlErr *url.Error
	switch {
	case errors.As(err, &dns):
		return "the host name of base_url cannot be resolved"
	case errors.As(err, &cert):
		return "the TLS certificate of the endpoint is not valid"
	case errors.As(err, &op) && op.Err != nil:
		return c.transportCause(op.Err)
	case errors.As(err, &urlErr):
		return c.transportCause(urlErr.Err) // the URL may embed credentials
	}
	return c.clean(err.Error())
}

// missingModel matches the message of a provider that does not know or serve the model.
var missingModel = regexp.MustCompile(`(?i)\bmodel\b.*\b(not (exist|found|supported|available)|unknown)\b|\b(unknown|no such) model\b`)

// statusError describes an answer with an HTTP error status.
func (c jsonClient) statusError(status int, data []byte) error {
	var body struct {
		Error json.RawMessage `json:"error"`
		Usage json.RawMessage `json:"usage"`
	}
	_ = json.Unmarshal(data, &body)
	var info struct {
		Type    string `json:"type"`
		Code    any    `json:"code"` // some send a number
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body.Error, &info)
	kind := info.Type
	if code, ok := info.Code.(string); ok && code == CallModelNotFound {
		kind = code
	}
	noUsage := len(body.Usage) == 0 || string(body.Usage) == "null"
	out := &CallError{Status: status, Code: CallBadRequest, Unprocessed: status >= 300 && status < 500 && status != http.StatusRequestTimeout && noUsage}
	switch {
	case status == http.StatusUnauthorized:
		// the message may quote a part of the key
		out.Code, kind, info.Message = CallUnauthorized, "", "the api_key was rejected"
	case status == http.StatusPaymentRequired:
		out.Code = CallPaymentRequired
	case status == http.StatusForbidden:
		out.Code = CallForbidden
	case status == http.StatusRequestTimeout:
		out.Code = CallTimeout
	case status == http.StatusTooManyRequests:
		out.Code = CallRateLimited
	case status < 200 || status >= 500:
		out.Code = CallProviderError
	case status < 400:
		info.Message = "base_url redirects, which is not followed"
	case kind == CallModelNotFound || missingModel.MatchString(info.Message):
		out.Code = CallModelNotFound
	case status == http.StatusNotFound:
		out.Code = CallNotFound
	}
	out.msg = fmt.Sprintf("llm: %s API status %d", c.provider, status)
	if t := c.clean(kind); t != "" {
		out.msg += " (" + t + ")"
	}
	if m := c.clean(info.Message); m != "" {
		out.msg += ": " + m
	}
	return out
}

var anyURL = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.\-]*://\S+`)

// clean makes provider-supplied error text safe to log.
func (c jsonClient) clean(s string) string {
	if c.apiKey != "" {
		s = strings.ReplaceAll(s, c.apiKey, "***")
	}
	s = anyURL.ReplaceAllString(s, "[url]")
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
