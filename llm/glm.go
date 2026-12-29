package llm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
)

type glmImplOptions struct {
	ReasoningEffort string
	ToolStream      bool
}

func WithToolStream(enable bool) model.Option {
	return model.WrapImplSpecificOptFn(func(o *glmImplOptions) {
		o.ToolStream = enable
	})
}

type GLMChatModel struct {
	baseURL    string
	apiKey     string
	model      string
	httpClient *http.Client
	boundTools []*schema.ToolInfo
	payload    map[string]interface{}
}

func NewGLMChatModel(apiKey, baseURL, model string) *GLMChatModel {
	if apiKey == "" {
		for _, k := range []string{"ZAI_API_KEY", "ZAI_CODING_API_KEY", "GLM_API_KEY"} {
			if v := strings.TrimSpace(os.Getenv(k)); v != "" {
				apiKey = v
				break
			}
		}
	}
	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("ZAI_API_BASE_URL"))
	}
	if baseURL == "" {
		baseURL = "https://open.bigmodel.cn/api/coding/paas/v4"
	}
	baseURL = strings.TrimRight(baseURL, "/")
	if model == "" {
		model = "GLM-4.6"
	}
	return &GLMChatModel{
		baseURL: baseURL,
		apiKey:  apiKey,
		model:   model,
		httpClient: &http.Client{
			Timeout: 300 * time.Second,
		},
		payload: make(map[string]interface{}),
	}
}

func (g *GLMChatModel) chatURL() string { return g.baseURL + "/chat/completions" }

// resolveCall validates the model and resolves the per-call options: common/impl options, the effective model
// name and the tools (falling back to the bound ones).
func (g *GLMChatModel) resolveCall(opts []model.Option) (*model.Options, *glmImplOptions, string, error) {
	if g == nil {
		return nil, nil, "", fmt.Errorf("nil GLMChatModel")
	}
	if g.apiKey == "" {
		return nil, nil, "", fmt.Errorf("missing Z.AI API key")
	}

	common := model.GetCommonOptions(&model.Options{Model: &g.model}, opts...)
	impl := model.GetImplSpecificOptions(&glmImplOptions{}, opts...)

	mdl := g.model
	if common.Model != nil && *common.Model != "" {
		mdl = *common.Model
	}
	if len(common.Tools) == 0 && len(g.boundTools) > 0 {
		common.Tools = g.boundTools
	}
	return common, impl, mdl, nil
}

// applyCommonRequestOptions fills the request fields Generate and Stream share.
func applyCommonRequestOptions(req map[string]any, common *model.Options, impl *glmImplOptions) {
	if common.MaxTokens != nil && *common.MaxTokens > 0 {
		req["max_completion_tokens"] = *common.MaxTokens
	}
	if common.Temperature != nil {
		req["temperature"] = *common.Temperature
	}
	if impl.ReasoningEffort != "" {
		req["reasoning_effort"] = impl.ReasoningEffort
	}
	if len(common.Tools) > 0 {
		if glmTools := toGLMTools(common.Tools); len(glmTools) > 0 {
			req["tools"] = glmTools
		}
		if common.ToolChoice != nil {
			if choice := convertToolChoice(*common.ToolChoice); choice != "" {
				req["tool_choice"] = choice
			}
		}
	}
	if len(common.Stop) > 0 {
		req["stop"] = common.Stop
	}
}

// post sends the request as JSON; accept is an optional Accept header. The caller closes the response body.
func (g *GLMChatModel) post(ctx context.Context, req map[string]any, accept string) (*http.Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, g.chatURL(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+g.apiKey)
	if accept != "" {
		httpReq.Header.Set("Accept", accept)
	}
	return g.httpClient.Do(httpReq)
}

func checkGLMStatus(resp *http.Response) error {
	if resp.StatusCode == http.StatusUnauthorized {
		return fmt.Errorf("unauthorized: check Z.AI API key")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("glm api error: status %d", resp.StatusCode)
	}
	return nil
}

// appendNoThink asks the last user message to skip thinking when no reasoning effort is set.
func appendNoThink(msgs []map[string]any, impl *glmImplOptions) {
	if impl.ReasoningEffort != "" {
		return
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i]["role"] == "user" {
			content := msgs[i]["content"].(string)
			if !strings.HasSuffix(content, " /nothink") {
				msgs[i]["content"] = content + " /nothink"
			}
			break
		}
	}
}

func glmRole(m *schema.Message) string {
	if role := string(m.Role); role != "" {
		return role
	}
	return "user"
}

func glmMessages(input []*schema.Message) []map[string]any {
	msgs := make([]map[string]any, 0, len(input))
	for _, m := range input {
		if m == nil {
			continue
		}
		msg := map[string]any{
			"role":    glmRole(m),
			"content": m.Content,
		}
		if len(m.ToolCalls) > 0 {
			msg["tool_calls"] = m.ToolCalls
		}
		if m.Role == schema.Tool {
			msg["tool_call_id"] = m.ToolCallID
		}
		msgs = append(msgs, msg)
	}
	return msgs
}

func (g *GLMChatModel) Generate(ctx context.Context, input []*schema.Message, opts ...model.Option) (*schema.Message, error) {
	common, impl, mdl, err := g.resolveCall(opts)
	if err != nil {
		return nil, err
	}

	msgs := glmMessages(input)
	appendNoThink(msgs, impl)

	req := map[string]any{
		"messages": msgs,
		"model":    mdl,
		"stream":   false,
	}
	applyCommonRequestOptions(req, common, impl)
	if common.TopP != nil {
		req["top_p"] = *common.TopP
	}
	for k, v := range g.payload {
		req[k] = v
	}

	resp, err := g.post(ctx, req, "")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if err := checkGLMStatus(resp); err != nil {
		return nil, err
	}

	var parsed map[string]any
	dec := json.NewDecoder(resp.Body)
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("invalid json: %w", err)
	}
	return glmMessageFromResponse(parsed)
}

// glmMessageFromResponse builds the assistant message (content, finish reason, usage, ids) from a decoded
// non-streaming response.
func glmMessageFromResponse(parsed map[string]any) (*schema.Message, error) {
	content, finishReason := glmContentAndFinishReason(parsed)
	toolCalls, err := glmToolCalls(parsed)
	if err != nil {
		return nil, err
	}
	if content == "" && len(toolCalls) == 0 {
		return nil, fmt.Errorf("empty content in response")
	}
	usage := glmUsage(parsed)

	var responseMeta *schema.ResponseMeta
	if finishReason != "" || usage != nil {
		responseMeta = &schema.ResponseMeta{
			FinishReason: finishReason,
			Usage:        usage,
		}
	}

	out := &schema.Message{
		Role:         schema.Assistant,
		Content:      content,
		ToolCalls:    toolCalls,
		ResponseMeta: responseMeta,
	}
	if extra := glmResponseExtra(parsed); len(extra) > 0 {
		out.Extra = extra
	}
	return out, nil
}

func glmContentAndFinishReason(parsed map[string]any) (string, string) {
	content := ""
	var finishReason string
	if choices, ok := parsed["choices"].([]any); ok && len(choices) > 0 {
		if ch, ok := choices[0].(map[string]any); ok {
			if msg, ok := ch["message"].(map[string]any); ok {
				if c, ok := msg["content"].(string); ok {
					content = c
				}
			}
			if content == "" {
				if c, ok := ch["content"].(string); ok {
					content = c
				}
			}
			if fr, ok := ch["finish_reason"].(string); ok {
				finishReason = fr
			}
		}
	}
	if content == "" {
		if c, ok := parsed["content"].(string); ok {
			content = c
		}
	}
	return content, finishReason
}

func glmToolCalls(parsed map[string]any) ([]schema.ToolCall, error) {
	choices, _ := parsed["choices"].([]any)
	if len(choices) == 0 {
		return nil, nil
	}
	choice, _ := choices[0].(map[string]any)
	msg, _ := choice["message"].(map[string]any)
	if msg["tool_calls"] == nil {
		return nil, nil
	}
	raw, err := json.Marshal(msg["tool_calls"])
	if err != nil {
		return nil, err
	}
	var calls []schema.ToolCall
	if err := json.Unmarshal(raw, &calls); err != nil {
		return nil, fmt.Errorf("invalid tool calls: %w", err)
	}
	return calls, nil
}

func glmUsage(parsed map[string]any) *schema.TokenUsage {
	usageData, ok := parsed["usage"].(map[string]any)
	if !ok {
		return nil
	}
	usage := &schema.TokenUsage{}
	if pt, ok := usageData["prompt_tokens"].(float64); ok {
		usage.PromptTokens = int(pt)
	}
	if ct, ok := usageData["completion_tokens"].(float64); ok {
		usage.CompletionTokens = int(ct)
	}
	if tt, ok := usageData["total_tokens"].(float64); ok {
		usage.TotalTokens = int(tt)
	}
	if ptd, ok := usageData["prompt_tokens_details"].(map[string]any); ok {
		if cached, ok := ptd["cached_tokens"].(float64); ok {
			usage.PromptTokenDetails.CachedTokens = int(cached)
		}
	}
	return usage
}

func glmResponseExtra(parsed map[string]any) map[string]any {
	extra := make(map[string]any)
	if id, ok := parsed["id"].(string); ok && id != "" {
		extra["id"] = id
	}
	if requestID, ok := parsed["request_id"].(string); ok && requestID != "" {
		extra["request_id"] = requestID
	}
	if created, ok := parsed["created"].(float64); ok {
		extra["created"] = int64(created)
	}
	if model, ok := parsed["model"].(string); ok && model != "" {
		extra["model"] = model
	}
	return extra
}

func (g *GLMChatModel) Stream(ctx context.Context, input []*schema.Message, opts ...model.Option) (*schema.StreamReader[*schema.Message], error) {
	common, impl, mdl, err := g.resolveCall(opts)
	if err != nil {
		return nil, err
	}

	msgs := glmMessages(input)
	appendNoThink(msgs, impl)

	req := map[string]any{
		"messages": msgs,
		"model":    mdl,
		"stream":   true,
		"stream_options": map[string]any{
			"include_usage": true,
		},
	}
	applyCommonRequestOptions(req, common, impl)
	if len(common.Tools) > 0 && impl.ToolStream {
		req["tool_stream"] = true
	}
	for k, v := range g.payload {
		req[k] = v
	}

	resp, err := g.post(ctx, req, "text/event-stream")
	if err != nil {
		return nil, err
	}
	if err := checkGLMStatus(resp); err != nil {
		_ = resp.Body.Close()
		return nil, err
	}

	reader, writer := schema.Pipe[*schema.Message](32)
	goroutine.Go(ctx, "llm.GLMChatModel.Stream", func() {
		defer func() {
			_ = resp.Body.Close()
			writer.Close()
		}()
		streamGLMEvents(resp.Body, writer, impl)
	})
	return reader, nil
}

// streamGLMEvents reads the SSE body and forwards each delta as an assistant message until [DONE], a closed
// reader or a scan error (sent to the writer).
func streamGLMEvents(body io.Reader, writer *schema.StreamWriter[*schema.Message], impl *glmImplOptions) {
	scanner := bufio.NewScanner(body)
	buf := make([]byte, 0, 1024*64)
	scanner.Buffer(buf, 1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			return
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content   string            `json:"content"`
					Reasoning string            `json:"reasoning_content"`
					ToolCalls []schema.ToolCall `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal([]byte(payload), &chunk) != nil || len(chunk.Choices) == 0 {
			continue
		}
		delta := chunk.Choices[0].Delta
		content := delta.Content
		if content == "" && impl.ReasoningEffort == "" && !impl.ToolStream {
			content = strings.TrimSpace(delta.Reasoning)
		}
		if content != "" || len(delta.ToolCalls) > 0 {
			if writer.Send(&schema.Message{Role: schema.Assistant, Content: content, ToolCalls: delta.ToolCalls}, nil) {
				return
			}
		}
	}

	if err := scanner.Err(); err != nil {
		writer.Send(nil, err)
	}
}

func (g *GLMChatModel) WithTools(tools []*schema.ToolInfo) (model.ToolCallingChatModel, error) {
	if g == nil {
		return nil, fmt.Errorf("nil GLMChatModel")
	}
	ng := *g
	if len(tools) > 0 {
		ng.boundTools = append([]*schema.ToolInfo(nil), tools...)
	} else {
		ng.boundTools = nil
	}
	return &ng, nil
}

func convertToolChoice(tc schema.ToolChoice) string {
	switch tc {
	case "allowed":
		return "auto"
	case "forced":
		return "required"
	case "forbidden":
		return "none"
	default:
		return ""
	}
}

func toGLMTools(tools []*schema.ToolInfo) []map[string]any {
	if len(tools) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(tools))
	for _, t := range tools {
		if t == nil {
			continue
		}
		fn := map[string]any{
			"name":        t.Name,
			"description": t.Desc,
		}
		if t.ParamsOneOf != nil {
			if js, err := t.ParamsOneOf.ToJSONSchema(); err == nil && js != nil {
				fn["parameters"] = js
			}
		}
		out = append(out, map[string]any{
			"type":     "function",
			"function": fn,
		})
	}
	return out
}
