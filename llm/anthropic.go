package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/banbox/banbot/config"
)

// The Messages API: https://platform.claude.com/docs/en/api/messages/create
const (
	anthropicBaseURL   = "https://api.anthropic.com"
	anthropicVersion   = "2026-10-21"
	anthropicMaxTokens = 4096 // max_tokens is mandatory
)

type anthropicCaller struct {
	client  jsonClient
	model   string
	payload map[string]any
}

func newAnthropicCaller(cfg *config.LLMModelConfig) (*anthropicCaller, error) {
	if cfg.APIKey == "" {
		return nil, errors.New("llm: anthropic entry needs api_key")
	}
	if cfg.Name == "" {
		return nil, errors.New("llm: anthropic entry needs name (the model id)")
	}
	base := strings.TrimRight(cfg.BaseURL, "/")
	if base == "" {
		base = anthropicBaseURL
	}
	base = strings.TrimSuffix(base, "/v1")
	return &anthropicCaller{
		client: newJSONClient(cfg, apiAnthropic, base+"/v1/messages", cfg.APIKey,
			map[string]string{"x-api-key": cfg.APIKey, "anthropic-version": anthropicVersion}),
		model:   cfg.Name,
		payload: cfg.Payload,
	}, nil
}

func (a *anthropicCaller) CallStructured(ctx context.Context, r StructuredRequest) (StructuredReply, error) {
	schema, err := anthropicSchema(r.Schema)
	if err != nil {
		return StructuredReply{}, err
	}
	maxTokens := r.MaxTokens
	if maxTokens <= 0 {
		maxTokens = anthropicMaxTokens
	}
	body := map[string]any{
		"model":      a.model,
		"max_tokens": maxTokens,
		"messages":   []map[string]any{{"role": "user", "content": r.User}},
	}
	if r.System != "" {
		body["system"] = r.System
	}
	// No tools or tool_choice, and no sampling parameters: the API rejects them.
	mergePayload(body, a.payload, "model", "max_tokens", "messages", "system", "stream", "tools", "tool_choice",
		"temperature", "top_p", "top_k", "output_config")
	outputConfig := map[string]any{}
	if extra, ok := a.payload["output_config"].(map[string]any); ok {
		mergePayload(outputConfig, extra)
	}
	outputConfig["format"] = map[string]any{"type": "json_schema", "schema": schema}
	body["output_config"] = outputConfig

	var resp struct {
		Model   string `json:"model"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		StopReason string `json:"stop_reason"`
		Usage      *struct {
			InputTokens         *int `json:"input_tokens"`
			OutputTokens        *int `json:"output_tokens"`
			CacheCreationTokens int  `json:"cache_creation_input_tokens"`
			CacheReadTokens     int  `json:"cache_read_input_tokens"`
		} `json:"usage"`
	}
	if err := a.client.post(ctx, body, &resp); err != nil {
		return StructuredReply{}, err
	}
	if resp.StopReason == "" {
		return StructuredReply{}, fmt.Errorf("llm: malformed %s response: no stop_reason", apiAnthropic)
	}
	reply := StructuredReply{Model: resp.Model, StopReason: resp.StopReason}
	switch resp.StopReason {
	case "end_turn", "stop_sequence":
		reply.StopReason = stopDone
	case "max_tokens", "model_context_window_exceeded":
		reply.StopReason = stopLength
	}
	for _, block := range resp.Content {
		if block.Type == "text" {
			reply.Text += block.Text
		}
	}
	if u := resp.Usage; u != nil && u.InputTokens != nil && u.OutputTokens != nil {
		reply.UsageKnown = true
		reply.InTokens = *u.InputTokens + u.CacheCreationTokens + u.CacheReadTokens
		reply.OutTokens = *u.OutputTokens
		reply.CacheReadTokens = u.CacheReadTokens
	}
	return finishReply(reply), nil
}

// anthropicSchema removes the constraints structured outputs reject with a 400 (numeric bounds and array
// sizes, see .../build-with-claude/structured-outputs/schema-rules). The caller validates them anyway.
func anthropicSchema(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var schema map[string]any
	if err := dec.Decode(&schema); err != nil || schema == nil {
		return nil, errors.New("llm: schema must be a JSON object")
	}
	if !stripUnsupported(schema) {
		return raw, nil // keeps the property order
	}
	return schema, nil
}

func stripUnsupported(node any) (changed bool) {
	switch n := node.(type) {
	case []any:
		for _, item := range n {
			changed = stripUnsupported(item) || changed
		}
	case map[string]any:
		for _, key := range []string{"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf", "maxItems", "uniqueItems"} {
			if _, ok := n[key]; ok {
				delete(n, key)
				changed = true
			}
		}
		if v, ok := n["minItems"].(json.Number); ok && v != "0" && v != "1" {
			delete(n, "minItems")
			changed = true
		}
		// Only descend into positions that hold schemas, so property names are never treated as keywords.
		for _, key := range []string{"properties", "$defs", "definitions"} {
			if named, ok := n[key].(map[string]any); ok {
				for _, sub := range named {
					changed = stripUnsupported(sub) || changed
				}
			}
		}
		for _, key := range []string{"items", "anyOf", "allOf"} {
			changed = stripUnsupported(n[key]) || changed
		}
	}
	return changed
}
