package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/banbox/banbot/config"
)

const openAIBaseURL = "https://api.openai.com/v1"

// chatCaller talks to chat/completions endpoints: OpenAI-compatible ones use a strict json_schema response
// format; the GLM API only offers json_object, so the schema goes into the system prompt.
type chatCaller struct {
	client  jsonClient
	model   string
	payload map[string]any
	glm     bool
}

func newOpenAICaller(cfg *config.LLMModelConfig) (*chatCaller, error) {
	if cfg.Name == "" {
		return nil, errors.New("llm: openai entry needs name (the model id)")
	}
	base := strings.TrimRight(cfg.BaseURL, "/")
	if base == "" {
		base = openAIBaseURL
	}
	var headers map[string]string
	if cfg.APIKey != "" { // local endpoints may need no key
		headers = map[string]string{"Authorization": "Bearer " + cfg.APIKey}
	}
	return &chatCaller{
		client:  newJSONClient(cfg, "openai", base+"/chat/completions", cfg.APIKey, headers),
		model:   cfg.Name,
		payload: cfg.Payload,
	}, nil
}

func newGLMCaller(cfg *config.LLMModelConfig) (*chatCaller, error) {
	glm := NewGLMChatModel(cfg.APIKey, cfg.BaseURL, cfg.Name) // shares the env fallbacks and defaults
	if glm.apiKey == "" {
		return nil, errors.New("llm: missing Z.AI API key")
	}
	return &chatCaller{
		client:  newJSONClient(cfg, apiGLMPlan, glm.chatURL(), glm.apiKey, map[string]string{"Authorization": "Bearer " + glm.apiKey}),
		model:   glm.model,
		payload: cfg.Payload,
		glm:     true,
	}, nil
}

func (c *chatCaller) CallStructured(ctx context.Context, r StructuredRequest) (StructuredReply, error) {
	var schema map[string]any
	if err := json.Unmarshal(r.Schema, &schema); err != nil || schema == nil {
		return StructuredReply{}, errors.New("llm: schema must be a JSON object")
	}
	system := r.System
	format := map[string]any{"type": "json_object"}
	if c.glm {
		system = strings.TrimSpace(system + "\n\nReply with only one JSON object that follows this JSON Schema:\n" + string(r.Schema))
	} else {
		name := r.SchemaName
		if name == "" {
			name = "response"
		}
		format = map[string]any{"type": "json_schema", "json_schema": map[string]any{"name": name, "strict": true, "schema": r.Schema}}
	}
	messages := make([]map[string]any, 0, 2)
	if system != "" {
		messages = append(messages, map[string]any{"role": "system", "content": system})
	}
	messages = append(messages, map[string]any{"role": "user", "content": r.User})
	body := map[string]any{"model": c.model, "messages": messages, "stream": false, "response_format": format}
	mergePayload(body, c.payload, "model", "messages", "stream", "response_format", "tools", "tool_choice",
		"functions", "function_call", "max_tokens", "max_completion_tokens")
	if r.MaxTokens > 0 {
		key := "max_completion_tokens"
		// Endpoints that only know max_tokens (GLM, or an entry whose payload names it) get that key.
		if _, legacy := c.payload["max_tokens"]; legacy || c.glm {
			key = "max_tokens"
		}
		body[key] = r.MaxTokens
	}

	var resp struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
				Refusal string `json:"refusal"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage *struct {
			PromptTokens        *int `json:"prompt_tokens"`
			CompletionTokens    *int `json:"completion_tokens"`
			PromptTokensDetails struct {
				CachedTokens int `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
		} `json:"usage"`
	}
	if err := c.client.post(ctx, body, &resp); err != nil {
		return StructuredReply{}, err
	}
	if len(resp.Choices) == 0 || resp.Choices[0].FinishReason == "" && resp.Choices[0].Message.Refusal == "" {
		return StructuredReply{}, fmt.Errorf("llm: malformed %s response: no choice or finish_reason", c.client.provider)
	}
	choice := resp.Choices[0]
	reply := StructuredReply{Text: choice.Message.Content, Model: resp.Model, StopReason: choice.FinishReason}
	switch choice.FinishReason {
	case "model_context_window_exceeded":
		reply.StopReason = stopLength
	case "content_filter", "sensitive":
		reply.StopReason = stopRefusal
	}
	if choice.Message.Refusal != "" {
		reply.StopReason = stopRefusal
	}
	if u := resp.Usage; u != nil && u.PromptTokens != nil && u.CompletionTokens != nil {
		reply.UsageKnown = true
		reply.InTokens, reply.OutTokens = *u.PromptTokens, *u.CompletionTokens
		reply.CacheReadTokens = u.PromptTokensDetails.CachedTokens
	}
	return finishReply(reply), nil
}
