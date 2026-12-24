// Package llm builds chat models and runs structured (JSON Schema) calls from llm_models entries.
package llm

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/config"
	openaicomp "github.com/cloudwego/eino-ext/components/model/openai"
	"github.com/cloudwego/eino/components/model"
)

// ModelConfigProvider provides access to model configuration by name.
type ModelConfigProvider interface {
	GetLLMModel(name string) (*config.LLMModelConfig, error)
}

// ModelNamesProvider provides a default ordered model list.
type ModelNamesProvider interface {
	GetLLMModelNames() []string
}

func createChatModelFromConfig(cfg *config.LLMModelConfig) (model.ToolCallingChatModel, error) {
	if cfg.APIType == apiAnthropic {
		return nil, fmt.Errorf("api_type %q does not support chat models (assistant, inspect summary) yet; use an openai or glm-plan entry for them", apiAnthropic)
	}
	if cfg.APIType == apiGLMPlan {
		glm := NewGLMChatModel(cfg.APIKey, cfg.BaseURL, cfg.Name)
		if len(cfg.Payload) > 0 {
			glm.payload = cfg.Payload
		}
		return glm, nil
	}

	chatConfig := &openaicomp.ChatModelConfig{
		Model:       cfg.Name,
		APIKey:      cfg.APIKey,
		BaseURL:     cfg.BaseURL,
		ExtraFields: cfg.Payload,
	}
	if cfg.Temperature != nil {
		temp := float32(*cfg.Temperature)
		chatConfig.Temperature = &temp
	}

	chatModel, err := openaicomp.NewChatModel(context.Background(), chatConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create OpenAI chat model: %w", err)
	}
	return chatModel, nil
}
