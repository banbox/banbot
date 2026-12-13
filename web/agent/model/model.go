package model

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
	if cfg.APIType == "glm-plan" {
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
