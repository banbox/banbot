package config

import (
	"fmt"
	"sort"
	"strings"

	"github.com/go-viper/mapstructure/v2"
	"gopkg.in/yaml.v3"
)

func extractLLMSection(rawData []byte) (map[string]interface{}, error) {
	var unpak map[string]interface{}
	if err := yaml.Unmarshal(rawData, &unpak); err != nil {
		return nil, err
	}
	if len(unpak) == 0 {
		return nil, nil
	}
	llmSection := make(map[string]interface{})
	if v, ok := unpak["llm_models"]; ok {
		llmSection["llm_models"] = SubstituteEnvValue(v)
	}
	if len(llmSection) == 0 {
		return nil, nil
	}
	return llmSection, nil
}

func applyLLMConfig(llmSection map[string]interface{}, res *Config) error {
	if llmSection == nil || res == nil {
		return nil
	}
	var cfg struct {
		LLMModels map[string]*LLMModelConfig `mapstructure:"llm_models"`
	}
	if err := mapstructure.Decode(llmSection, &cfg); err != nil {
		return err
	}
	if cfg.LLMModels != nil {
		res.LLMModels = cfg.LLMModels
	}
	return nil
}

// GetLLMModel returns LLM model configuration by name.
func (c *Config) GetLLMModel(name string) (*LLMModelConfig, error) {
	if c == nil || c.LLMModels == nil {
		return nil, fmt.Errorf("LLM model '%s' not found", name)
	}
	model, ok := c.LLMModels[name]
	if !ok {
		return nil, fmt.Errorf("LLM model '%s' not found", name)
	}
	return model, nil
}

// GetLLMModelNames returns LLM model names sorted in ascending order.
func (c *Config) GetLLMModelNames() []string {
	if c == nil || len(c.LLMModels) == 0 {
		return nil
	}
	names := make([]string, 0, len(c.LLMModels))
	for name := range c.LLMModels {
		if strings.TrimSpace(name) == "" {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
