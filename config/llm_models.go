package config

import (
	"fmt"
)

// LLMModelConfig represents a single LLM model configuration.
type LLMModelConfig struct {
	Name                  string                 `yaml:"name,omitempty" mapstructure:"name" doc:"Model id sent to the provider (e.g. gpt-4); the map key is only the local entry name." doc_zh:"发给提供方的模型 id（如 gpt-4）；映射键只是本地条目名"`
	Extend                interface{}            `yaml:"extend,omitempty" mapstructure:"extend" doc:"Entry name or list of entry names to inherit from; non-zero fields of this entry override the parents, payload maps are merged." doc_zh:"继承的条目名或条目名列表；本条目的非零字段覆盖父条目，payload 按键合并"` // string or []string
	APIType               string                 `yaml:"api_type,omitempty" mapstructure:"api_type" doc:"openai (default, any OpenAI-compatible endpoint) or glm-plan (GLM coding plan client)." doc_zh:"openai（默认，任意 OpenAI 兼容端点）或 glm-plan（GLM 编码套餐客户端）"`
	APIKey                string                 `yaml:"api_key,omitempty" mapstructure:"api_key" doc:"API key of the provider; ${ENV} references are expanded." doc_zh:"提供方 API key；支持 ${ENV} 环境变量引用"`
	BaseURL               string                 `yaml:"base_url,omitempty" mapstructure:"base_url" doc:"Base URL of the provider API (e.g. https://api.openai.com/v1)." doc_zh:"提供方 API 基础地址（如 https://api.openai.com/v1）"`
	Timeout               int                    `yaml:"timeout,omitempty" mapstructure:"timeout" doc:"Web assistant request timeout in seconds; it can only shorten the built-in 90 s, 0 keeps 90 s." doc_zh:"Web 助手请求超时（秒）；只能缩短内置的 90 秒，0 保持 90 秒"`
	TimeoutRate           float64                `yaml:"timeout_rate,omitempty" mapstructure:"timeout_rate" doc:"Declared but not read by any code (unused)." doc_zh:"已声明但没有任何代码读取（未使用）"`
	Temperature           *float64               `yaml:"temperature,omitempty" mapstructure:"temperature" doc:"Sampling temperature sent to the model; unset = provider default." doc_zh:"发给模型的采样温度；不设置=提供方默认值"`
	Concurrency           int                    `yaml:"concurrency,omitempty" mapstructure:"concurrency" doc:"Web assistant concurrent request limit; it can only lower the built-in 4, 0 keeps 4." doc_zh:"Web 助手并发请求上限；只能调低内置的 4，0 保持 4"`
	PromptPrice           float64                `yaml:"prompt_price,omitempty" mapstructure:"prompt_price" doc:"Declared but not read by any code (unused)." doc_zh:"已声明但没有任何代码读取（未使用）"`
	CompletionPrice       float64                `yaml:"completion_price,omitempty" mapstructure:"completion_price" doc:"Declared but not read by any code (unused)." doc_zh:"已声明但没有任何代码读取（未使用）"`
	CachePrice            float64                `yaml:"cache_price,omitempty" mapstructure:"cache_price" doc:"Declared but not read by any code (unused)." doc_zh:"已声明但没有任何代码读取（未使用）"`
	Payload               map[string]interface{} `yaml:"payload,omitempty" mapstructure:"payload" doc:"Extra fields merged into every request body (OpenAI extra fields, or the GLM payload)." doc_zh:"合并进每个请求体的额外字段（OpenAI 的 extra fields，或 GLM 的 payload）"`
	AgentShareTradingData bool                   `yaml:"agent_share_trading_data,omitempty" mapstructure:"agent_share_trading_data" doc:"true lets the browser assistant send order/balance/position tool results to the model; default false keeps them local. Not inherited via extend." doc_zh:"true 时浏览器助手可把订单/余额/持仓等工具结果发给模型；默认 false 仅本地显示。不经 extend 继承"`
}

// ResolveLLMModels resolves the 'extend' field in LLM model configurations.
func ResolveLLMModels(models map[string]*LLMModelConfig) error {
	if models == nil {
		return nil
	}
	resolved := make(map[string]bool)
	for name := range models {
		if err := resolveModel(models, name, resolved, []string{}); err != nil {
			return err
		}
	}
	return nil
}

// SubstituteEnvValue applies SubstituteEnvVars recursively to a value tree.
func SubstituteEnvValue(val interface{}, policy EnvPolicy) interface{} {
	switch v := val.(type) {
	case string:
		return SubstituteEnvVars(v, policy)
	case map[string]interface{}:
		for k, vv := range v {
			v[k] = SubstituteEnvValue(vv, policy)
		}
		return v
	case map[interface{}]interface{}:
		for k, vv := range v {
			v[k] = SubstituteEnvValue(vv, policy)
		}
		return v
	case []interface{}:
		for i, vv := range v {
			v[i] = SubstituteEnvValue(vv, policy)
		}
		return v
	case []string:
		for i, vv := range v {
			v[i] = SubstituteEnvVars(vv, policy)
		}
		return v
	default:
		return val
	}
}

func resolveModel(models map[string]*LLMModelConfig, name string, resolved map[string]bool, chain []string) error {
	if resolved[name] {
		return nil
	}
	for _, c := range chain {
		if c == name {
			return fmt.Errorf("circular dependency detected in model inheritance: %v", append(chain, name))
		}
	}
	model := models[name]
	if model == nil {
		return fmt.Errorf("model '%s' not found", name)
	}
	if model.Extend == nil {
		resolved[name] = true
		return nil
	}

	var parentNames []string
	switch v := model.Extend.(type) {
	case string:
		parentNames = []string{v}
	case []interface{}:
		for _, p := range v {
			if s, ok := p.(string); ok {
				parentNames = append(parentNames, s)
			}
		}
	case []string:
		parentNames = v
	default:
		return fmt.Errorf("invalid extend type for model '%s'", name)
	}

	newChain := append(chain, name)
	for _, parentName := range parentNames {
		if err := resolveModel(models, parentName, resolved, newChain); err != nil {
			return err
		}
	}

	merged := &LLMModelConfig{}
	for _, parentName := range parentNames {
		parent := models[parentName]
		if parent == nil {
			return fmt.Errorf("parent model '%s' not found for model '%s'", parentName, name)
		}
		mergeModelConfig(merged, parent)
	}
	mergeModelConfig(merged, model)
	// Sharing trading data requires an explicit opt-in on the selected model.
	merged.AgentShareTradingData = model.AgentShareTradingData

	models[name] = merged
	resolved[name] = true
	return nil
}

// mergeModelConfig merges source into target (non-zero values from source override target).
func mergeModelConfig(target, source *LLMModelConfig) {
	if source.Name != "" {
		target.Name = source.Name
	}
	if source.APIType != "" {
		target.APIType = source.APIType
	}
	if source.APIKey != "" {
		target.APIKey = source.APIKey
	}
	if source.BaseURL != "" {
		target.BaseURL = source.BaseURL
	}
	if source.Timeout != 0 {
		target.Timeout = source.Timeout
	}
	if source.TimeoutRate != 0 {
		target.TimeoutRate = source.TimeoutRate
	}
	if source.Temperature != nil {
		target.Temperature = source.Temperature
	}
	if source.Concurrency != 0 {
		target.Concurrency = source.Concurrency
	}
	if source.PromptPrice != 0 {
		target.PromptPrice = source.PromptPrice
	}
	if source.CompletionPrice != 0 {
		target.CompletionPrice = source.CompletionPrice
	}
	if source.CachePrice != 0 {
		target.CachePrice = source.CachePrice
	}
	if source.Payload != nil {
		if target.Payload == nil {
			target.Payload = make(map[string]interface{})
		}
		for k, v := range source.Payload {
			target.Payload[k] = v
		}
	}
}
