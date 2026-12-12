package dev

import (
	"context"

	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

type kbIn struct {
	Lang  string   `json:"lang,omitempty" validate:"omitempty,oneof=en cn" jsonschema:"Language: en (default) or cn"`
	Names []string `json:"names,omitempty" validate:"max=20,dive,required" jsonschema:"Knowledge names; omit to list the available names"`
}

type skillIn struct {
	Name string `json:"name" validate:"required" jsonschema:"Skill name from list_skills"`
}

type configSchemaIn struct{}

// knowledgeOps are the read-only tools over the embedded knowledge: strategy knowledge, built-in workflows and the
// backtest configuration schema. They have no REST route.
func knowledgeOps() []op.Op {
	meta := func(name, summary string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: op.Read, Idempotent: true}
	}
	return []op.Op{
		op.Operation[struct{}, kbIn, any]{
			Meta: meta("get_kb", "Read embedded strategy knowledge for ts, factor, statarb, or script"),
			Handle: func(_ context.Context, _ struct{}, in kbIn) (any, error) {
				if in.Lang == "" {
					in.Lang = "en"
				}
				if len(in.Names) == 0 {
					return kb.Names(), nil
				}
				text, err := kb.GetKB(in.Lang, in.Names...)
				if err != nil {
					return nil, mcpError("lookup", "names", boundedDiagnostic(err.Error()))
				}
				return text, nil
			},
		}.Bind(struct{}{}),
		op.Operation[struct{}, configSchemaIn, any]{
			Meta: meta("get_config_schema", "Describe inline backtest YAML fields using the current configuration types"),
			Handle: func(context.Context, struct{}, configSchemaIn) (any, error) {
				return mcpConfigSchema(), nil
			},
		}.Bind(struct{}{}),
		op.Operation[struct{}, configSchemaIn, any]{
			Meta:   meta("list_skills", "List built-in Banbot workflows"),
			Handle: func(context.Context, struct{}, configSchemaIn) (any, error) { return kb.ListSkills(), nil },
		}.Bind(struct{}{}),
		op.Operation[struct{}, skillIn, string]{
			Meta: meta("get_skill", "Read a built-in Banbot workflow"),
			Handle: func(_ context.Context, _ struct{}, in skillIn) (string, error) {
				content, err := kb.GetSkill(in.Name)
				if err != nil {
					return "", mcpError("lookup", "name", err.Error())
				}
				return content, nil
			},
		}.Bind(struct{}{}),
	}
}

// registerMCPKnowledge adds the knowledge, schema and skill tools to the research registry.
func registerMCPKnowledge(r *mcp.Registry) { op.MCP(r, knowledgeOps()...) }
