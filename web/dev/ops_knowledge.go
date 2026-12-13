package dev

import (
	"cmp"
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/kb"
	dbt "github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
)

type kbIn struct {
	Lang  string   `json:"lang,omitempty" validate:"omitempty,oneof=en cn" jsonschema:"Language: en (default) or cn"`
	Names []string `json:"names,omitempty" validate:"max=20,dive,required" jsonschema:"Knowledge names; omit to list the available names"`
}

type skillIn struct {
	Name string `json:"name" validate:"required" jsonschema:"Skill name from list_skills"`
}

// knowledgeOps are the read-only tools over the embedded knowledge: strategy knowledge, built-in workflows and the
// backtest configuration schema. They have no REST route.
func knowledgeOps() []op.Op {
	meta := func(name, summary string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: op.Read, Idempotent: true}
	}
	return []op.Op{
		devapi.Pure(meta("get_kb", "Read embedded strategy knowledge for ts, factor, statarb, or script"),
			func(_ context.Context, in kbIn) (any, error) {
				if len(in.Names) == 0 {
					return kb.Names(), nil
				}
				text, err := kb.GetKB(cmp.Or(in.Lang, "en"), in.Names...)
				if err != nil {
					return nil, devapi.McpError("lookup", "names", fail.Bounded(err.Error()))
				}
				return text, nil
			}),
		devapi.Pure(meta("get_config_schema", "Describe inline backtest YAML fields using the current configuration types"),
			func(context.Context, struct{}) (any, error) { return dbt.McpConfigSchema(), nil }),
		devapi.Pure(meta("list_skills", "List built-in Banbot workflows"),
			func(context.Context, struct{}) (any, error) { return kb.ListSkills(), nil }),
		devapi.Pure(meta("get_skill", "Read a built-in Banbot workflow"),
			func(_ context.Context, in skillIn) (string, error) {
				content, err := kb.GetSkill(in.Name)
				if err != nil {
					return "", devapi.McpError("lookup", "name", err.Error())
				}
				return content, nil
			}),
	}
}

// registerMCPKnowledge adds the knowledge, schema and skill tools to the research registry.
func registerMCPKnowledge(r *mcp.Registry) { op.MCP(r, knowledgeOps()...) }
