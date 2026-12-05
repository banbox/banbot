// Package mcp provides transport-independent tool registration and authorization.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/google/jsonschema-go/jsonschema"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

type Level int

const (
	Read Level = iota
	Operate
	Trade
)

type Tool struct {
	Name, Description string
	InputSchema       *jsonschema.Schema
	Level             Level
}

type Source struct {
	Version    string `json:"version"`
	Timezone   string `json:"timezone"`
	TaskID     *int64 `json:"task_id"`
	StartMS    *int64 `json:"start_ms"`
	EndMS      *int64 `json:"end_ms"`
	NextCursor any    `json:"next_cursor"`
}

type ToolError struct {
	Stage  string `json:"stage"`
	Field  string `json:"field"`
	Reason string `json:"reason"`
}

func (e *ToolError) Error() string { return fmt.Sprintf("%s (%s): %s", e.Stage, e.Field, e.Reason) }

type Result struct {
	Source Source     `json:"source"`
	Data   any        `json:"data,omitempty"`
	Error  *ToolError `json:"error,omitempty"`
	Notice string     `json:"notice,omitempty"`
}

type registeredTool struct {
	Tool
	call func(context.Context, json.RawMessage, *Source) (any, error)
}

// Assemble a registry before sharing it with transports or in-process callers.
type Registry struct {
	tools    map[string]registeredTool
	defaults Source
}

func NewRegistry(version, timezone string) *Registry {
	return &Registry{tools: make(map[string]registeredTool), defaults: Source{Version: version, Timezone: timezone}}
}

func Register[Input any](r *Registry, name, description string, level Level, handler func(context.Context, Input, *Source) (any, error)) {
	schema, err := jsonschema.For[Input](nil)
	if err != nil || schema.Type != "object" {
		panic(fmt.Sprintf("MCP tool %s requires an object schema: %v", name, err))
	}
	schema.AdditionalProperties = &jsonschema.Schema{Not: &jsonschema.Schema{}}
	resolved, err := schema.Resolve(nil)
	if err != nil {
		panic(fmt.Sprintf("MCP tool %s: %v", name, err))
	}
	if _, exists := r.tools[name]; exists {
		panic("duplicate MCP tool: " + name)
	}
	r.tools[name] = registeredTool{
		Tool: Tool{Name: name, Description: description, InputSchema: schema, Level: level},
		call: func(ctx context.Context, raw json.RawMessage, source *Source) (any, error) {
			if len(raw) == 0 {
				raw = json.RawMessage("{}")
			}
			var value any
			if err := json.Unmarshal(raw, &value); err != nil {
				return nil, &ToolError{"validation", "arguments", "expected a JSON object"}
			}
			if err := resolved.Validate(value); err != nil {
				return nil, &ToolError{"validation", "arguments", err.Error()}
			}
			var input Input
			if err := json.Unmarshal(raw, &input); err != nil {
				return nil, &ToolError{"validation", "arguments", err.Error()}
			}
			return handler(ctx, input, source)
		},
	}
}

func (r *Registry) List(level Level) []Tool {
	tools := make([]Tool, 0, len(r.tools))
	for _, name := range slices.Sorted(maps.Keys(r.tools)) {
		if tool := r.tools[name].Tool; tool.Level <= level {
			tools = append(tools, tool)
		}
	}
	return tools
}

func (r *Registry) Call(ctx context.Context, level Level, name string, args json.RawMessage) Result {
	result := Result{Source: r.defaults}
	tool, ok := r.tools[name]
	if !ok || tool.Level > level {
		result.Error = &ToolError{"authorization", "name", "tool is unavailable"}
		return result
	}
	data, err := tool.call(ctx, args, &result.Source)
	if err != nil {
		if !errors.As(err, &result.Error) {
			result.Error = &ToolError{"execution", "", "operation failed"}
		}
		return result
	}
	result.Data = data
	return result
}

func (r *Registry) server(level Level, stdio bool) *protocol.Server {
	server := protocol.NewServer(&protocol.Implementation{Name: "banbot", Version: r.defaults.Version}, nil)
	for _, tool := range r.List(level) {
		server.AddTool(&protocol.Tool{Name: tool.Name, Description: tool.Description, InputSchema: tool.InputSchema},
			func(ctx context.Context, req *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
				result := r.Call(ctx, level, tool.Name, req.Params.Arguments)
				if stdio && result.Error == nil && result.Source.TaskID != nil {
					result.Notice = "In stdio mode, running tasks stop when the Banbot host process exits."
				}
				raw, err := json.Marshal(result)
				if err != nil {
					return nil, err
				}
				return &protocol.CallToolResult{
					Content:           []protocol.Content{&protocol.TextContent{Text: string(raw)}},
					StructuredContent: json.RawMessage(raw),
					IsError:           result.Error != nil,
				}, nil
			})
	}
	return server
}
