// Package mcp provides transport-independent tool registration and authorization.
package mcp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

type Level int

const (
	Read Level = iota
	Operate
	Trade
)

// Research registries use the same ordering with research-specific roles.
const (
	Run  = Operate
	Edit = Trade
)

// Exposure is a bit set of the entry points that may reach a tool.
type Exposure uint8

const (
	// ExposeLocal reaches the tool from the local stdio and dev transports.
	ExposeLocal Exposure = 1 << iota
	// ExposeRemote reaches it from the authenticated HTTP transport.
	ExposeRemote
	// ExposeGateway lets the fleet gateway forward the tool as an account read.
	ExposeGateway
	// ExposeGatewayWrite lets the fleet gateway forward the tool as an approval request.
	ExposeGatewayWrite
	// ExposeGatewayApprovalRead marks a gateway write tool that only reads the caller's own approval
	// requests; any write grant allows it.
	ExposeGatewayApprovalRead
	// ExposeGatewayOperate marks a gateway write tool that operate-level tokens may also forward;
	// trade-level tokens may forward every gateway write tool.
	ExposeGatewayOperate

	// ExposeDefault applies when an operation names no exposure.
	ExposeDefault = ExposeLocal | ExposeRemote
)

type Tool struct {
	Name, Description string
	InputSchema       *jsonschema.Schema
	Level             Level
	Exposure          Exposure
	Idempotent        bool
	// Destructive and OpenWorld are the MCP annotations of the same names; nil leaves them undeclared,
	// which clients read as the protocol defaults. Read tools are always advertised as not destructive
	// unless declared otherwise.
	Destructive, OpenWorld *bool
}

// destructiveTools names the write tools that delete data, close positions, stop or pause something,
// or start and stop deployments. They are declared destructive when registered.
var destructiveTools = map[string]bool{
	"cancel_task": true, "close_all_orders": true, "close_order": true, "delete_bt_reports": true,
	"disable_script": true, "manage_strategy_file": true, "research_prune": true, "run_data_maintenance": true,
	"set_job_enabled": true, "set_trading_switch": true, "start_deploy": true, "stop_deploy": true,
	"trip_kill_switch": true,
}

func (t *Tool) declareDestructive() {
	if t.Destructive == nil && t.Level > Read && destructiveTools[t.Name] {
		t.Destructive = new(true)
	}
}

func (t Tool) destructiveHint() *bool {
	if t.Destructive == nil && t.Level == Read {
		return new(false)
	}
	return t.Destructive
}

type Source struct {
	Version    string `json:"version"`
	Timezone   string `json:"timezone"`
	TaskID     *int64 `json:"task_id"`
	StartMS    *int64 `json:"start_ms"`
	EndMS      *int64 `json:"end_ms"`
	NextCursor any    `json:"next_cursor"`
}

type Result struct {
	RequestID string     `json:"request_id"`
	Source    Source     `json:"source"`
	Data      any        `json:"data,omitempty"`
	Error     *ToolError `json:"error,omitempty"`
	Notice    string     `json:"notice,omitempty"`
}

type registeredTool struct {
	Tool
	call func(context.Context, json.RawMessage, *Source) (any, error)
}

// Assemble a registry before sharing it with transports or in-process callers.
type Registry struct {
	tools      map[string]registeredTool
	defaults   Source
	content    []func(*protocol.Server, Level)
	serverName string
	// instructions overrides the default of the server name; restricted marks a WithAllowedTools copy.
	instructions string
	restricted   bool
	// keyLabel names the API key of a request.
	keyLabel func(secret string) (string, bool)
	// observe sees every finished call; nil by default.
	observe CallObserver
}

// Protocol server names match the client configuration entry names.
const (
	ServerDefault  = "banbot"
	ServerResearch = "banbot-research"
	ServerFleet    = "banbot-fleet"
)

const liveServerPrefix = "banbot-live"

// LiveServerName returns the protocol name of a single-robot live server.
func LiveServerName(name string) string {
	var b strings.Builder
	for _, c := range name {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' {
			b.WriteRune(c)
		}
	}
	if b.Len() == 0 || b.Len() > 64 {
		return liveServerPrefix
	}
	return liveServerPrefix + "-" + b.String()
}

// SetServerName sets the serverInfo name advertised by transports built afterwards.
// An empty name restores the default.
func (r *Registry) SetServerName(name string) { r.serverName = name }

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
	tool := Tool{Name: name, Description: description, InputSchema: schema, Level: level, Exposure: ExposeDefault}
	tool.declareDestructive()
	r.tools[name] = registeredTool{
		Tool: tool,
		call: func(ctx context.Context, raw json.RawMessage, source *Source) (any, error) {
			if len(raw) == 0 {
				raw = json.RawMessage("{}")
			}
			var value any
			if err := json.Unmarshal(raw, &value); err != nil {
				return nil, &ToolError{Stage: "validation", Field: "arguments", Reason: "expected a JSON object"}
			}
			if err := resolved.Validate(value); err != nil {
				return nil, &ToolError{Stage: "validation", Field: "arguments", Reason: err.Error()}
			}
			var input Input
			if err := json.Unmarshal(raw, &input); err != nil {
				return nil, &ToolError{Stage: "validation", Field: "arguments", Reason: err.Error()}
			}
			return handler(ctx, input, source)
		},
	}
}

// RegisterExposed is Register with an explicit exposure.
func RegisterExposed[Input any](r *Registry, name, description string, level Level, exposure Exposure, handler func(context.Context, Input, *Source) (any, error)) {
	Register(r, name, description, level, handler)
	r.Expose(exposure, name)
}

// RegisterTool adds a tool whose arguments are decoded and validated by call
// itself (see web/op). The tool keeps its schema, level and exposure metadata.
func (r *Registry) RegisterTool(tool Tool, call func(context.Context, json.RawMessage, *Source) (any, error)) {
	if _, exists := r.tools[tool.Name]; exists {
		panic("duplicate MCP tool: " + tool.Name)
	}
	if tool.Exposure == 0 {
		tool.Exposure = ExposeDefault
	}
	tool.declareDestructive()
	r.tools[tool.Name] = registeredTool{Tool: tool, call: call}
}

// Annotate declares the destructive and open-world annotations of a registered tool; a nil value
// keeps the current one, and an unregistered name is ignored. It affects transports built afterwards.
func (r *Registry) Annotate(name string, destructive, openWorld *bool) {
	tool, ok := r.tools[name]
	if !ok {
		return
	}
	if destructive != nil {
		tool.Destructive = destructive
	}
	if openWorld != nil {
		tool.OpenWorld = openWorld
	}
	r.tools[name] = tool
}

// Lookup returns the metadata of a registered tool.
func (r *Registry) Lookup(name string) (Tool, bool) {
	tool, ok := r.tools[name]
	return tool.Tool, ok
}

// Exposed lists the names of the tools reachable through exposure, sorted.
func (r *Registry) Exposed(exposure Exposure) []string {
	var names []string
	for _, name := range slices.Sorted(maps.Keys(r.tools)) {
		if r.tools[name].Exposure&exposure != 0 {
			names = append(names, name)
		}
	}
	return names
}

// IsExposed reports whether the named tool is reachable through exposure.
func (r *Registry) IsExposed(name string, exposure Exposure) bool {
	tool, ok := r.tools[name]
	return ok && tool.Exposure&exposure != 0
}

// Expose adds exposure to already registered tools and returns the names that are not registered
// (a tool a server leaves out by configuration), so the caller decides whether that is an error.
func (r *Registry) Expose(exposure Exposure, names ...string) (missing []string) {
	for _, name := range names {
		tool, ok := r.tools[name]
		if !ok {
			missing = append(missing, name)
			continue
		}
		tool.Exposure |= exposure
		r.tools[name] = tool
	}
	return missing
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
	if r.observe == nil {
		return r.dispatch(ctx, level, name, args)
	}
	start, done := time.Now(), false
	var result Result
	// deferred so a panicking handler is still observed; the panic itself passes on
	defer func() { r.notify(ctx, name, args, result.Error, done, start) }()
	result = r.dispatch(ctx, level, name, args)
	done = true
	return result
}

func (r *Registry) dispatch(ctx context.Context, level Level, name string, args json.RawMessage) Result {
	result := Result{RequestID: rand.Text(), Source: r.defaults}
	tool, ok := r.tools[name]
	if !ok {
		result.Error = normalizeError(&ToolError{Code: CodeNotFound, Stage: "lookup", Field: "name", Reason: "tool was not found"})
		return result
	}
	if tool.Level > level {
		result.Error = normalizeError(&ToolError{Code: CodeForbidden, Stage: "authorization", Field: "name", Reason: "tool is unavailable at this permission level"})
		return result
	}
	data, err := tool.call(ctx, args, &result.Source)
	if err != nil {
		result.Error = normalizeError(err)
		return result
	}
	result.Data = data
	return result
}

func (r *Registry) server(level Level, stdio bool) *protocol.Server {
	name := r.serverName
	if name == "" {
		name = ServerDefault
	}
	server := protocol.NewServer(&protocol.Implementation{Name: name, Version: r.defaults.Version},
		&protocol.ServerOptions{Instructions: r.serverInstructions()})
	// The SDK only routes advertised tools. Handle direct calls to hidden and
	// unknown tools here so wire clients also get the stable error envelope.
	server.AddReceivingMiddleware(func(next protocol.MethodHandler) protocol.MethodHandler {
		return func(ctx context.Context, method string, req protocol.Request) (protocol.Result, error) {
			if call, ok := req.(*protocol.CallToolRequest); ok && call.Params != nil {
				tool, found := r.tools[call.Params.Name]
				if !found || tool.Level > level {
					if r.observe != nil {
						ctx = WithCaller(ctx, r.callerOf(call))
					}
					return toolResponse(r.Call(ctx, level, call.Params.Name, nil)), nil
				}
			}
			return next(ctx, method, req)
		}
	})
	for _, tool := range r.List(level) {
		// ReadOnlyHint lets clients (and `bot mcp doctor`) tell read-level tools
		// from tools that can change things without guessing from names.
		server.AddTool(&protocol.Tool{Name: tool.Name, Description: tool.Description, InputSchema: tool.InputSchema,
			Annotations: &protocol.ToolAnnotations{ReadOnlyHint: tool.Level == Read, IdempotentHint: tool.Idempotent,
				DestructiveHint: tool.destructiveHint(), OpenWorldHint: tool.OpenWorld}},
			func(ctx context.Context, req *protocol.CallToolRequest) (*protocol.CallToolResult, error) {
				result := r.Call(WithCaller(withProgress(ctx, req), r.callerOf(req)), level, tool.Name, req.Params.Arguments)
				if stdio && result.Error == nil && result.Source.TaskID != nil {
					result.Notice = "In stdio mode, running tasks stop when the Banbot host process exits."
				}
				return toolResponse(result), nil
			})
	}
	for _, add := range r.content {
		add(server, level)
	}
	return server
}

func toolResponse(result Result) *protocol.CallToolResult {
	raw, err := json.Marshal(result)
	if err != nil {
		result.Data, result.Source.NextCursor, result.Notice = nil, nil, ""
		result.Error = normalizeError(err)
		raw, _ = json.Marshal(result)
	}
	return &protocol.CallToolResult{
		Content:           []protocol.Content{&protocol.TextContent{Text: string(raw)}},
		StructuredContent: json.RawMessage(raw),
		IsError:           result.Error != nil,
	}
}
