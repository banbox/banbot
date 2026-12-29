// Package op is the single definition of a Web operation. One Operation value
// (metadata, typed input, typed output, handler) is projected onto every entry
// point: Fiber routes, MCP tools, the OpenAPI 3.1 document and the generated
// TypeScript types. Validation, permission levels, paging bounds and error
// classification are enforced once, by the adapters, so no entry can drift.
package op

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/banbox/banbot/web/mcp"
	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v2"
	"github.com/google/jsonschema-go/jsonschema"
)

type (
	// Level is the permission an operation needs: Read, Operate and Trade (the
	// research servers use Read, Run and Edit with the same ordering).
	Level = mcp.Level
	// Exposure says which entry points may reach an operation.
	Exposure = mcp.Exposure
	// APIError is the one error shape of every entry point.
	APIError = mcp.ToolError
)

const (
	Read    = mcp.Read
	Operate = mcp.Operate
	Trade   = mcp.Trade
	Run     = mcp.Run
	Edit    = mcp.Edit

	ExposeLocal   = mcp.ExposeLocal
	ExposeRemote  = mcp.ExposeRemote
	ExposeGateway = mcp.ExposeGateway
	// ExposeGatewayWrite lets the fleet gateway forward the operation as an approval request.
	ExposeGatewayWrite = mcp.ExposeGatewayWrite
)

// Paging bounds the limit field of a list operation. The input needs a
// `json:"limit"` or `query:"limit"` int field; the adapters reject values above
// Max and substitute Default for zero.
type Paging struct{ Max, Default int }

// DefaultMaxBytes caps a tool result; larger results must be narrowed by the caller.
const DefaultMaxBytes = 512 << 10

// Meta is the declarative part of an operation.
type Meta struct {
	// Name is the MCP tool name and OpenAPI operationId.
	Name    string
	Summary string
	// Method and Path bind the REST route relative to its mount prefix. An empty
	// Path makes the operation MCP only. An empty Method means GET.
	Method, Path string
	Level        Level
	Idempotent   bool
	// Exposure defaults to local and remote MCP.
	Exposure Exposure
	Paging   *Paging
	// MaxBytes caps the MCP result; zero means DefaultMaxBytes.
	MaxBytes int
	// MaxBody caps the REST request body, checked after the permission of the caller; zero leaves the limit of the server.
	MaxBody int
	// NoMCP keeps a REST route out of the MCP tool list (UI-only routes).
	NoMCP bool
	// NoStore marks replies carrying secrets: REST answers with Cache-Control: no-store.
	NoStore bool
}

// Operation defines one operation over deps D, input In and output Out.
type Operation[D, In, Out any] struct {
	Meta   Meta
	Handle func(ctx context.Context, deps D, in In) (Out, error)
}

// Op is a bound operation as the adapters see it.
type Op interface {
	Meta() Meta
	// InSchema is the input JSON Schema keyed by JSON names (MCP, request bodies).
	InSchema() *jsonschema.Schema
	// OutSchema is the output JSON Schema.
	OutSchema() *jsonschema.Schema
	// Params are the REST input fields: query names for GET, JSON names otherwise.
	Params() []Param
	// Call decodes the input with decode, validates it and runs the handler.
	Call(ctx context.Context, decode func(in any) error) (any, error)
}

// Param is one REST input field.
type Param struct {
	Name     string
	Required bool
	Schema   *jsonschema.Schema
}

type bound[D, In, Out any] struct {
	meta     Meta
	deps     D
	handle   func(context.Context, D, In) (Out, error)
	inSchema *jsonschema.Schema
	outSchem *jsonschema.Schema
	fields   []field
	check    *validator.Validate
	limit    []int
}

// Bind attaches deps and builds the schemas. It panics on a malformed
// definition, so mistakes fail at startup and in tests, never per request.
func (o Operation[D, In, Out]) Bind(deps D) Op {
	m := o.Meta
	if m.Name == "" || o.Handle == nil {
		panic("operation needs a name and a handler")
	}
	if m.Path != "" && !strings.HasPrefix(m.Path, "/") {
		panic("operation " + m.Name + ": path must start with /")
	}
	if m.Method == "" {
		m.Method = "GET"
	}
	m.Method = strings.ToUpper(m.Method)
	if m.Exposure == 0 {
		m.Exposure = mcp.ExposeDefault
	}
	b := &bound[D, In, Out]{meta: m, deps: deps, handle: o.Handle, check: newValidator()}
	b.inSchema, b.fields = inputSchema[In](m.Paging)
	b.outSchem = outputSchema[Out]()
	if m.Paging != nil {
		for _, f := range b.fields {
			if f.JSON == "limit" && isInt(f.Type) {
				b.limit = f.Index
			}
		}
		if b.limit == nil {
			panic(fmt.Sprintf("operation %s: paging needs an int limit field", m.Name))
		}
	}
	return b
}

func isInt(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return true
	}
	return false
}

func (b *bound[D, In, Out]) Meta() Meta                    { return b.meta }
func (b *bound[D, In, Out]) InSchema() *jsonschema.Schema  { return b.inSchema }
func (b *bound[D, In, Out]) OutSchema() *jsonschema.Schema { return b.outSchem }

func (b *bound[D, In, Out]) Params() []Param {
	params := make([]Param, 0, len(b.fields))
	query := b.meta.Method == "GET" || b.meta.Method == "DELETE"
	for _, f := range b.fields {
		prop := b.inSchema.Properties[f.JSON]
		if prop == nil {
			continue
		}
		name := f.JSON
		if query && f.Query != "" {
			name = f.Query
		}
		required := false
		for _, r := range b.inSchema.Required {
			required = required || r == f.JSON
		}
		params = append(params, Param{Name: name, Required: required, Schema: prop})
	}
	return params
}

func (b *bound[D, In, Out]) Call(ctx context.Context, decode func(any) error) (any, error) {
	var in In
	if err := decode(&in); err != nil {
		return nil, err
	}
	if err := b.check.Struct(&in); err != nil {
		return nil, validationError(err)
	}
	if b.limit != nil {
		limit := reflect.ValueOf(&in).Elem().FieldByIndex(b.limit)
		switch p := b.meta.Paging; {
		case limit.Int() < 0 || limit.Int() > int64(p.Max):
			return nil, &APIError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "limit",
				Reason: fmt.Sprintf("limit must be between 1 and %d", p.Max)}
		case limit.Int() == 0 && p.Default > 0:
			limit.SetInt(int64(p.Default))
		}
	}
	if v, ok := any(&in).(Validator); ok {
		if err := v.Validate(); err != nil {
			return nil, err
		}
	}
	out, err := b.handle(ctx, b.deps, in)
	if err != nil {
		var fe *fiber.Error
		var failure *APIError
		if errors.As(err, &fe) && !errors.As(err, &failure) {
			// transport errors from shared services classify the same way on every entry
			return nil, &APIError{Code: mcp.CodeOfStatus(fe.Code), Stage: "request", Reason: fe.Message, Status: fe.Code}
		}
		return nil, err
	}
	return out, nil
}

// Invalid builds a validation APIError for a failing input field.
func Invalid(field, reason string) *APIError {
	return &APIError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: field, Reason: reason}
}

type accountOp struct{ Op }

func (a accountOp) Call(ctx context.Context, decode func(any) error) (any, error) {
	if _, err := RequireAccount(ctx); err != nil {
		return nil, err
	}
	return a.Op.Call(ctx, decode)
}

// WithAccount wraps ops so they fail unless the principal names an account.
// Live servers use it for every operation that reads or changes account state.
func WithAccount(ops ...Op) []Op {
	out := make([]Op, len(ops))
	for i, o := range ops {
		out[i] = accountOp{o}
	}
	return out
}
