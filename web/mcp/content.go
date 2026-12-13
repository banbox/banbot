package mcp

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io/fs"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

type ResourceReader func(context.Context, string) (string, error)

func RegisterResource(r *Registry, uri, name, mimeType string, level Level, read ResourceReader) {
	r.content = append(r.content, func(s *protocol.Server, allowed Level) {
		if level <= allowed {
			s.AddResource(&protocol.Resource{URI: uri, Name: name, MIMEType: mimeType}, resourceHandler(read))
		}
	})
}

func RegisterResourceTemplate(r *Registry, template, name, mimeType string, level Level, read ResourceReader) {
	r.content = append(r.content, func(s *protocol.Server, allowed Level) {
		if level <= allowed {
			s.AddResourceTemplate(&protocol.ResourceTemplate{URITemplate: template, Name: name, MIMEType: mimeType}, resourceHandler(read))
		}
	})
}

func resourceHandler(read ResourceReader) protocol.ResourceHandler {
	return func(ctx context.Context, req *protocol.ReadResourceRequest) (*protocol.ReadResourceResult, error) {
		uri := req.Params.URI
		content, err := read(ctx, uri)
		if err != nil {
			failure := normalizeError(err)
			data, _ := json.Marshal(Result{RequestID: rand.Text(), Error: failure})
			code := int64(jsonrpc.CodeInternalError)
			switch failure.Code {
			case CodeNotFound:
				code = protocol.CodeResourceNotFound
			case CodeInvalidArgument:
				code = jsonrpc.CodeInvalidParams
			case CodeForbidden, CodeInProgress, CodeRateLimited, CodeConflict, CodeUnavailable:
				code = -32000
			}
			return nil, &jsonrpc.Error{Code: code, Message: failure.Reason, Data: data}
		}
		return &protocol.ReadResourceResult{Contents: []*protocol.ResourceContents{{URI: uri, Text: content}}}, nil
	}
}

// RegisterPromptFile registers the prompt whose instructions are the embedded file prompts/<name>.md of fsys.
// A missing file panics at registration, so a typo fails at startup and in tests.
func RegisterPromptFile(r *Registry, fsys fs.FS, name, description string, level Level) {
	raw, err := fs.ReadFile(fsys, "prompts/"+name+".md")
	if err != nil {
		panic("MCP prompt " + name + ": " + err.Error())
	}
	RegisterPrompt(r, name, description, strings.TrimSpace(string(raw)), level)
}

func RegisterPrompt(r *Registry, name, description, instructions string, level Level) {
	r.content = append(r.content, func(s *protocol.Server, allowed Level) {
		if level <= allowed {
			s.AddPrompt(&protocol.Prompt{Name: name, Description: description},
				func(_ context.Context, _ *protocol.GetPromptRequest) (*protocol.GetPromptResult, error) {
					return &protocol.GetPromptResult{Description: description, Messages: []*protocol.PromptMessage{
						{Role: protocol.Role("user"), Content: &protocol.TextContent{Text: instructions}},
					}}, nil
				})
		}
	})
}
