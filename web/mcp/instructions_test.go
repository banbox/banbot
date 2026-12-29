package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func connectClient(t *testing.T, r *Registry, level Level) *protocol.ClientSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	serverSide, clientSide := protocol.NewInMemoryTransports()
	if _, err := r.server(level, false).Connect(ctx, serverSide, nil); err != nil {
		t.Fatal(err)
	}
	session, err := protocol.NewClient(&protocol.Implementation{Name: "test", Version: "1"}, nil).Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func TestServerInstructionsAreAdvertised(t *testing.T) {
	seen := map[string]string{}
	for _, name := range []string{ServerResearch, ServerFleet, LiveServerName("main"), LiveServerName("")} {
		r := testRegistry()
		r.SetServerName(name)
		for _, registry := range []*Registry{r, r.ReadOnly()} {
			got := connectClient(t, registry, Read).InitializeResult()
			if got.Instructions == "" || got.ServerInfo.Name != name {
				t.Fatalf("%s: serverInfo %q, instructions %q", name, got.ServerInfo.Name, got.Instructions)
			}
			if n := utf8.RuneCountInString(got.Instructions); n > 1500 {
				t.Errorf("%s: instructions have %d characters", name, n)
			}
			if registry != r && !strings.Contains(got.Instructions, "restricted set of tools") {
				t.Errorf("%s: restricted registry does not say so", name)
			}
		}
		seen[r.serverInstructions()] = name
	}
	if len(seen) != 3 {
		t.Fatalf("want distinct research, live and fleet instructions, got %d", len(seen))
	}
	r := testRegistry()
	if got := connectClient(t, r, Read).InitializeResult().Instructions; got != "" {
		t.Fatalf("unnamed server has instructions %q", got)
	}
	r.SetInstructions("custom")
	if got := connectClient(t, r, Read).InitializeResult().Instructions; got != "custom" {
		t.Fatalf("instructions = %q", got)
	}
}

func TestRestrictedRegistryKeepsContent(t *testing.T) {
	r := testRegistry()
	RegisterPrompt(r, "review", "Review", "Call write.", Read)
	RegisterPrompt(r, "admin", "Admin", "Admin only.", Operate)
	prompts, err := connectClient(t, r.ReadOnly(), Read).ListPrompts(context.Background(), nil)
	if err != nil || len(prompts.Prompts) != 1 || prompts.Prompts[0].Name != "review" {
		t.Fatalf("prompts = %+v, %v", prompts, err)
	}
}

func TestToolAnnotations(t *testing.T) {
	r := testRegistry()
	noop := func(context.Context, json.RawMessage, *Source) (any, error) { return nil, nil }
	schema := r.tools["echo"].InputSchema
	r.RegisterTool(Tool{Name: "close_order", Level: Operate, InputSchema: schema}, noop)
	open := true
	r.Annotate("echo", nil, &open)
	r.Annotate("missing", &open, &open)
	listed, err := connectClient(t, r, Operate).ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]*protocol.ToolAnnotations{}
	for _, tool := range listed.Tools {
		got[tool.Name] = tool.Annotations
	}
	if a := got["echo"]; !a.ReadOnlyHint || a.DestructiveHint == nil || *a.DestructiveHint || a.OpenWorldHint == nil || !*a.OpenWorldHint {
		t.Errorf("read tool annotations %+v", a)
	}
	if a := got["write"]; a.DestructiveHint != nil || a.OpenWorldHint != nil {
		t.Errorf("undeclared annotations %+v", a)
	}
	if a := got["close_order"]; a.DestructiveHint == nil || !*a.DestructiveHint {
		t.Errorf("destructive annotations %+v", a)
	}
}

func TestDefaultNext(t *testing.T) {
	for _, code := range []string{CodeUnauthorized, CodeForbidden, CodeRateLimited, CodeConflict, CodeInProgress, CodeNotFound} {
		if got := normalizeError(&ToolError{Code: code}); got.Next == "" {
			t.Errorf("%s has no next", code)
		}
		if got := normalizeError(&ToolError{Code: code, Next: "mine"}); got.Next != "mine" {
			t.Errorf("%s: caller next replaced by %q", code, got.Next)
		}
	}
	for _, code := range []string{CodeInvalidArgument, CodeUnavailable, CodeInternal} {
		if got := normalizeError(&ToolError{Code: code}); got.Next != "" {
			t.Errorf("%s got next %q", code, got.Next)
		}
	}
	r := testRegistry()
	for name, level := range map[string]Level{"missing": Read, "write": Read} {
		if result := r.Call(context.Background(), level, name, nil); result.Error == nil || result.Error.Next == "" {
			t.Errorf("%s: %+v", name, result.Error)
		}
	}
}

// The wire form of an error only gains the optional next field.
func TestErrorWireShape(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{errors.New("boom"), `{"code":"internal","stage":"execution","field":"","reason":"operation failed","retryable":false,"retry_after_ms":0}`},
		{&ToolError{Stage: "validation", Field: "f", Reason: "r"},
			`{"code":"invalid_argument","stage":"validation","field":"f","reason":"r","retryable":false,"retry_after_ms":0}`},
		{&ToolError{Code: CodeConflict, Stage: "s", Reason: "r", Next: "n"},
			`{"code":"conflict","stage":"s","field":"","reason":"r","retryable":false,"retry_after_ms":0,"next":"n"}`},
	} {
		raw, err := json.Marshal(normalizeError(tc.err))
		if err != nil || string(raw) != tc.want {
			t.Errorf("got %s, want %s (%v)", raw, tc.want, err)
		}
	}
}
