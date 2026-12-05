package mcp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

type echoArgs struct {
	Number int64 `json:"number"`
}

func testRegistry() *Registry {
	r := NewRegistry("test-version", "UTC")
	Register(r, "echo", "Echo an integer", Read, func(_ context.Context, args echoArgs, source *Source) (any, error) {
		source.TaskID = &args.Number
		return args.Number, nil
	})
	Register(r, "write", "Write something", Operate, func(_ context.Context, _ struct{}, _ *Source) (any, error) {
		return true, nil
	})
	return r
}

func TestSchemaValidationAndToolLevels(t *testing.T) {
	r := testRegistry()
	tools := r.List(Read)
	if len(tools) != 1 || tools[0].Name != "echo" || tools[0].InputSchema.Properties["number"].Type != "integer" ||
		len(tools[0].InputSchema.Required) != 1 || len(r.List(Operate)) != 2 {
		t.Fatalf("unexpected tools or schema: %+v", tools)
	}
	ctx := context.Background()
	for _, raw := range []string{`{}`, `{"number":"5"}`, `{"number":5,"extra":false}`, `null`, `{"number":5} {}`} {
		result := r.Call(ctx, Read, "echo", json.RawMessage(raw))
		if result.Error == nil || result.Error.Stage != "validation" {
			t.Fatalf("invalid arguments %s accepted: %+v", raw, result)
		}
	}
	result := r.Call(ctx, Read, "write", nil)
	if result.Error == nil || result.Error.Stage != "authorization" {
		t.Fatalf("read client can call a write tool: %+v", result)
	}
	result = r.Call(ctx, Read, "echo", json.RawMessage(`{"number":9007199254740993}`))
	if result.Error != nil || result.Data != int64(9007199254740993) {
		t.Fatalf("int64 lost precision: %+v", result)
	}
}

func TestStdioToolRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	toServerR, toServerW := io.Pipe()
	toClientR, toClientW := io.Pipe()
	finished := make(chan error, 1)
	go func() {
		defer toClientW.Close()
		finished <- testRegistry().RunStdio(ctx, toServerR, toClientW, Read)
	}()
	t.Cleanup(func() {
		_ = toServerW.Close()
		_ = toClientR.Close()
	})
	client := protocol.NewClient(&protocol.Implementation{Name: "test"}, nil)
	session, err := client.Connect(ctx, &protocol.IOTransport{Reader: toClientR, Writer: toServerW}, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertMCPRoundTrip(t, ctx, session, true)
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("stdio server did not stop after EOF")
	}
}

type basicTestTransport struct{}

func (basicTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.SetBasicAuth("banbot", "secret")
	return http.DefaultTransport.RoundTrip(req)
}

func TestStreamableHTTPToolRoundTrip(t *testing.T) {
	server := httptest.NewServer(testRegistry().HTTP(Read, "secret"))
	defer server.Close()
	endpoint := server.URL + HTTPPath
	response, err := server.Client().Get(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated response: %d", response.StatusCode)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	origin, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	origin.Header.Set("Origin", "http://other.example")
	httpClient := &http.Client{Transport: basicTestTransport{}}
	response, err = httpClient.Do(origin)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin response: %d", response.StatusCode)
	}
	client := protocol.NewClient(&protocol.Implementation{Name: "test"}, nil)
	session, err := client.Connect(ctx, &protocol.StreamableClientTransport{Endpoint: endpoint, HTTPClient: httpClient}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	assertMCPRoundTrip(t, ctx, session, false)
}

func assertMCPRoundTrip(t *testing.T, ctx context.Context, session *protocol.ClientSession, stdio bool) {
	t.Helper()
	tools, err := session.ListTools(ctx, nil)
	if err != nil || len(tools.Tools) != 1 || tools.Tools[0].Name != "echo" {
		t.Fatalf("list tools: %v, %v", tools, err)
	}
	result, err := session.CallTool(ctx, &protocol.CallToolParams{Name: "echo", Arguments: map[string]int{"number": 9}})
	if err != nil || result.IsError {
		t.Fatalf("call tool: %v, %v", result, err)
	}
	raw, err := json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var output struct {
		Source Source `json:"source"`
		Data   int    `json:"data"`
		Notice string `json:"notice"`
	}
	if err := json.Unmarshal(raw, &output); err != nil || output.Source.Version != "test-version" || output.Data != 9 {
		t.Fatalf("unexpected structured content: %s (%v)", raw, err)
	}
	if (output.Notice != "") != stdio {
		t.Fatalf("unexpected lifetime notice for stdio=%v: %q", stdio, output.Notice)
	}
}
