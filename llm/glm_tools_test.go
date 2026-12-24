package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cloudwego/eino/schema"
)

func TestGLMStreamToolMessages(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil || !json.Valid(raw) ||
			!strings.Contains(string(raw), `"tool_call_id":"prior"`) ||
			!strings.Contains(string(raw), `"tool_calls":[{`) ||
			!strings.Contains(string(raw), `"tool_stream":true`) {
			t.Errorf("invalid GLM request: %s, %v", raw, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, chunk := range []string{
			`{"choices":[{"delta":{"reasoning_content":"hidden"}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"next","type":"function","function":{"name":"probe","arguments":"{\"id\":"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}`,
			"[DONE]",
		} {
			fmt.Fprintf(w, "data: %s\n\n", chunk)
		}
	}))
	defer server.Close()
	model, err := NewGLMChatModel("local-test", server.URL, "test").WithTools([]*schema.ToolInfo{{Name: "probe"}})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := model.Stream(context.Background(), []*schema.Message{
		schema.UserMessage("probe"),
		{Role: schema.Assistant, ToolCalls: []schema.ToolCall{
			{ID: "prior", Type: "function", Function: schema.FunctionCall{Name: "probe", Arguments: "{}"}},
		}},
		schema.ToolMessage("prior result", "prior"),
	}, WithToolStream(true))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var chunks []*schema.Message
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		chunks = append(chunks, chunk)
	}
	msg, err := schema.ConcatMessages(chunks)
	if err != nil || msg.Content != "" || len(msg.ToolCalls) != 1 || msg.ToolCalls[0].ID != "next" ||
		msg.ToolCalls[0].Function.Arguments != `{"id":1}` {
		t.Fatalf("unexpected GLM response: %+v, %v", msg, err)
	}
}

func TestGLMGenerateToolFields(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil || !strings.Contains(string(raw), `"tool_call_id":"prior"`) ||
			!strings.Contains(string(raw), `"tool_calls":[{`) {
			t.Errorf("tool history dropped: %s, %v", raw, err)
		}
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":null,"tool_calls":[{"id":"next","type":"function","function":{"name":"probe","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`)
	}))
	defer server.Close()
	msg, err := NewGLMChatModel("local-test", server.URL, "test").Generate(context.Background(), []*schema.Message{
		schema.UserMessage("probe"),
		{Role: schema.Assistant, ToolCalls: []schema.ToolCall{
			{ID: "prior", Type: "function", Function: schema.FunctionCall{Name: "probe", Arguments: "{}"}},
		}},
		schema.ToolMessage("prior result", "prior"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(msg.ToolCalls) != 1 || msg.ToolCalls[0].ID != "next" || msg.ToolCalls[0].Function.Name != "probe" {
		t.Fatalf("tool calls dropped: %+v", msg)
	}
}
