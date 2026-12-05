package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm"
	"github.com/cloudwego/eino/components/model"
	"github.com/gofiber/fiber/v2"
)

func TestAgentModelProbeUsesSelectedModelAndRedactsResults(t *testing.T) {
	for _, apiType := range []string{"openai", "glm-plan"} {
		t.Run(apiType, func(t *testing.T) {
			var calls, status atomic.Int32
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				wantPrompt := modelProbePrompt
				if apiType == "glm-plan" {
					wantPrompt += " /nothink"
				}
				var messages []struct{ Role, Content string }
				if err := json.Unmarshal(body["messages"], &messages); err != nil || len(messages) != 1 ||
					messages[0].Role != "user" || messages[0].Content != wantPrompt {
					t.Errorf("unexpected probe input: %s", body["messages"])
				}
				if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer private-key" ||
					string(body["model"]) != `"selected-model"` || len(body["tools"]) != 0 ||
					len(body["tool_choice"]) != 0 || len(body["metadata"]) != 0 || string(body["stream"]) == "true" {
					t.Errorf("unexpected provider request at %s: %v", r.URL.Path, body)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(int(status.Load()))
				if status.Load() != 200 {
					fmt.Fprint(w, `{"error":{"message":"private-key private-upstream-url private-account"}}`)
					return
				}
				fmt.Fprint(w, `{"choices":[{"index":0,"message":{"role":"assistant","content":"private-model-output"},"finish_reason":"stop"}]}`)
			}))
			defer provider.Close()
			s := NewServer(t.Context(), &config.Config{LLMModels: map[string]*llm.LLMModelConfig{
				"z": {Name: "other-model", BaseURL: provider.URL + "/unexpected"},
				"a": {
					APIType: apiType, Name: "selected-model", APIKey: "private-key", BaseURL: provider.URL + "/v1",
					AgentShareTradingData: true,
					Payload: map[string]any{
						"messages": []any{"private-context"}, "tools": []any{"private-tool"},
						"tool_choice": "required", "metadata": map[string]string{"account": "private-account"},
					},
				},
			}})
			app := fiber.New()
			app.Get("/settings", func(c *fiber.Ctx) error {
				return s.Settings(c, Access{}, MCPSettings{Auth: "none"})
			})
			app.Post("/model_test", s.ModelTest)
			resp, err := app.Test(httptest.NewRequest("GET", "/settings", nil))
			if err != nil {
				t.Fatal(err)
			}
			var settings struct {
				Model bool `json:"model_configured"`
				Share bool `json:"share_trading_data"`
			}
			err = json.NewDecoder(resp.Body).Decode(&settings)
			_ = resp.Body.Close()
			if err != nil || !settings.Model || !settings.Share || calls.Load() != 0 {
				t.Fatalf("settings unexpectedly contacted provider or hid its configuration: %+v, %v", settings, err)
			}
			for _, check := range []struct {
				status int32
				reason string
			}{
				{200, ""}, {401, "authentication_failed"}, {403, "authentication_failed"},
				{429, "rate_limited"}, {503, "provider_unavailable"}, {504, "timeout"}, {400, "model_error"},
			} {
				status.Store(check.status)
				code, body := post(t, app, "/model_test", "", "private-account")
				want := fmt.Sprintf(`{"ok":%t,"reason":%q}`, check.reason == "", check.reason)
				if code != 200 || strings.TrimSpace(body) != want {
					t.Fatalf("provider status %d: got %d %s, want %s", check.status, code, body, want)
				}
			}
		})
	}
}

func TestAgentModelProbeBoundsSharedSlots(t *testing.T) {
	s := NewServer(t.Context(), &config.Config{})
	s.timeout = 20 * time.Millisecond
	s.slots = make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	s.probeFactory = func() (model.ToolCallingChatModel, error) {
		<-release
		return nil, context.Canceled
	}
	if reason := s.probe(); reason != "timeout" {
		t.Fatalf("blocking factory: %q", reason)
	}
	if reason := s.probe(); reason != "busy" {
		t.Fatalf("in-flight probe should retain its slot: %q", reason)
	}
}
