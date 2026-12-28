package agent

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/log"
	"github.com/cloudwego/eino/schema"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// A failed chat says what kind of failure it was, and the log names the model without the key.
func TestChatFailuresAreClassifiedAndLoggedWithoutTheKey(t *testing.T) {
	const key = "sk-very-secret-key"
	for _, tc := range []struct {
		status int
		body   string
		code   string
	}{
		{http.StatusUnauthorized, `{"error":{"message":"Incorrect API key provided: ` + key + `"}}`, "authentication_failed"},
		{http.StatusNotFound, `{"error":{"message":"no such model ` + key + `"}}`, "model_not_found"},
		{http.StatusTooManyRequests, `{"error":{"message":"slow down"}}`, "rate_limited"},
		{http.StatusBadGateway, `bad gateway`, "provider_unavailable"},
		{http.StatusOK, `<html>not an API</html>`, "model_error"},
		{0, "", "provider_unavailable"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			base := provider.URL + "/v1"
			if tc.status == 0 {
				provider.Close()
			} else {
				defer provider.Close()
			}
			core, logs := observer.New(zap.WarnLevel)
			previous := log.L()
			log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Core: core, Level: zap.NewAtomicLevel()})
			defer log.ReplaceGlobals(previous, &log.ZapProperties{Core: previous.Core(), Level: zap.NewAtomicLevel()})
			s := NewServer(t.Context(), &config.Config{LLMModels: map[string]*config.LLMModelConfig{
				"m": {Name: "some-model", APIKey: key, BaseURL: base}}})
			entry, code := s.pick("")
			if code != "" {
				t.Fatal(code)
			}
			err := s.runGuarded(t.Context(), entry, Access{Registry: mcp.NewRegistry("test", "UTC"), Level: mcp.Read},
				turn{history: []*schema.Message{schema.UserMessage("hi")}, steps: 1, calls: 1}, func(event) error { return nil })
			got := finished(entry, false, context.Background().Err(), err)
			if got.Code != tc.code {
				t.Fatalf("code = %q, want %q (%v)", got.Code, tc.code, err)
			}
			entries := logs.FilterMessage("assistant request failed").All()
			if len(entries) != 1 {
				t.Fatalf("log entries = %d", len(entries))
			}
			for name, value := range entries[0].ContextMap() {
				if strings.Contains(name+" "+strings.TrimSpace(fmt.Sprint(value)), key) {
					t.Fatalf("the log holds the key: %s=%v", name, value)
				}
			}
		})
	}
}

// A model whose key is missing, as with an unset ${VAR}, is not ready and says why.
func TestModelWithoutKeyIsNotReady(t *testing.T) {
	for name, tc := range map[string]struct {
		entry config.LLMModelConfig
		ready bool
	}{
		"unset variable":    {config.LLMModelConfig{Name: "m"}, false},
		"public endpoint":   {config.LLMModelConfig{Name: "m", BaseURL: "https://api.example.com/v1"}, false},
		"local endpoint":    {config.LLMModelConfig{Name: "m", BaseURL: "http://127.0.0.1:11434/v1"}, true},
		"container service": {config.LLMModelConfig{Name: "m", BaseURL: "http://ollama:11434/v1"}, true},
		"with a key":        {config.LLMModelConfig{Name: "m", APIKey: "k"}, true},
	} {
		s := NewServer(t.Context(), &config.Config{LLMModels: map[string]*config.LLMModelConfig{"m": &tc.entry}})
		_, code := s.pick("")
		if (code == "") != tc.ready || !tc.ready && (code != "model_key_missing" || s.probe() != code) {
			t.Errorf("%s: code = %q", name, code)
		}
	}
}

func TestLogRedaction(t *testing.T) {
	got := redact(`Post "https://user:pw@host/v1?api_key=abc&x=1": secret-1 refused`, "secret-1")
	for _, leak := range []string{"pw", "abc", "secret-1"} {
		if strings.Contains(got, leak) {
			t.Fatalf("%q left in %s", leak, got)
		}
	}
}
