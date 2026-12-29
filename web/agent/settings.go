package agent

import (
	"context"
	"errors"

	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino-ext/components/model/openai"
	"github.com/cloudwego/eino/schema"
	"github.com/gofiber/fiber/v2"
	openaisdk "github.com/meguminnnnnnnnn/go-openai"
)

type MCPSettings struct {
	Enabled bool   `json:"enabled"`
	URL     string `json:"url"`
	Auth    string `json:"auth"`
}

type mcpSnippets struct {
	Stdio map[string]string `json:"stdio,omitempty"`
	HTTP  map[string]string `json:"http,omitempty"`
}

type toolSetting struct {
	Name  string `json:"name"`
	Level string `json:"level"`
}

func (s *Server) Settings(c *fiber.Ctx, access Access, endpoint MCPSettings) error {
	if hasSettingsInput(c) {
		return invalidSettingsInput(c)
	}
	snippets, err := settingsMCPSnippets(access.Live, endpoint)
	if err != nil {
		return fiber.ErrInternalServerError
	}
	level := ""
	tools := make([]toolSetting, 0)
	if access.Registry != nil {
		level = settingsLevel(access.Level)
		for _, tool := range access.Registry.List(access.Level) {
			tools = append(tools, toolSetting{Name: tool.Name, Level: settingsLevel(tool.Level)})
		}
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(fiber.Map{
		"model_configured":      s.factory != nil,
		"share_trading_data":    s.shareTradingData,
		"share_strategy_source": s.shareStrategySource,
		"default_model":         s.defaultName,
		"models":                s.modelList(),
		"account":               access.Account,
		"level":                 level,
		"tools":                 tools,
		"mcp":                   endpoint,
		"mcp_snippets":          snippets,
	})
}

// mcpClients are the clients web/mcp renders configuration for.
var mcpClients = []string{"claude-code", "claude-desktop", "codex", "cursor", "vscode", "gemini-cli", "windsurf", "generic"}

func settingsMCPSnippets(live bool, endpoint MCPSettings) (mcpSnippets, error) {
	var result mcpSnippets
	if !live {
		result.Stdio = make(map[string]string)
	}
	if endpoint.Enabled {
		result.HTTP = make(map[string]string)
	}
	stdio := mcp.NewStdioConfig("/path/to/banbot", "/path/to/project", "/path/to/data", false, nil)
	for _, client := range mcpClients {
		if result.Stdio != nil {
			snippet, err := stdio.Snippet(client)
			if err != nil {
				return result, err
			}
			result.Stdio[client] = string(snippet)
		}
		// Claude Desktop reaches HTTP servers only with a literal token, which the page never holds.
		if result.HTTP != nil && client != "claude-desktop" {
			snippet, err := mcp.HTTPConfigSnippet(client, endpoint.URL, endpoint.Auth)
			if err != nil {
				return result, err
			}
			result.HTTP[client] = string(snippet)
		}
	}
	return result, nil
}

func settingsLevel(level mcp.Level) string {
	switch level {
	case mcp.Operate:
		return "operate"
	case mcp.Trade:
		return "trade"
	default:
		return "read"
	}
}

func hasSettingsInput(c *fiber.Ctx) bool {
	return len(c.Request().URI().QueryString()) != 0 || len(c.BodyRaw()) != 0
}

func invalidSettingsInput(c *fiber.Ctx) error {
	return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "unexpected_input"})
}

func (s *Server) ModelTest(c *fiber.Ctx) error {
	if hasSettingsInput(c) {
		return invalidSettingsInput(c)
	}
	reason := s.probe()
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(fiber.Map{"ok": reason == "", "reason": reason})
}

const modelProbePrompt = "Reply with OK."

func (s *Server) probe() string {
	if s.probeFactory == nil {
		return s.unconfigured()
	}
	select {
	case s.slots <- struct{}{}:
	default:
		return "busy"
	}
	ctx, cancel := context.WithTimeout(s.parent, min(s.timeout, 10*time.Second))
	defer cancel()
	result := make(chan string, 1)
	goroutine.Detached("agent.Server.probe", func() {
		defer func() { <-s.slots }()
		defer func() {
			if recover() != nil {
				result <- "model_error"
			}
		}()
		chat, err := s.probeFactory()
		if err == nil && ctx.Err() == nil {
			_, err = chat.Generate(ctx, []*schema.Message{schema.UserMessage(modelProbePrompt)})
		}
		result <- probeReason(err)
	})
	select {
	case reason := <-result:
		if ctx.Err() == nil {
			return reason
		}
	case <-ctx.Done():
	}
	return probeReason(ctx.Err())
}

func probeReason(err error) string {
	if err == nil {
		return ""
	}
	var networkErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &networkErr) && networkErr.Timeout()) {
		return "timeout"
	}
	switch status := probeHTTPStatus(err); {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return "authentication_failed"
	case status == http.StatusNotFound:
		return "model_not_found"
	case status == http.StatusTooManyRequests:
		return "rate_limited"
	case status == http.StatusRequestTimeout || status == http.StatusGatewayTimeout:
		return "timeout"
	case status >= 500 || networkErr != nil || errors.Is(err, context.Canceled):
		return "provider_unavailable"
	default:
		return "model_error"
	}
}

func probeHTTPStatus(err error) int {
	var apiErr *openai.APIError
	var requestErr *openaisdk.RequestError
	switch {
	case errors.As(err, &apiErr) && apiErr.HTTPStatusCode != 0:
		return apiErr.HTTPStatusCode
	case errors.As(err, &requestErr):
		return requestErr.HTTPStatusCode
	}
	// The GLM adapter returns fixed errors for missing credentials and HTTP failures.
	switch err.Error() {
	case "missing Z.AI API key", "unauthorized: check Z.AI API key":
		return http.StatusUnauthorized
	}
	value, _ := strings.CutPrefix(err.Error(), "glm api error: status ")
	if len(value) == 3 {
		status, _ := strconv.Atoi(value)
		return status
	}
	return 0
}
