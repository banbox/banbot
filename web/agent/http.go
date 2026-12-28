package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"

	"io"
	"strings"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	agentmodel "github.com/banbox/banbot/llm"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"github.com/gofiber/fiber/v2"
)

type Server struct {
	parent context.Context
	// The default model entry and its policy; others holds the remaining usable entries.
	factory             func() (model.ToolCallingChatModel, error)
	probeFactory        func() (model.ToolCallingChatModel, error)
	timeout             time.Duration
	steps               int
	shareTradingData    bool
	shareStrategySource bool
	slots               chan struct{}
	defaultName         string
	secret              string // the default entry's key, only to keep it out of the log
	others              map[string]*modelEntry
	models              []modelInfo

	hub            *hub // nil when conversations are not stored
	sessionSteps   int
	sessionCalls   int
	sessionTimeout time.Duration
	pollEvery      time.Duration

	ui        uiHub
	uiTimeout time.Duration // tests only; 0 uses uiWait
}

const (
	defaultTimeout = 90 * time.Second
	maxSlots       = 4
	pollEvery      = 5 * time.Second
)

// NewServer binds one agent to the owning Web server and config snapshot.
func NewServer(parent context.Context, cfg interface {
	agentmodel.ModelConfigProvider
	agentmodel.ModelNamesProvider
}) *Server {
	s := &Server{parent: parent, timeout: defaultTimeout, steps: 8, slots: make(chan struct{}, maxSlots),
		sessionSteps: sessionSteps, sessionCalls: sessionCalls, sessionTimeout: sessionTimeout, pollEvery: pollEvery}
	s.loadModels(cfg)
	return s
}

func (s *Server) Status(c *fiber.Ctx, access Access) error {
	code := ""
	if s.factory == nil {
		code = s.unconfigured()
	} else if access.Registry == nil {
		code = "access_disabled"
	}
	return c.JSON(fiber.Map{"ready": code == "", "status": code, "share_trading_data": s.shareTradingData,
		"share_strategy_source": s.shareStrategySource, "default_model": s.defaultName, "models": s.modelList(),
		"sessions": s.hub != nil})
}

func (s *Server) modelList() []modelInfo {
	if s.models == nil {
		return []modelInfo{}
	}
	return s.models
}

// Chat runs one turn. With session_id or new_session the conversation is stored and the run continues when
// the browser leaves; without them the request carries its history and ends with the request.
func (s *Server) Chat(c *fiber.Ctx, access Access) error {
	var req ChatRequest
	if err := decode(c, &req, 128<<10); err != nil {
		return err
	}
	if !req.valid() {
		return fiber.NewError(fiber.StatusBadRequest, "invalid_messages")
	}
	if req.SessionID != "" || req.NewSession {
		return s.chatSession(c, access, req)
	}
	entry, code := s.pick(req.Model)
	if code != "" {
		return reply(c, event{Type: "status", Code: code})
	}
	if !echoes(req, entry.policy) {
		return fiber.NewError(fiber.StatusConflict, "sharing_policy_changed")
	}
	sseHeaders(c)
	c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
		s.stream(w, access, req, entry)
	})
	return nil
}

func (s *Server) stream(w *bufio.Writer, access Access, req ChatRequest, entry *modelEntry) {
	write := func(e event) error { return writeEvent(w, e) }
	if access.Registry == nil {
		_ = write(event{Type: "status", Code: "access_disabled"})
		return
	}
	select {
	case entry.slots <- struct{}{}:
	default:
		_ = write(event{Type: "error", Code: "busy"})
		return
	}
	parent := access.Context
	if parent == nil {
		parent = s.parent
	}
	ctx, cancel := context.WithTimeout(parent, entry.timeout)
	defer cancel()
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	events := make(chan event)
	result := make(chan error, 1)
	history := make([]*schema.Message, 0, len(req.Messages))
	var exempt []string
	for _, msg := range req.Messages {
		history = append(history, &schema.Message{Role: msg.Role, Content: msg.Content})
		if msg.Role == schema.User {
			exempt = append(exempt, msg.Content)
		}
	}
	t := turn{history: history, exempt: exempt, context: req.Context, ui: req.UI, policy: entry.policy,
		steps: s.steps, calls: maxCalls}
	goroutine.Detached("agent.Server.stream", func() {
		defer func() { <-entry.slots }()
		result <- s.runGuarded(ctx, entry, access, t, func(e event) error {
			select {
			case events <- e:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	})
	if _, err := w.WriteString(": connected\n\n"); err != nil || w.Flush() != nil {
		return
	}
	for {
		select {
		case e := <-events:
			e.Withheld = false
			if write(e) != nil {
				return
			}
		case err := <-result:
			_ = write(finished(entry, false, ctx.Err(), err))
			return
		case <-ctx.Done():
			_ = write(event{Type: "error", Code: "timeout"})
			return
		case <-tick.C:
			if _, err := w.WriteString(": heartbeat\n\n"); err != nil || w.Flush() != nil {
				return
			}
		}
	}
}

func decode(c *fiber.Ctx, into any, limit int) error {
	if !strings.EqualFold(c.Get(fiber.HeaderContentType), "application/json") {
		return fiber.NewError(fiber.StatusUnsupportedMediaType, "expected_json")
	}
	if len(c.Body()) > limit {
		return fiber.NewError(fiber.StatusRequestEntityTooLarge, "request_too_large")
	}
	d := json.NewDecoder(bytes.NewReader(c.Body()))
	d.DisallowUnknownFields()
	if d.Decode(into) != nil || d.Decode(new(any)) != io.EOF {
		return fiber.NewError(fiber.StatusBadRequest, "invalid_json")
	}
	return nil
}

// Routes describes how a server mounts the agent routes: the dev and live servers differ only in
// how a request resolves its Access and which guards protect the settings and model-test routes.
type Routes struct {
	// With resolves (and authorizes) the Access of a request and runs the handler with it.
	With func(handler func(*fiber.Ctx, Access) error) fiber.Handler
	// Endpoint describes the MCP endpoint the settings page reports for an Access.
	Endpoint func(Access) MCPSettings
	// Guard runs ahead of the settings and model-test routes.
	Guard []fiber.Handler
	// WrapModel optionally wraps the model-test handler (account authorization).
	WrapModel func(fiber.Handler) fiber.Handler
}

// Mount registers the status, chat, ui_result, conversation, settings and model_test routes.
func (s *Server) Mount(api fiber.Router, r Routes) {
	api.Get("/agent/status", r.With(s.Status))
	api.Post("/agent/chat", r.With(s.Chat))
	api.Post("/agent/ui_result", r.With(s.UIResult))
	guarded := func(handler func(*fiber.Ctx, Access) error) []fiber.Handler {
		return append(append([]fiber.Handler(nil), r.Guard...), r.With(handler))
	}
	api.Get("/agent/sessions", guarded(s.Sessions)...)
	api.Get("/agent/events", guarded(s.Events)...)
	api.Post("/agent/sessions/update", guarded(s.UpdateSession)...)
	api.Post("/agent/sessions/delete", guarded(s.DeleteSession)...)
	api.Post("/agent/cancel", guarded(s.Cancel)...)
	settings := r.With(func(c *fiber.Ctx, access Access) error { return s.Settings(c, access, r.Endpoint(access)) })
	model := fiber.Handler(s.ModelTest)
	if r.WrapModel != nil {
		model = r.WrapModel(model)
	}
	api.Get("/agent/settings", append(append([]fiber.Handler(nil), r.Guard...), settings)...)
	api.Post("/agent/model_test", append(append([]fiber.Handler(nil), r.Guard...), model)...)
}
