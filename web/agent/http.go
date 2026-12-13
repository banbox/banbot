package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"io"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	agentmodel "github.com/banbox/banbot/web/agent/model"
	"github.com/cloudwego/eino/components/model"
	"github.com/gofiber/fiber/v2"
)

type Server struct {
	parent           context.Context
	factory          func() (model.ToolCallingChatModel, error)
	probeFactory     func() (model.ToolCallingChatModel, error)
	timeout          time.Duration
	steps            int
	shareTradingData bool
	slots            chan struct{}
	ui               uiHub
	uiTimeout        time.Duration // tests only; 0 uses uiWait
}

// NewServer binds one agent to the owning Web server and config snapshot.
func NewServer(parent context.Context, cfg interface {
	agentmodel.ModelConfigProvider
	agentmodel.ModelNamesProvider
}) *Server {
	s := &Server{parent: parent, timeout: 90 * time.Second, steps: 8, slots: make(chan struct{}, 4)}
	for _, name := range cfg.GetLLMModelNames() {
		item, err := cfg.GetLLMModel(name)
		if err != nil || item == nil {
			continue
		}
		if item.Concurrency > 0 && item.Concurrency < cap(s.slots) {
			s.slots = make(chan struct{}, item.Concurrency)
		}
		if item.Timeout > 0 && item.Timeout < int(s.timeout/time.Second) {
			s.timeout = time.Duration(item.Timeout) * time.Second
		}
		s.factory = sync.OnceValues(func() (model.ToolCallingChatModel, error) {
			return agentmodel.NewToolCallingChatModel(item)
		})
		s.probeFactory = s.factory
		if len(item.Payload) > 0 {
			// Provider overrides can replace messages or add tools.
			probeConfig := *item
			probeConfig.Payload = nil
			s.probeFactory = sync.OnceValues(func() (model.ToolCallingChatModel, error) {
				return agentmodel.NewToolCallingChatModel(&probeConfig)
			})
		}
		s.shareTradingData = item.AgentShareTradingData
		break
	}
	return s
}

func (s *Server) Status(c *fiber.Ctx, access Access) error {
	code := ""
	if s.factory == nil {
		code = "model_unconfigured"
	} else if access.Registry == nil {
		code = "access_disabled"
	}
	return c.JSON(fiber.Map{"ready": code == "", "status": code, "share_trading_data": s.shareTradingData})
}

func (s *Server) Chat(c *fiber.Ctx, access Access) error {
	var req ChatRequest
	if err := decode(c, &req, 128<<10); err != nil {
		return err
	}
	if !req.valid() {
		return fiber.NewError(fiber.StatusBadRequest, "invalid_messages")
	}
	if req.ShareTradingData != nil && *req.ShareTradingData != s.shareTradingData {
		return fiber.NewError(fiber.StatusConflict, "sharing_policy_changed")
	}
	c.Set(fiber.HeaderContentType, "text/event-stream")
	c.Set(fiber.HeaderCacheControl, "no-cache, no-transform")
	c.Set("X-Accel-Buffering", "no")
	c.Context().SetBodyStreamWriter(func(w *bufio.Writer) {
		s.stream(w, access, req)
	})
	return nil
}

func (s *Server) stream(w *bufio.Writer, access Access, req ChatRequest) {
	write := func(e event) error {
		data, err := json.Marshal(e)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", e.Type, data); err != nil {
			return err
		}
		return w.Flush()
	}
	if s.factory == nil {
		_ = write(event{Type: "status", Code: "model_unconfigured"})
		return
	}
	if access.Registry == nil {
		_ = write(event{Type: "status", Code: "access_disabled"})
		return
	}
	select {
	case s.slots <- struct{}{}:
	default:
		_ = write(event{Type: "error", Code: "busy"})
		return
	}
	parent := access.Context
	if parent == nil {
		parent = s.parent
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	events := make(chan event)
	result := make(chan error, 1)
	goroutine.Detached("agent.Server.stream", func() {
		defer func() { <-s.slots }()
		defer func() {
			if recover() != nil {
				result <- errors.New("agent panic")
			}
		}()
		chat, err := s.factory()
		if err != nil {
			result <- err
			return
		}
		result <- s.run(ctx, chat, access, req, func(e event) error {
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
			if write(e) != nil {
				return
			}
		case err := <-result:
			switch {
			case errors.Is(ctx.Err(), context.DeadlineExceeded):
				_ = write(event{Type: "error", Code: "timeout"})
			case errors.Is(err, errSteps):
				_ = write(event{Type: "error", Code: "step_limit"})
			case err != nil:
				_ = write(event{Type: "error", Code: "chat_failed"})
			default:
				_ = write(event{Type: "done"})
			}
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

// Mount registers the status, chat, ui_result, settings and model_test routes.
func (s *Server) Mount(api fiber.Router, r Routes) {
	api.Get("/agent/status", r.With(s.Status))
	api.Post("/agent/chat", r.With(s.Chat))
	api.Post("/agent/ui_result", r.With(s.UIResult))
	settings := r.With(func(c *fiber.Ctx, access Access) error { return s.Settings(c, access, r.Endpoint(access)) })
	model := fiber.Handler(s.ModelTest)
	if r.WrapModel != nil {
		model = r.WrapModel(model)
	}
	api.Get("/agent/settings", append(append([]fiber.Handler(nil), r.Guard...), settings)...)
	api.Post("/agent/model_test", append(append([]fiber.Handler(nil), r.Guard...), model)...)
}
