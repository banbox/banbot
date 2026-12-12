package dev

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/gofiber/fiber/v2"
)

const deployPreviewTTL = 15 * time.Minute

type DeployCheck struct {
	Area   string `json:"area"`
	Code   string `json:"code"`
	Status string `json:"status"`
}

type deploymentService struct {
	enabled bool
	base    *config.RunSpec
	inspect func(context.Context, *config.RunSpec, string) []DeployCheck
	runs    deployManager

	mu       sync.Mutex
	checking bool
	previews map[string]*deployDraft
}

func isDeployLoopback(host string) bool {
	host = strings.Trim(host, "[]")
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

func (s *DevServer) guardDeploy(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	if !s.deployment.enabled || s.deployment.base == nil || s.deployment.inspect == nil {
		return fiber.NewError(fiber.StatusForbidden, "deploy_local_auth_required")
	}
	host := string(c.Context().Host())
	hostname, _, err := net.SplitHostPort(host)
	if err != nil {
		hostname = host
	}
	if !isDeployLoopback(hostname) || !c.Context().RemoteIP().IsLoopback() {
		return fiber.ErrForbidden
	}
	if origin := c.Get(fiber.HeaderOrigin); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Scheme != c.Protocol() || !strings.EqualFold(u.Host, host) {
			return fiber.ErrForbidden
		}
	}
	if c.Method() == fiber.MethodPost {
		media, _, _ := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
		if media != fiber.MIMEApplicationJSON || len(c.Body()) > 4096 {
			return fiber.ErrBadRequest
		}
	}
	return c.Next()
}

func deployBody(c *fiber.Ctx, dst any) error {
	decoder := json.NewDecoder(strings.NewReader(string(c.Body())))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil || decoder.Decode(new(any)) != io.EOF {
		return fiber.ErrBadRequest
	}
	return nil
}

// fiberToolError maps the *fiber.Error a core function returns to the tool error of its status;
// other errors pass through for the registry to classify.
func fiberToolError(err error) error {
	var fe *fiber.Error
	if errors.As(err, &fe) {
		return statusToolError(fe.Code, fe.Message)
	}
	return err
}

func deployResponse(c *fiber.Ctx, data any) error {
	return c.JSON(fiber.Map{"data": data})
}

func (s *DevServer) regDeployAPI(api fiber.Router) {
	group := api.Group("/deploy", s.guardDeploy)
	group.Get("/options", s.deployOptions)
	group.Post("/preview", s.previewDeploy)
	group.Post("/start", s.startDeploy)
	group.Get("/runs", func(c *fiber.Ctx) error {
		return deployResponse(c, s.deployment.runs.list())
	})
	group.Get("/run", func(c *fiber.Ctx) error {
		run, err := s.deployment.runs.get(c.Query("id"))
		if err != nil {
			return fiber.ErrNotFound
		}
		return deployResponse(c, run)
	})
	group.Post("/stop", s.stopDeploy)
	group.Post("/live-preview", s.previewLiveDeploy)
}

func (d *deploymentService) beginCheck() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.checking {
		return false
	}
	d.checking = true
	return true
}

func (d *deploymentService) endCheck() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.checking = false
}

func (d *deploymentService) save(draft *deployDraft) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for id, item := range d.previews {
		if time.Since(item.created) >= deployPreviewTTL {
			delete(d.previews, id)
		}
	}
	if len(d.previews) >= 32 {
		return false
	}
	if d.previews == nil {
		d.previews = make(map[string]*deployDraft)
	}
	d.previews[draft.ID] = draft
	return true
}

func (d *deploymentService) draft(id string) *deployDraft {
	d.mu.Lock()
	defer d.mu.Unlock()
	draft := d.previews[id]
	if draft == nil || time.Since(draft.created) >= deployPreviewTTL {
		return nil
	}
	return draft
}

type deployIDBody struct {
	ID string `json:"id"`
}

func (s *DevServer) startDeploy(c *fiber.Ctx) error {
	var request deployIDBody
	if err := deployBody(c, &request); err != nil {
		return err
	}
	out, err := s.startDeployCore(c.UserContext(), request)
	if err != nil {
		return err
	}
	return deployResponse(c, out)
}

func (s *DevServer) startDeployCore(ctx context.Context, request deployIDBody) (any, error) {
	service := &s.deployment
	if run, err := service.runs.get(request.ID); err == nil {
		return run, nil
	}
	draft := service.draft(request.ID)
	if draft == nil || !draft.CanStart {
		return nil, fiber.NewError(fiber.StatusConflict, "deploy_preflight_required")
	}
	if !service.beginCheck() {
		return nil, fiber.ErrTooManyRequests
	}
	defer service.endCheck()
	revision, err := service.checkedRevision()
	if err != nil || revision != draft.revision {
		return nil, fiber.NewError(fiber.StatusConflict, "deploy_revision_changed")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if deployFailed(service.inspect(ctx, draft.spec, draft.request.Account)) {
		return nil, fiber.NewError(fiber.StatusConflict, "deploy_preflight_changed")
	}
	if deployPortCheck(draft.request.Port).Status != "pass" {
		return nil, fiber.NewError(fiber.StatusConflict, "deploy_preflight_changed")
	}
	run, err := service.runs.start(draft.ID, draft.request.Account, draft.request.Port, draft.raw, s.DataDir(), s.StrategyDir())
	if err != nil {
		return nil, fiber.NewError(fiber.StatusConflict, "deploy_start_unavailable")
	}
	return run, nil
}

func (s *DevServer) stopDeploy(c *fiber.Ctx) error {
	var request deployIDBody
	if err := deployBody(c, &request); err != nil {
		return err
	}
	out, err := s.stopDeployCore(request)
	if err != nil {
		return err
	}
	return deployResponse(c, out)
}

func (s *DevServer) stopDeployCore(request deployIDBody) (any, error) {
	if _, err := s.deployment.runs.get(request.ID); err != nil {
		return nil, fiber.ErrNotFound
	}
	run, err := s.deployment.runs.stop(request.ID)
	if err != nil {
		return nil, fiber.NewError(fiber.StatusConflict, "deploy_stop_unavailable")
	}
	return run, nil
}
