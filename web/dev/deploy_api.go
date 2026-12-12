package dev

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/deploy"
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
	runs    deploy.Manager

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

// fiberToolError maps the *fiber.Error a core function returns to the tool error of its status;
// other errors pass through for the registry to classify.
func fiberToolError(err error) error {
	var fe *fiber.Error
	if errors.As(err, &fe) {
		te := statusToolError(fe.Code, fe.Message)
		te.Status = fe.Code // REST keeps the status the core chose
		return te
	}
	return err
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

func (s *DevServer) startDeployCore(ctx context.Context, request deployIDBody) (deploy.Run, error) {
	service := &s.deployment
	if run, err := service.runs.Get(request.ID); err == nil {
		return run, nil
	}
	draft := service.draft(request.ID)
	if draft == nil || !draft.CanStart {
		return deploy.Run{}, fiber.NewError(fiber.StatusConflict, "deploy_preflight_required")
	}
	if !service.beginCheck() {
		return deploy.Run{}, fiber.ErrTooManyRequests
	}
	defer service.endCheck()
	revision, err := service.checkedRevision()
	if err != nil || revision != draft.revision {
		return deploy.Run{}, fiber.NewError(fiber.StatusConflict, "deploy_revision_changed")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if deployFailed(service.inspect(ctx, draft.spec, draft.request.Account)) {
		return deploy.Run{}, fiber.NewError(fiber.StatusConflict, "deploy_preflight_changed")
	}
	if deployPortCheck(draft.request.Port).Status != "pass" {
		return deploy.Run{}, fiber.NewError(fiber.StatusConflict, "deploy_preflight_changed")
	}
	run, err := service.runs.Start(draft.ID, draft.request.Account, draft.request.Port, draft.raw, s.DataDir(), s.StrategyDir())
	if err != nil {
		return deploy.Run{}, fiber.NewError(fiber.StatusConflict, "deploy_start_unavailable")
	}
	return run, nil
}

func (s *DevServer) stopDeployCore(request deployIDBody) (deploy.Run, error) {
	if _, err := s.deployment.runs.Get(request.ID); err != nil {
		return deploy.Run{}, fiber.ErrNotFound
	}
	run, err := s.deployment.runs.Stop(request.ID)
	if err != nil {
		return deploy.Run{}, fiber.NewError(fiber.StatusConflict, "deploy_stop_unavailable")
	}
	return run, nil
}
