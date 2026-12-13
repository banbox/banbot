package dev

import (
	"context"
	"github.com/banbox/banbot/web/base"
	"mime"
	"net/http"
	"os"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/pkg"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// packageDeps connects the package builder to this server: configuration merge, the build admission shared
// with the strategy compile, and the task center journal.
func (s *DevServer) packageDeps() pkg.Deps {
	return pkg.Deps{
		DataDir:      s.DataDir,
		MergedConfig: func() (string, error) { return s.MergeConfig("") },
		BeginBuild:   s.beginBuild, FinishBuild: s.finishBuild, Broadcast: s.BroadcastStatus,
		Context: func() context.Context { return s.ctx },
		Journal: packageJournal{s}, Logger: s.logger,
	}
}

// packageJournal records package builds as task center build tasks.
type packageJournal struct{ s *DevServer }

func packageTaskInfo(req pkg.Request, name string) buildTaskInfo {
	return buildTaskInfo{BuildSummary: tasks.BuildSummary{OS: req.OS, Arch: req.Arch, Name: name}, Target: "deploy_package"}
}

func (j packageJournal) Start(ctx context.Context, req pkg.Request, name string) int64 {
	info := packageTaskInfo(req, name)
	if task, err := j.s.registerBuildTask(ctx, &info); err == nil && task != nil {
		return task.ID
	}
	return 0
}

func (j packageJournal) Finish(id int64, req pkg.Request, name string, outcome pkg.Outcome, message string) {
	info := packageTaskInfo(req, name)
	status := int64(ormu.BtStatusDone)
	switch outcome {
	case pkg.Failed:
		status, info.Error = ormu.BtStatusFail, tasks.SafeText(message)
	case pkg.Cancelled:
		status = btStatusCancelled
	}
	if err := j.s.writeBuildResult(id, status, &info); err != nil {
		j.s.logger().Error("save deploy package task result", zap.Int64("task", id), zap.Error(err))
	}
}

// packageCreateIn is the request of a package build; pkg.Request owns the rules.
type packageCreateIn pkg.Request

func (in *packageCreateIn) Validate() error {
	return workspaceError((*pkg.Request)(in).Normalize())
}

type packageIDIn struct {
	ID string `json:"id" query:"id" validate:"required,len=26,lowercase,alphanum" jsonschema:"Package task ID returned by create_deploy_package"`
}

// packageOps are the live deployment package operations under /api/dev. Creating or cancelling a package is
// a Web UI action only (the creation reply carries the one-time access key, which must never reach a model);
// the status read is shared with the MCP tool get_deploy_package_status, whose reply has no download link.
// The zip download (GET /deploy_package_file) streams a file and stays a hand-written route, mounted behind
// the same base.SameOriginGuard guard as these operations.
func (s *DevServer) packageOps() []op.Op {
	m := func(name, path, summary string, level op.Level) op.Meta {
		return op.Meta{Name: name, Path: path, Summary: summary, Level: level, NoStore: true, NoMCP: level != op.Read,
			Method: map[bool]string{true: "POST"}[level != op.Read], Idempotent: level == op.Read}
	}
	return []op.Op{
		wsBind(s, m("create_deploy_package", "/deploy_package", "Build a live deployment package (cross-compiled binary, generated live config and start scripts) in the background", op.Edit),
			func(_ context.Context, s *DevServer, in packageCreateIn) (pkg.CreateOut, error) {
				return s.packages.Create(pkg.Request(in))
			}),
		wsBind(s, m("cancel_deploy_package", "/deploy_package_cancel", "Cancel a running deployment package build", op.Edit),
			func(_ context.Context, s *DevServer, in packageIDIn) (pkg.CancelOut, error) {
				return s.packages.Cancel(in.ID)
			}),
		wsBind(s, m("get_deploy_package_status", "/deploy_package_status", "Read the build state of a server deployment package started in the Web UI. The package and its access key are downloaded in the browser only", op.Read),
			func(ctx context.Context, s *DevServer, in packageIDIn) (pkg.Status, error) {
				status, err := s.packages.Status(in.ID)
				if op.IsMCP(ctx) {
					status.DownloadURL = ""
				}
				return status, err
			}),
	}
}

// regPackageAPI mounts the package operations and the zip download behind the same-origin guard.
func (s *DevServer) regPackageAPI(api fiber.Router) {
	s.packages.Clean()
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{base.SameOriginGuard}}, s.packageOps()...)
	api.Get("/deploy_package_file", base.SameOriginGuard, s.getDeployPackageFile)
}

// getDeployPackageFile streams a finished package zip.
func (s *DevServer) getDeployPackageFile(c *fiber.Ctx) error {
	path, status, size, err := s.packages.File(c.Query("id"))
	if _, ok := err.(*fail.Error); ok {
		return fiber.ErrNotFound
	} else if err != nil {
		return err
	}
	file, err := os.Open(path)
	if err != nil {
		return fiber.ErrNotFound
	}
	c.Set(fiber.HeaderContentDisposition, mime.FormatMediaType("attachment", map[string]string{"filename": status.FileName}))
	c.Set(fiber.HeaderContentType, "application/zip")
	c.Set("X-Content-Type-Options", "nosniff")
	return c.Status(http.StatusOK).SendStream(file, int(size))
}

// registerMCPPackageStatus exposes the package status read as a tool.
func (s *DevServer) registerMCPPackageStatus(r *mcp.Registry) {
	op.MCP(r, s.packageOps()...)
}
