package deploy

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/setup"
	"os"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/pkg"
	"github.com/gofiber/fiber/v2"
)

// packageDeps connects the package builder to this server: configuration merge, the build admission shared
// with the strategy compile, and the task center journal.
func (s *Handlers) packageDeps() pkg.Deps {
	return pkg.Deps{
		DataDir:      s.DataDir,
		MergedConfig: func() (string, error) { return setup.MergeConfig(s.DataDir(), s.ConfigPaths, "") },
		BeginBuild:   s.BeginBuild, FinishBuild: s.FinishBuild, Broadcast: s.BroadcastStatus,
		Context: func() context.Context { return s.Ctx },
		Journal: common.PackageJournal{S: s.Core}, Logger: s.Logger,
	}
}

// packageCreateIn is the request of a package build; pkg.Request owns the rules.
type packageCreateIn pkg.Request

func (in *packageCreateIn) Validate() error {
	return devapi.WorkspaceError((*pkg.Request)(in).Normalize())
}

// packageOps are the live deployment package operations under /api/dev. Creating, resuming, releasing and
// cancelling a package are Web UI actions only (create and resume replies carry the access key, which must
// never reach a model);
// the status read is shared with the MCP tool get_deploy_package_status, whose reply has no download link.
// The zip download (GET /deploy_package_file) streams a file and stays a hand-written route, mounted behind
// the same base.SameOriginGuard guard as these operations.
func (s *Handlers) packageOps() []op.Op {
	m := func(name, path, summary string, level op.Level) op.Meta {
		return routeMeta(name, path, summary, level, level != op.Read)
	}
	return []op.Op{
		devapi.WsBind(s, m("create_deploy_package", "/deploy_package", "Build a live deployment package (cross-compiled binary, generated live config and start scripts) in the background", op.Edit),
			func(_ context.Context, s *Handlers, in packageCreateIn) (pkg.CreateOut, error) {
				return s.packages.Create(pkg.Request(in))
			}),
		devapi.WsBind(s, m("cancel_deploy_package", "/deploy_package_cancel", "Cancel a running deployment package build", op.Edit),
			func(_ context.Context, s *Handlers, in pkg.IDIn) (pkg.CancelOut, error) {
				return s.packages.Cancel(in.ID)
			}),
		devapi.WsBind(s, m("resume_deploy_package", "/deploy_package_resume", "Find the package build a reloaded Web page continues, with its not yet released access key", op.Edit),
			func(_ context.Context, s *Handlers, _ struct{}) (pkg.ResumeOut, error) {
				return s.packages.Resume(), nil
			}),
		devapi.WsBind(s, m("release_deploy_package", "/deploy_package_release", "Forget the stored access key of a package build once the browser holds it", op.Edit),
			func(_ context.Context, s *Handlers, in pkg.ReleaseIn) (pkg.ReleaseOut, error) {
				return s.packages.Release(in)
			}),
		devapi.WsBind(s, m("get_deploy_package_status", "/deploy_package_status", "Read the build state of a server deployment package started in the Web UI. The package and its access key are downloaded in the browser only", op.Read),
			func(ctx context.Context, s *Handlers, in pkg.IDIn) (pkg.Status, error) {
				status, err := s.packages.Status(in.ID)
				if op.IsMCP(ctx) {
					status.DownloadURL = ""
				}
				return status, err
			}),
	}
}

// RegPackageAPI mounts the package operations and the zip download behind the same-origin guard.
func (s *Handlers) RegPackageAPI(api fiber.Router) {
	s.packages.Clean()
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{base.SameOriginGuard}}, append(s.packageOps(), s.packageFileOp())...)
}

type packageFileIn struct {
	ID string `json:"id" query:"id" validate:"required"`
}

// packageFileOp streams a finished package zip.
func (s *Handlers) packageFileOp() op.Op {
	return devapi.Bind(s, devapi.ReadMeta("get_deploy_package_file", "/deploy_package_file", "Download a finished server deployment package"),
		func(_ context.Context, in packageFileIn) (op.Reply, error) {
			path, status, size, err := s.packages.File(in.ID)
			if _, ok := err.(*fail.Error); ok {
				return nil, fiber.ErrNotFound
			} else if err != nil {
				return nil, err
			}
			file, err := os.Open(path)
			if err != nil {
				return nil, fiber.ErrNotFound
			}
			return op.Stream{ContentType: "application/zip", Filename: status.FileName, NoSniff: true, Size: int(size), Body: file}, nil
		})
}

// RegisterMCPPackageStatus exposes the package status read as a tool.
func (s *Handlers) RegisterMCPPackageStatus(r *mcp.Registry) {
	op.MCP(r, s.packageOps()...)
}
