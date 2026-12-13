package backtest

import (
	"mime"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

// GetBtHtml serves the assets or enters page of a backtest report.
func (s *Handlers) GetBtHtml(c *fiber.Ctx) error {
	args := new(struct {
		TaskID int64  `query:"task_id" validate:"required,gt=0"`
		Type   string `query:"type" validate:"required,oneof=assets enters"`
	})
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}
	file, err := s.Reports().OpenHTML(c.Context(), args.TaskID, args.Type)
	if err != nil {
		return common.ReportErr(err)
	}
	c.Set(fiber.HeaderContentType, fiber.MIMETextHTML)
	return c.SendStream(file)
}

// HandleDownload sends one file below the data directory (or the root directory for plain paths) as an attachment.
func (s *Handlers) HandleDownload(c *fiber.Ctx) error {
	args := new(struct {
		Path string `query:"path" validate:"required"`
	})
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}
	absPath, err := s.ProjectPath(args.Path)
	if err != nil {
		return err
	}
	baseDir := s.DataDir()
	if !strings.HasPrefix(args.Path, "$") && !strings.HasPrefix(args.Path, "@") {
		if baseDir, err = s.GetRootDir(); err != nil {
			return err
		}
	}
	if baseDir, err = filepath.Abs(baseDir); err != nil {
		return err
	}
	rel, err := filepath.Rel(baseDir, absPath)
	if err != nil {
		return fiber.ErrNotFound
	}
	file, err := report.OpenWorkspaceFile(baseDir, rel)
	if err != nil {
		return fiber.ErrNotFound
	}
	c.Set(fiber.HeaderContentDisposition, mime.FormatMediaType("attachment", map[string]string{"filename": filepath.Base(rel)}))
	c.Set(fiber.HeaderContentType, fiber.MIMEOctetStream)
	return c.SendStream(file)
}

// GetCompareAssets serves the assets pages of 2 to report.CompareLimit backtests merged into one page.
func (s *Handlers) GetCompareAssets(c *fiber.Ctx) error {
	ids, err := report.ParseCompareIDs(c.Query("ids"))
	if err != nil {
		return common.ReportErr(err)
	}
	content, err := s.Reports().MergedAssets(c.Context(), ids)
	if err != nil {
		return common.ReportErr(err)
	}
	c.Set(fiber.HeaderContentType, fiber.MIMETextHTML)
	return c.Send(content)
}
