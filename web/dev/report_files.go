package dev

import (
	"mime"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

// The three routes below stay hand-written because their replies are not JSON documents: bt_html
// and compare_assets are HTML pages the UI embeds in a frame by URL, download is a binary
// attachment link. They are mounted on the dev API group by RegAPI, so they sit behind the same
// authentication, access log and error handler as every operation, and, like the read operations,
// they only read below the data directory through OpenReportFile, which refuses links and
// non-regular files.

// getBtHtml serves the assets or enters page of a backtest report.
func (s *DevServer) getBtHtml(c *fiber.Ctx) error {
	args := new(struct {
		TaskID int64  `query:"task_id" validate:"required,gt=0"`
		Type   string `query:"type" validate:"required,oneof=assets enters"`
	})
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}
	file, err := s.reports().OpenHTML(c.Context(), args.TaskID, args.Type)
	if err != nil {
		return reportErr(err)
	}
	c.Set(fiber.HeaderContentType, fiber.MIMETextHTML)
	return c.SendStream(file)
}

// handleDownload sends one file below the data directory (or the root directory for plain paths) as an attachment.
func (s *DevServer) handleDownload(c *fiber.Ctx) error {
	args := new(struct {
		Path string `query:"path" validate:"required"`
	})
	if err := base.VerifyArg(c, args, base.ArgQuery); err != nil {
		return err
	}
	absPath, err := s.parsePath(args.Path)
	if err != nil {
		return err
	}
	baseDir := s.DataDir()
	if !strings.HasPrefix(args.Path, "$") && !strings.HasPrefix(args.Path, "@") {
		if baseDir, err = s.getRootDir(); err != nil {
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

// getCompareAssets serves the assets pages of 2 to report.CompareLimit backtests merged into one page.
func (s *DevServer) getCompareAssets(c *fiber.Ctx) error {
	ids, err := report.ParseCompareIDs(c.Query("ids"))
	if err != nil {
		return reportErr(err)
	}
	content, err := s.reports().MergedAssets(c.Context(), ids)
	if err != nil {
		return reportErr(err)
	}
	c.Set(fiber.HeaderContentType, fiber.MIMETextHTML)
	return c.Send(content)
}
