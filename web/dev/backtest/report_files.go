package backtest

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

type btHTMLIn struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"required,gt=0"`
	Type   string `json:"type" query:"type" validate:"required,oneof=assets enters"`
}

type downloadIn struct {
	Path string `json:"path" query:"path" validate:"required"`
}

type compareAssetsIn struct {
	IDs string `json:"ids" query:"ids"`
}

// ReportFileOps are the report pages and file downloads of the web UI; they answer with a stream, not JSON.
func (s *Handlers) ReportFileOps() []op.Op {
	return []op.Op{
		devapi.Bind(s, devapi.ReadMeta("get_bt_html", "/bt_html", "Serve the assets or enters page of a backtest report"),
			func(ctx context.Context, in btHTMLIn) (op.Reply, error) {
				file, err := s.Reports().OpenHTML(ctx, in.TaskID, in.Type)
				if err != nil {
					return nil, devapi.ReportErr(err)
				}
				return op.Stream{ContentType: fiber.MIMETextHTML, Body: file}, nil
			}),
		devapi.Bind(s, devapi.ReadMeta("download_file", "/download", "Send one file below the data directory (or the root directory for plain paths) as an attachment"), s.download),
		devapi.Bind(s, devapi.ReadMeta("get_compare_assets", "/compare_assets", "Serve the assets pages of 2 to 8 backtests merged into one page"),
			func(ctx context.Context, in compareAssetsIn) (op.Reply, error) {
				ids, err := report.ParseCompareIDs(in.IDs)
				if err != nil {
					return nil, devapi.ReportErr(err)
				}
				content, err := s.Reports().MergedAssets(ctx, ids)
				if err != nil {
					return nil, devapi.ReportErr(err)
				}
				return op.Document{ContentType: fiber.MIMETextHTML, Body: content}, nil
			}),
	}
}

func (s *Handlers) download(_ context.Context, in downloadIn) (op.Reply, error) {
	absPath, err := s.ProjectPath(in.Path)
	if err != nil {
		return nil, err
	}
	baseDir := s.DataDir()
	if !strings.HasPrefix(in.Path, "$") && !strings.HasPrefix(in.Path, "@") {
		if baseDir, err = s.GetRootDir(); err != nil {
			return nil, err
		}
	}
	if baseDir, err = filepath.Abs(baseDir); err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(baseDir, absPath)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	file, err := report.OpenWorkspaceFile(baseDir, rel)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	return op.Stream{ContentType: fiber.MIMEOctetStream, Filename: filepath.Base(rel), Body: file}, nil
}
