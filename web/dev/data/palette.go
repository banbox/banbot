package data

import (
	"context"

	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	wdata "github.com/banbox/banbot/web/workspace/data"
)

func (s *Handlers) searchPalette(ctx context.Context, _ *Handlers, query string) (base.PaletteOut, error) {
	palette := wdata.Palette{
		ProjectDir: s.GetRootDir,
		TaskDB: func() (*sqlitex.TrackedDB, error) {
			_, conn, err := s.Conn()
			if err != nil {
				return nil, err
			}
			return conn, nil
		},
		Symbols: s.Symbols(),
		TaskKinds: []wdata.PaletteTaskKind{
			{Mode: "backtest", Kind: "backtest", Label: "Backtest", Zh: "回测"},
			{Mode: common.McpDownloadMode, Kind: "download", Label: "Download", Zh: "下载"},
			{Mode: common.OptimizeMode, Kind: "optimize", Label: "Optimization", Zh: "优化"},
		},
	}
	return palette.Search(ctx, query), nil
}
