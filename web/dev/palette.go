package dev

import (
	"context"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
	wdata "github.com/banbox/banbot/web/workspace/data"
)

const (
	paletteLimit      = wdata.PaletteLimit
	paletteQueryRunes = base.PaletteQueryRunes
)

type paletteResult = base.PaletteItem

type paletteResponse = base.PaletteOut

func (s *DevServer) searchPalette(ctx context.Context, _ *DevServer, query string) (paletteResponse, error) {
	palette := wdata.Palette{
		ProjectDir: s.getRootDir,
		TaskDB: func() (*orm.TrackedDB, error) {
			_, conn, err := s.Conn()
			if err != nil {
				return nil, err
			}
			return conn, nil
		},
		Symbols: s.symbols(),
		TaskKinds: []wdata.PaletteTaskKind{
			{Mode: "backtest", Kind: "backtest", Label: "Backtest", Zh: "回测"},
			{Mode: mcpDownloadMode, Kind: "download", Label: "Download", Zh: "下载"},
			{Mode: optimizeMode, Kind: "optimize", Label: "Optimization", Zh: "优化"},
		},
	}
	return palette.Search(ctx, query), nil
}
