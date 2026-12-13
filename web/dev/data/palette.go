package data

import (
	"context"

	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/base"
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
		Symbols:   s.Symbols(),
		TaskKinds: wdata.PaletteTaskKinds(),
	}
	return palette.Search(ctx, query), nil
}
