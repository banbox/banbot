package dev

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

const (
	paletteLimit       = 8
	paletteQueryRunes  = 120
	paletteWalkEntries = 4096
	paletteWalkDepth   = 32
)

type paletteResult struct {
	Kind   string `json:"kind"`
	Label  string `json:"label"`
	Path   string `json:"path,omitempty"`
	ID     string `json:"id,omitempty"`
	Venue  string `json:"venue,omitempty"`  // data venue the instrument is reached through
	Market string `json:"market,omitempty"` // market label, "" outside every market
}

type paletteResponse struct {
	Data    []paletteResult `json:"data"`
	Partial bool            `json:"partial"`
}

func (s *DevServer) getPalette(c *fiber.Ctx) error {
	out := paletteResponse{Data: make([]paletteResult, 0)}
	raw := c.Query("q")
	if len(raw) > utf8.UTFMax*paletteQueryRunes || utf8.RuneCountInString(raw) > paletteQueryRunes {
		return fiber.NewError(fiber.StatusBadRequest, "search query is too long")
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	query := strings.ToLower(strings.TrimSpace(raw))
	if query == "" {
		return c.JSON(out)
	}
	s.findPaletteStrategies(c.UserContext(), query, &out)
	s.findPaletteTasks(c.UserContext(), query, &out)
	s.findPaletteSymbols(query, &out)
	return c.JSON(out)
}

func (s *DevServer) findPaletteStrategies(ctx context.Context, query string, out *paletteResponse) {
	dir, err := s.getRootDir()
	if err != nil {
		out.Partial = true
		return
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		out.Partial = true
		return
	}
	defer root.Close()

	remaining := paletteWalkEntries
	firstResult := len(out.Data)
	var walk func(string, int) bool
	walk = func(dir string, depth int) bool {
		if depth > paletteWalkDepth {
			out.Partial = true
			return true
		}
		f, err := root.Open(dir)
		if err != nil {
			out.Partial = true
			return true
		}
		defer f.Close()
		for {
			entries, err := f.ReadDir(64)
			for _, entry := range entries {
				if remaining == 0 || ctx.Err() != nil {
					out.Partial = true
					return false
				}
				remaining--
				name := entry.Name()
				if strings.HasPrefix(name, ".") || strings.Contains(name, "\\") ||
					(dir == "." && (strings.HasPrefix(name, "$") || strings.HasPrefix(name, "@"))) {
					continue
				}
				path := filepath.Join(dir, name)
				if entry.IsDir() {
					if name != "vendor" && name != "testdata" && !walk(path, depth+1) {
						return false
					}
					continue
				}
				if !entry.Type().IsRegular() || !strings.HasSuffix(name, ".go") ||
					strings.HasSuffix(name, "_test.go") || path == "main.go" {
					continue
				}
				relative := filepath.ToSlash(path)
				if strings.Contains(strings.ToLower(relative), query) {
					out.Data = append(out.Data, paletteResult{Kind: "strategy", Label: name, Path: relative})
					if len(out.Data)-firstResult == paletteLimit {
						return false
					}
				}
			}
			if err != nil {
				out.Partial = out.Partial || err != io.EOF
				return true
			}
		}
	}
	walk(".", 0)
}

func (s *DevServer) findPaletteTasks(ctx context.Context, query string, out *paletteResponse) {
	_, conn, connErr := s.Conn()
	if connErr != nil {
		out.Partial = true
		return
	}
	defer conn.Close()
	const search = `SELECT id FROM task
		WHERE mode = ? AND id > 0 AND (instr(lower(? || ' #' || id), ?) > 0 OR instr(? || ' #' || id, ?) > 0)
		ORDER BY id DESC LIMIT ?`
	for _, kind := range []struct{ mode, kind, label, zh string }{
		{"backtest", "backtest", "Backtest", "回测"},
		{mcpDownloadMode, "download", "Download", "下载"},
		{optimizeMode, "optimize", "Optimization", "优化"},
	} {
		searchCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		rows, err := conn.QueryContext(searchCtx, search, kind.mode, kind.label, query, kind.zh, query, paletteLimit)
		if err != nil {
			cancel()
			out.Partial = true
			continue
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				out.Partial = true
				break
			}
			idText := strconv.FormatInt(id, 10)
			out.Data = append(out.Data, paletteResult{Kind: kind.kind, Label: kind.label + " #" + idText, ID: idText})
		}
		out.Partial = out.Partial || rows.Err() != nil
		rows.Close()
		cancel()
	}
}

func (s *DevServer) findPaletteSymbols(query string, out *paletteResponse) {
	state := s.symbols()
	if state == nil {
		out.Partial = true
		return
	}
	var matches []*orm.Instrument
	for id, symbol := range state.ListVenue("") {
		if id <= 0 || (len(matches) == paletteLimit && id >= matches[len(matches)-1].ID) {
			continue
		}
		if !strings.Contains(strings.ToLower(symbol.Symbol), query) && strconv.FormatInt(int64(id), 10) != query {
			continue
		}
		index, _ := slices.BinarySearchFunc(matches, id, func(symbol *orm.Instrument, id int32) int {
			return int(symbol.ID) - int(id)
		})
		if len(matches) == paletteLimit {
			matches = matches[:paletteLimit-1]
		}
		matches = slices.Insert(matches, index, symbol)
	}
	for _, symbol := range matches {
		out.Data = append(out.Data, paletteResult{
			Kind: "symbol", Label: symbol.Symbol, ID: strconv.FormatInt(int64(symbol.ID), 10),
			Venue: state.VenueOf(symbol), Market: base.MarketLabel(state, symbol),
		})
	}
}
