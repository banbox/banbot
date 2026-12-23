package data

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/base"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

const (
	// PaletteLimit is the most hits one palette source returns.
	PaletteLimit = 8
	walkEntries  = 4096
	walkDepth    = 32
	// taskSearchTimeout bounds one task query against a locked or stalled database. A healthy local query is
	// far below it even on a loaded machine; a tighter bound dropped hits (partial) under load.
	taskSearchTimeout = 2 * time.Second
)

// PaletteTaskKind maps a task mode of the task table to a palette hit kind. Label is the English text hits
// are named by and Zh the Chinese one the query also matches.
type PaletteTaskKind struct{ Mode, Kind, Label, Zh string }

// Palette is the command palette search of the developer Web: strategy sources, tasks and symbols.
type Palette struct {
	// ProjectDir returns the strategy project directory.
	ProjectDir func() (string, error)
	// TaskDB opens the task database; the caller closes it.
	TaskDB func() (*sqlitex.TrackedDB, error)
	// Symbols is the runtime symbol catalog.
	Symbols *catalog.Catalog
	// TaskKinds lists the task modes whose tasks the palette finds.
	TaskKinds []PaletteTaskKind
}

// Search finds the hits of a lower-cased query.
func (p Palette) Search(ctx context.Context, query string) base.PaletteOut {
	out := base.PaletteOut{Data: make([]base.PaletteItem, 0)}
	if query == "" {
		return out
	}
	p.findStrategies(ctx, query, &out)
	p.findTasks(ctx, query, &out)
	p.findSymbols(query, &out)
	return out
}

func (p Palette) findStrategies(ctx context.Context, query string, out *base.PaletteOut) {
	dir, err := p.ProjectDir()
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

	remaining := walkEntries
	firstResult := len(out.Data)
	var walk func(string, int) bool
	walk = func(dir string, depth int) bool {
		if depth > walkDepth {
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
					out.Data = append(out.Data, base.PaletteItem{Kind: "strategy", Label: name, Path: relative})
					if len(out.Data)-firstResult == PaletteLimit {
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

func (p Palette) findTasks(ctx context.Context, query string, out *base.PaletteOut) {
	conn, connErr := p.TaskDB()
	if connErr != nil {
		out.Partial = true
		return
	}
	defer conn.Close()
	const search = `SELECT id FROM task
		WHERE mode = ? AND id > 0 AND (instr(lower(? || ' #' || id), ?) > 0 OR instr(? || ' #' || id, ?) > 0)
		ORDER BY id DESC LIMIT ?`
	for _, kind := range p.TaskKinds {
		searchCtx, cancel := context.WithTimeout(ctx, taskSearchTimeout)
		rows, err := conn.QueryContext(searchCtx, search, kind.Mode, kind.Label, query, kind.Zh, query, PaletteLimit)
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
			out.Data = append(out.Data, base.PaletteItem{Kind: kind.Kind, Label: kind.Label + " #" + idText, ID: idText})
		}
		out.Partial = out.Partial || rows.Err() != nil
		rows.Close()
		cancel()
	}
}

func (p Palette) findSymbols(query string, out *base.PaletteOut) {
	state := p.Symbols
	if state == nil {
		out.Partial = true
		return
	}
	var matches []*orm.Instrument
	for id, symbol := range state.ListVenue("") {
		if id <= 0 || (len(matches) == PaletteLimit && id >= matches[len(matches)-1].ID) {
			continue
		}
		if !strings.Contains(strings.ToLower(symbol.Symbol), query) && strconv.FormatInt(int64(id), 10) != query {
			continue
		}
		index, _ := slices.BinarySearchFunc(matches, id, func(symbol *orm.Instrument, id int32) int {
			return int(symbol.ID) - int(id)
		})
		if len(matches) == PaletteLimit {
			matches = matches[:PaletteLimit-1]
		}
		matches = slices.Insert(matches, index, symbol)
	}
	for _, symbol := range matches {
		out.Data = append(out.Data, base.PaletteItem{
			Kind: "symbol", Label: symbol.Symbol, ID: strconv.FormatInt(int64(symbol.ID), 10),
			Venue: state.VenueOf(symbol), Market: base.MarketLabel(state, symbol),
		})
	}
}

// PaletteTaskKinds are the task modes the dev palette searches.
func PaletteTaskKinds() []PaletteTaskKind {
	return []PaletteTaskKind{
		{Mode: tasks.ModeBacktest, Kind: "backtest", Label: "Backtest", Zh: "回测"},
		{Mode: tasks.ModeDownload, Kind: "download", Label: "Download", Zh: "下载"},
		{Mode: tasks.ModeOptimize, Kind: "optimize", Label: "Optimization", Zh: "优化"},
	}
}
