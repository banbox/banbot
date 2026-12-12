package base

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/banbox/banbot/web/op"
)

// PaletteQueryRunes bounds the search text of the command palette.
const PaletteQueryRunes = 120

// PaletteItem is one palette hit. Dev fills path, id, venue and market; live fills pair, timeframe and strategy.
type PaletteItem struct {
	Kind      string `json:"kind"`
	Label     string `json:"label"`
	Path      string `json:"path,omitempty"`
	ID        string `json:"id,omitempty"`
	Venue     string `json:"venue,omitempty"`  // data venue the instrument is reached through
	Market    string `json:"market,omitempty"` // market label, "" outside every market
	Pair      string `json:"pair,omitempty"`
	Timeframe string `json:"timeframe,omitempty"`
	Strategy  string `json:"strategy,omitempty"`
}

// PaletteCapabilities tells the live palette which pages the account can open.
type PaletteCapabilities struct {
	Logs   bool `json:"logs"`
	Config bool `json:"config"`
	Rebate bool `json:"rebate"`
	Tools  bool `json:"tools"`
}

// PaletteOut is the palette answer; Partial reports a search cut short by a limit.
type PaletteOut struct {
	Data         []PaletteItem        `json:"data"`
	Partial      bool                 `json:"partial"`
	Capabilities *PaletteCapabilities `json:"capabilities,omitempty"`
}

// PaletteIn is the palette search text.
type PaletteIn struct {
	Q string `json:"q,omitempty" query:"q" jsonschema:"Search text, at most 120 characters"`
}

// Validate bounds the search text in characters.
func (in *PaletteIn) Validate() error {
	if len(in.Q) > utf8.UTFMax*PaletteQueryRunes || utf8.RuneCountInString(in.Q) > PaletteQueryRunes {
		return op.Invalid("q", "search query is too long")
	}
	return nil
}

// PaletteOp builds the command palette operation shared by the dev and live servers: both validate and
// normalise the query alike and answer with the same envelope; search finds the hits of one server.
func PaletteOp[D any](deps D, path string, search func(ctx context.Context, deps D, query string) (PaletteOut, error)) op.Op {
	return op.Operation[D, PaletteIn, PaletteOut]{
		Meta: op.Meta{Name: "search_palette", Summary: "Search the command palette", Path: path, Level: op.Read, NoStore: true, Idempotent: true},
		Handle: func(ctx context.Context, d D, in PaletteIn) (PaletteOut, error) {
			out, err := search(ctx, d, strings.ToLower(strings.TrimSpace(in.Q)))
			if out.Data == nil {
				out.Data = []PaletteItem{}
			}
			return out, err
		},
	}.Bind(deps)
}
