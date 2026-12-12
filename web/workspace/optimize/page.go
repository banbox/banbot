package optimize

import (
	"encoding/base64"
	"encoding/json"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/web/workspace/fail"
)

// Page is one page of an optimization: the trial and window lists advance together, each by at most
// the limit, behind one composite cursor.
type Page struct {
	Task       Task                  `json:"task"`
	Trials     []opt.WorkbenchTrial  `json:"trials"`
	Windows    []opt.WorkbenchWindow `json:"windows"`
	NextCursor string                `json:"next_cursor,omitempty" jsonschema:"Opaque cursor for the next trials and windows; absent when both lists are complete"`
}

// Next lets the MCP adapter report the continuation cursor.
func (p Page) Next() string { return p.NextCursor }

// cursor is the decoded position of a Page.
type cursor struct {
	Trials  int `json:"t"`
	Windows int `json:"w"`
}

func (c cursor) String() string {
	raw, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func parseCursor(text string) (c cursor, err error) {
	if text == "" {
		return c, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(text)
	if err != nil || json.Unmarshal(raw, &c) != nil || c.Trials < 0 || c.Windows < 0 {
		return cursor{}, fail.Invalid("cursor", "cursor is not valid")
	}
	return c, nil
}

// Page cuts the page that follows cursor ("" starts at the beginning) out of the results.
func (r *Results) Page(cursorText string, limit int) (Page, error) {
	cur, err := parseCursor(cursorText)
	if err != nil {
		return Page{}, err
	}
	trials, windows := min(cur.Trials, len(r.Trials)), min(cur.Windows, len(r.Windows))
	trialEnd, windowEnd := min(trials+limit, len(r.Trials)), min(windows+limit, len(r.Windows))
	out := Page{Task: r.Task, Trials: r.Trials[trials:trialEnd], Windows: r.Windows[windows:windowEnd]}
	if trialEnd < len(r.Trials) || windowEnd < len(r.Windows) {
		out.NextCursor = cursor{Trials: trialEnd, Windows: windowEnd}.String()
	}
	return out, nil
}
