package agent

import (
	"encoding/json"
	"strconv"
	"unicode/utf16"

	"github.com/banbox/banbot/pkg/cite"
	"github.com/banbox/banbot/web/mcp"
)

// A source receipt is built by code from the tool calls of one turn; the model cannot edit it.
const (
	maxSources     = 40
	maxSourceItems = 100 // longer arrays are cut before matching numbers, so a big dump cannot match by chance
	maxLabel       = 80
)

type sourceRow struct {
	ID    string `json:"id"`
	Tool  string `json:"tool"`
	Label string `json:"label,omitempty"`
	AsOf  int64  `json:"as_of_ms,omitempty"`
	// Note is "failed", "withheld" (the model did not see the data) or "truncated".
	Note string `json:"note,omitempty"`
}

// segmentMarks lists the numbers of one assistant reply that no tool result of the turn holds. Offsets count
// UTF-16 code units, as browser strings do.
type segmentMarks struct {
	Segment int    `json:"segment"`
	Marks   []span `json:"marks"`
}

type span struct {
	Start int `json:"start"`
	End   int `json:"end"`
}

type receipt struct {
	sources []sourceRow
	data    []cite.Source
	replies []string
	exempt  []string
}

// add records one data tool call. seen is what the model received.
func (r *receipt) add(tool, args string, result mcp.Result, seen string, withheld bool) {
	if len(r.sources) >= maxSources {
		return
	}
	row := sourceRow{ID: "s" + strconv.Itoa(len(r.sources)+1), Tool: tool, Label: sourceLabel(args)}
	if result.Source.EndMS != nil {
		row.AsOf = *result.Source.EndMS
	}
	var data any
	switch {
	case result.Error != nil:
		row.Note = "failed"
	case withheld:
		row.Note = "withheld"
		_ = json.Unmarshal([]byte(seen), &data)
	default:
		raw, err := json.Marshal(result.Data)
		if err == nil && json.Unmarshal(raw, &data) == nil {
			var cut bool
			data, cut = pruneArrays(data)
			if cut || len(raw) > maxResult {
				row.Note = "truncated"
			}
		}
	}
	r.sources = append(r.sources, row)
	r.data = append(r.data, cite.Source{ID: row.ID, Tool: tool, Data: data, Truncated: row.Note == "truncated"})
}

func sourceLabel(args string) string {
	var in map[string]any
	if json.Unmarshal([]byte(args), &in) != nil {
		return ""
	}
	label := ""
	for _, key := range []string{"symbol", "tf", "timeframe", "name", "path", "task_id", "id", "strategy"} {
		var v string
		switch t := in[key].(type) {
		case string:
			v = t
		case float64:
			v = "#" + strconv.FormatFloat(t, 'f', -1, 64)
		}
		if v == "" {
			continue
		}
		if label != "" {
			label += " "
		}
		label += v
	}
	return label[:utf8Cut(label, maxLabel)]
}

func pruneArrays(v any) (any, bool) {
	cut := false
	switch t := v.(type) {
	case []any:
		if len(t) > maxSourceItems {
			t, cut = t[:maxSourceItems], true
		}
		for i := range t {
			var c bool
			t[i], c = pruneArrays(t[i])
			cut = cut || c
		}
		return t, cut
	case map[string]any:
		for k := range t {
			var c bool
			t[k], c = pruneArrays(t[k])
			cut = cut || c
		}
	}
	return v, cut
}

// event is the "sources" event closing a turn. It reports only the numbers that could not be traced.
func (r *receipt) event() event {
	e := event{Type: "sources", Sources: r.sources}
	if e.Sources == nil {
		e.Sources = []sourceRow{}
	}
	for i, text := range r.replies {
		var spans []span
		for _, mark := range cite.Check(text, r.data, r.exempt) {
			if !mark.Found {
				start := len(utf16.Encode([]rune(text[:mark.Start])))
				spans = append(spans, span{Start: start, End: start + len(utf16.Encode([]rune(mark.Text)))})
			}
		}
		if len(spans) > 0 {
			e.Marks = append(e.Marks, segmentMarks{Segment: i, Marks: spans})
		}
	}
	return e
}
