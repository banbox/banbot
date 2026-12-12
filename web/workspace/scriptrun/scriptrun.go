// Package scriptrun holds the stored form of task-center script runs: the task row keeps the script
// source (config), the reproduction arguments (args) and a small summary (info); the full result
// lives in <data_dir>/script_run/<id>/result.json and is served in cursor pages.
package scriptrun

import (
	"encoding/json"
	"os"
	"path"
	"strconv"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/script"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

const (
	// Dir is the data directory folder of run results.
	Dir = "script_run"
	// File is the result file name inside a run's folder.
	File = "result.json"
	// MaxBytes bounds one stored result.
	MaxBytes = 16 << 20
	// PageMax bounds the rows of one result page.
	PageMax = 500
	// PageBytes keeps one page below the 64KB tool-result ceiling.
	PageBytes = 48 << 10
)

// Info is the persisted summary (task.info) and the reproduction record.
type Info struct {
	Name       string              `json:"name"`
	Slot       script.Slot         `json:"slot"`
	Hash       string              `json:"hash"`
	AsOfMS     int64               `json:"asof_ms"`
	Seed       int64               `json:"seed"`
	Params     map[string]any      `json:"params,omitempty"`
	Granted    []script.Capability `json:"granted,omitempty"`
	Stage      string              `json:"stage"` // running|done|failed|cancelled
	Error      *script.ScriptError `json:"error,omitempty"`
	Rows       int                 `json:"rows,omitempty"`
	Bytes      int                 `json:"bytes,omitempty"`
	DurationMS int64               `json:"duration_ms,omitempty"`
	UpdatedAt  int64               `json:"updated_at"`
}

// View is the agent-facing task status.
type View struct {
	TaskID   int64   `json:"task_id"`
	Status   int64   `json:"status"`
	State    string  `json:"state"`
	Progress float64 `json:"progress"`
	Info     Info    `json:"info"`
}

// Page is one cursor page of a finished run. Offset based cursor: pass NextOffset back as offset
// while it is non-zero.
type Page struct {
	View
	Offset     int              `json:"offset"`
	TotalRows  int              `json:"total_rows"`
	Rows       []any            `json:"rows,omitempty"`
	NextOffset int              `json:"next_offset,omitempty"`
	Extra      map[string]any   `json:"extra,omitempty"` // columns/series/markers/... (first page only)
	Logs       []script.LogLine `json:"logs,omitempty"`
	UI         []script.UICmd   `json:"ui,omitempty"`
}

// State names a task status for script runs.
func State(status int64) string {
	switch status {
	case ormu.BtStatusRunning:
		return "running"
	case ormu.BtStatusDone:
		return "done"
	case ormu.BtStatusFail:
		return "failed"
	case tasks.StatusCancelled:
		return "cancelled"
	case tasks.StatusInterrupted:
		return "interrupted"
	}
	return "queued"
}

// ViewOf reads the status view of a stored script run row.
func ViewOf(task *ormu.Task) View {
	info := Info{}
	_ = json.Unmarshal([]byte(task.Info), &info)
	return View{TaskID: task.ID, Status: task.Status, State: State(task.Status), Progress: task.Progress, Info: info}
}

func resultDir(id int64) string { return path.Join(Dir, strconv.FormatInt(id, 10)) }

// WriteResult stores the result of run id atomically.
func WriteResult(dataDir string, id int64, raw []byte) error {
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return err
	}
	defer root.Close()
	dir := resultDir(id)
	if err = root.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp := path.Join(dir, File+".tmp")
	if err = root.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return root.Rename(tmp, path.Join(dir, File))
}

// RemoveResult deletes the stored result of run id, if any.
func RemoveResult(dataDir string, id int64) {
	if root, err := os.OpenRoot(dataDir); err == nil {
		defer root.Close()
		_ = root.RemoveAll(resultDir(id))
	}
}

// SplitOutput separates the paged rows from the other protocol fields.
func SplitOutput(output any) (extra map[string]any, rows int) {
	raw, err := json.Marshal(output)
	if err != nil {
		return nil, 0
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		var arr []any
		if json.Unmarshal(raw, &arr) != nil {
			return map[string]any{"value": output}, 0
		}
		return map[string]any{"rows": arr}, len(arr)
	}
	if arr, ok := m["rows"].([]any); ok {
		return m, len(arr)
	}
	return m, 0
}

// ReadPage serves a finished run in cursor pages of its `rows`; the other protocol fields (columns,
// series, markers, ...), logs and UI commands come with the first page only. A run that is not
// done yields a page with only the status view. limit <= 0 selects 100 rows; rows and bytes of a
// page are bounded by PageMax and PageBytes.
func ReadPage(dataDir string, task *ormu.Task, offset, limit int) (*Page, error) {
	if offset < 0 {
		return nil, &sched.Fault{Kind: sched.ErrInvalid, Msg: "expected a nonnegative cursor"}
	}
	if limit <= 0 {
		limit = 100
	}
	limit = min(limit, PageMax)
	page := &Page{View: ViewOf(task), Offset: offset}
	if task.Status != ormu.BtStatusDone {
		return page, nil
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	raw, err := root.ReadFile(path.Join(resultDir(task.ID), File))
	if err != nil {
		return nil, &sched.Fault{Kind: sched.ErrNotFound, Msg: "script task result is not available"}
	}
	var res struct {
		Output json.RawMessage  `json:"output"`
		Logs   []script.LogLine `json:"logs"`
		UI     []script.UICmd   `json:"ui"`
	}
	if err = json.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	var output any
	if len(res.Output) > 0 {
		if err = json.Unmarshal(res.Output, &output); err != nil {
			return nil, err
		}
	}
	extra, total := SplitOutput(output)
	var rows []any
	if v, ok := extra["rows"].([]any); ok {
		rows = v
		delete(extra, "rows")
	}
	page.TotalRows = total
	if offset == 0 {
		page.Extra, page.Logs, page.UI = extra, res.Logs, res.UI
	}
	size := 0
	end := min(offset, len(rows))
	for end < len(rows) && end-offset < limit {
		rb, _ := json.Marshal(rows[end])
		if size+len(rb) > PageBytes && end > offset {
			break
		}
		size += len(rb)
		end++
	}
	if offset < len(rows) {
		page.Rows = rows[offset:end]
	}
	if end < len(rows) {
		page.NextOffset = end
	}
	return page, nil
}
