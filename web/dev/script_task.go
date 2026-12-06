package dev

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"strconv"
	"sync"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/hosts"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// scriptRunMode is the task-center mode of long research/ui script runs. The
// task row keeps the script source (config), the reproduction arguments
// (args) and a small summary (info); the full result lives in
// <data_dir>/script_run/<id>/result.json and is served in cursor pages.
const (
	scriptRunMode     = "script_run"
	scriptRunDir      = "script_run"
	scriptRunFile     = "result.json"
	scriptRunTimeout  = 5 * time.Minute
	scriptRunMaxBytes = 16 << 20
	scriptRunParallel = 4
	scriptRunPageMax  = 500
	// scriptRunPageBytes keeps one page below the 64KB tool-result ceiling.
	scriptRunPageBytes = 48 << 10
)

var (
	scriptRunSlots = make(chan struct{}, scriptRunParallel)
	// scriptRuns tracks cancel funcs of runs executing in this process.
	scriptRuns sync.Map // scriptRunKey -> context.CancelFunc
)

type scriptRunKey struct {
	srv *DevServer
	id  int64
}

// ScriptRunRequest is one task-tier script run.
type ScriptRunRequest struct {
	Key     string // idempotency key (required)
	Program *script.Program
	Params  map[string]any
	Input   map[string]any
	AsOfMS  int64 // required: logical clock and PIT bound
	Seed    int64
	Granted []script.Capability // default: data.read, query
	// Providers optionally overrides the default read-only providers.
	Providers func(ctx context.Context) script.Providers
	MaxRows   int // total data rows budget (0: hosts default)
}

// scriptRunInfo is the persisted summary (task.info) and the reproduction record.
type scriptRunInfo struct {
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

// ScriptRunView is the agent-facing task status.
type ScriptRunView struct {
	TaskID   int64         `json:"task_id"`
	Status   int64         `json:"status"`
	State    string        `json:"state"`
	Progress float64       `json:"progress"`
	Info     scriptRunInfo `json:"info"`
}

// ScriptRunPage is one cursor page of a finished run. Offset based cursor:
// pass NextOffset back as offset while it is non-zero.
type ScriptRunPage struct {
	ScriptRunView
	Offset     int              `json:"offset"`
	TotalRows  int              `json:"total_rows"`
	Rows       []any            `json:"rows,omitempty"`
	NextOffset int              `json:"next_offset,omitempty"`
	Extra      map[string]any   `json:"extra,omitempty"` // columns/series/markers/... (first page only)
	Logs       []script.LogLine `json:"logs,omitempty"`
	UI         []script.UICmd   `json:"ui,omitempty"`
}

func scriptRunState(status int64) string {
	switch status {
	case ormu.BtStatusRunning:
		return "running"
	case ormu.BtStatusDone:
		return "done"
	case ormu.BtStatusFail:
		return "failed"
	case btStatusCancelled:
		return "cancelled"
	case btStatusInterrupted:
		return "interrupted"
	}
	return "queued"
}

func scriptRunView(task *ormu.Task) ScriptRunView {
	info := scriptRunInfo{}
	_ = json.Unmarshal([]byte(task.Info), &info)
	return ScriptRunView{TaskID: task.ID, Status: task.Status, State: scriptRunState(task.Status),
		Progress: task.Progress, Info: info}
}

func (s *DevServer) admitScriptRun() error {
	s.dataTools.runningMux.Lock()
	if s.stopped.Load() {
		s.dataTools.runningMux.Unlock()
		return fiber.NewError(fiber.StatusServiceUnavailable, "dev server is stopping")
	}
	s.wg.Add(1)
	s.dataTools.runningMux.Unlock()
	select {
	case scriptRunSlots <- struct{}{}:
		return nil
	default:
		s.wg.Done()
		return fiber.NewError(fiber.StatusTooManyRequests, "too many script tasks are running")
	}
}

func (s *DevServer) releaseScriptRun() {
	<-scriptRunSlots
	s.wg.Done()
}

func (s *DevServer) defaultScriptProviders(maxRows int) script.Providers {
	var p script.Providers
	if s.Data != nil {
		p.Data = hosts.NewDataReader(hosts.DataDeps{Runtime: s.Data}, hosts.DataOptions{MaxTotalRows: maxRows})
	}
	p.Query = hosts.NewQuerier(hosts.QueryDeps{}) // orders/positions/balance: unavailable until injected
	return p
}

// SubmitScriptRun queues a research/ui script run as a task-center task.
func (s *DevServer) SubmitScriptRun(ctx context.Context, req ScriptRunRequest) (*ScriptRunView, error) {
	prog := req.Program
	switch {
	case prog == nil:
		return nil, fiber.NewError(fiber.StatusBadRequest, "script program is required")
	case prog.Meta.Slot != script.SlotResearch && prog.Meta.Slot != script.SlotUI:
		return nil, fiber.NewError(fiber.StatusBadRequest, "script_run only runs research or ui scripts")
	case req.AsOfMS <= 0:
		return nil, fiber.NewError(fiber.StatusBadRequest, "asof_ms is required")
	case s.DataDir() == "":
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "dev server data directory is required")
	}
	granted := req.Granted
	if len(granted) == 0 {
		granted = []script.Capability{script.CapDataRead, script.CapQuery}
	}
	info := scriptRunInfo{Name: prog.Meta.Name, Slot: prog.Meta.Slot, Hash: prog.Hash, AsOfMS: req.AsOfMS,
		Seed: req.Seed, Params: req.Params, Granted: granted, Stage: "running"}
	reproduce, err := json.Marshal(struct { // the idempotency digest must not include time
		scriptRunInfo
		Input map[string]any `json:"input,omitempty"`
	}{info, req.Input})
	info.UpdatedAt = btime.UTCStamp()
	if err != nil {
		return nil, fiber.NewError(fiber.StatusBadRequest, "params and input must be JSON serializable")
	}
	sub, err := newMCPSubmission(scriptRunMode, req.Key, json.RawMessage(reproduce))
	if err != nil {
		return nil, err
	}
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	tx, err := sub.begin(ctx, conn.DB)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	existing, err := sub.lookup(ctx, tx)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		view := scriptRunView(existing)
		return &view, nil
	}
	if err := s.admitScriptRun(); err != nil {
		return nil, err
	}
	started := false
	defer func() {
		if !started {
			s.releaseScriptRun()
		}
	}()
	infoRaw, _ := json.Marshal(info)
	task, lease, err := s.insertMaintenanceTask(ctx, tx, ormu.AddTaskParams{
		Mode: scriptRunMode, Status: ormu.BtStatusRunning, CreateAt: info.UpdatedAt, StartAt: info.UpdatedAt,
		Strats: prog.Meta.Name, Args: string(reproduce), Config: prog.Source, Info: string(infoRaw),
	}, func(id int64) error { return sub.finish(ctx, tx, id) })
	if err != nil {
		return nil, err
	}
	started = true
	parent := s.ctx
	if parent == nil {
		parent = context.Background()
	}
	runCtx, cancel := context.WithTimeout(parent, scriptRunTimeout)
	key := scriptRunKey{s, task.ID}
	scriptRuns.Store(key, cancel)
	go func() {
		defer s.releaseScriptRun()
		defer lease.close()
		defer scriptRuns.Delete(key)
		defer cancel()
		s.executeScriptRun(runCtx, task, info, req)
	}()
	view := scriptRunView(task)
	return &view, nil
}

func (s *DevServer) executeScriptRun(ctx context.Context, task *ormu.Task, info scriptRunInfo, req ScriptRunRequest) {
	providers := s.defaultScriptProviders(req.MaxRows)
	if req.Providers != nil {
		providers = req.Providers(ctx)
	}
	began := time.Now()
	res, err := req.Program.Call(ctx, script.CallInput{
		Slot: req.Program.Meta.Slot, Input: req.Input, Params: req.Params, AsOfMS: req.AsOfMS, Seed: req.Seed,
		Timeout: scriptRunTimeout, Providers: providers, Granted: info.Granted,
	}, true) // artifacts only: effects are captured, never dispatched
	info.DurationMS = time.Since(began).Milliseconds()
	status, progress := int64(ormu.BtStatusDone), 1.0
	switch {
	case err != nil:
		status, progress = ormu.BtStatusFail, 0
		info.Stage = "failed"
		info.Error = scriptRunError(ctx, err)
	default:
		raw, jerr := json.Marshal(res)
		if jerr == nil && len(raw) > scriptRunMaxBytes {
			jerr = fmt.Errorf("result is %d bytes, above the %d byte limit", len(raw), scriptRunMaxBytes)
		}
		if jerr == nil {
			jerr = s.writeScriptRunResult(task.ID, raw)
		}
		if jerr != nil {
			status, progress = ormu.BtStatusFail, 0
			info.Stage = "failed"
			info.Error = &script.ScriptError{Kind: "limit", Message: safeTaskText(boundedDiagnostic(jerr.Error())),
				Hint: "缩小结果（少返回行/列）后重跑"}
			break
		}
		info.Stage, info.Bytes = "done", len(raw)
		_, info.Rows = splitScriptOutput(res.Output)
	}
	info.UpdatedAt = btime.UTCStamp()
	raw, _ := json.Marshal(info)
	var saveErr error
	if _, conn, openErr := s.Conn(); openErr != nil {
		saveErr = errors.New(openErr.Error())
	} else {
		defer conn.Close()
		saveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var out sql.Result
		out, saveErr = conn.ExecContext(saveCtx, `UPDATE task SET status=?, progress=?, info=?, stop_at=? WHERE id=? AND mode=? AND status=?`,
			status, progress, string(raw), info.UpdatedAt, task.ID, scriptRunMode, ormu.BtStatusRunning)
		if saveErr == nil {
			if n, _ := out.RowsAffected(); n == 0 {
				// Cancelled (or recovered) while running: the artifact is not owned by a done task.
				s.removeScriptRunResult(task.ID)
			}
		}
	}
	if saveErr != nil {
		s.logger().Error("save script task", zap.Int64("task_id", task.ID), zap.Error(saveErr))
	}
}

func scriptRunError(ctx context.Context, err error) *script.ScriptError {
	var se *script.ScriptError
	switch {
	case errors.As(err, &se):
		cp := *se
		cp.Message = safeTaskText(boundedDiagnostic(cp.Message))
		return &cp
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return &script.ScriptError{Kind: "timeout", Message: "script task timed out", Hint: "缩小数据范围或拆分任务"}
	case errors.Is(err, context.Canceled):
		return &script.ScriptError{Kind: "runtime", Message: "script task was cancelled"}
	}
	return &script.ScriptError{Kind: "runtime", Message: safeTaskText(boundedDiagnostic(err.Error()))}
}

func scriptRunPath(id int64) string { return path.Join(scriptRunDir, strconv.FormatInt(id, 10)) }

func (s *DevServer) openScriptRunRoot() (*os.Root, error) {
	return os.OpenRoot(s.DataDir())
}

func (s *DevServer) writeScriptRunResult(id int64, raw []byte) error {
	root, err := s.openScriptRunRoot()
	if err != nil {
		return err
	}
	defer root.Close()
	dir := scriptRunPath(id)
	if err = root.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp := path.Join(dir, scriptRunFile+".tmp")
	if err = root.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return root.Rename(tmp, path.Join(dir, scriptRunFile))
}

func (s *DevServer) removeScriptRunResult(id int64) {
	if root, err := s.openScriptRunRoot(); err == nil {
		defer root.Close()
		_ = root.RemoveAll(scriptRunPath(id))
	}
}

func (s *DevServer) scriptRunTask(ctx context.Context, id int64) (*ormu.Task, error) {
	if id <= 0 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid task ID")
	}
	q, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	task, err := q.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && task.Mode != scriptRunMode) {
		return nil, fiber.NewError(fiber.StatusNotFound, "script task not found")
	}
	return task, err
}

// ScriptRunStatus returns the task status and reproduction summary.
func (s *DevServer) ScriptRunStatus(ctx context.Context, id int64) (*ScriptRunView, error) {
	task, err := s.scriptRunTask(ctx, id)
	if err != nil {
		return nil, err
	}
	view := scriptRunView(task)
	return &view, nil
}

func (s *DevServer) canCancelScriptRun(id int64) bool {
	_, ok := scriptRuns.Load(scriptRunKey{s, id})
	return ok
}

// CancelScriptRun cancels a run executing in this process; the interpreter is
// interrupted through the run context.
func (s *DevServer) CancelScriptRun(ctx context.Context, id int64) (*ScriptRunView, error) {
	task, err := s.scriptRunTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if task.Status == btStatusCancelled {
		view := scriptRunView(task)
		return &view, nil
	}
	cancel, ok := scriptRuns.Load(scriptRunKey{s, id})
	if task.Status != ormu.BtStatusRunning || !ok {
		return nil, fiber.NewError(fiber.StatusConflict, "script task is not running on this server")
	}
	info := scriptRunView(task).Info
	info.Stage, info.UpdatedAt = "cancelled", btime.UTCStamp()
	raw, _ := json.Marshal(info)
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	res, err := conn.ExecContext(ctx, `UPDATE task SET status=?, info=?, stop_at=? WHERE id=? AND mode=? AND status=?`,
		btStatusCancelled, string(raw), info.UpdatedAt, id, scriptRunMode, ormu.BtStatusRunning)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, fiber.NewError(fiber.StatusConflict, "script task status changed")
	}
	cancel.(context.CancelFunc)()
	task.Status, task.Info = btStatusCancelled, string(raw)
	view := scriptRunView(task)
	return &view, nil
}

// splitScriptOutput separates the paged rows from the other protocol fields.
func splitScriptOutput(output any) (extra map[string]any, rows int) {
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

// ScriptRunResult serves a finished run in cursor pages of its `rows`; the
// other protocol fields (columns, series, markers, ...), logs and UI commands
// come with the first page only.
func (s *DevServer) ScriptRunResult(ctx context.Context, id int64, offset, limit int) (*ScriptRunPage, error) {
	if offset < 0 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "expected a nonnegative cursor")
	}
	if limit <= 0 {
		limit = 100
	}
	limit = min(limit, scriptRunPageMax)
	task, err := s.scriptRunTask(ctx, id)
	if err != nil {
		return nil, err
	}
	page := &ScriptRunPage{ScriptRunView: scriptRunView(task), Offset: offset}
	if task.Status != ormu.BtStatusDone {
		return page, nil
	}
	root, err := s.openScriptRunRoot()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	raw, err := root.ReadFile(path.Join(scriptRunPath(id), scriptRunFile))
	if err != nil {
		return nil, fiber.NewError(fiber.StatusNotFound, "script task result is not available")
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
	extra, total := splitScriptOutput(output)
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
		if size+len(rb) > scriptRunPageBytes && end > offset {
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

// installScriptTaskSubmitter registers the task tier of the script_run MCP
// tool (scriptmcp.SetTaskSubmitter) for this server.
func (s *DevServer) installScriptTaskSubmitter() {
	scriptmcp.SetTaskSubmitter(s.submitScriptTask)
}

// submitScriptTask turns a scriptmcp.RunRequest into a script_run task.
func (s *DevServer) submitScriptTask(ctx context.Context, req scriptmcp.RunRequest) (string, error) {
	env := s.scriptEnv()
	if env == nil {
		return "", fiber.NewError(fiber.StatusServiceUnavailable, "script environment is unavailable")
	}
	var engine scriptmcp.Engine = env.Engine
	if engine == nil {
		engine = scriptmcp.DefaultEngine()
	}
	source, name := req.Source, req.Name
	if source == "" {
		if name == "" || env.Store == nil {
			return "", fiber.NewError(fiber.StatusBadRequest, "provide script source or a stored script name")
		}
		v, err := env.Store.Get(ctx, name, req.Version)
		if err != nil {
			return "", fiber.NewError(fiber.StatusNotFound, "script not found: "+boundedDiagnostic(err.Error()))
		}
		source = v.Source
		if req.Hash != "" && req.Hash != v.Hash {
			return "", fiber.NewError(fiber.StatusConflict, "stored script hash differs from the pinned hash")
		}
	}
	if name == "" {
		name = "adhoc"
	}
	prog, err := engine.Compile(name, source, script.Slot(req.Slot))
	if err != nil {
		return "", err
	}
	if req.Hash != "" && req.Source != "" && req.Hash != prog.Hash {
		return "", fiber.NewError(fiber.StatusConflict, "script hash differs from the pinned hash")
	}
	granted := env.Ceiling
	if granted == nil {
		granted = []script.Capability{script.CapDataRead, script.CapQuery}
	}
	asOf := req.AsOfMS
	if asOf <= 0 {
		asOf = time.Now().UnixMilli()
		if env.Now != nil {
			asOf = env.Now().UnixMilli()
		}
	}
	key := req.IdempotencyKey
	if key == "" {
		key = fmt.Sprintf("auto-%d", time.Now().UnixNano())
	}
	run := ScriptRunRequest{Key: key, Program: prog, Params: req.Params, Input: req.Input, AsOfMS: asOf,
		Granted: granted, Providers: env.Providers}
	view, err := s.SubmitScriptRun(ctx, run)
	if err != nil {
		return "", err
	}
	return strconv.FormatInt(view.TaskID, 10), nil
}
