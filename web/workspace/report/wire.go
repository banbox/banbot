package report

import (
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormo"
)

// Wire shapes of the report operations. Paged operations embed these next to the transport's paging
// fields; json and query names are part of the Web and MCP contracts.

// ListArgs filters the backtest task list.
type ListArgs struct {
	Mode     string `json:"mode,omitempty" query:"mode" jsonschema:"Task mode, such as backtest"`
	Path     string `json:"path,omitempty" query:"path"`
	Strat    string `json:"strat,omitempty" query:"strat"`
	Period   string `json:"period,omitempty" query:"period"`
	Range    string `json:"range,omitempty" query:"range" jsonschema:"UTC date range such as 20240101-20240201"`
	MinStart int64  `json:"min_start,omitempty" query:"min_start"`
	MaxStart int64  `json:"max_start,omitempty" query:"max_start"`
	Assets   bool   `json:"assets,omitempty" query:"assets" jsonschema:"Include the card equity curves"`
	Sort     string `json:"sort,omitempty" query:"sort" jsonschema:"Order by a metric, best first, instead of newest first: steady (Steady score), sharpe or profit"`
}

// DeleteArgs names the tasks (or report directories) to delete.
type DeleteArgs struct {
	IDs    []int64  `json:"ids,omitempty" validate:"max=500"`
	Hashes []string `json:"hashes,omitempty" validate:"max=500"`
}

// NoteArgs sets the note of a task.
type NoteArgs struct {
	TaskID int64  `json:"task_id" validate:"required,gt=0"`
	Note   string `json:"note" validate:"max=2000"`
}

// TaskArgs names one backtest.
type TaskArgs struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Backtest task ID"`
}

// StratTextArgs names one strategy file saved with a report.
type StratTextArgs struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"required,gt=0"`
	Path   string `json:"path" query:"path" validate:"required"`
}

// TextOut is a text reply.
type TextOut struct {
	Data string `json:"data"`
}

// TreeOut lists the strategy files saved with a report.
type TreeOut struct {
	Files []FileNode `json:"files"`
}

// SummaryOut is the summary of the orders that pass a filter.
type SummaryOut struct {
	Data any `json:"data"`
}

// FilterArgs filters the orders of a backtest.
type FilterArgs struct {
	TaskID   int64  `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Backtest task ID"`
	Symbol   string `json:"symbol,omitempty" query:"symbol"`
	Strategy string `json:"strategy,omitempty" query:"strategy"`
	EnterTag string `json:"enter_tag,omitempty" query:"enter_tag"`
	ExitTag  string `json:"exit_tag,omitempty" query:"exit_tag"`
	StartMS  int64  `json:"start_ms,omitempty" query:"start_ms" validate:"min=0"`
	EndMS    int64  `json:"end_ms,omitempty" query:"end_ms" validate:"min=0"`
}

// Query is the order query of the filter.
func (f FilterArgs) Query() OrderQuery {
	return OrderQuery{Symbol: f.Symbol, Strategy: f.Strategy, EnterTag: f.EnterTag, ExitTag: f.ExitTag, StartMS: f.StartMS, EndMS: f.EndMS}
}

// OrdersArgs filters and sorts the orders of a backtest.
type OrdersArgs struct {
	FilterArgs
	SortField          string `json:"sort_field,omitempty" query:"sort_field" validate:"omitempty,oneof=symbol direction leverage enter_at enter_tag enter_price enter_amount exit_at exit_tag exit_price exit_amount profit"`
	SortOrder          string `json:"sort_order,omitempty" query:"sort_order" validate:"omitempty,oneof=asc desc"`
	IncludeResultIndex bool   `json:"include_result_index,omitempty" query:"include_result_index" jsonschema:"Add result_indices: the report directory index of each order"`
}

// SortedQuery is the filter with the requested sort order.
func (a OrdersArgs) SortedQuery() OrderQuery {
	q := a.Query()
	q.SortField, q.Descending = a.SortField, a.SortOrder == "desc"
	return q
}

// OrdersOut is one page of orders; Total counts every order that passed the filters.
type OrdersOut struct {
	Items         []*ormo.InOutOrder `json:"items"`
	Total         int                `json:"total"`
	ResultIndices []int              `json:"result_indices,omitempty"`
	NextCursor    string             `json:"next_cursor,omitempty"`
}

// Next lets the MCP adapter report the continuation cursor.
func (p OrdersOut) Next() string { return p.NextCursor }

// LifecycleArgs names one order of a backtest.
type LifecycleArgs struct {
	TaskID  int64 `json:"task_id" query:"task_id" validate:"gt=0"`
	OrderID int64 `json:"order_id" query:"order_id" validate:"gt=0"`
	Result  int   `json:"result,omitempty" query:"result" validate:"min=0"`
}

// LifecycleOut is the recorded events of one order.
type LifecycleOut struct {
	Events    []opt.BacktestLifecycleEvent `json:"events"`
	Truncated bool                         `json:"truncated"`
}

// LogArgs selects a replay-time window of a backtest log.
type LogArgs struct {
	TaskID  int64 `json:"task_id" query:"task_id" validate:"required,gt=0"`
	StartMS int64 `json:"start_ms,omitempty" query:"start_ms" validate:"min=0"`
	EndMS   int64 `json:"end_ms,omitempty" query:"end_ms" validate:"min=0"`
}

// LogOut is one page of log text. Pages walk backwards: next_cursor reads the text before it.
type LogOut struct {
	Data       string `json:"data"`
	Status     string `json:"status"`
	NextCursor string `json:"next_cursor,omitempty"`
}

// SignalsArgs filters the recorded signals and fills of a backtest.
type SignalsArgs struct {
	TaskID    int64  `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Backtest task ID"`
	Symbol    string `json:"symbol,omitempty" query:"symbol"`
	Timeframe string `json:"timeframe,omitempty" query:"timeframe"`
	StartMS   int64  `json:"start_ms,omitempty" query:"start_ms" validate:"min=0" jsonschema:"Inclusive event timestamp in milliseconds"`
	EndMS     int64  `json:"end_ms,omitempty" query:"end_ms" validate:"min=0" jsonschema:"Exclusive event timestamp in milliseconds"`
}

// SignalsOut is one page of signals and fills.
type SignalsOut struct {
	Available  bool                          `json:"available"`
	Version    int                           `json:"version,omitempty"`
	Items      []orders.BacktestSignalRecord `json:"items"`
	NextCursor string                        `json:"next_cursor,omitempty"`
}

// Next lets the MCP adapter report the continuation cursor.
func (p SignalsOut) Next() string { return p.NextCursor }

// PersistentTask names one persistent task in an MCP tool call.
type PersistentTask struct {
	TaskID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Persistent task ID"`
}

// Wire shapes of the MCP backtest management tools.

// MCPNoteArgs sets the note of a task.
type MCPNoteArgs struct {
	PersistentTask
	Note string `json:"note" validate:"max=2000" jsonschema:"New note text, at most 2000 characters. Empty clears the note"`
	Key  string `json:"idempotency_key" validate:"required,max=128"`
}

// MCPDeleteArgs deletes finished backtests; without Confirm it only lists the targets.
type MCPDeleteArgs struct {
	TaskIDs   []int64 `json:"task_ids" validate:"required,min=1,max=50,unique,dive,gt=0" jsonschema:"1 to 50 finished backtest task IDs"`
	Confirm   bool    `json:"confirm,omitempty" jsonschema:"Rejected from MCP clients; only the built-in assistant sets it after the user agreed"`
	ConfirmID string  `json:"confirm_id,omitempty" validate:"max=64" jsonschema:"ID of the confirmation the user approved in the Web UI"`
	Key       string  `json:"idempotency_key" validate:"required,max=128"`
}

// MCPBenchmarkArgs compares a backtest with buy-and-hold.
type MCPBenchmarkArgs struct {
	PersistentTask
	Symbol string `json:"symbol,omitempty" validate:"max=100" jsonschema:"Benchmark symbol; defaults to the report's own"`
}

// MCPListArgs filters the backtest list of the MCP tool.
type MCPListArgs struct {
	Strategy string `json:"strategy,omitempty" validate:"max=200"`
	Period   string `json:"period,omitempty" validate:"max=100"`
	Sort     string `json:"sort,omitempty" validate:"omitempty,oneof=steady sharpe profit" jsonschema:"Order by a metric, best first, instead of newest first: steady (Steady score, how steadily the equity rises), sharpe or profit"`
}

// MCPLogArgs searches a backtest log.
type MCPLogArgs struct {
	PersistentTask
	Query string `json:"query,omitempty" validate:"max=500" jsonschema:"Literal substring a line must contain"`
}

// ConfirmOut is the reply of a destructive tool: the plan and the pending confirmation until the call is
// approved, the result after.
type ConfirmOut struct {
	ConfirmationRequired bool           `json:"confirmation_required,omitempty"`
	Next                 string         `json:"next,omitempty"`
	Action               string         `json:"action,omitempty"`
	ConfirmID            string         `json:"confirm_id,omitempty"`
	ConfirmURL           string         `json:"confirm_url,omitempty"`
	ExpiresAtMS          int64          `json:"expires_at_ms,omitempty"`
	Preview              map[string]any `json:"preview,omitempty"`
}

// DeleteTarget is one task a delete would remove.
type DeleteTarget struct {
	TaskID int64  `json:"task_id"`
	Stage  string `json:"stage"`
	Note   string `json:"note"`
}

// DeleteReportsOut lists the targets of a delete, or its counts once confirmed.
type DeleteReportsOut struct {
	ConfirmOut
	Targets []DeleteTarget `json:"targets,omitempty"`
	Success int            `json:"success"`
	Fail    int            `json:"fail"`
}
