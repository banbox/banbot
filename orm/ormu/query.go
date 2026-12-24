package ormu

import (
	"context"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/sqlitex"

	"github.com/banbox/banexg/errs"
)

type FindTasksParams struct {
	Mode     string `json:"mode"`     // 可选的模式筛选
	Path     string `json:"path"`     // 可选的路径筛选
	Status   int64  `json:"status"`   // 可选的状态筛选
	Strat    string `json:"strat"`    // 可选的策略筛选（模糊匹配）
	Period   string `json:"period"`   // 可选的周期筛选（模糊匹配）
	StartAt  int64  `json:"startAt"`  // 可选的开始时间精确匹配
	StopAt   int64  `json:"stopAt"`   // 可选的结束时间精确匹配
	MinStart int64  `json:"minStart"` // 可选的最小开始时间
	MaxStart int64  `json:"maxStart"` // 可选的最大开始时间
	MaxID    int64  `json:"maxId"`    // 可选的最大ID筛选
	Limit    int64  `json:"limit"`    // 限制返回数量
	// Sort orders by a metric, best first, instead of newest first: TaskSortSteady, TaskSortSharpe or
	// TaskSortProfit. Rows without the metric come last. Offset skips rows (the paging of a sorted list).
	Sort   string `json:"sort"`
	Offset int64  `json:"offset"`
}

// Sort keys of FindTasksParams.Sort.
const (
	TaskSortSteady = "steady"
	TaskSortSharpe = "sharpe"
	TaskSortProfit = "profit"
)

// taskSortExpr are the ORDER BY expressions of the sort keys. The Steady score lives in the info JSON (steadyScore),
// which is plain text on some failed rows.
var taskSortExpr = map[string]string{
	TaskSortSteady: sortMetric("CASE WHEN json_valid(info) THEN json_extract(info, '$.steadyScore') END"),
	TaskSortSharpe: sortMetric("sharpe"),
	TaskSortProfit: sortMetric("profit_rate"),
}

// sortMetric ranks only finished runs that processed candles: a run over no data has no metric and sorts last.
func sortMetric(expr string) string {
	return "CASE WHEN status != 3 THEN NULL WHEN CASE WHEN json_valid(info) THEN json_extract(info, '$.barNum') END = 0 THEN NULL ELSE " + expr + " END"
}

// ValidTaskSort reports whether sort is empty or a known sort key.
func ValidTaskSort(sort string) bool {
	_, ok := taskSortExpr[sort]
	return sort == "" || ok
}

func (q *Queries) FindTasks(ctx context.Context, arg FindTasksParams) ([]*Task, *errs.Error) {
	var b strings.Builder
	b.WriteString(`SELECT id, mode, args, config, path, strats, periods, pairs, 
		create_at, start_at, stop_at, status, progress, order_num, profit_rate, win_rate, max_drawdown, sharpe, info, note 
		FROM task WHERE 1=1 `)

	// 使用通用构建器减少重复代码
	params, paramCount := sqlitex.BuildQuery(&b, nil, 1, []sqlitex.IfParam{
		{Cond: arg.Mode != "", Val: arg.Mode, Tpl: "AND mode = $%d "},
		{Cond: arg.Path != "", Val: arg.Path, Tpl: "AND path = $%d "},
		{Cond: arg.Status > 0, Val: arg.Status, Tpl: "AND status = $%d "},
		{Cond: arg.Strat != "", Val: "%" + arg.Strat + "%", Tpl: "AND strats LIKE $%d "},
		{Cond: arg.Period != "", Val: "%" + arg.Period + "%", Tpl: "AND periods LIKE $%d "},
		{Cond: arg.StartAt > 0, Val: arg.StartAt, Tpl: "AND start_at = $%d "},
		{Cond: arg.StopAt > 0, Val: arg.StopAt, Tpl: "AND stop_at = $%d "},
		{Cond: arg.MinStart > 0, Val: arg.MinStart, Tpl: "AND start_at >= $%d "},
		{Cond: arg.MaxStart > 0, Val: arg.MaxStart, Tpl: "AND start_at <= $%d "},
		{Cond: arg.MaxID > 0, Val: arg.MaxID, Tpl: "AND id < $%d "},
	})

	if expr, ok := taskSortExpr[arg.Sort]; ok {
		b.WriteString("ORDER BY " + expr + " DESC NULLS LAST, id DESC ")
	} else {
		b.WriteString("ORDER BY id DESC ")
	}

	// LIMIT 也通过构建器添加；OFFSET 需要 LIMIT（-1 表示不限）
	limit := arg.Limit
	if limit <= 0 && arg.Offset > 0 {
		limit = -1
	}
	params, _ = sqlitex.BuildQuery(&b, params, paramCount, []sqlitex.IfParam{
		{Cond: limit != 0, Val: limit, Tpl: "LIMIT $%d "},
		{Cond: arg.Offset > 0, Val: arg.Offset, Tpl: "OFFSET $%d"},
	})

	// 执行查询
	rows, err := q.db.QueryContext(ctx, b.String(), params...)
	if err != nil {
		return nil, errs.New(core.ErrDbReadFail, err)
	}
	defer rows.Close()

	var items []*Task
	for rows.Next() {
		var i Task
		if err = rows.Scan(
			&i.ID,
			&i.Mode,
			&i.Args,
			&i.Config,
			&i.Path,
			&i.Strats,
			&i.Periods,
			&i.Pairs,
			&i.CreateAt,
			&i.StartAt,
			&i.StopAt,
			&i.Status,
			&i.Progress,
			&i.OrderNum,
			&i.ProfitRate,
			&i.WinRate,
			&i.MaxDrawdown,
			&i.Sharpe,
			&i.Info,
			&i.Note,
		); err != nil {
			return nil, errs.New(core.ErrDbReadFail, err)
		}
		items = append(items, &i)
	}

	if err = rows.Close(); err != nil {
		return nil, errs.New(core.ErrDbReadFail, err)
	}
	if err = rows.Err(); err != nil {
		return nil, errs.New(core.ErrDbReadFail, err)
	}

	return items, nil
}
