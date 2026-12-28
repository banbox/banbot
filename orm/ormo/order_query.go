package ormo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

func (q *Queries) getIOrders(ctx context.Context, sql string, args []interface{}) ([]*IOrder, *errs.Error) {
	rows, err_ := q.db.QueryContext(ctx, sql, args...)
	if err_ != nil {
		return nil, errs.New(core.ErrDbReadFail, err_)
	}
	defer rows.Close()
	var res = make([]*IOrder, 0, 4)
	for rows.Next() {
		var iod IOrder
		err_ = rows.Scan(
			&iod.ID,
			&iod.TaskID,
			&iod.Symbol,
			&iod.Sid,
			&iod.Timeframe,
			&iod.Short,
			&iod.Status,
			&iod.EnterTag,
			&iod.InitPrice,
			&iod.QuoteCost,
			&iod.ExitTag,
			&iod.Leverage,
			&iod.EnterAt,
			&iod.ExitAt,
			&iod.Strategy,
			&iod.StgVer,
			&iod.MaxPftRate,
			&iod.MaxDrawDown,
			&iod.ProfitRate,
			&iod.Profit,
			&iod.Info,
		)
		if err_ != nil {
			return nil, errs.New(core.ErrDbReadFail, err_)
		}
		res = append(res, &iod)
	}
	if err_ = rows.Err(); err_ != nil {
		return nil, errs.New(core.ErrDbReadFail, err_)
	}
	if err_ = ctx.Err(); err_ != nil {
		return nil, errs.New(core.ErrDbReadFail, err_)
	}
	return res, nil
}

func (q *Queries) getExOrders(ctx context.Context, sql string, args []interface{}) ([]*ExOrder, *errs.Error) {
	rows, err_ := q.db.QueryContext(ctx, sql, args...)
	if err_ != nil {
		return nil, errs.New(core.ErrDbReadFail, err_)
	}
	defer rows.Close()
	var res = make([]*ExOrder, 0, 4)
	for rows.Next() {
		var iod ExOrder
		err_ = rows.Scan(
			&iod.ID,
			&iod.TaskID,
			&iod.InoutID,
			&iod.Symbol,
			&iod.Enter,
			&iod.OrderType,
			&iod.OrderID,
			&iod.Side,
			&iod.CreateAt,
			&iod.Price,
			&iod.Average,
			&iod.Amount,
			&iod.Filled,
			&iod.Status,
			&iod.Fee,
			&iod.FeeQuote,
			&iod.FeeType,
			&iod.UpdateAt,
		)
		if err_ != nil {
			return nil, errs.New(core.ErrDbReadFail, err_)
		}
		res = append(res, &iod)
	}
	if err_ = rows.Err(); err_ != nil {
		return nil, errs.New(core.ErrDbReadFail, err_)
	}
	if err_ = ctx.Err(); err_ != nil {
		return nil, errs.New(core.ErrDbReadFail, err_)
	}
	return res, nil
}

type GetHistOrdersArgs struct {
	Strategy    string
	Pairs       []string // symbols (display filter); use Sids to name instruments
	Sids        []int32  // instruments (orm.Instrument.ID); one symbol in two markets is two sids
	TimeFrame   string
	TaskID      int64 // 0 represents all,>0 represents specified task 0表示所有，>0表示指定任务
	Dirt        int   // core.OdDirtLong/core.OdDirtShort/core.OdDirtBoth
	EnterTag    string
	ExitTag     string
	CloseAfter  int64 // Start timestamp 开始时间戳
	CloseBefore int64 // End timestamp 结束时间戳
	Limit       int
	AfterID     int  // position means after; negative means before
	IDAsc       bool // sort by ID asc(default: desc)
}

type GetOrdersArgs struct {
	Strategy    string
	Pairs       []string // symbols (display filter); use Sids to name instruments
	Sids        []int32  // instruments (orm.Instrument.ID); one symbol in two markets is two sids
	TimeFrame   string
	TaskID      int64 // 0 represents all,>0 represents specified task 0表示所有，>0表示指定任务
	Dirt        int   // core.OdDirtLong/core.OdDirtShort/core.OdDirtBoth
	EnterTag    string
	ExitTag     string
	CloseAfter  int64 // Start timestamp 开始时间戳
	CloseBefore int64 // End timestamp 结束时间戳
	Limit       int
	AfterID     int // position means after; negative means before
	MaxRows     int // Fail above this many matching parent rows or twice as many exchange rows.
	// Account leaves out the rows whose archive key names another account; rows without a key are kept.
	Account string

	// earlier is filled by GetOrders from the task, see taskHistory.
	earlier taskHistory

	Status  int // 0 represents all, 1 represents open interest, 2 represents historical orders 0表示所有，1表示未平仓，2表示历史订单
	OrderBy string
}

var ErrOrderReadLimit = errors.New("order history exceeds the row limit")

// accountCondition leaves out the rows whose archive key ("venue|account|settlement|strategy|lot", see
// ArchiveKeyAccount) names another account than parameter n; rows without a key are kept.
func accountCondition(n int) string {
	key := archiveKeyExpr
	return fmt.Sprintf(" and coalesce(substr(%[1]s, instr(%[1]s,'|')+1, length($%[2]v)+1), $%[2]v||'|') = $%[2]v||'|' ", key, n)
}

const archiveKeyExpr = "case when json_valid(info) then json_extract(info,'$." + OdInfoArchiveKey + "') end"

// archiveAccountIs holds for a row whose archive key names the account given by the SQL expression.
func archiveAccountIs(account string) string {
	return fmt.Sprintf("substr(%[1]s, instr(%[1]s,'|')+1, length(%[2]s)+1) = %[2]s||'|'", archiveKeyExpr, account)
}

// taskHistory is where the orders of a task's history are: the task itself and, for the task of a dry-run account
// that had orders in the bot's task before it got its own (TaskOwner.EarlierTask), that account's rows there.
type taskHistory struct {
	task, earlier int64
	account       string
}

// historyOf reads the history of a task; a task the database does not hold has only itself.
func (q *Queries) historyOf(ctx context.Context, taskID int64) (taskHistory, *errs.Error) {
	res := taskHistory{task: taskID}
	if taskID <= 0 {
		return res, nil
	}
	task, err := q.GetTask(ctx, taskID)
	if errors.Is(err, sql.ErrNoRows) {
		return res, nil
	} else if err != nil {
		return res, errs.New(core.ErrDbReadFail, err)
	}
	owner := task.Owner()
	res.earlier, res.account = owner.EarlierTask, owner.Account
	return res, nil
}

// condition is the "and ..." of the history over rows with task_id and info, numbering its parameters after params.
func (h taskHistory) condition(params []any) (string, []any) {
	n := len(params) + 1
	if h.earlier <= 0 {
		return fmt.Sprintf("and task_id=$%v ", n), append(params, h.task)
	}
	return fmt.Sprintf("and task_id in ($%[1]v,$%[2]v) and (task_id=$%[1]v or %[3]s) ", n, n+1,
		archiveAccountIs(fmt.Sprintf("$%v", n+2))), append(params, h.task, h.earlier, h.account)
}

// AccountTaskPairs is GetTaskPairs over the whole history of a task, of one account of a shared one ("" = all).
// unattributed reports that a matching closed row names no account, when an account is given.
func (q *Queries) AccountTaskPairs(ctx context.Context, arg GetTaskPairsParams, account string) (pairs []string, unattributed bool, err_ *errs.Error) {
	history, err_ := q.historyOf(ctx, arg.TaskID)
	if err_ != nil {
		return nil, false, err_
	}
	condition, params := history.condition([]any{arg.EnterAt, arg.EnterAt_2})
	if account != "" {
		condition, params = condition+accountCondition(len(params)+1), append(params, account)
	}
	text := fmt.Sprintf("select symbol, max(status>=%d and %s is null) from iorder where enter_at>=$1 and enter_at<=$2 %s group by symbol order by symbol",
		InOutStatusFullExit, archiveKeyExpr, condition)
	rows, err := q.db.QueryContext(ctx, text, params...)
	if err != nil {
		return nil, false, errs.New(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	pairs = []string{}
	for rows.Next() {
		var symbol string
		var keyless bool
		if err = rows.Scan(&symbol, &keyless); err != nil {
			return nil, false, errs.New(core.ErrDbReadFail, err)
		}
		pairs, unattributed = append(pairs, symbol), unattributed || keyless && account != ""
	}
	if err = rows.Err(); err != nil {
		return nil, false, errs.New(core.ErrDbReadFail, err)
	}
	return pairs, unattributed, nil
}

func (a GetOrdersArgs) history() taskHistory {
	if a.earlier.task == a.TaskID {
		return a.earlier
	}
	return taskHistory{task: a.TaskID}
}

// iorderQuery plans the read of the order rows matching args: the statement and its parameters. Pure.
func iorderQuery(args GetOrdersArgs) (string, []interface{}) {
	var b strings.Builder
	b.WriteString("select ")
	b.WriteString(iOrderFields)
	b.WriteString(" from iorder where 1=1 ")
	sqlParams := make([]interface{}, 0, 2)
	if args.TaskID > 0 {
		var condition string
		condition, sqlParams = args.history().condition(sqlParams)
		b.WriteString(condition)
	}
	if args.AfterID > 0 {
		b.WriteString(fmt.Sprintf(" and id > $%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.AfterID)
		args.OrderBy = "id asc"
	} else if args.AfterID < 0 {
		b.WriteString(fmt.Sprintf(" and id < $%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, -args.AfterID)
		args.OrderBy = "id desc"
	}
	if args.Status >= 1 {
		rel := "<"
		if args.Status == 2 {
			rel = "="
		}
		b.WriteString(fmt.Sprintf("and status%v$%v ", rel, len(sqlParams)+1))
		sqlParams = append(sqlParams, InOutStatusFullExit)
	}
	if args.Strategy != "" {
		b.WriteString(fmt.Sprintf("and strategy=$%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.Strategy)
	}
	if len(args.Pairs) == 1 {
		b.WriteString(fmt.Sprintf("and symbol=$%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.Pairs[0])
	} else if len(args.Pairs) > 1 {
		b.WriteString("and symbol in(")
		for i, pair := range args.Pairs {
			isLast := i == len(args.Pairs)-1
			b.WriteString(fmt.Sprintf("$%v", len(sqlParams)+1))
			if !isLast {
				b.WriteString(",")
			}
			sqlParams = append(sqlParams, pair)
		}
		b.WriteString(") ")
	}
	if len(args.Sids) > 0 {
		b.WriteString("and sid in(")
		for i, sid := range args.Sids {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(fmt.Sprintf("$%v", len(sqlParams)+1))
			sqlParams = append(sqlParams, int64(sid))
		}
		b.WriteString(") ")
	}
	if args.TimeFrame != "" {
		b.WriteString(fmt.Sprintf("and timeframe=$%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.TimeFrame)
	}
	if args.Dirt != 0 {
		b.WriteString(fmt.Sprintf("and short=$%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.Dirt == core.OdDirtShort)
	}
	if args.CloseAfter > 0 {
		b.WriteString(fmt.Sprintf("and exit_at >= $%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.CloseAfter)
	}
	if args.CloseBefore > 0 {
		b.WriteString(fmt.Sprintf("and exit_at < $%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.CloseBefore)
	}
	if args.EnterTag != "" {
		b.WriteString(fmt.Sprintf("and enter_tag=$%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.EnterTag)
	}
	if args.ExitTag != "" {
		b.WriteString(fmt.Sprintf("and exit_tag=$%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, args.ExitTag)
	}
	if args.Account != "" {
		b.WriteString(accountCondition(len(sqlParams) + 1))
		sqlParams = append(sqlParams, args.Account)
	}
	if args.OrderBy == "" {
		args.OrderBy = "id desc"
	}
	b.WriteString("order by " + args.OrderBy)
	limit := args.Limit
	if args.MaxRows > 0 && (limit <= 0 || limit > args.MaxRows) {
		limit = args.MaxRows + 1
	}
	if limit > 0 {
		b.WriteString(fmt.Sprintf(" limit $%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, limit)
	}
	return b.String(), sqlParams
}

// exorderQuery plans the read of the exchange legs of the orders iorderIDs: the statement and its parameters. Pure.
func exorderQuery(args GetOrdersArgs, iorderIDs []int64) (string, []interface{}) {
	var b strings.Builder
	b.WriteString("select ")
	b.WriteString(exOrderFields)
	b.WriteString(" from exorder where 1=1 ")
	sqlParams := make([]interface{}, 0, 2)
	if h := args.history(); h.task > 0 && h.earlier > 0 {
		b.WriteString(fmt.Sprintf("and task_id in ($%v,$%v) ", len(sqlParams)+1, len(sqlParams)+2))
		sqlParams = append(sqlParams, h.task, h.earlier)
	} else if h.task > 0 {
		b.WriteString(fmt.Sprintf("and task_id=$%v ", len(sqlParams)+1))
		sqlParams = append(sqlParams, h.task)
	}
	b.WriteString("and inout_id in (")
	for i, id := range iorderIDs {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(fmt.Sprintf("$%v", len(sqlParams)+1))
		sqlParams = append(sqlParams, id)
	}
	b.WriteString(")")
	if args.MaxRows > 0 {
		b.WriteString(fmt.Sprintf(" limit $%v", len(sqlParams)+1))
		sqlParams = append(sqlParams, 2*args.MaxRows+1)
	}
	return b.String(), sqlParams
}

// GetOrders reads the orders matching args with their legs: the order rows first, then the exchange
// legs of those rows, which are attached to their order.
func (q *Queries) GetOrders(ctx context.Context, args GetOrdersArgs) ([]*InOutOrder, *errs.Error) {
	if args.TaskID < 0 {
		return nil, nil
	}
	history, err := q.historyOf(ctx, args.TaskID)
	if err != nil {
		return nil, err
	}
	args.earlier = history
	sqlText, sqlParams := iorderQuery(args)
	iorders, err := q.getIOrders(ctx, sqlText, sqlParams)
	if err != nil || len(iorders) == 0 {
		return nil, err
	}
	if args.MaxRows > 0 && len(iorders) > args.MaxRows {
		return nil, errs.New(core.ErrDbReadFail, ErrOrderReadLimit)
	}
	itemMap := make(map[int64]*InOutOrder)
	res := make([]*InOutOrder, 0, len(iorders))
	ids := make([]int64, 0, len(iorders))
	for _, od := range iorders {
		if err := ctx.Err(); err != nil {
			return nil, errs.New(core.ErrDbReadFail, err)
		}
		iod := &InOutOrder{
			IOrder: od,
		}
		iod.loadInfo()
		res = append(res, iod)
		itemMap[od.ID] = iod
		ids = append(ids, od.ID)
	}
	sqlText, sqlParams = exorderQuery(args, ids)
	exOrders, err := q.getExOrders(ctx, sqlText, sqlParams)
	if err != nil {
		return nil, err
	}
	if args.MaxRows > 0 && len(exOrders) > 2*args.MaxRows {
		return nil, errs.New(core.ErrDbReadFail, ErrOrderReadLimit)
	}
	for _, od := range exOrders {
		iod, ok := itemMap[od.InoutID]
		if !ok {
			continue
		}
		if od.Enter {
			iod.Enter = od
		} else {
			iod.Exit = od
		}
	}
	result := make([]*InOutOrder, 0, len(iorders))
	for _, od := range res {
		if od.Enter != nil {
			result = append(result, od)
		}
	}
	return result, nil
}

// deleteExOrderById deletes an exorder record by ID
func (q *Queries) deleteExOrderById(ctx context.Context, exId int64) *errs.Error {
	if exId == 0 {
		return nil
	}
	sql := fmt.Sprintf("delete from exorder where id=%v", exId)
	_, err_ := q.db.ExecContext(ctx, sql)
	if err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	return nil
}

// deleteIOrderById deletes an iorder record by ID
func (q *Queries) deleteIOrderById(ctx context.Context, iorderId int64) *errs.Error {
	if iorderId == 0 {
		return nil
	}
	sql := fmt.Sprintf("delete from iorder where id=%v", iorderId)
	_, err_ := q.db.ExecContext(ctx, sql)
	if err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	return nil
}

func (q *Queries) DelOrder(ctx context.Context, od *InOutOrder) *errs.Error {
	if od == nil || od.ID == 0 {
		return nil
	}
	state := od.orderState()
	openOds, lock := state.GetOpenODs(state.GetTaskAcc(od.TaskID))
	lock.Lock()
	delete(openOds, od.ID)
	lock.Unlock()
	// The setting has been completed to prevent incorrect usage elsewhere
	// 设置已完成，防止其他地方错误使用
	od.Status = InOutStatusDelete
	err := q.deleteIOrderById(ctx, od.ID)
	if err != nil {
		return err
	}
	if od.Enter != nil && od.Enter.ID > 0 {
		err = q.deleteExOrderById(ctx, od.Enter.ID)
		if err != nil {
			return err
		}
	}
	if od.Exit != nil && od.Exit.ID > 0 {
		return q.deleteExOrderById(ctx, od.Exit.ID)
	}
	return nil
}

/*
GetHistOrderTfs
Retrieve the specified task and the latest usage time period of the specified policy
获取指定任务，指定策略的最新使用的时间周期
*/
func (q *Queries) GetHistOrderTfs(ctx context.Context, taskId int64, stagy string) (map[string]string, *errs.Error) {
	sqlStr := fmt.Sprintf("select DISTINCT symbol,timeframe from iorder where task_id=%v and strategy=? ORDER BY symbol, enter_at DESC", taskId)
	rows, err_ := q.db.QueryContext(ctx, sqlStr, stagy)
	if err_ != nil {
		return nil, errs.New(core.ErrDbReadFail, err_)
	}
	defer rows.Close()
	var result = make(map[string]string)
	for rows.Next() {
		var symbol, timeFrame string
		err_ = rows.Scan(&symbol, &timeFrame)
		if err_ != nil {
			return result, errs.New(core.ErrDbReadFail, err_)
		}
		result[symbol] = timeFrame
	}
	return result, nil
}
