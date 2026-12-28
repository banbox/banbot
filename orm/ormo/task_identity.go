package ormo

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The history of a live run belongs to one task of the order database (orders_<bot>.db):
//
//   - a real run (prod, test) uses "<bot>/<account>";
//   - a dry run uses the task "<bot>" for one account, its owner, recorded in bottask.info, and
//     "dry_run:<bot>/<account>" for every other one.
//
// A task "<bot>" without an owner comes from a version in which the accounts of a dry run shared it. It goes to the
// first account, in name order, that has orders in it, else to the first account of the run. Nothing moves: the
// other accounts start a new history and the rows stay where they are.

const dryTaskPrefix = "dry_run:"

// TaskOwner is what bottask.info of a dry-run task "<bot>" records.
type TaskOwner struct {
	Account string `json:"account,omitempty"`
	// SharedSince is set on a task that several accounts had written to before it got its owner: the time (ms) it
	// got one. Rows from before may belong to other accounts, so reads of the task filter by account.
	SharedSince int64 `json:"shared_since,omitempty"`
}

// Owner reads the owner record of the task; zero for a task without one.
func (t *BotTask) Owner() TaskOwner {
	var owner TaskOwner
	if t != nil && t.Info != "" {
		_ = json.Unmarshal([]byte(t.Info), &owner)
	}
	return owner
}

// DryRunTaskName is the task of a dry-run account that does not own the task named after the bot.
func DryRunTaskName(bot, account string) string {
	return dryTaskPrefix + bot + "/" + account
}

func liveTask(ctx context.Context, q *Queries, name string) (*BotTask, error) {
	task, err := q.FindTask(ctx, FindTaskParams{Mode: core.RunModeLive, Name: name})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return task, err
}

// FindLiveTask looks up the task that holds the history of an account without creating or claiming one; nil when
// the account has none. A dry-run account may get the task named after the bot although it is not its owner, when
// that task holds shared history: the caller then filters by account.
func FindLiveTask(ctx context.Context, q *Queries, bot, account string, real bool) (*BotTask, error) {
	if real {
		return liveTask(ctx, q, bot+"/"+account)
	}
	task, err := liveTask(ctx, q, DryRunTaskName(bot, account))
	if err != nil || task != nil {
		return task, err
	}
	task, err = liveTask(ctx, q, bot)
	if err != nil || task == nil {
		return nil, err
	}
	if owner := task.Owner(); owner.Account != "" && owner.Account != account && owner.SharedSince == 0 {
		return nil, nil
	}
	return task, nil
}

// InitLiveTasksWithState finds or creates the history task of each account and registers it in state. The whole
// lookup is one write transaction, so accounts and processes that start together agree on the result. Pass every
// account of a dry run at once: which of them owns an ownerless task depends on the set.
func InitLiveTasksWithState(ctx context.Context, state *OrderState, accounts []string, name string, real bool) *errs.Error {
	_, conn, err := state.Conn(ctx, true)
	if err != nil {
		return err
	}
	defer conn.Close()
	accounts = slices.Clone(accounts)
	slices.Sort(accounts)
	accounts = slices.Compact(accounts)
	var tasks map[string]*BotTask
	var notes []func()
	txErr := sqlitex.WithImmediateTx(ctx, conn.DB, 30*time.Second, func(tx *sql.Conn) error {
		tasks, notes = map[string]*BotTask{}, nil
		q := New(tx)
		add := func(taskName, info string) (*BotTask, error) {
			now := state.TimeMS()
			return q.AddTask(ctx, AddTaskParams{Mode: core.RunModeLive, Name: taskName, CreateAt: now, StartAt: now, Info: info})
		}
		if !real {
			return assignDryTasks(ctx, tx, q, state.TimeMS(), name, accounts, tasks, add, &notes)
		}
		for _, account := range accounts {
			task, err := liveTask(ctx, q, name+"/"+account)
			if err == nil && task == nil {
				task, err = add(name+"/"+account, "")
			}
			if err != nil {
				return err
			}
			tasks[account] = task
		}
		return nil
	})
	if txErr != nil {
		return errs.New(core.ErrDbExecFail, txErr)
	}
	for _, account := range accounts {
		state.SetTask(account, tasks[account])
	}
	for _, note := range notes {
		note()
	}
	return nil
}

func assignDryTasks(ctx context.Context, tx *sql.Conn, q *Queries, nowMS int64, bot string, accounts []string,
	tasks map[string]*BotTask, add func(string, string) (*BotTask, error), notes *[]func()) error {
	var missing []string
	for _, account := range accounts {
		task, err := liveTask(ctx, q, DryRunTaskName(bot, account))
		if err != nil {
			return err
		}
		if task != nil {
			tasks[account] = task
		} else {
			missing = append(missing, account)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	base, err := liveTask(ctx, q, bot)
	if err != nil {
		return err
	}
	owner := base.Owner()
	// hasData tells whether the bot's task had history before this start.
	hasData := false
	if base != nil {
		var named []string
		if named, hasData, err = taskAccounts(ctx, tx, base.ID); err != nil {
			return err
		}
		if owner.Account == "" {
			owner.Account = missing[0]
			if i := slices.IndexFunc(missing, func(a string) bool { return slices.Contains(named, a) }); i >= 0 {
				owner.Account = missing[i]
			}
			if len(accounts) > 1 && hasData {
				owner.SharedSince = nowMS
			}
			info, err := json.Marshal(owner)
			if err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, "update bottask set info=? where id=?", string(info), base.ID); err != nil {
				return err
			}
			base.Info = string(info)
			if owner.SharedSince > 0 {
				account, others := owner.Account, strings.Join(slices.DeleteFunc(slices.Clone(accounts), func(a string) bool { return a == owner.Account }), ",")
				*notes = append(*notes, func() {
					log.Info("dry-run history was shared by the accounts of this bot: it stays with one account, the others start a new one",
						zap.String("bot", bot), zap.String("keeps", account), zap.String("start_new", others))
				})
			}
		}
	} else {
		owner = TaskOwner{Account: missing[0]}
		info, err := json.Marshal(owner)
		if err != nil {
			return err
		}
		if base, err = add(bot, string(info)); err != nil {
			return err
		}
	}
	for _, account := range missing {
		if account == owner.Account {
			tasks[account] = base
			continue
		}
		task, err := add(DryRunTaskName(bot, account), "")
		if err != nil {
			return err
		}
		tasks[account] = task
		if hasData {
			*notes = append(*notes, func() {
				log.Info("new dry-run history for account: the earlier history of the bot belongs to another account",
					zap.String("bot", bot), zap.String("account", account), zap.String("earlier_owner", owner.Account))
			})
		}
	}
	return nil
}

// taskAccounts returns the accounts named by the archive keys of a task's orders, and whether the task holds any
// order or equity snapshot.
func taskAccounts(ctx context.Context, tx *sql.Conn, taskID int64) ([]string, bool, error) {
	rows, err := tx.QueryContext(ctx, "select case when json_valid(info) then json_extract(info,'$."+OdInfoArchiveKey+
		"') end from iorder where task_id=?", taskID)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var named []string
	hasData := false
	for rows.Next() {
		var key sql.NullString
		if err = rows.Scan(&key); err != nil {
			return nil, false, err
		}
		hasData = true
		if account := ArchiveKeyAccount(key.String); account != "" && !slices.Contains(named, account) {
			named = append(named, account)
		}
	}
	if err = rows.Err(); err != nil || hasData {
		return named, hasData, err
	}
	var tables int
	err = tx.QueryRowContext(ctx, "select count(*) from sqlite_schema where type='table' and name='equity_snapshot'").Scan(&tables)
	if err != nil || tables == 0 {
		return named, false, err
	}
	err = tx.QueryRowContext(ctx, "select exists(select 1 from equity_snapshot where task_id=?)", taskID).Scan(&hasData)
	return named, hasData, err
}
