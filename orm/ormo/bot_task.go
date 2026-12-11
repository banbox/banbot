package ormo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// InitTasksWithState installs in-memory task identities into an explicit
// runtime order state. Negative IDs are intentionally local-only: they keep
// simulated task identity independent from the process-wide legacy registry
// while remaining distinct for every account in one runtime.
func InitTasksWithState(state *OrderState, accounts []string, mode string, startAt, stopAt int64, showLog bool) *errs.Error {
	if state == nil {
		return errs.NewMsg(errs.CodeParamRequired, "order state is required")
	}
	if len(accounts) == 0 {
		accounts = []string{"default"}
	}
	accounts = append([]string(nil), accounts...)
	sort.Strings(accounts)
	nextID := int64(-1)
	ids := make([]string, 0, len(accounts))
	for _, account := range accounts {
		if account == "" || state.GetTask(account) != nil {
			continue
		}
		for state.GetTaskAcc(nextID) != "" {
			nextID--
		}
		task := &BotTask{ID: nextID, Mode: mode, CreateAt: state.TimeMS(), StartAt: startAt, StopAt: stopAt}
		state.SetTask(account, task)
		ids = append(ids, fmt.Sprintf("%s:%v", account, task.ID))
		nextID--
	}
	if showLog && len(ids) > 0 {
		log.Info("init runtime tasks ok", zap.String("ids", strings.Join(ids, ", ")))
	}
	return nil
}

// InitTaskWithState is the single-account compatibility wrapper around
// InitTasksWithState.
func InitTaskWithState(state *OrderState, account, mode string, startAt, stopAt int64, showLog bool) *errs.Error {
	if account == "" {
		account = "default"
	}
	return InitTasksWithState(state, []string{account}, mode, startAt, stopAt, showLog)
}

func InitLiveTasksWithState(state *OrderState, accounts []string, name string, real bool) *errs.Error {
	sess, conn, err := state.Conn(true)
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx := context.Background()
	for _, account := range accounts {
		taskName := name
		if real {
			taskName += "/" + account
		}
		task, queryErr := sess.FindTask(ctx, FindTaskParams{Mode: core.RunModeLive, Name: taskName})
		if errors.Is(queryErr, sql.ErrNoRows) {
			nowMS := state.TimeMS()
			task, queryErr = sess.AddTask(ctx, AddTaskParams{
				Mode: core.RunModeLive, Name: taskName, CreateAt: nowMS, StartAt: nowMS,
			})
		}
		if queryErr != nil {
			return errs.New(core.ErrDbExecFail, queryErr)
		}
		state.SetTask(account, task)
	}
	return nil
}
