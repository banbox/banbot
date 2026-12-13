package backtest

import (
	"context"

	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/report"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/banbox/banbot/web/workspace/runcfg"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

// newScheduler wires the workspace scheduler to this server's database, directories and progress feed.
func (s *Handlers) NewScheduler() *sched.Scheduler {
	return sched.New(sched.Deps{Ctx: s.Ctx, Wg: &s.Wg, Conn: s.Conn, Log: s.Logger,
		PrepareConfigs: func(configs map[string]string, paths []string) (string, []string, error) {
			return runcfg.Prepare(s.ProjectPath, configs, paths)
		}, LoadSpec: s.loadBacktestRunSpec,
		DataDir: s.DataDir, StrategyDir: s.StrategyDir, BacktestDir: s.BacktestDir,
		Progress: s.PublishBtProgress, Collect: common.CollectBtTaskResult, Annotate: report.WithBatch, Stamp: wresearch.WithRuntime, Executor: s.BtExecutor})
}

// CollectBtResults registers report directories without a task row and drops rows whose report vanished.
func (s *Handlers) CollectBtResults() error {
	qu, conn, err := s.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	return tasks.CollectResults(context.WithoutCancel(s.Ctx), qu, s.BacktestDir(), common.CollectBtTaskResult, s.Logger())
}
