package common

import (
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/optimize"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

const OptimizeMode = tasks.ModeOptimize

const OptimizeResultsDir = sched.ResultsDir

func OptimizeTrialValid(id string) bool { return optimize.ValidTrialID(id) }

func OptimizeRealDir(dir string) error { return devapi.FaultError(sched.RealDir(dir)) }

func (s *Core) OptimizeDir(task *ormu.Task) (string, error) {
	dir, err := sched.OptimizeDir(s.DataDir(), task)
	return dir, devapi.FaultError(err)
}
