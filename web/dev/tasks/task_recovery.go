package tasks

import (
	tasks "github.com/banbox/banbot/web/workspace/task"
)

const btStatusInterrupted = tasks.StatusInterrupted

// RecoverTaskExecutions runs before HTTP or stdio accepts requests: it migrates legacy task rows and
// marks running rows whose executor vanished as interrupted.
func (s *Handlers) RecoverTaskExecutions() error {
	if s.SetupOnly || s.DataDir() == "" {
		return nil
	}
	return s.Sched.Recover()
}
