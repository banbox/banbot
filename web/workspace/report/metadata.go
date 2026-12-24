package report

import (
	"encoding/json"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/ormu"
)

// AppendMetadata adds the engines and execution mode a task's configuration declares to a task row.
// It is a projection only: the task YAML is parsed without loading files, defaults or resources.
func AppendMetadata(task *ormu.Task, values map[string]any) {
	// ToMap merges structured Info but older scheduler failures are plain text.
	if task.Info != "" && !json.Valid([]byte(task.Info)) {
		values["info"] = task.Info
	}
	AppendOutcome(task, values)
	spec, _, err := config.ParseStored([]byte(task.Config), "task", config.EnvDisabled())
	if err != nil {
		return
	}
	u := spec.View()
	engines := u.Engines()
	values["engines"] = engines
	if slices.Contains(engines, config.EngineFactor) {
		mode, _ := u.Execution["mode"].(string)
		if mode == "" {
			mode = string(runner.Events)
		}
		values["executionMode"] = mode
	}
}
