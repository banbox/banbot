package common

import (
	tasks "github.com/banbox/banbot/web/workspace/task"
)

const BuildTaskMode = tasks.ModeBuild

type (
	TaskCenterBuild = tasks.BuildSummary
	BuildTaskInfo   = tasks.BuildInfo
)
