package task

// Task modes stored in task.mode.
const (
	ModeBacktest = "backtest"
	ModeOptimize = "optimize"
	ModeDownload = "data_download"
	ModeImport   = "data_import"
	ModeExport   = "data_export"
	ModeBuild    = "build"
	ModeScript   = "script_run"
)

// RecoverableModes lists, as an SQL IN list, the modes whose running rows are owned by an execution lease.
const RecoverableModes = "('data_download','data_import','data_export','backtest','optimize','script_run')"

// CenterMode reports whether the task center shows tasks of mode.
func CenterMode(mode string) bool {
	switch mode {
	case ModeDownload, ModeImport, ModeExport, ModeBuild, ModeBacktest, ModeOptimize, ModeScript:
		return true
	}
	return false
}
