package common

import (
	tasks "github.com/banbox/banbot/web/workspace/task"
)

const (
	McpDownloadMode = tasks.ModeDownload
	DataImportMode  = tasks.ModeImport

	MaintenanceDownloading    = tasks.MaintenanceDownloading
	MaintenanceImporting      = tasks.MaintenanceImporting
	MaintenanceUpdatingRanges = tasks.MaintenanceUpdatingRanges
)
