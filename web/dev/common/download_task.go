package common

import (
	tasks "github.com/banbox/banbot/web/workspace/task"
)

const (
	McpDownloadMode = tasks.ModeDownload
	DataImportMode  = tasks.ModeImport
	DataExportMode  = tasks.ModeExport

	MaintenanceDownloading    = tasks.MaintenanceDownloading
	MaintenanceImporting      = tasks.MaintenanceImporting
	MaintenanceExporting      = tasks.MaintenanceExporting
	MaintenanceUpdatingRanges = tasks.MaintenanceUpdatingRanges
)
