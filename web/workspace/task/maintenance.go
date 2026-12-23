package task

import (
	"encoding/json"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banexg/errs"
)

// Stages of a market data maintenance task (download, import or export).
const (
	MaintenanceDownloading    = "downloading"
	MaintenanceImporting      = "importing"
	MaintenanceExporting      = "exporting"
	MaintenanceUpdatingRanges = "updating_ranges"
)

// IsMaintenanceMode reports whether mode is a data download, import or export task.
func IsMaintenanceMode(mode string) bool {
	return mode == ModeDownload || mode == ModeImport || mode == ModeExport
}

// Maintenance is stored as the info column of a data download or import task and shown by the task center.
type Maintenance struct {
	Stage       string   `json:"stage"`
	Records     *int64   `json:"records,omitempty"`
	UpdatedAt   int64    `json:"updated_at"`
	Failure     string   `json:"failure,omitempty"`
	FailureCode string   `json:"failure_code,omitempty"`
	Market      string   `json:"market,omitempty"` // market label
	Venue       string   `json:"venue,omitempty"`  // data venue of the market
	Archive     string   `json:"archive,omitempty"`
	Events      []string `json:"events,omitempty"`
}

// MaintenanceSpec selects what a maintenance task covers.
type MaintenanceSpec struct {
	Import, Export bool
	Market, Venue  string
	Folder         string // import or export archive folder; only its base name is stored
	Pairs, Periods []string
	StartMS, EndMS int64
}

// NewMaintenance builds the running task row and the details of a maintenance task.
func NewMaintenance(spec MaintenanceSpec) (ormu.AddTaskParams, *Maintenance) {
	mode := ModeDownload
	if spec.Import {
		mode = ModeImport
	} else if spec.Export {
		mode = ModeExport
	}
	now := btime.UTCStamp()
	details := &Maintenance{Stage: "preparing", Records: new(int64), UpdatedAt: now,
		Market: spec.Market, Venue: spec.Venue, Events: []string{"preparing"}}
	if spec.Import || spec.Export {
		details.Archive = filepath.Base(spec.Folder)
	}
	return ormu.AddTaskParams{
		Mode: mode, Status: ormu.BtStatusRunning, CreateAt: now, StartAt: spec.StartMS, StopAt: spec.EndMS,
		Pairs: strings.Join(spec.Pairs, ","), Periods: strings.Join(spec.Periods, ","), Info: details.Encode(),
	}, details
}

// Encode serializes the details for the info column.
func (m *Maintenance) Encode() string {
	raw, _ := json.Marshal(m)
	return string(raw)
}

// AddEvent appends a lifecycle event, keeping the last eight and skipping a repeat of the latest.
func (m *Maintenance) AddEvent(event string) {
	const limit = 8
	if len(m.Events) > 0 && m.Events[len(m.Events)-1] == event {
		return
	}
	m.Events = append(m.Events, event)
	m.Events = m.Events[max(0, len(m.Events)-limit):]
}

// MaintenanceOf decodes the details of a download or import row, deriving the stage of rows written
// before stages were recorded. It returns nil for other modes.
func MaintenanceOf(task *ormu.Task) *Maintenance {
	if task == nil || !IsMaintenanceMode(task.Mode) {
		return nil
	}
	details := &Maintenance{UpdatedAt: task.CreateAt}
	_ = json.Unmarshal([]byte(task.Info), details)
	if task.Status == StatusInterrupted {
		details.AddEvent("interrupted")
	}
	if details.Stage == "" {
		switch task.Status {
		case ormu.BtStatusDone:
			details.Stage = "completed"
		case ormu.BtStatusRunning:
			details.Stage = MaintenanceDownloading
		default:
			details.Stage = "preparing"
		}
	}
	return details
}

// MaintenanceFailure classifies a failed run into a stable code and a client-safe message.
func MaintenanceFailure(mode string, code int) (string, string) {
	if mode == ModeImport {
		switch code {
		case errs.CodeIOReadFail:
			return "archive_read", "Could not read the import archive"
		case errs.CodeUnmarshalFail, core.ErrBadConfig:
			return "archive_invalid", "The import archive is invalid or incompatible"
		}
	}
	if mode == ModeExport {
		switch code {
		case core.ErrBadConfig:
			return "export_invalid", "The export configuration or output folder is invalid. See developer logs for details."
		case errs.CodeIOWriteFail:
			return "archive_write", "Could not write the export archive"
		}
	}
	switch code {
	case core.ErrDbConnFail, core.ErrDbReadFail, core.ErrDbExecFail:
		return "storage", "Market data storage operation failed"
	case errs.CodeNetFail, errs.CodeRateLimit, errs.CodeConnectFail, errs.CodeServerError, errs.CodeInvalidResponse, errs.CodeUnauthorized, errs.CodeForbidden:
		return "exchange", "The exchange request failed"
	case errs.CodeParamRequired, errs.CodeParamInvalid, errs.CodeSymbolInvalid, errs.CodeUnsupportMarket, errs.CodeInvalidTimeFrame:
		return "selection", "Check the selected market, symbols, and timeframes"
	case core.ErrTimeout, errs.CodeTimeout:
		return "timeout", "The operation timed out"
	default:
		return "unknown", "Maintenance task failed. See developer logs for details."
	}
}
