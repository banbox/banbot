package artifact

import "github.com/banbox/banbot/web/workspace/report"

// Wire shapes of the artifact tools. Paged tools add the transport's paging fields to these.

// BatchArgs queues inline backtests atomically.
type BatchArgs struct {
	Key  string `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it with the same arguments returns the first receipt"`
	Runs []Run  `json:"runs" validate:"required,min=1,max=64,dive" jsonschema:"1 to 64 inline backtest configurations"`
}

// GridArgs queues a time-series parameter grid over one inline configuration.
type GridArgs struct {
	Run
	Key  string               `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it with the same arguments returns the first receipt"`
	Grid map[string][]float64 `json:"grid" validate:"required,min=1,max=64,dive,min=1,max=64" jsonschema:"Time-series policy parameters with up to 64 combinations"`
}

// RerunArgs queues a new backtest from a saved snapshot.
type RerunArgs struct {
	report.PersistentTask
	Key string `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it returns the first rerun"`
}

// BatchLookupArgs names a batch.
type BatchLookupArgs struct {
	BatchID string `json:"batch_id" validate:"required,max=128"`
}

// ResultArgs names one result of a task.
type ResultArgs struct {
	report.PersistentTask
	Result int `json:"result,omitempty" validate:"min=0" jsonschema:"Zero-based result index"`
}

// OrderArgs names one order of a task result.
type OrderArgs struct {
	ResultArgs
	OrderID int64 `json:"order_id" validate:"required,gt=0"`
}
