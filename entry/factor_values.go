package entry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/factor/runner"
)

// FactorValuesSchemaVersion is the schema_version of FactorValues (`factor-values --json`). Adding a field does
// not bump it.
const FactorValuesSchemaVersion = 1

// Bounds of `factor-values`. The defaults apply when the request leaves a bound at 0; the hard limits cap what a
// request may ask for.
const (
	DefaultFactorValuesRows   = 20000
	HardFactorValuesRows      = 200000
	DefaultFactorValuesSpanMS = 400 * 86_400_000
	HardFactorValuesSpanMS    = 3660 * 86_400_000
	MaxFactorValuesSIDs       = 100
)

// BoundsError reports a request beyond a hard bound of a read-only query: Bound names it (sids, time_span, rows).
type BoundsError struct {
	Bound      string
	Limit, Got int64
}

func (e *BoundsError) Error() string {
	return fmt.Sprintf("%s exceeds the bound: %d > %d", e.Bound, e.Got, e.Limit)
}

// FactorValuesRequest asks for the factor values of some instruments in a decision-time window.
type FactorValuesRequest struct {
	Policy string     // strategy id of the factor policy ("" = the only one)
	Spec   *expr.Spec // replaces the expressions of the policy (nil = the configured ones)
	SIDs   []int32    // instruments to report
	// From and To bound the decision times (inclusive), read like --timestart / --timeend.
	From, To string
	// MaxRows bounds the reported rows and MaxSpanMS the window (0 = the defaults above).
	MaxRows   int
	MaxSpanMS int64
}

// FactorValueRow is one value of the panel: the same row the replay writes to its event stream.
type FactorValueRow struct {
	TimeMS   int64          `json:"time_ms"`
	SID      int32          `json:"sid"`
	Column   string         `json:"column"`
	Value    *float64       `json:"value"`
	Validity fcore.Validity `json:"validity"`
}

// FactorValues is the result of `factor-values`.
type FactorValues struct {
	SchemaVersion int              `json:"schema_version"`
	Policy        string           `json:"policy"`
	FromMS        int64            `json:"from_ms"`
	ToMS          int64            `json:"to_ms"`
	SIDs          []int32          `json:"sids"`
	Symbols       map[int32]string `json:"symbols"`
	// MissingSIDs are requested instruments the replay did not evaluate (not in the pool of the run).
	MissingSIDs []int32          `json:"missing_sids"`
	Columns     []string         `json:"columns"`
	Rows        []FactorValueRow `json:"rows"`
}

// QueryFactorValues replays the factor policy like `research` over the window and reports the panel values of the
// requested instruments. The values are what a run computes: cross-sectional columns see the whole pool of the
// run, not only the requested instruments, and the replay starts at From, so a recursive indicator carries the
// state of a replay that started there. It is read-only (no result directory, no orders).
func QueryFactorValues(ctx context.Context, opts RunOptions, req FactorValuesRequest) (*FactorValues, error) {
	sids := slices.Clone(req.SIDs)
	slices.Sort(sids)
	sids = slices.Compact(sids)
	if len(sids) == 0 {
		return nil, errors.New("factor-values: at least one sid is required")
	}
	if len(sids) > MaxFactorValuesSIDs {
		return nil, &BoundsError{Bound: "sids", Limit: MaxFactorValuesSIDs, Got: int64(len(sids))}
	}
	maxRows, maxSpan := req.MaxRows, req.MaxSpanMS
	if maxRows <= 0 {
		maxRows = DefaultFactorValuesRows
	}
	if maxSpan <= 0 {
		maxSpan = DefaultFactorValuesSpanMS
	}
	if maxRows > HardFactorValuesRows {
		return nil, &BoundsError{Bound: "rows", Limit: HardFactorValuesRows, Got: int64(maxRows)}
	}
	if maxSpan > HardFactorValuesSpanMS {
		return nil, &BoundsError{Bound: "time_span", Limit: HardFactorValuesSpanMS, Got: maxSpan}
	}
	if req.From == "" || req.To == "" {
		return nil, errors.New("factor-values: --from and --to are required")
	}
	opts.Load.TimeStart, opts.Load.TimeEnd, opts.Load.TimeRange = req.From, req.To, ""
	// resolve the window with the configuration's timezone, then start the replay one warm-up lead earlier
	spec, loadErr := opts.loadSpec()
	if loadErr != nil {
		return nil, loadErr
	}
	tr := spec.View().TimeRange
	if tr == nil {
		return nil, errors.New("factor-values: the time window did not resolve")
	}
	fromMS, toMS := tr.StartMS, tr.EndMS
	if toMS < fromMS {
		return nil, errors.New("factor-values: --to is before --from")
	}
	if span := toMS - fromMS; span > maxSpan {
		return nil, &BoundsError{Bound: "time_span", Limit: maxSpan, Got: span}
	}
	lead, err := (factorSession{Policy: req.Policy, Spec: req.Spec}).leadMS(opts)
	if err != nil {
		return nil, err
	}
	opts.Load.TimeStart, opts.Load.TimeEnd = rfc3339MS(fromMS-lead), rfc3339MS(toMS)
	out := &FactorValues{SchemaVersion: FactorValuesSchemaVersion, FromMS: fromMS, ToMS: toMS, SIDs: sids, MissingSIDs: []int32{}, Columns: []string{}, Rows: []FactorValueRow{}}
	wanted := make(map[int32]bool, len(sids))
	for _, sid := range sids {
		wanted[sid] = true
	}
	seenSID := map[int32]bool{}
	seenColumn := map[string]bool{}
	var bounds *BoundsError
	session := factorSession{Policy: req.Policy, Spec: req.Spec, Adjust: func(c *runner.Config) error {
		c.Panel = "all" // the values are the point
		out.Policy = c.StrategyID
		return nil
	}}
	symbols, err := replayFactorLines(ctx, opts, session, func(line []byte) error {
		if !bytes.HasPrefix(line, []byte(`{"SnapshotID"`)) {
			return nil
		}
		var row struct {
			DecisionTime int64
			SID          int32
			Column       string
			Value        *float64
			Validity     fcore.Validity
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return err
		}
		if row.DecisionTime > out.ToMS {
			return ErrStopReplay // decisions only move forward
		}
		if row.DecisionTime < out.FromMS || !wanted[row.SID] {
			return nil
		}
		if len(out.Rows) >= maxRows {
			bounds = &BoundsError{Bound: "rows", Limit: int64(maxRows), Got: int64(maxRows) + 1}
			return bounds
		}
		seenSID[row.SID] = true
		if !seenColumn[row.Column] {
			seenColumn[row.Column] = true
			out.Columns = append(out.Columns, row.Column)
		}
		out.Rows = append(out.Rows, FactorValueRow{TimeMS: row.DecisionTime, SID: row.SID, Column: row.Column, Value: row.Value, Validity: row.Validity})
		return nil
	})
	if bounds != nil {
		return nil, bounds
	}
	if err != nil {
		return nil, err
	}
	slices.Sort(out.Columns)
	out.Symbols = map[int32]string{}
	for _, sid := range sids {
		if seenSID[sid] {
			out.Symbols[sid] = symbols[sid]
		} else {
			out.MissingSIDs = append(out.MissingSIDs, sid)
		}
	}
	return out, nil
}

func rfc3339MS(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.RFC3339) }
