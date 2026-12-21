// Package trial is the one trial record shared by the hyper-optimizer (<log>.trials.jsonl, read by collect-opt
// and the dev Web trials view) and the factor/research trial ledger. A Record is one evaluated parameter set; the
// JSONL helpers append and read such files with one policy for torn tails.
package trial

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// Metrics are the metrics of one trial. The named fields are the optimizer's backtest metrics (null when not
// finite); Extra carries any further named metrics, such as the factor research metrics.
type Metrics struct {
	Return   *float64           `json:"return"`
	Drawdown *float64           `json:"drawdown"`
	Orders   int                `json:"orders"`
	Sharpe   *float64           `json:"sharpe"`
	Steady   *float64           `json:"steady,omitempty"`
	Ulcer    *float64           `json:"ulcer,omitempty"`
	UPI      *float64           `json:"upi,omitempty"`
	Extra    map[string]float64 `json:"extra,omitempty"`
}

// Record is one trial row. Every field except ID is optional so rows of older files, and rows written by the
// research ledger, read back leniently into the same shape.
type Record struct {
	ID           string             `json:"id"`
	Group        string             `json:"group"`
	StartMS      int64              `json:"start_ms"`
	EndMS        int64              `json:"end_ms"`
	Status       string             `json:"status"`
	Params       map[string]float64 `json:"params"`
	Score        *float64           `json:"score,omitempty"`
	Metrics      *Metrics           `json:"metrics,omitempty"`
	OutOfSample  map[string]float64 `json:"out_of_sample,omitempty"`
	Error        string             `json:"error,omitempty"`
	ReplayPolicy string             `json:"replay_policy,omitempty"`
	ReplayPairs  *[]string          `json:"replay_pairs,omitempty"`
	// The fields below locate the evaluation inside its optimize log; collect-opt rebuilds the winners from them.
	Batch   int    `json:"batch,omitempty"`   // optimize call of the log (one per source run policy)
	Seq     int    `json:"seq,omitempty"`     // section of the log (one per optimized policy, direction or union)
	Section string `json:"section,omitempty"` // policy key of the section: name[:l|:s]/timeframes/pairs
	Phase   string `json:"phase,omitempty"`   // "union" for the evaluation of the long and short policies together
	Source  string `json:"source,omitempty"`  // policySourceKey of the source run policy
	Detail  string `json:"detail,omitempty"`  // detail JSON of the evaluation, relative to the log directory
}

// ErrUnterminated reports a strict read of a file whose last record has no trailing newline.
var ErrUnterminated = errors.New("trial: unterminated record; retain file for recovery")

// MaxRecordBytes bounds one JSONL record.
const MaxRecordBytes = 1 << 20

// AppendOptions tune Append.
type AppendOptions struct {
	// Sync flushes the file to disk before returning (crash-safe ledgers).
	Sync bool
	// Mode is the permission of a newly created file; zero means 0644.
	Mode os.FileMode
}

// Append writes v as one JSON line at the end of path, creating the file.
func Append(path string, v any, o AppendOptions) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(raw) > MaxRecordBytes {
		return errors.New("trial: record size exceeded")
	}
	mode := o.Mode
	if mode == 0 {
		mode = 0644
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, mode)
	if err != nil {
		return err
	}
	_, err = file.Write(append(raw, '\n'))
	if err == nil && o.Sync {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	return err
}

// Lines returns the non-empty records of a JSONL file. A missing file is os.ErrNotExist. In strict mode an
// unterminated last record is ErrUnterminated (a crashed writer must not lose evidence silently); otherwise it is
// ignored, because a writer may still be running.
func Lines(path string, strict bool) ([][]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := bufio.NewReaderSize(file, 64<<10)
	var out [][]byte
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		terminated := len(line) > 0 && line[len(line)-1] == '\n'
		if !terminated && len(bytes.TrimSpace(line)) > 0 {
			if strict {
				return nil, ErrUnterminated
			}
			return out, nil
		}
		if len(line) > MaxRecordBytes {
			return nil, fmt.Errorf("trial: record exceeds %d bytes", MaxRecordBytes)
		}
		if line = bytes.TrimSpace(line); len(line) > 0 {
			out = append(out, line)
		}
		if err != nil {
			return out, nil
		}
	}
}

// Read decodes every record of a JSONL file as T.
func Read[T any](path string, strict bool) ([]T, error) {
	lines, err := Lines(path, strict)
	if err != nil {
		return nil, err
	}
	out := make([]T, 0, len(lines))
	for _, line := range lines {
		var v T
		if err := json.Unmarshal(line, &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}
