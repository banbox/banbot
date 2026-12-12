package report

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/opt/repro"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/fail"
)

var (
	// ErrConflict marks a request that the task states do not allow.
	ErrConflict = errors.New("conflict")
	// ErrUnprocessable marks report files that cannot be read or compared.
	ErrUnprocessable = errors.New("unprocessable report")
)

func unprocessable(msg string) error { return &detailError{kind: ErrUnprocessable, msg: msg} }

type detailError struct {
	kind error
	msg  string
}

func (e *detailError) Error() string { return e.msg }
func (e *detailError) Unwrap() error { return e.kind }

// Determinism compares the report directories of two completed backtests
//
//	(see repro.Compare). Failures are ArgError, ErrConflict or ErrUnprocessable.
func (l Layout) Determinism(ctx context.Context, left, right *ormu.Task) (repro.Comparison, error) {
	baseDir, err := filepath.Abs(l.BacktestDir)
	if err != nil {
		return repro.Comparison{}, err
	}
	root, err := os.OpenRoot(baseDir)
	if err != nil {
		return repro.Comparison{}, err
	}
	defer root.Close()
	open := func(task *ormu.Task) (*os.Root, error) {
		if task.Status != ormu.BtStatusDone {
			return nil, &detailError{kind: ErrConflict, msg: "both backtests must be complete"}
		}
		taskDir, err := l.BaseDir(task)
		if err != nil {
			return nil, unprocessable("invalid backtest report location")
		}
		rel, err := filepath.Rel(baseDir, taskDir)
		if err != nil {
			return nil, err
		}
		dir, err := root.OpenRoot(rel)
		if err != nil {
			return nil, unprocessable("backtest report directory unavailable")
		}
		return dir, nil
	}
	lr, err := open(left)
	if err != nil {
		return repro.Comparison{}, err
	}
	defer lr.Close()
	rr, err := open(right)
	if err != nil {
		return repro.Comparison{}, err
	}
	defer rr.Close()
	comparison, err := repro.Compare(ctx, lr.FS(), rr.FS())
	if err != nil {
		return repro.Comparison{}, unprocessable("unable to compare reports: " + fail.Bounded(err.Error()))
	}
	return comparison, nil
}
