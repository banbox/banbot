package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"slices"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/script/stratjs"
)

// BarSet is the recorded window of one symbol and timeframe: closed bars, ascending, each with "time" (open ms) and
// the OHLCV fields.
type BarSet struct {
	Symbol    string           `json:"symbol"`
	TimeFrame string           `json:"tf"`
	Rows      []map[string]any `json:"rows"`
}

// ReplayRequest is a rule replay as a child evaluates it.
type ReplayRequest struct {
	Account string `json:"account,omitempty"`
	signal.ReplayRequest
	// Bars is the data window. A host whose child reads its own data leaves it empty (see Sources).
	Bars []BarSet `json:"bars,omitempty"`
	// CompileOnly checks the rule without evaluating it.
	CompileOnly bool `json:"compile_only,omitempty"`
}

// ReplayResponse is the replay, or for CompileOnly the hash of the compiled rule.
type ReplayResponse struct {
	Result *signal.ReplayResult `json:"result,omitempty"`
	Hash   string               `json:"hash,omitempty"`
}

// Sources are the data a replaying child reads; a nil field selects the request's Bars and no ctx.data.
type Sources struct {
	Bars signal.BarReader
	Data func() script.DataReader
}

// RunReplay evaluates req in the child that cmd starts (see ServeReplay).
func RunReplay(ctx context.Context, cmd *exec.Cmd, req ReplayRequest, lim Limits) (*ReplayResponse, error) {
	var res ReplayResponse
	if err := Run(ctx, cmd, req, &res, lim); err != nil {
		return nil, err
	}
	return &res, nil
}

// ServeReplay is the body of a replaying child. sources (may be nil) opens the child's own data for a request.
func ServeReplay(ctx context.Context, sources func(context.Context, ReplayRequest) (Sources, error)) error {
	return Serve(ctx, replayHandler(sources))
}

func replayHandler(sources func(context.Context, ReplayRequest) (Sources, error)) func(context.Context, []byte) (any, error) {
	return func(ctx context.Context, raw []byte) (any, error) {
		var req ReplayRequest
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber() // bar times are exact integers
		if err := dec.Decode(&req); err != nil {
			return nil, err
		}
		plain := numbers(req.Rule.Activation.Params)
		req.Rule.Activation.Params, _ = plain.(map[string]any)
		spec, err := signal.CompileRule(req.Account, req.Rule)
		if err != nil {
			return nil, err
		}
		if req.CompileOnly {
			return ReplayResponse{Hash: spec.Hash}, nil
		}
		var src Sources
		if sources != nil {
			if src, err = sources(ctx, req); err != nil {
				return nil, err
			}
		}
		if src.Bars == nil {
			if src.Bars, err = barsOf(req.Bars); err != nil {
				return nil, err
			}
		}
		res, err := signal.Replay(ctx, signal.ReplayInput{Spec: spec, Bars: src.Bars, Indicators: stratjs.BarsTA, Data: src.Data,
			FromMS: req.FromMS, ToMS: req.ToMS, Position: req.Position, MaxEvaluations: req.MaxEvaluations})
		if err != nil {
			return nil, err
		}
		return ReplayResponse{Result: res, Hash: spec.Hash}, nil
	}
}

// numbers turns the json.Number values of a decoded document back into float64.
func numbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		f, _ := x.Float64()
		return f
	case map[string]any:
		for k, e := range x {
			x[k] = numbers(e)
		}
	case []any:
		for i, e := range x {
			x[i] = numbers(e)
		}
	}
	return v
}

type windows map[[2]string][]map[string]any

func barsOf(sets []BarSet) (windows, error) {
	w := windows{}
	for _, s := range sets {
		for _, row := range s.Rows {
			t, ok := row["time"].(json.Number)
			ms, err := t.Int64()
			if !ok || err != nil {
				return nil, errors.New("sandbox: every bar needs an integer \"time\" in ms")
			}
			numbers(row)
			row["time"] = ms
		}
		if !slices.IsSortedFunc(s.Rows, func(a, b map[string]any) int { return int(a["time"].(int64) - b["time"].(int64)) }) {
			return nil, errors.New("sandbox: bars must be ascending")
		}
		w[[2]string{s.Symbol, s.TimeFrame}] = s.Rows
	}
	return w, nil
}

func (w windows) ClosedBars(_ context.Context, pair, tf string, open int64, limit int) ([]map[string]any, error) {
	rows := w[[2]string{pair, tf}]
	n, found := slices.BinarySearchFunc(rows, open, func(row map[string]any, t int64) int { return int(row["time"].(int64) - t) })
	if !found {
		return nil, signal.ErrDataNotReady
	}
	return rows[max(0, n+1-limit) : n+1], nil
}
