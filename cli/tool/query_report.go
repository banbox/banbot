package tool

import (
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/cli/cmdkit"
	"io"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

func NewBacktestSummary() *cobra.Command {
	cmd := &cobra.Command{Use: "backtest-summary DIR", Short: "read summary metrics from existing backtest artifacts", Args: cobra.ExactArgs(1)}
	cmdkit.AddJSONQuery(cmd, func(_ *cobra.Command, args []string) (any, error) {
		root, err := os.OpenRoot(args[0])
		if err == nil {
			defer root.Close()
			var summary any
			summary, err = summarizeBacktest(root.FS())
			if err == nil {
				return summary, nil
			}
		}
		return nil, cmdkit.Fail("invalid_artifact", "Expected readable, supported backtest artifacts inside DIR.")
	})
	return cmd
}

type tsSummary struct {
	StartMS        *int64       `json:"start_ms"`
	EndMS          *int64       `json:"end_ms"`
	OrderNum       *int64       `json:"order_count"`
	TotalProfit    *json.Number `json:"total_profit"`
	TotalProfitPct *json.Number `json:"total_profit_pct"`
	WinRatePct     *json.Number `json:"win_rate_pct"`
	MaxDrawDownPct *json.Number `json:"max_drawdown_pct"`
	FinBalance     *json.Number `json:"final_balance"`
	SharpeRatio    *json.Number `json:"sharpe_ratio"`
	Liquidated     *bool        `json:"liquidated"`
}

// The on-disk metric keys predate the CLI schema. Null and missing metrics
// both describe unavailable values.
func readTSSummary(source fs.FS, name string) (tsSummary, error) {
	var raw struct {
		StartMS, EndMS, OrderNum                                                     *int64
		TotProfit, TotProfitPct, WinRatePct, MaxDrawDownPct, FinBalance, SharpeRatio *json.Number
		Liquidated                                                                   *bool
	}
	err := decodeReportSummary(source, name, &raw)
	if err == nil && (raw.StartMS == nil || raw.EndMS == nil || raw.OrderNum == nil) {
		err = errors.New("missing time-series report fields")
	}
	return tsSummary{
		StartMS: raw.StartMS, EndMS: raw.EndMS, OrderNum: raw.OrderNum,
		TotalProfit: raw.TotProfit, TotalProfitPct: raw.TotProfitPct, WinRatePct: raw.WinRatePct,
		MaxDrawDownPct: raw.MaxDrawDownPct, FinBalance: raw.FinBalance,
		SharpeRatio: raw.SharpeRatio, Liquidated: raw.Liquidated,
	}, err
}

type unifiedStrategySummary struct {
	Engine     string `json:"engine"`
	StrategyID string `json:"strategyId"`
	Decisions  int    `json:"decisions"`
	Executions int    `json:"executions"`
	Fills      int    `json:"fills"`
	Incomplete int    `json:"incomplete"`
	Unresolved int    `json:"unresolved"`
}

func summarizeBacktest(source fs.FS) (any, error) {
	for _, name := range []string{"run.json", "run/run.json"} {
		var input struct {
			Version int
			Status  string
			Errors  []string
			Results []unifiedStrategySummary
		}
		err := decodeReportSummary(source, name, &input)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil || input.Version != 1 || (input.Status != "complete" && input.Status != "incomplete") {
			return nil, errors.New("invalid unified report")
		}
		if input.Results == nil {
			input.Results = []unifiedStrategySummary{}
		}
		return map[string]any{"kind": "unified", "artifact_version": input.Version, "status": input.Status,
			"results": input.Results, "error_count": len(input.Errors)}, nil
	}
	report, err := readTSSummary(source, "detail.json")
	if err == nil {
		return map[string]any{"kind": "time_series", "reports": map[string]tsSummary{"main": report}}, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}

	entries, err := fs.ReadDir(source, ".")
	if err != nil {
		return nil, err
	}
	reports := make(map[string]tsSummary)
	for _, entry := range entries {
		suffix, ok := strings.CutPrefix(entry.Name(), "policy_")
		index, parseErr := strconv.Atoi(suffix)
		if !ok || parseErr != nil || index <= 0 || strconv.Itoa(index) != suffix {
			continue
		}
		report, err := readTSSummary(source, path.Join(entry.Name(), "detail.json"))
		if err != nil {
			return nil, err
		}
		reports[entry.Name()] = report
	}
	if len(reports) == 0 {
		return nil, errors.New("no report artifacts")
	}
	for index := 1; index <= len(reports); index++ {
		if _, ok := reports["policy_"+strconv.Itoa(index)]; !ok {
			return nil, errors.New("expected consecutive policy reports")
		}
	}
	return map[string]any{"kind": "time_series", "reports": reports}, nil
}

func decodeReportSummary(source fs.FS, name string, target any) error {
	const maxArtifact = 64 << 20
	info, err := fs.Stat(source, name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > maxArtifact {
		return errors.New("expected a regular report file of at most 64 MiB")
	}
	file, err := source.Open(name)
	if err != nil {
		return err
	}
	defer file.Close()
	limited := &io.LimitedReader{R: file, N: maxArtifact + 1}
	decoder := json.NewDecoder(limited)
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF || limited.N == 0 {
		return errors.New("expected one JSON object of at most 64 MiB")
	}
	return nil
}
