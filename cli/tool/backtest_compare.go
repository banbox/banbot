package tool

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/opt/repro"
	"github.com/spf13/cobra"
)

// NewCompareBacktests is `tool compare-backtests`.
func NewCompareBacktests() *cobra.Command {
	command := &cobra.Command{
		Use:   "compare-backtests LEFT_DIR RIGHT_DIR",
		Short: "Compare completed backtest artifacts (exit 0 equal, 1 different, 2 invalid)",
		RunE: func(cmd *cobra.Command, args []string) error {
			result, err := CompareBacktestDirs(cmd.Context(), args)
			output := json.NewEncoder(cmd.OutOrStdout())
			if err != nil {
				if writeErr := output.Encode(struct {
					Version int    `json:"version"`
					Error   string `json:"error"`
				}{repro.Version, err.Error()}); writeErr != nil {
					return cmdkit.ExitError{Code: 2, Message: writeErr.Error()}
				}
				return cmdkit.ExitError{Code: 2, Message: ""}
			}
			if err := output.Encode(result); err != nil {
				return cmdkit.ExitError{Code: 2, Message: err.Error()}
			}
			if !result.Equal {
				return cmdkit.ExitError{Code: 1, Message: ""}
			}
			return nil
		},
	}
	cmdkit.AddJSONQuery(command, func(cmd *cobra.Command, args []string) (any, error) {
		if len(args) != 2 {
			return nil, cmdkit.Fail("invalid_arguments", "Expected LEFT_DIR and RIGHT_DIR.")
		}
		result, err := CompareBacktestDirs(cmd.Context(), args)
		if err != nil {
			return nil, cmdkit.Fail("invalid_artifact", "Check that both directories contain supported, completed backtest artifacts.")
		}
		data := struct {
			Equal      bool `json:"equal"`
			Difference any  `json:"difference,omitempty"`
		}{Equal: result.Equal}
		if !result.Equal {
			data.Difference = result.Difference
			return data, cmdkit.QueryExit{Code: 1}
		}
		return data, nil
	})
	return command
}

// CompareBacktestDirs compares two completed backtest report directories.
func CompareBacktestDirs(ctx context.Context, args []string) (repro.Comparison, error) {
	if len(args) != 2 {
		return repro.Comparison{}, fmt.Errorf("expected LEFT_DIR and RIGHT_DIR")
	}
	open := func(dir, side string) (*os.Root, error) {
		root, err := os.OpenRoot(dir)
		if err != nil {
			return nil, fmt.Errorf("%s report: %w", side, err)
		}
		return root, nil
	}
	left, err := open(args[0], "left")
	if err != nil {
		return repro.Comparison{}, err
	}
	defer left.Close()
	right, err := open(args[1], "right")
	if err != nil {
		return repro.Comparison{}, err
	}
	defer right.Close()
	return repro.Compare(ctx, left.FS(), right.FS())
}
