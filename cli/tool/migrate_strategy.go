package tool

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/spf13/cobra"
)

// NewMigrateStrategy is `tool migrate-strategy`: the batch converter for projects written for v0.9.x. Every .go
// strategy source and every old YAML configuration under the given directories and files is converted to the
// current strategy API and configuration schema in one run: in place, or into --out. Sites that need a human
// are listed as file:line (sources) or key path (configurations) with a suggested replacement; the exit status is
// 1 when any remains or a file failed. A second run over converted files changes nothing.
func NewMigrateStrategy() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "migrate-strategy PATH...",
		Aliases: []string{"migrate"},
		Short:   "convert old strategy sources and configuration files to the current API and schema",
		Args:    cobra.MinimumNArgs(1),
	}
	var dryRun, diff bool
	var out, btCompat string
	var envFlag cmdkit.EnvFlag
	envFlag.Bind(cmd.Flags())
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "report what would change without writing any file")
	cmd.Flags().BoolVar(&diff, "diff", false, "print a unified diff of every file that changes (text output only; implies --dry-run unless --out is set)")
	cmd.Flags().StringVarP(&out, "out", "o", "", "write the converted tree to this directory and leave the inputs untouched")
	cmd.Flags().StringVar(&btCompat, "bt-compat", config.UpgradeCompatAuto, "bt_compat: v0.9 on old backtest configurations: auto, never or always (never = the current backtest defaults)")
	run := func(args []string, diffBuf *bytes.Buffer) (*MigrationReport, error) {
		switch btCompat {
		case config.UpgradeCompatAuto, config.UpgradeCompatNever, config.UpgradeCompatAlways:
		default:
			return nil, cmdkit.Fail("invalid_arguments", "--bt-compat must be auto, never or always.")
		}
		if out != "" {
			for _, arg := range args {
				if abs, err := filepath.Abs(arg); err == nil {
					if outAbs, err := filepath.Abs(out); err == nil && abs == outAbs {
						return nil, cmdkit.Fail("invalid_arguments", "--out must differ from the inputs.")
					}
				}
			}
		}
		rep, err := RunMigration(args, MigrationOptions{Out: out, DryRun: dryRun || (diff && out == ""), BtCompat: btCompat, Env: envFlag.Env(), Diff: diffBuf})
		if err != nil {
			return nil, cmdkit.Fail("invalid_arguments", fmt.Sprintf("Expected directories or .go/.yml files that exist (%v).", err))
		}
		if rep.NeedsManual {
			return rep, cmdkit.QueryExit{Code: 1}
		}
		return rep, nil
	}
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		var diffBuf bytes.Buffer
		var sink *bytes.Buffer
		if diff {
			sink = &diffBuf
		}
		rep, err := run(args, sink)
		var partial cmdkit.QueryExit
		if err != nil && !errors.As(err, &partial) {
			return err
		}
		stdout, stderr := cmd.OutOrStdout(), cmd.ErrOrStderr()
		if diff {
			_, _ = stdout.Write(diffBuf.Bytes())
		}
		for _, f := range rep.Files {
			switch f.Status {
			case StatusFailed:
				fmt.Fprintf(stderr, "%s: not converted: %s\n", f.Path, f.Error)
				continue
			case StatusConverted, StatusConvertedManual:
				fmt.Fprintf(stdout, "%s: %s, %d rewrite(s)\n", f.Path, f.Status, f.Applied)
			}
			for _, s := range f.Sites {
				at := fmt.Sprintf("%s:%d", f.Path, s.Line)
				if s.Key != "" {
					at = f.Path + ": " + s.Key
				}
				line := fmt.Sprintf("%s: %s %s: %s", at, s.Severity, s.Rule, s.Reason)
				if s.Suggest != "" {
					line += " -> " + s.Suggest
				}
				fmt.Fprintln(stdout, line)
			}
			for _, n := range f.Notes {
				fmt.Fprintf(stdout, "%s: note %s: %s\n", f.Path, n.Key, n.Message)
			}
		}
		sum := rep.Summary
		fmt.Fprintf(stdout, "%d file(s): %d converted, %d with manual sites, %d unchanged, %d failed; %d manual site(s), %d to review\n",
			sum.Files, sum.Converted, sum.ConvertedManual, sum.Unchanged, sum.Failed, sum.ManualSites, sum.ReviewSites)
		if rep.NeedsManual {
			return cmdkit.ExitError{Code: 1}
		}
		return nil
	}
	cmdkit.AddJSONQuery(cmd, func(_ *cobra.Command, args []string) (any, error) {
		if diff {
			return nil, cmdkit.Fail("invalid_arguments", "--diff is not available with --json.")
		}
		return run(args, nil)
	})
	return cmd
}
