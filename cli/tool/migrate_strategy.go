package tool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/strat/migrate"
	"github.com/spf13/cobra"
)

// NewMigrateStrategy is `tool migrate-strategy`: the official source migrator for strategies written for the
// v0.9.6 strategy API. It rewrites the .go files under DIR in place (or only reports with --dry-run) and lists
// every site that needs a human decision as file:line.
func NewMigrateStrategy() *cobra.Command {
	cmd := &cobra.Command{Use: "migrate-strategy DIR", Short: "migrate strategy Go sources to the current strategy API", Args: cobra.ExactArgs(1)}
	var dryRun bool
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "report what would change without writing any file")
	run := func(args []string) (*migrate.Report, error) {
		info, err := os.Stat(args[0])
		if err != nil || !info.IsDir() {
			return nil, cmdkit.Fail("invalid_arguments", "Expected a directory of Go sources.")
		}
		rep, err := migrate.MigrateDir(args[0], dryRun)
		if err != nil {
			return nil, cmdkit.Fail("migrate_failed", "The directory could not be walked.")
		}
		if len(rep.Failed) > 0 {
			return rep, cmdkit.QueryExit{Code: 1}
		}
		return rep, nil
	}
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		rep, err := run(args)
		var partial cmdkit.QueryExit
		if err != nil && !errors.As(err, &partial) {
			return err
		}
		out := cmd.OutOrStdout()
		for _, f := range rep.Failed {
			fmt.Fprintf(cmd.ErrOrStderr(), "%s: not migrated: %s\n", filepath.Join(args[0], f.Path), f.Error)
		}
		for _, f := range rep.Files {
			path := filepath.Join(args[0], f.Path)
			if f.Changed {
				fmt.Fprintf(out, "%s: %d rewrite(s)\n", path, len(f.Applied))
			}
			for _, item := range f.Review {
				fmt.Fprintf(out, "%s:%d: review %s: %s\n", path, item.Line, item.Rule, item.Reason)
			}
			for _, item := range f.Skipped {
				fmt.Fprintf(out, "%s:%d: manual %s: %s\n", path, item.Line, item.Rule, item.Reason)
			}
		}
		fmt.Fprintf(out, "%d file(s) changed, %d rewrite(s), %d site(s) need a human, %d file(s) failed\n", rep.Changed, rep.Applied, rep.Skipped, len(rep.Failed))
		return err
	}
	cmdkit.AddJSONQuery(cmd, func(_ *cobra.Command, args []string) (any, error) { return run(args) })
	return cmd
}
