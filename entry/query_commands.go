package entry

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/strat"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func newVersionCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use: "version", Short: "show the application and UI versions", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintln(cmd.OutOrStdout(), "banbot", core.Version)
			return err
		},
	}
	addJSONQuery(cmd, func(*cobra.Command, []string) (any, error) {
		return map[string]string{"banbot": core.Version, "ui": core.UIVersion}, nil
	})
	return cmd
}

func newDoctorCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "doctor", Short: "inspect local environment without loading credentials", Args: cobra.NoArgs}
	var dir string
	cmd.Flags().StringVar(&dir, "datadir", "", "path to the data directory")
	addJSONQuery(cmd, func(*cobra.Command, []string) (any, error) {
		return map[string]any{
			"go_version": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH,
			"data_dir":     directoryStatus(config.ResolveDataDir(dir)),
			"strategy_dir": directoryStatus(strings.TrimSpace(os.Getenv("BanStratDir"))),
		}, nil
	})
	return cmd
}

func directoryStatus(dir string) string {
	if dir == "" {
		return "unset"
	}
	info, err := os.Stat(dir)
	switch {
	case os.IsNotExist(err):
		return "missing"
	case err != nil:
		return "unavailable"
	case !info.IsDir():
		return "not_directory"
	default:
		return "present"
	}
}

// Only bind flags consumed by the read-only commands.
func bindQueryConfig(args *config.CmdArgs, flags *pflag.FlagSet) {
	flags.StringVar(&args.DataDir, "datadir", "", "path to the data directory")
	flags.StringArrayVar((*[]string)(&args.Configs), "config", nil, "config path; may be repeated")
	flags.BoolVar(&args.NoDefault, "no-default", false, "ignore config.yml and config.local.yml")
}

func newValidateConfigCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "validate-config", Short: "statically validate a backtest configuration", Args: cobra.NoArgs}
	var args config.CmdArgs
	bindQueryConfig(&args, cmd.Flags())
	cmd.Flags().StringVar(&args.ConfigData, "config-data", "", "inline YAML config")
	addJSONQuery(cmd, func(*cobra.Command, []string) (any, error) {
		spec, err := config.LoadRunSpec(&args, false)
		if err != nil {
			// Parser errors can quote values from inputs such as the DSN.
			return nil, &queryError{"invalid_config", "Could not load configuration. Check the config sources and values."}
		}
		report, inspectErr := InspectBacktestRunSpec(spec)
		if inspectErr != nil {
			return nil, &queryError{"preflight_failed", "Configuration did not pass static backtest validation."}
		}
		warnings := make([]string, 0, len(report.Warnings))
		for _, warning := range report.Warnings {
			warnings = append(warnings, warning.Code)
		}
		return map[string]any{
			"valid": true, "engines": report.Engines, "strategy_count": len(report.Strategies), "warnings": warnings,
		}, nil
	})
	return cmd
}

func newQueryListStratsCommand() *cobra.Command {
	cmd := strat.NewListStratsCommand()
	addJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		prefix, _ := cmd.Flags().GetString("prefix")
		names := slices.Sorted(maps.Keys(strat.SnapshotStrategyFactories()))
		matches := make([]string, 0, len(names))
		for _, name := range names {
			if strings.HasPrefix(name, prefix) {
				matches = append(matches, name)
			}
		}
		return matches, nil
	})
	return cmd
}

func newTaskStatusCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "task-status ID", Short: "read a development task's persisted status", Args: cobra.ExactArgs(1)}
	var dir string
	cmd.Flags().StringVar(&dir, "datadir", "", "path to the data directory")
	addJSONQuery(cmd, func(cmd *cobra.Command, args []string) (any, error) {
		id, err := strconv.ParseInt(args[0], 10, 64)
		if err != nil || id <= 0 {
			return nil, &queryError{"invalid_arguments", "Expected a positive task ID."}
		}
		dataDir := config.ResolveDataDir(dir)
		if dataDir == "" {
			return nil, &queryError{"invalid_arguments", "--datadir or BanDataDir is required."}
		}
		root, err := os.OpenRoot(dataDir)
		if err != nil {
			return nil, &queryError{"task_store_unavailable", "Could not open the task data directory."}
		}
		defer root.Close()
		info, err := root.Lstat("banpub.db")
		if err != nil || !info.Mode().IsRegular() {
			return nil, &queryError{"task_store_unavailable", "Expected a regular banpub.db file in the data directory."}
		}
		// SQLite needs a pathname to read the database and its WAL sidecars.
		// The data directory is the local operator's trusted workspace.
		path := filepath.ToSlash(filepath.Join(dataDir, "banpub.db"))
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
		db, err := sql.Open("sqlite", dsn.String())
		if err != nil {
			return nil, &queryError{"task_store_unavailable", "Could not open the task database."}
		}
		defer db.Close()
		ctx, cancel := context.WithTimeout(cmd.Context(), 5*time.Second)
		defer cancel()
		task, err := ormu.New(db).GetTask(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, &queryError{"task_not_found", "No task with that ID exists."}
		}
		if err != nil {
			return nil, &queryError{"task_store_unavailable", "Could not read the task database."}
		}
		return map[string]any{
			"id": task.ID, "mode": task.Mode, "status": task.Status, "progress": task.Progress,
			"created_ms": task.CreateAt, "start_ms": task.StartAt, "stop_ms": task.StopAt,
		}, nil
	})
	return cmd
}
