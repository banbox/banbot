package tool

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/spf13/cobra"
)

func NewDoctor() *cobra.Command {
	cmd := &cobra.Command{Use: "doctor", Short: "inspect local environment without loading credentials", Args: cobra.NoArgs}
	var dir string
	cmd.Flags().StringVar(&dir, "datadir", "", "path to the data directory")
	cmdkit.AddJSONQuery(cmd, func(*cobra.Command, []string) (any, error) {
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

func NewListStrats() *cobra.Command {
	cmd := newListStrats()
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		prefix, _ := cmd.Flags().GetString("prefix")
		return registeredStrategyNames(prefix), nil
	})
	return cmd
}

func NewTaskStatus() *cobra.Command {
	cmd := &cobra.Command{Use: "task-status ID", Short: "read a development task's persisted status", Args: cobra.ExactArgs(1)}
	var dir string
	cmd.Flags().StringVar(&dir, "datadir", "", "path to the data directory")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, args []string) (any, error) {
		id, err := strconv.ParseInt(args[0], 10, 64)
		if err != nil || id <= 0 {
			return nil, cmdkit.Fail("invalid_arguments", "Expected a positive task ID.")
		}
		dataDir := config.ResolveDataDir(dir)
		if dataDir == "" {
			return nil, cmdkit.Fail("invalid_arguments", "--datadir or BanDataDir is required.")
		}
		root, err := os.OpenRoot(dataDir)
		if err != nil {
			return nil, cmdkit.Fail("task_store_unavailable", "Could not open the task data directory.")
		}
		defer root.Close()
		info, err := root.Lstat("banpub.db")
		if err != nil || !info.Mode().IsRegular() {
			return nil, cmdkit.Fail("task_store_unavailable", "Expected a regular banpub.db file in the data directory.")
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
			return nil, cmdkit.Fail("task_store_unavailable", "Could not open the task database.")
		}
		defer db.Close()
		ctx, cancel := context.WithTimeout(cmd.Context(), 5*time.Second)
		defer cancel()
		task, err := ormu.New(db).GetTask(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, cmdkit.Fail("task_not_found", "No task with that ID exists.")
		}
		if err != nil {
			return nil, cmdkit.Fail("task_store_unavailable", "Could not read the task database.")
		}
		return map[string]any{
			"id": task.ID, "mode": task.Mode, "status": task.Status, "progress": task.Progress,
			"created_ms": task.CreateAt, "start_ms": task.StartAt, "stop_ms": task.StopAt,
		}, nil
	})
	return cmd
}
