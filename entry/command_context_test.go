package entry

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

func TestCanceledUnifiedEntriesDoNotLoadConfigOrOpenResources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	process := Process{Load: config.LoadOptions{NoDefault: true, Configs: config.ArrString{filepath.Join(t.TempDir(), "missing.yml")}}}
	for name, run := range map[string]func() error{
		"backtest": func() error {
			if err := runExplicitBackTestContext(ctx, RunOptions{Process: process}); err != nil {
				return err
			}
			return nil
		},
		"trade": func() error {
			if err := runExplicitTradeContext(ctx, RunOptions{Process: process}, nil); err != nil {
				return err
			}
			return nil
		},
		"session": func() error {
			_, _, err := openExplicitEntrySessionFromSpecContext(ctx, process, nil)
			if err != nil {
				return err
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := run()
			if err == nil || (!errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), context.Canceled.Error())) || strings.Contains(err.Error(), "missing.yml") {
				t.Fatalf("canceled entry attempted configuration or I/O: %v", err)
			}
		})
	}
}
