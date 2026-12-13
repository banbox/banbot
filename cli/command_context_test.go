package cli

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestCanceledExecuteDoesNotLoadConfigOrOpenResources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	missing := filepath.Join(t.TempDir(), "missing.yml")
	err := ExecuteContext(ctx, []string{"backtest", "--no-default", "--config", missing})
	if err == nil || (!errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), context.Canceled.Error())) || strings.Contains(err.Error(), "missing.yml") {
		t.Fatalf("canceled execute attempted configuration or I/O: %v", err)
	}
}
