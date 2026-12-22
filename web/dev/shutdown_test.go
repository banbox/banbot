package dev

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/rtenv"
)

// A setup-only server has no runtime context, so only the command context can end it on SIGINT/SIGTERM.
func TestSetupOnlyWebStopsWhenCommandContextIsCancelled(t *testing.T) {
	dir := t.TempDir()
	// installed assets: no download on start
	if err := os.MkdirAll(filepath.Join(dir, "uidist"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"index.html": "x", "version.txt": core.UIVersion} {
		if err := os.WriteFile(filepath.Join(dir, "uidist", name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	factory := func(*CmdArgs) (*DevServer, func(), error) {
		server, err := NewDevServer(DevDeps{Data: &data.RuntimeDeps{Env: &rtenv.Env{
			Config: config.NewSpecWithDirs(&config.Config{}, dir, ""),
		}}, SetupOnly: true, SetupArgs: &config.LoadOptions{}})
		if err != nil {
			return nil, nil, err
		}
		return server, nil, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	command := NewCommandWithFactory(factory)
	command.SetArgs([]string{"--host=127.0.0.1", "--port=0", "--mcp=false", "--open=false"})
	go func() { done <- command.ExecuteContext(ctx) }()
	time.Sleep(300 * time.Millisecond) // let it listen
	select {
	case err := <-done:
		t.Fatalf("server exited before cancellation: %v", err)
	default:
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("setup-only server ignored the command context")
	}
}
