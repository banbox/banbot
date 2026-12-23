package dev

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/rtenv"
)

// A setup-only workbench has no runtime to cancel its context, so the command context must stop it.
func TestSetupOnlyWebStopsWithCommandContext(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_, port, _ := net.SplitHostPort(address)
	listener.Close()

	// current assets in place: the command must not download them before it listens
	dataDir := t.TempDir()
	uiDir := filepath.Join(dataDir, "uidist")
	if err := os.Mkdir(uiDir, 0700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"index.html": "<!doctype html>", "version.txt": core.UIVersion} {
		if err := os.WriteFile(filepath.Join(uiDir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}

	cmd := NewCommandWithFactory(func(*CmdArgs) (*DevServer, func(), error) {
		server, err := NewDevServer(DevDeps{Data: &data.RuntimeDeps{Env: &rtenv.Env{
			Config: config.NewSpecWithDirs(&config.Config{}, dataDir, "")}}, SetupOnly: true})
		if err != nil {
			return nil, nil, err
		}
		return server, nil, nil
	})
	cmd.SetArgs([]string{"--open=false", "--mcp=false", "--port", port})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()

	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if conn, err := net.Dial("tcp", address); err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("web server did not listen")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("web server ignored the cancelled command context")
	}
}
