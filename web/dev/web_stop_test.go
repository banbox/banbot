package dev

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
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

	cmd := NewCommandWithFactory(func(*CmdArgs) (*DevServer, func(), error) {
		server, err := NewDevServer(DevDeps{Data: &data.RuntimeDeps{Env: &rtenv.Env{
			Config: config.NewSpecWithDirs(&config.Config{}, t.TempDir(), "")}}, SetupOnly: true})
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
