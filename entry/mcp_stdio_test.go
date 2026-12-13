package entry

import (
	"context"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMCPReadOnlyStdio(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	projectDir := t.TempDir()
	cmd := newMCPCommand(func(args *dev.CmdArgs) (*dev.DevServer, func(), error) {
		if args.StrategyDir != projectDir || args.MCPWrite {
			t.Errorf("unexpected launch scope: %#v", args)
		}
		return dev.NewEmptyServer(), func() {}, nil
	})
	cmd.SetArgs([]string{"--read-only", "--project-dir", projectDir})
	cmd.SetIn(serverSide)
	cmd.SetOut(serverSide)
	done := make(chan error, 1)
	go func() {
		done <- cmd.ExecuteContext(ctx)
	}()

	mcpClient := protocol.NewClient(&protocol.Implementation{Name: "read-only-test", Version: "1"}, nil)
	session, err := mcpClient.Connect(ctx, &protocol.IOTransport{Reader: clientSide, Writer: clientSide}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if _, err := checkMCPTools(ctx, session, false); err != nil {
		t.Fatal(err)
	}
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"list_tasks", "get_task_center_status"} {
		if !slices.ContainsFunc(list.Tools, func(tool *protocol.Tool) bool { return tool.Name == name }) {
			t.Errorf("read-only MCP did not advertise %s", name)
		}
	}
	for _, name := range []string{"submit_backtest", "submit_optimize", "submit_data_download", "cancel_task", "build", "save_strategy_source"} {
		result, err := session.CallTool(ctx, &protocol.CallToolParams{Name: name})
		if err == nil && (result == nil || !result.IsError) {
			t.Errorf("read-only MCP accepted %s", name)
		}
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestMCPDoctorResearchToolProfiles(t *testing.T) {
	for _, tc := range []struct {
		name  string
		level mcp.Level
		ok    bool
	}{
		{"research", mcp.Run, true},
		{"editing", mcp.Edit, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			clientSide, serverSide := net.Pipe()
			defer clientSide.Close()
			defer serverSide.Close()
			registry := dev.NewEmptyServer().MCPRegistry()
			done := make(chan error, 1)
			go func() { done <- registry.RunStdio(ctx, serverSide, serverSide, tc.level) }()

			client := protocol.NewClient(&protocol.Implementation{Name: "doctor-test", Version: "1"}, nil)
			session, err := client.Connect(ctx, &protocol.IOTransport{Reader: clientSide, Writer: clientSide}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			if _, err := checkMCPTools(ctx, session, true); (err == nil) != tc.ok {
				t.Errorf("research profile validation = %v, want success %t", err, tc.ok)
			}
			if err := session.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}
