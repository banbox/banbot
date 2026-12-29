package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/childenv"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/pelletier/go-toml/v2"
)

type serverConfig struct {
	Command string            `json:"command" toml:"command"`
	Args    []string          `json:"args" toml:"args"`
	Env     map[string]string `json:"env" toml:"env"`
	Type    string            `json:"type" toml:"type"`
	URL     string            `json:"url" toml:"url"`
}

// stdioFixturePass declares the fixture switch to banbot's child environment allow list. It names itself too,
// because the fixture server starts further children of its own.
const stdioFixturePass = childenv.PassEnv + "=" + stdioFixtureEnv + "," + childenv.PassEnv

func decodeClientConfig(client string, raw []byte) (serverConfig, error) {
	var config struct {
		Servers map[string]serverConfig `json:"mcpServers" toml:"mcp_servers"`
	}
	decode := json.Unmarshal
	if client == "codex" {
		decode = toml.Unmarshal
	}
	if err := decode(raw, &config); err != nil {
		return serverConfig{}, fmt.Errorf("parse generated config: %w", err)
	}
	server, ok := config.Servers["banbot"]
	if !ok || server.Command == "" || len(server.Args) == 0 || server.Args[0] != "mcp" ||
		server.URL != "" || (server.Type != "" && server.Type != "stdio") {
		return serverConfig{}, errors.New("expected a Banbot stdio entry")
	}
	return server, nil
}

func runClients(ctx context.Context, bin string, verbose bool) error {
	if bin == "" {
		return fmt.Errorf("%w: --clients requires --bin", errSkip)
	}
	bin, err := exec.LookPath(bin)
	if err != nil {
		return fmt.Errorf("%w: Banbot binary is not executable", errSkip)
	}
	fixtureBin, err := os.Executable()
	if err != nil {
		return err
	}
	// Both filesystem paths and arguments must round-trip through JSON and TOML.
	root, err := os.MkdirTemp("", "banbot mcp smoke-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)
	project := filepath.Join(root, "strategy project")
	if err := os.Mkdir(project, 0700); err != nil {
		return err
	}
	configPath := filepath.Join(root, "fixture config.yml")
	if err := os.WriteFile(configPath, []byte(stdioBacktestConfig), 0600); err != nil {
		return err
	}
	for _, client := range []string{"claude-code", "codex", "cursor"} {
		for _, allowResearch := range []bool{false, true} {
			mode := "read-only"
			if allowResearch {
				mode = "research-run"
			}
			dataDir := filepath.Join(root, client+" "+mode)
			if err := os.Mkdir(dataDir, 0700); err != nil {
				return err
			}
			paths := clientPaths{binary: fixtureBin, data: dataDir, project: project, config: configPath}
			if err := checkClient(ctx, bin, client, paths, allowResearch, verbose); err != nil {
				return fmt.Errorf("%s %s: %w", client, mode, err)
			}
			fmt.Printf("PASS: %s %s config and stdio\n", client, mode)
		}
	}
	doctor := exec.CommandContext(ctx, bin, "mcp", "doctor", "--binary", fixtureBin,
		"--datadir", filepath.Join(root, "claude-code read-only"), "--project-dir", project,
		"--config", configPath, "--strategy", stdioFixtureStrategy)
	// The doctor gives the strategy binary an allow-listed environment, so the fixture switch is declared.
	doctor.Env = append(os.Environ(), stdioFixtureEnv+"=1", stdioFixturePass)
	output, err := doctor.CombinedOutput()
	if err != nil {
		return fmt.Errorf("MCP doctor: %w: %s", err, strings.TrimSpace(string(output)))
	}
	fmt.Println("PASS: MCP doctor and fixture strategy")
	return nil
}

type clientPaths struct {
	binary, data, project, config string
}

func checkClient(ctx context.Context, bin, client string, paths clientPaths, allowResearch, verbose bool) error {
	expected := []struct{ flag, path string }{
		{"--datadir", paths.data}, {"--project-dir", paths.project}, {"--config", paths.config},
	}
	args := []string{"mcp", "config", "--client", client, "--binary", paths.binary}
	for _, item := range expected {
		args = append(args, item.flag, item.path)
	}
	if allowResearch {
		args = append(args, "--allow-research-run")
	}
	generate := exec.CommandContext(ctx, bin, args...)
	raw, err := generate.Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return fmt.Errorf("generate config: %w: %s", err, strings.TrimSpace(string(exit.Stderr)))
		}
		return fmt.Errorf("generate config: %w", err)
	}
	server, err := decodeClientConfig(client, raw)
	if err != nil {
		return err
	}
	// Resolve symlinks on both sides because the generator may canonicalize paths.
	wantBin, err := filepath.EvalSymlinks(paths.binary)
	if err != nil {
		return err
	}
	gotBin, err := filepath.EvalSymlinks(server.Command)
	if err != nil || !filepath.IsAbs(server.Command) || gotBin != wantBin {
		return fmt.Errorf("wrong command in generated config: %q", server.Command)
	}
	for _, item := range expected {
		got := slices.Index(server.Args, item.flag)
		if got < 0 || got+1 == len(server.Args) {
			return fmt.Errorf("missing %s value", item.flag)
		}
		gotPath, err := filepath.EvalSymlinks(server.Args[got+1])
		wantPath, wantErr := filepath.EvalSymlinks(item.path)
		if err != nil || wantErr != nil || !filepath.IsAbs(server.Args[got+1]) || gotPath != wantPath {
			return fmt.Errorf("wrong %s value: %q", item.flag, server.Args[got+1])
		}
	}
	if slices.Contains(server.Args, "--read-only") == allowResearch || slices.Contains(server.Args, "--mcp-write") {
		return fmt.Errorf("wrong permission flags in %q", server.Args)
	}

	child := exec.CommandContext(ctx, server.Command, server.Args...)
	child.Env = os.Environ()
	for _, name := range slices.Sorted(maps.Keys(server.Env)) {
		child.Env = append(child.Env, name+"="+server.Env[name])
	}
	// The server passes the switch on to the children it starts, whose environment is allow-listed too.
	child.Env = append(child.Env, stdioFixtureEnv+"=1", stdioFixturePass)
	if verbose {
		child.Stderr = os.Stderr
	}
	mcpClient := protocol.NewClient(&protocol.Implementation{Name: client + "-mcp-smoke"}, nil)
	session, err := mcpClient.Connect(ctx, &protocol.CommandTransport{
		Command: child, TerminateDuration: time.Second,
	}, nil)
	if err != nil {
		return fmt.Errorf("initialize MCP: %w", err)
	}
	defer session.Close()
	return exerciseStdio(ctx, session, allowResearch)
}

func exerciseStdio(ctx context.Context, session *protocol.ClientSession, allowResearch bool) error {
	listed, err := session.ListTools(ctx, nil)
	if err != nil {
		return fmt.Errorf("tools/list: %w", err)
	}
	names := make(map[string]bool, len(listed.Tools))
	for _, tool := range listed.Tools {
		names[tool.Name] = true
	}
	for _, name := range []string{"get_kb", "get_task"} {
		if !names[name] {
			return fmt.Errorf("tools/list: missing %s", name)
		}
	}
	for _, name := range []string{"submit_backtest", "cancel_task", "submit_optimize", "submit_data_download"} {
		if names[name] != allowResearch {
			return fmt.Errorf("tools/list: unexpected visibility of %s", name)
		}
	}
	if names["save_strategy_source"] || names["build"] {
		return errors.New("tools/list: source editing or builds are exposed")
	}
	result, err := session.CallTool(ctx, &protocol.CallToolParams{Name: "get_kb", Arguments: map[string]any{}})
	if err != nil {
		return fmt.Errorf("get_kb: %w", err)
	}
	if result.IsError || result.StructuredContent == nil {
		return errors.New("get_kb did not return structured knowledge")
	}
	if !allowResearch {
		return nil
	}

	started, err := callTask(ctx, session, "submit_backtest", map[string]any{
		"configs": map[string]string{"smoke.yml": stdioBacktestConfig}, "idempotency_key": "mcp-smoke",
	})
	if err != nil {
		return err
	}
	args := map[string]any{"task_id": started.ID}
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		current, err := callTask(ctx, session, "get_task", args)
		if err != nil {
			return err
		}
		if current.ID != started.ID {
			return fmt.Errorf("get_task returned ID %d for task %d", current.ID, started.ID)
		}
		if current.Status == ormu.BtStatusRunning {
			break
		}
		if current.Status != ormu.BtStatusInit {
			return fmt.Errorf("task %d reached status %d before cancellation", current.ID, current.Status)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	cancelled, err := callTask(ctx, session, "cancel_task", args)
	if err != nil {
		return err
	}
	final, err := callTask(ctx, session, "get_task", args)
	if err != nil {
		return err
	}
	if cancelled.ID != started.ID || cancelled.Status != cancelledStatus || final.ID != cancelled.ID || final.Status != cancelled.Status {
		return fmt.Errorf("task %d cancellation was not persisted", started.ID)
	}
	return nil
}
