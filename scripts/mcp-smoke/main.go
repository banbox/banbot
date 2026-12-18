// Command mcp-smoke exercises developer MCP over stdio or HTTP.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"

	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
	"gopkg.in/yaml.v3"
)

var errSkip = errors.New("local fixture unavailable")

const cancelledStatus = 5

type fixture struct {
	Config   string
	Market   []byte
	Database struct {
		URL         string `yaml:"url"`
		RegistryURL string `yaml:"sid_registry_url"`
	} `yaml:"database"`
	Exchange struct {
		Name string `yaml:"name"`
	} `yaml:"exchange"`
}

func loadFixture(path string) (fixture, error) {
	var result fixture
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return result, fmt.Errorf("%w: config file is missing", errSkip)
	}
	if err != nil {
		return result, err
	}
	var root map[string]any
	if err := yaml.Unmarshal(raw, &root); err != nil {
		return result, fmt.Errorf("read fixture YAML: %w", err)
	}
	if err := yaml.Unmarshal(raw, &result); err != nil {
		return result, fmt.Errorf("read fixture settings: %w", err)
	}
	exchange, _ := root["exchange"].(map[string]any)
	venue, _ := exchange[result.Exchange.Name].(map[string]any)
	market, _ := venue["market_snapshot"].(string)
	if strings.HasPrefix(market, "@") {
		market = filepath.Join(filepath.Dir(path), strings.TrimPrefix(market, "@"))
		market, err = filepath.Abs(market)
		if err != nil {
			return result, err
		}
	}
	if !filepath.IsAbs(market) {
		return result, fmt.Errorf("%w: fixture needs an absolute or config-relative @ exchange market_snapshot path", errSkip)
	}
	result.Market, err = os.ReadFile(market)
	if errors.Is(err, os.ErrNotExist) {
		return result, fmt.Errorf("%w: exchange market snapshot is missing", errSkip)
	} else if err != nil {
		return result, err
	}
	if hash, _ := venue["market_snapshot_sha256"].(string); hash != fmt.Sprintf("%x", sha256.Sum256(result.Market)) {
		return result, errors.New("fixture market snapshot does not match market_snapshot_sha256")
	}
	if result.Database.URL == "" {
		return result, fmt.Errorf("%w: fixture needs database.url", errSkip)
	}
	venue["market_snapshot"] = "@markets.json"
	root["bt_no_kline_download"] = true
	config, err := yaml.Marshal(root)
	result.Config = string(config)
	return result, err
}

func localDatabase(dsn string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		(u.Hostname() != "localhost" && u.Hostname() != "127.0.0.1" && u.Hostname() != "::1") ||
		u.Query().Has("host") || u.Query().Has("hostaddr") || u.Query().Has("service") {
		return "", errors.New("fixture must use a loopback PostgreSQL or QuestDB URL")
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	return net.JoinHostPort(u.Hostname(), port), nil
}

func checkDatabase(ctx context.Context, dsn string) error {
	address, err := localDatabase(dsn)
	if err != nil {
		return err
	}
	probe, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	conn, err := pgx.Connect(probe, dsn)
	if err != nil {
		var dbErr *pgconn.PgError
		if errors.As(err, &dbErr) && dbErr.Code != "3D000" {
			return fmt.Errorf("database connection error at %s (SQLSTATE %s)", address, dbErr.Code)
		}
		return fmt.Errorf("%w: could not open the database at %s", errSkip, address)
	}
	return conn.Close(probe)
}

func stageStaticUI(dir string) error {
	ui := filepath.Join(dir, "uidist")
	if err := os.Mkdir(ui, 0700); err != nil {
		return err
	}
	// The Web server needs a current static index before it can start MCP.
	if err := os.WriteFile(filepath.Join(ui, "index.html"), []byte("<!doctype html><title>Banbot MCP smoke</title>"), 0600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(ui, "version.txt"), []byte(core.UIVersion), 0600)
}

func freePort() (string, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	return port, l.Close()
}

type task struct {
	ID     int64  `json:"id"`
	Mode   string `json:"mode"`
	Status int    `json:"status"`
}

func callTask(ctx context.Context, session *protocol.ClientSession, tool string, args map[string]any) (task, error) {
	var result task
	response, err := session.CallTool(ctx, &protocol.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		return result, fmt.Errorf("%s: %w", tool, err)
	}
	raw, err := json.Marshal(response.StructuredContent)
	if err != nil {
		return result, err
	}
	var body struct {
		Data   task `json:"data"`
		Source struct {
			TaskID int64 `json:"task_id"`
		} `json:"source"`
		Error struct {
			Code    string `json:"code"`
			Stage   string `json:"stage"`
			Field   string `json:"field"`
			Reason  string `json:"reason"`
			Details any    `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return result, fmt.Errorf("%s: invalid structured result: %w", tool, err)
	}
	if response.IsError {
		details, _ := json.Marshal(body.Error.Details)
		return result, fmt.Errorf("%s: tool error %s at %s (%s): %s details=%s",
			tool, body.Error.Code, body.Error.Stage, body.Error.Field, body.Error.Reason, details)
	}
	// cancel_task answers with the compact cancel result (id, status, stage), which carries no mode.
	wantMode := tool == "cancel_task" && body.Data.Mode == "" || body.Data.Mode == "backtest"
	if body.Data.ID <= 0 || body.Data.ID != body.Source.TaskID || !wantMode {
		return result, fmt.Errorf("%s: invalid backtest task identity", tool)
	}
	return body.Data, nil
}

func exercise(ctx context.Context, endpoint, config string) error {
	client := protocol.NewClient(&protocol.Implementation{Name: "banbot-mcp-smoke"}, nil)
	session, err := client.Connect(ctx, &protocol.StreamableClientTransport{
		Endpoint: endpoint, HTTPClient: &http.Client{Transport: &http.Transport{Proxy: nil}},
	}, nil)
	if err != nil {
		return fmt.Errorf("initialize MCP: %w", err)
	}
	defer session.Close()
	tools, err := session.ListTools(ctx, nil)
	if err != nil {
		return fmt.Errorf("tools/list: %w", err)
	}
	want := map[string]bool{"submit_backtest": true, "get_task": true, "cancel_task": true}
	for _, tool := range tools.Tools {
		delete(want, tool.Name)
	}
	if len(want) != 0 {
		return fmt.Errorf("tools/list: missing %v", want)
	}

	started, err := callTask(ctx, session, "submit_backtest", map[string]any{
		"configs": map[string]string{"smoke.yml": config}, "idempotency_key": "mcp-smoke",
	})
	if err != nil {
		return err
	}
	args := map[string]any{"task_id": started.ID}
	for attempt := 0; attempt < 3; attempt++ {
		current, err := callTask(ctx, session, "get_task", args)
		if err != nil {
			return err
		}
		if current.ID != started.ID {
			return fmt.Errorf("get_task returned ID %d for task %d", current.ID, started.ID)
		}
		if current.Status == 2 {
			break
		}
		if current.Status != 1 {
			return fmt.Errorf("task %d is already terminal (status %d); check the offline fixture", started.ID, current.Status)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
	cancelled, err := callTask(ctx, session, "cancel_task", args)
	if err != nil {
		return err
	}
	if cancelled.ID != started.ID || cancelled.Status != cancelledStatus {
		return fmt.Errorf("task %d did not cancel", started.ID)
	}
	final, err := callTask(ctx, session, "get_task", args)
	if err != nil {
		return err
	}
	if final != cancelled {
		return fmt.Errorf("task %d cancellation was not persisted", started.ID)
	}
	fmt.Printf("PASS: tools/list, submit_backtest, get_task, cancel_task and final status for task %d\n", started.ID)
	return nil
}

func run(ctx context.Context, bin, path string, verbose bool) error {
	if bin == "" || path == "" {
		return fmt.Errorf("%w: supply --bin and --config", errSkip)
	}
	resolvedBin, err := exec.LookPath(bin)
	if err != nil {
		return fmt.Errorf("%w: Banbot binary is not executable", errSkip)
	}
	config, err := loadFixture(path)
	if err != nil {
		return err
	}
	for _, dsn := range []string{config.Database.URL, config.Database.RegistryURL} {
		if dsn == "" {
			continue
		}
		if err := checkDatabase(ctx, dsn); err != nil {
			return err
		}
	}

	dir, err := os.MkdirTemp("", "banbot-mcp-smoke-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err := stageStaticUI(dir); err != nil {
		return err
	}
	configPath := filepath.Join(dir, "smoke.yml")
	if err := os.WriteFile(filepath.Join(dir, "markets.json"), config.Market, 0600); err != nil {
		return err
	}
	if err := os.WriteFile(configPath, []byte(config.Config), 0600); err != nil {
		return err
	}
	mcpPort, err := freePort()
	if err != nil {
		return err
	}
	address := net.JoinHostPort("127.0.0.1", mcpPort)
	cmd := exec.Command(resolvedBin, "web", "--mcp", "--host", "127.0.0.1", "--port", "0", "--mcp-port", mcpPort,
		"--datadir", dir, "--config", configPath, "--logfile", filepath.Join(dir, "banbot.log"))
	if verbose {
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	goroutine.Detached("main.run", func() { done <- cmd.Wait() })
	defer func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	}()

	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			done <- err
			return fmt.Errorf("dev web exited before MCP was ready (%w)", err)
		case <-ctx.Done():
			return fmt.Errorf("waiting for dev MCP: %w", ctx.Err())
		case <-tick.C:
			conn, err := net.DialTimeout("tcp", address, 200*time.Millisecond)
			if err == nil {
				_ = conn.Close()
				return exercise(ctx, "http://"+address+"/api/mcp", config.Config)
			}
		}
	}
}

func main() {
	entry.SetupProcess()
	if os.Getenv(stdioFixtureEnv) == "1" && len(os.Args) > 1 {
		switch os.Args[1] {
		case "mcp":
			if err := runStdioFixture(os.Args[2:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		case "tool":
			if err := listFixtureStrategies(os.Args[2:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			return
		case "backtest":
			// The scheduler owns this child and can interrupt it at any point.
			time.Sleep(time.Minute)
			os.Exit(1)
		}
	}
	bin := flag.String("bin", "", "path to Banbot with the fixture strategy compiled in")
	config := flag.String("config", "", "offline fixture YAML with loopback database and a market snapshot")
	clients := flag.Bool("clients", false, "check generated Claude Code, Codex and Cursor stdio configs offline")
	timeout := flag.Duration("timeout", 30*time.Second, "time limit including server startup")
	verbose := flag.Bool("verbose", false, "show developer server logs")
	flag.Parse()
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	var err error
	if *clients {
		err = runClients(ctx, *bin, *verbose)
	} else {
		err = run(ctx, *bin, *config, *verbose)
	}
	switch {
	case errors.Is(err, errSkip):
		fmt.Printf("SKIP: %v\n", err)
	case err != nil:
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
