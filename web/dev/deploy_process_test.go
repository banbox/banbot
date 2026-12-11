//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package dev

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/gofiber/fiber/v2"
)

const deployFixtureSecret = "fixture-secret"

func deployFixture(id string, port int) []byte {
	return []byte(fmt.Sprintf(`name: deploy-%s
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
base_currency: USDT
api_server:
  enable: true
  bind_ip: 127.0.0.1
  port: %d
  jwt_secret_key: %s
`, id, port, deployFixtureSecret))
}

func TestDeployProcessGracefulStopAndReload(t *testing.T) {
	t.Setenv("BANBOT_DEPLOY_TEST_SECRET", "parent-only")
	t.Setenv("BanDataDir", "parent-data")
	t.Setenv("BanStratDir", "parent-strategies")
	t.Setenv("BANBOT_LIFECYCLE", "off")
	t.Setenv("LC_MESSAGES", "C")
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	strategy := t.TempDir()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	assets := filepath.Join(base, "uidist")
	if err := os.Mkdir(assets, 0700); err != nil {
		t.Fatal(err)
	}
	for name, contents := range map[string]string{"index.html": "<html></html>", "version.txt": core.UIVersion} {
		if err := os.WriteFile(filepath.Join(assets, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	m := &deployManager{}
	t.Cleanup(m.close)
	m.command = func(exe string, args ...string) *exec.Cmd {
		want := []string{"trade", "--no-default", "--config", filepath.Join(base, "deploy", "runs", "first", "config.yml"),
			"--datadir", filepath.Join(base, "deploy", "robot")}
		realExe, _ := os.Executable()
		if exe != realExe || !reflect.DeepEqual(args, want) {
			t.Fatalf("unexpected command %q %q", exe, args)
		}
		return exec.Command(exe, append([]string{"-test.run=^TestDeployProcessChild$", "--", deployFixtureSecret, strategy, address}, args...)...)
	}
	started, err := m.start("first", "paper", port, deployFixture("first", port), base, strategy)
	if err != nil || started.Status != deployStarting || started.DashURL != "" {
		t.Fatalf("start = %+v, %v", started, err)
	}
	ready := awaitDeployRun(t, m, "first", func(run deployRun) bool {
		return run.Status == deployRunning && run.Lifecycle != nil && len(run.Lifecycle.Current.Events) > 0
	})
	if ready.DashURL != "http://"+address+"/dash/" {
		t.Fatalf("ready dashboard URL = %q", ready.DashURL)
	}
	if events := ready.Lifecycle.Current.Events; len(events) != 1 || events[0].Kind != "startup" {
		t.Fatalf("unexpected filtered startup events %+v", events)
	}
	info, err := os.Stat(filepath.Join(base, "deploy", "runs", "first", "config.yml"))
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("unexpected config permissions %v, %v", info, err)
	}

	if again, err := m.start("first", "ignored", 0, nil, base, ""); err != nil || again.Account != "paper" {
		t.Fatalf("duplicate = %+v, %v", again, err)
	}
	var reloaded deployManager
	if _, err := reloaded.start("second", "paper", port, deployFixture("second", port), base, strategy); !errors.Is(err, errDeployBusy) {
		t.Fatalf("second manager start error = %v", err)
	}
	interrupted, err := reloaded.get("first")
	if err != nil || interrupted.Status != deployStatusFailed || interrupted.DashURL != "" ||
		interrupted.Lifecycle == nil || !strings.Contains(interrupted.Error, "unknown") {
		t.Fatalf("interrupted run = %+v, %v", interrupted, err)
	}
	stopping, err := m.stop("first")
	if err != nil || stopping.Status != deployStopping || stopping.DashURL != "" {
		t.Fatalf("stop = %+v, %v", stopping, err)
	}
	m.close()
	stopped, err := m.get("first")
	if err != nil || stopped.Status != deployStopped || stopped.ExitCode == nil || *stopped.ExitCode != 1 ||
		stopped.Lifecycle == nil || stopped.Lifecycle.Current.StoppedMS == 0 {
		t.Fatalf("stopped = %+v, %v", stopped, err)
	}
	var restored deployManager
	if err := restored.load(base); err != nil {
		t.Fatal(err)
	}
	fromDisk := restored.list()
	if len(fromDisk) != 1 || !reflect.DeepEqual(fromDisk[0], stopped) {
		t.Fatalf("restored = %+v, want %+v", fromDisk, stopped)
	}
	bytes, err := json.Marshal(fromDisk)
	if err != nil || strings.Contains(string(bytes), deployFixtureSecret) {
		t.Fatal("terminal evidence contains unsafe data")
	}
	if _, err := os.Stat(filepath.Join(base, "deploy", "runs", "first", "config.yml")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("terminal config stat = %v", err)
	}
	restored.command = func(exe string, args ...string) *exec.Cmd {
		if args[len(args)-1] != filepath.Join(base, "deploy", "robot") {
			t.Fatalf("redeployment changed the robot datadir: %q", args)
		}
		return exec.Command(exe, "-test.run=^TestDeployProcessChild$", "--", deployFixtureSecret, "fail")
	}
	if _, err := restored.start("SECOND", "paper", port, deployFixture("SECOND", port), base, strategy); err != nil {
		t.Fatal(err)
	}
	failed := awaitDeployRun(t, &restored, "SECOND", func(run deployRun) bool { return run.Status == deployStatusFailed })
	if failed.ExitCode == nil || *failed.ExitCode != 7 || failed.Error == "" || failed.Lifecycle != nil {
		t.Fatalf("unexpected failed run %+v", failed)
	}
	if !strings.Contains(failed.Log, "Execution Hub connection or registration failed.") ||
		strings.Contains(failed.Log, deployFixtureSecret) || len(failed.Log) > 512 {
		t.Fatalf("unexpected diagnostic %q", failed.Log)
	}
	if err := os.Remove(filepath.Join(base, "deploy", "robot", "uidist", "index.html")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(assets, "index.html")); err != nil {
		t.Fatalf("child asset copy affected parent: %v", err)
	}
}

func TestDeployProcessRejectsInvalidInputAndSymlinks(t *testing.T) {
	base := t.TempDir()
	var m deployManager
	if _, err := m.start("../outside", "paper", 12781, nil, base, ""); !errors.Is(err, errDeployID) {
		t.Fatalf("path ID error = %v", err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(base, "deploy")); err != nil {
		t.Fatal(err)
	}
	if err := m.load(base); !errors.Is(err, errDeployStorage) {
		t.Fatalf("symlink error = %v", err)
	}
	base = t.TempDir()
	cfg := strings.ReplaceAll(string(deployFixture("first", 12781)), "127.0.0.1", "0.0.0.0")
	if _, err := m.start("first", "paper", 12781, []byte(cfg), base, ""); err == nil {
		t.Fatal("accepted non-loopback dashboard")
	}
}

func TestDeployProcessDoesNotUseForeignDashboard(t *testing.T) {
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"status":"pong"}`)
	}))
	defer foreign.Close()
	address := foreign.Listener.Addr().String()
	port := foreign.Listener.Addr().(*net.TCPAddr).Port
	m := &deployManager{command: func(exe string, _ ...string) *exec.Cmd {
		return exec.Command(exe, "-test.run=^TestDeployProcessChild$", "--", deployFixtureSecret, "occupied", address)
	}}
	t.Cleanup(m.close)
	if _, err := m.start("busy", "paper", port, deployFixture("busy", port), t.TempDir(), ""); err != nil {
		t.Fatal(err)
	}
	run := awaitDeployRun(t, m, "busy", func(run deployRun) bool {
		return strings.Contains(run.Log, "Dashboard port is already in use.")
	})
	if run.DashURL != "" || run.Status != deployStarting {
		t.Fatalf("foreign dashboard published: %+v", run)
	}
}

func TestDeployProcessStopsWhenDashboardStartupTimesOut(t *testing.T) {
	base := t.TempDir()
	m := &deployManager{
		startupTimeout: 300 * time.Millisecond,
		command: func(exe string, _ ...string) *exec.Cmd {
			return exec.Command(exe, "-test.run=^TestDeployProcessChild$", "--", deployFixtureSecret, "no-dashboard")
		},
	}
	t.Cleanup(m.close)
	const id = "slow-dashboard"
	if _, err := m.start(id, "paper", 12781, deployFixture(id, 12781), base, ""); err != nil {
		t.Fatal(err)
	}
	run := awaitDeployRun(t, m, id, func(run deployRun) bool { return run.Status == deployStatusFailed })
	if run.DashURL != "" || run.Error != "deployment dashboard startup timed out" {
		t.Fatalf("unexpected timeout result: %+v", run)
	}
	var restored deployManager
	if err := restored.load(base); err != nil {
		t.Fatal(err)
	}
	reopened, err := restored.get(id)
	if err != nil || reopened.Status != run.Status || reopened.Error != run.Error {
		t.Fatalf("restored result = %+v, %v", reopened, err)
	}
}

func awaitDeployRun(t *testing.T, m *deployManager, id string, ready func(deployRun) bool) deployRun {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var run deployRun
	for time.Now().Before(deadline) {
		var err error
		run, err = m.get(id)
		if err != nil {
			t.Fatal(err)
		}
		if ready(run) {
			return run
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s, last status %+v", id, run)
	return deployRun{}
}

func TestDeployProcessChild(t *testing.T) {
	if len(os.Args) < 5 || os.Args[3] != deployFixtureSecret {
		return
	}
	fmt.Fprintln(os.Stderr, deployFixtureSecret)
	if os.Args[4] == "fail" {
		fmt.Fprintln(os.Stdout, strings.Repeat(deployFixtureSecret, 10000))
		fmt.Fprint(os.Stderr, "Error: dial unix "+deployFixtureSecret)
		os.Exit(7)
	}
	if os.Args[4] == "no-dashboard" {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, syscall.SIGTERM)
		select {
		case <-signals:
			os.Exit(0)
		case <-time.After(10 * time.Second):
			os.Exit(10)
		}
	}
	if os.Args[4] == "occupied" {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, syscall.SIGTERM)
		defer signal.Stop(signals)
		app := fiber.New(fiber.Config{AppName: "banbot"})
		fmt.Fprintln(os.Stdout, "serve bot api at", os.Args[5])
		if err := app.Listen(os.Args[5]); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
		select {
		case <-signals:
			os.Exit(0)
		case <-time.After(10 * time.Second):
			os.Exit(10)
		}
	}
	if os.Getenv("BanStratDir") != os.Args[4] || os.Getenv("BANBOT_LIFECYCLE") != "on" {
		os.Exit(8)
	}
	if os.Getenv("LC_MESSAGES") != "C" || os.Getenv("BanDataDir") != "" || os.Getenv("BANBOT_DEPLOY_TEST_SECRET") != "" {
		os.Exit(12)
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)
	dataDir := os.Args[len(os.Args)-1]
	if _, err := os.Stat(filepath.Join(dataDir, "uidist", "index.html")); err != nil {
		os.Exit(11)
	}
	journalDir := filepath.Join(dataDir, "execution", "robot-lifecycle")
	if err := os.MkdirAll(journalDir, 0700); err != nil {
		os.Exit(9)
	}
	hash := sha256.Sum256([]byte(`["deploy-first","dry_run","binance/linear/dry_run","paper","USDT"]`))
	name := fmt.Sprintf("%x.json", hash)
	journal := lifecycle.Open(filepath.Join(journalDir, name))
	journal.Record("startup", "started")
	journal.Record("error", deployFixtureSecret)
	app := fiber.New(fiber.Config{AppName: "banbot"})
	app.Get("/api/ping", func(c *fiber.Ctx) error { return c.JSON(fiber.Map{"status": "pong"}) })
	go func() {
		if err := app.Listen(os.Args[5]); err != nil {
			os.Exit(12)
		}
	}()
	select {
	case <-signals:
		journal.BeginStop()
		journal.Finish(nil)
		_ = app.Shutdown()
		os.Exit(1)
	case <-time.After(10 * time.Second):
		os.Exit(10)
	}
}
