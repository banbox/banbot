package trader

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/control"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banexg/errs"
)

type killCapture struct {
	mu     sync.Mutex
	events []string
}

func (c *killCapture) Notify(_ context.Context, msg notify.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, msg.Fields["event"].(string))
	return nil
}

func (c *killCapture) wait(t *testing.T, event string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for _, e := range c.events {
			if e == event {
				c.mu.Unlock()
				return
			}
		}
		c.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("event %q not sent, got %v", event, c.events)
}

func isolateKillSwitch(t *testing.T) *killCapture {
	t.Helper()
	capture := &killCapture{}
	core.ResetKillSwitch("test")
	t.Cleanup(func() { core.ResetKillSwitch("test") })
	return capture
}

func TestKillSwitchBlocksAgentSourcesOnly(t *testing.T) {
	isolateKillSwitch(t)
	svc := remoteServiceForTest(t, map[string]*config.AccountConfig{"acc": {}})
	closeCmd := func(source, key string) control.RemoteCommand {
		return control.RemoteCommand{Source: source, Actor: "u", Principal: "u", Account: "acc", Action: control.RemoteActionCloseOrder,
			OrderID: 7, Idempotency: key, Confirmed: true,
			ExecClose: func() (int, int, *errs.Error) { return 1, 0, nil }}
	}
	core.TripKillSwitch("test trip", "tester")
	// Agent sources are refused before anything runs, including the server-approval check for MCP.
	for _, source := range []string{control.RemoteSourceScript} {
		if _, err := svc.Run(closeCmd(source, "a-"+source)); err == nil || !strings.Contains(err.Error(), "kill switch") {
			t.Fatalf("%s write was not refused: %v", source, err)
		}
	}
	if err := control.CheckKillSwitch(control.RemoteSourceMCP); err == nil {
		t.Fatal("mcp writes must be refused while tripped")
	}
	// A human reducing risk through the dashboard, Telegram or the CLI keeps working.
	for _, source := range []string{control.RemoteSourceWeb, control.RemoteSourceTelegram, control.RemoteSourceCLI} {
		res, err := svc.Run(closeCmd(source, "h-"+source))
		if err != nil || res == nil || res.CloseNum != 1 {
			t.Fatalf("%s close was blocked by the kill switch: %+v %v", source, res, err)
		}
	}
	core.ResetKillSwitch("tester")
	if err := control.CheckKillSwitch(control.RemoteSourceMCP); err != nil {
		t.Fatal(err)
	}
}

func TestKillSwitchPersistsAcrossRestart(t *testing.T) {
	capture := isolateKillSwitch(t)
	dir := t.TempDir()
	stop, err := control.EnableKillSwitchPersistence(dir, capture)
	if err != nil {
		t.Fatal(err)
	}
	core.TripKillSwitch("drawdown", "agent")
	capture.wait(t, "kill_switch_tripped")
	info, err := os.Stat(filepath.Join(dir, control.KillSwitchFile))
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("state file: %v %v", info, err)
	}
	// Simulated restart: a fresh process has an untripped in-memory switch.
	stop()
	core.ResetKillSwitch("fresh process")
	if core.KillSwitchTripped() {
		t.Fatal("setup")
	}
	stop, err = control.EnableKillSwitchPersistence(dir, capture)
	if err != nil || !core.KillSwitchTripped() || core.KillSwitch().Reason != "drawdown" || core.KillSwitch().By != "agent" {
		t.Fatalf("restart did not restore the switch: %v %+v", err, core.KillSwitch())
	}
	core.ResetKillSwitch("admin")
	capture.wait(t, "kill_switch_reset")
	stop()
	core.ResetKillSwitch("fresh process")
	stop, _ = control.EnableKillSwitchPersistence(dir, capture)
	defer stop()
	if core.KillSwitchTripped() {
		t.Fatal("a reset switch must stay reset after restart")
	}
}

func TestKillSwitchCorruptStateFailsClosed(t *testing.T) {
	capture := isolateKillSwitch(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, control.KillSwitchFile), []byte("{not json"), 0600); err != nil {
		t.Fatal(err)
	}
	stop, err := control.EnableKillSwitchPersistence(dir, capture)
	defer stop()
	if err == nil || !core.KillSwitchTripped() {
		t.Fatalf("corrupt state must trip the switch: %v %+v", err, core.KillSwitch())
	}
}
