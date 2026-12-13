package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// KillSwitchFile is the control-plane state file under the data directory. It survives restarts: a tripped
// switch stays tripped until a human resets it.
const KillSwitchFile = "kill-switch.json"

// IsAgentSource reports whether a command source is Agent-driven (MCP tools, the in-browser assistant, scripts).
// Humans acting through the dashboard, Telegram or the CLI are never blocked by the kill switch, so a position
// can always be reduced by hand.
func IsAgentSource(source string) bool {
	return source == RemoteSourceMCP || source == RemoteSourceScript
}

// CheckKillSwitch rejects Agent-driven writes while the process-wide kill switch is tripped.
func CheckKillSwitch(source string) *errs.Error {
	if IsAgentSource(source) && core.KillSwitchTripped() {
		reason := core.KillSwitch().Reason
		return errs.NewMsg(errs.CodeParamInvalid, "kill switch tripped (%s): agent writes are stopped", reason)
	}
	return nil
}

// NotifyApproval sends an approval_notify message through n (nil drops it). It never blocks the caller and
// never carries secrets: callers pass only ids, actions, principals and short reasons.
func NotifyApproval(n notify.Notifier, event, account, text string, extra map[string]any) {
	if n == nil {
		return
	}
	fields := map[string]any{"event": event, "text": text}
	for k, v := range extra {
		if _, taken := fields[k]; !taken && k != "type" && k != "account" {
			fields[k] = v
		}
	}
	msg := notify.Message{Type: notify.MsgTypeApprovalNotify, Account: account, Fields: fields}
	go func() {
		defer func() {
			if recover() != nil {
				log.Warn("approval notification failed")
			}
		}()
		_ = n.Notify(context.Background(), msg)
	}()
}

// killSwitchGuard persists the process-wide kill switch to one state file and reports its changes through
// notifier. core.OnKillSwitch has no unsubscribe, so the guard subscribes once and goes inert on stop; the kill
// switch itself is a process-level singleton (core), which is why the subscription cannot be tied to a runtime.
type killSwitchGuard struct {
	mu       sync.Mutex
	path     string
	notifier notify.Notifier
	stopped  bool
	restore  atomic.Bool
	lastOn   bool
	lastAtMS int64
}

type killSwitchFileState struct {
	core.KillSwitchState
	UpdatedAt string `json:"updated_at,omitempty"`
}

// EnableKillSwitchPersistence binds the kill switch to dataDir: every trip/reset is written durably and
// announced through n, and a previously tripped switch is restored now (fail closed on an unreadable file).
// The returned func unbinds it.
func EnableKillSwitchPersistence(dataDir string, n notify.Notifier) (func(), error) {
	if dataDir == "" {
		return func() {}, errors.New("kill switch persistence requires a data directory")
	}
	path := filepath.Join(dataDir, KillSwitchFile)
	g := &killSwitchGuard{path: path, notifier: n}
	core.OnKillSwitch(g.onChange)
	stop := g.Stop
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return stop, nil
	case err != nil:
		g.tripRestored("kill_switch_state_unreadable", "system")
		return stop, err
	}
	var st killSwitchFileState
	if json.Unmarshal(raw, &st) != nil {
		g.tripRestored("kill_switch_state_corrupt", "system")
		return stop, errors.New("kill switch state file is corrupt; kill switch tripped")
	}
	if st.On {
		g.tripRestored(st.Reason, st.By)
	}
	return stop, nil
}

func (g *killSwitchGuard) Stop() {
	g.mu.Lock()
	g.stopped = true
	g.mu.Unlock()
}

func (g *killSwitchGuard) tripRestored(reason, by string) {
	g.restore.Store(true)
	defer g.restore.Store(false)
	core.TripKillSwitch(reason, by)
}

func (g *killSwitchGuard) onChange(st core.KillSwitchState) {
	g.mu.Lock()
	path := g.path
	dup := g.stopped || st.On == g.lastOn && st.AtMS == g.lastAtMS
	g.lastOn, g.lastAtMS = st.On, st.AtMS
	g.mu.Unlock()
	if dup {
		return
	}
	if path != "" {
		if err := writeKillSwitchFile(path, st); err != nil {
			log.Error("persist kill switch failed; the in-memory switch stays in effect", zap.Error(err))
		}
	}
	if st.On {
		text := fmt.Sprintf("Kill switch TRIPPED by %s: %s. Agent writes are stopped; positions are untouched. Only a human admin can reset it.", st.By, st.Reason)
		if g.restore.Load() {
			text = fmt.Sprintf("Kill switch restored after restart (%s, by %s). Agent writes stay stopped.", st.Reason, st.By)
		}
		NotifyApproval(g.notifier, "kill_switch_tripped", "", text, map[string]any{"reason": st.Reason, "by": st.By})
		return
	}
	NotifyApproval(g.notifier, "kill_switch_reset", "", fmt.Sprintf("Kill switch RESET by %s. Agent writes may resume under the approval rules.", st.By), map[string]any{"by": st.By})
}

func writeKillSwitchFile(path string, st core.KillSwitchState) error {
	payload, err := json.Marshal(killSwitchFileState{KillSwitchState: st, UpdatedAt: time.Now().UTC().Format(time.RFC3339)})
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".kill-switch-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(payload); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// RecordControlEvent appends a control-plane event (kill switch trip/reset, approval pause) to the remote audit ledger.
func (s *RemoteCommandService) RecordControlEvent(account, actor, action, status string) {
	if s == nil {
		return
	}
	s.Mu.Lock()
	s.auditLocked(RemoteCommand{Source: "system", Actor: actor, Account: account, Action: action}, status, nil, nil)
	s.Mu.Unlock()
}
