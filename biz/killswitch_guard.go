package biz

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rpc"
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

var killGuard struct {
	mu       sync.Mutex
	path     string
	once     sync.Once
	restore  atomic.Bool
	lastOn   bool
	lastAtMS int64
}

type approvalNotifierFn func(map[string]any)

var approvalNotifier atomic.Pointer[approvalNotifierFn]

// SetApprovalNotifier routes approval_notify messages (default rpc.SendMsg). Pass nil to restore the default.
func SetApprovalNotifier(fn func(map[string]any)) {
	if fn == nil {
		approvalNotifier.Store(nil)
		return
	}
	f := approvalNotifierFn(fn)
	approvalNotifier.Store(&f)
}

// NotifyApproval sends an approval_notify message. It never blocks the caller and never carries secrets:
// callers pass only ids, actions, principals and short reasons.
func NotifyApproval(event, account, text string, extra map[string]any) {
	msg := map[string]any{"type": rpc.MsgTypeApprovalNotify, "event": event, "account": account, "text": text}
	for k, v := range extra {
		if _, taken := msg[k]; !taken {
			msg[k] = v
		}
	}
	send := rpc.SendMsg
	if fn := approvalNotifier.Load(); fn != nil {
		send = *fn
	}
	go func() {
		defer func() {
			if recover() != nil {
				log.Warn("approval notification failed")
			}
		}()
		send(msg)
	}()
}

type killSwitchFileState struct {
	core.KillSwitchState
	UpdatedAt string `json:"updated_at,omitempty"`
}

// EnableKillSwitchPersistence binds the kill switch to dataDir: every trip/reset is written durably and a
// previously tripped switch is restored now (fail closed on an unreadable file). The returned func unbinds it.
func EnableKillSwitchPersistence(dataDir string) (func(), error) {
	if dataDir == "" {
		return func() {}, errors.New("kill switch persistence requires a data directory")
	}
	path := filepath.Join(dataDir, KillSwitchFile)
	killGuard.once.Do(func() { core.OnKillSwitch(onKillSwitchChange) })
	killGuard.mu.Lock()
	killGuard.path = path
	killGuard.mu.Unlock()
	stop := func() {
		killGuard.mu.Lock()
		if killGuard.path == path {
			killGuard.path = ""
		}
		killGuard.mu.Unlock()
	}
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return stop, nil
	case err != nil:
		tripRestored("kill_switch_state_unreadable", "system")
		return stop, err
	}
	var st killSwitchFileState
	if json.Unmarshal(raw, &st) != nil {
		tripRestored("kill_switch_state_corrupt", "system")
		return stop, errors.New("kill switch state file is corrupt; kill switch tripped")
	}
	if st.On {
		tripRestored(st.Reason, st.By)
	}
	return stop, nil
}

func tripRestored(reason, by string) {
	killGuard.restore.Store(true)
	defer killGuard.restore.Store(false)
	core.TripKillSwitch(reason, by)
}

func onKillSwitchChange(st core.KillSwitchState) {
	killGuard.mu.Lock()
	path := killGuard.path
	dup := st.On == killGuard.lastOn && st.AtMS == killGuard.lastAtMS
	killGuard.lastOn, killGuard.lastAtMS = st.On, st.AtMS
	killGuard.mu.Unlock()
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
		if killGuard.restore.Load() {
			text = fmt.Sprintf("Kill switch restored after restart (%s, by %s). Agent writes stay stopped.", st.Reason, st.By)
		}
		NotifyApproval("kill_switch_tripped", "", text, map[string]any{"reason": st.Reason, "by": st.By})
		return
	}
	NotifyApproval("kill_switch_reset", "", fmt.Sprintf("Kill switch RESET by %s. Agent writes may resume under the approval rules.", st.By), map[string]any{"by": st.By})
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
	s.mu.Lock()
	s.auditLocked(RemoteCommand{Source: "system", Actor: actor, Account: account, Action: action}, status, nil, nil)
	s.mu.Unlock()
}
