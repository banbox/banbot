package entry

import (
	"context"
	"sync"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/strat"
)

type scriptNoteLog struct {
	mu   sync.Mutex
	seen []notify.Message
}

func (n *scriptNoteLog) Notify(_ context.Context, m notify.Message) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.seen = append(n.seen, m)
	return nil
}

func (n *scriptNoteLog) accounts() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []string
	for _, m := range n.seen {
		out = append(out, m.Account)
	}
	return out
}

func scriptTestDeps(account string, notes notify.Notifier, allowReal bool) *biz.RuntimeDeps {
	deps := &biz.RuntimeDeps{DefaultAccount: account, Notifications: notes, Env: &rtenv.Env{}}
	deps.Config = config.NewSpec(&config.Config{APIServer: &config.APIServerConfig{MCP: config.LiveMCPConfig{AllowRealAccount: allowReal}}})
	return deps
}

// Two accounts of one process each get their own script notices and pre-authorization messages: the account named
// by the job or the message picks the runtime, never the runtime that started last.
func TestScriptHostRoutesByAccount(t *testing.T) {
	sh := &scriptShared{}
	alphaLog, betaLog := &scriptNoteLog{}, &scriptNoteLog{}
	sh.bind(scriptTestDeps("alpha", alphaLog, true))
	sh.bind(scriptTestDeps("beta", betaLog, true)) // started last

	ctx := context.Background()
	if err := sh.stratNotifier(ctx, "s", &strat.StratJob{Account: "alpha"}, script.Notice{Level: "info", Message: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := sh.stratNotifier(ctx, "s", &strat.StratJob{Account: "beta"}, script.Notice{Level: "info", Message: "b"}); err != nil {
		t.Fatal(err)
	}
	_ = sh.Notify(ctx, notify.Message{Type: notify.MsgTypeScriptNotify, Account: "alpha"})
	if got := alphaLog.accounts(); len(got) != 2 || got[0] != "alpha" || got[1] != "alpha" {
		t.Fatalf("alpha received %v", got)
	}
	if got := betaLog.accounts(); len(got) != 1 || got[0] != "beta" {
		t.Fatalf("beta received %v", got)
	}
	// a message that names no account is ambiguous with two runtimes: it is dropped, not sent through the last one
	_ = sh.Notify(ctx, notify.Message{Type: notify.MsgTypeScriptNotify})
	_ = sh.stratNotifier(ctx, "s", nil, script.Notice{Level: "info", Message: "x"})
	if len(alphaLog.accounts()) != 2 || len(betaLog.accounts()) != 1 {
		t.Fatal("an ambiguous message was delivered")
	}
}

// Real-account script trading needs every runtime of the process to allow it.
func TestScriptHostAllowRealNeedsEveryRuntime(t *testing.T) {
	sh := &scriptShared{}
	if sh.allowRealAccount() {
		t.Fatal("allowed with no runtime")
	}
	sh.bind(scriptTestDeps("alpha", nil, true))
	if !sh.allowRealAccount() {
		t.Fatal("one allowing runtime must allow")
	}
	sh.bind(scriptTestDeps("beta", nil, false))
	if sh.allowRealAccount() {
		t.Fatal("a runtime that does not allow it was overridden")
	}
}
