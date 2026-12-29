package channel

import (
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/config"
)

// accountOrders records which account each command reached.
type accountOrders struct {
	name   string
	mu     sync.Mutex
	closed []string
}

func (a *accountOrders) GetActiveOrders(account string) ([]*OrderInfo, error) {
	return []*OrderInfo{{ID: 1, Symbol: a.name + "/USDT", Account: account}}, nil
}
func (a *accountOrders) CloseOrder(account string, _ int64) error {
	a.mu.Lock()
	a.closed = append(a.closed, "order:"+account)
	a.mu.Unlock()
	return nil
}
func (a *accountOrders) CloseAllOrders(account string) (int, int, error) {
	a.mu.Lock()
	a.closed = append(a.closed, "all:"+account)
	a.mu.Unlock()
	return 1, 0, nil
}
func (a *accountOrders) GetOrderStats(string) (int, int, error)    { return 1, 0, nil }
func (a *accountOrders) DisableTrading(string, int) (int64, error) { return 0, nil }
func (a *accountOrders) EnableTrading(string) error                { return nil }
func (a *accountOrders) UnfreezeRisk(string) error                 { return nil }

func (a *accountOrders) seen() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.closed...)
}

// With several accounts in the process, the one command listener serves each through that account's own runtime;
// a command that changes trading is refused until an account is named, and then acts on that account only.
func TestTelegramCommandsRouteToTheNamedAccount(t *testing.T) {
	alpha, beta := &accountOrders{name: "alpha"}, &accountOrders{name: "beta"}
	dir := NewDirectory()
	dir.Register("alpha", AccountServices{Config: &config.AccountConfig{}, Orders: alpha})
	dir.Register("beta", AccountServices{Config: &config.AccountConfig{}, Orders: beta})
	tg := newTelegramTestInstance(1)
	tg.session.Directory = dir
	tg.activeAccount = "alpha" // the owner's own account

	if got := tg.closeAllOrders(); !strings.Contains(got, "/switch") || len(alpha.seen()) != 0 {
		t.Fatalf("an ambiguous close-all was not refused: %q %v", got, alpha.seen())
	}
	if got := tg.closeOrders("1"); !strings.Contains(got, "/switch") || len(alpha.seen()) != 0 {
		t.Fatalf("an ambiguous close was not refused: %q", got)
	}
	if got := tg.disableTrading(1); !strings.Contains(got, "/switch") {
		t.Fatalf("an ambiguous disable was not refused: %q", got)
	}
	// reads show the account they are about
	if got := tg.getOrdersList(); !strings.Contains(got, "alpha") {
		t.Fatalf("orders of the owner account: %q", got)
	}
	tg.switchAccount("beta")
	tg.closeAllOrders()
	tg.closeOrders("7")
	if got := beta.seen(); len(got) != 2 || got[0] != "all:beta" || got[1] != "order:beta" {
		t.Fatalf("beta received %v", got)
	}
	if len(alpha.seen()) != 0 {
		t.Fatalf("alpha received %v", alpha.seen())
	}
	tg.switchAccount("gamma") // not an account of the process: stays on beta
	if tg.activeAccountSnapshot() != "beta" {
		t.Fatal("switched to an unknown account")
	}
}

// A process with one account (no ambiguity) keeps the old behaviour: no account has to be named.
func TestTelegramSingleAccountNeedsNoSwitch(t *testing.T) {
	only := &accountOrders{name: "only"}
	dir := NewDirectory()
	dir.Register("only", AccountServices{Config: &config.AccountConfig{}, Orders: only})
	tg := newTelegramTestInstance(1)
	tg.session.Directory = dir
	tg.activeAccount = "only"
	tg.closeAllOrders()
	if got := only.seen(); len(got) != 1 || got[0] != "all:only" {
		t.Fatalf("received %v", got)
	}
}

func TestDirectoryUnregisterRemovesTheAccount(t *testing.T) {
	dir := NewDirectory()
	remove := dir.Register("alpha", AccountServices{Config: &config.AccountConfig{}, Orders: &accountOrders{}})
	if _, ok := dir.Lookup("alpha"); !ok || dir.Len() != 1 {
		t.Fatal("alpha not registered")
	}
	remove()
	if _, ok := dir.Lookup("alpha"); ok || dir.Len() != 0 {
		t.Fatal("alpha still registered after its runtime left")
	}
	if _, err := (routedOrders{dir}).GetActiveOrders("alpha"); err == nil {
		t.Fatal("a departed account was served")
	}
}
