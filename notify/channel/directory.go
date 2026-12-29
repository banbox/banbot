package channel

import (
	"errors"
	"fmt"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// AccountServices are the runtime services the bot commands operate on for one account.
type AccountServices struct {
	Config  *config.AccountConfig
	Orders  OrderManagerInterface
	Wallets WalletInfoProvider
	Core    *core.State
	// Scripts reads the script provider bound on the account's session (nil when none is).
	Scripts func() ScriptCommandProvider
}

// Directory is the accounts of one process by name. A process that runs several accounts has one runtime, and so
// one notification session, per account, but a bot token allows a single command listener: that session (the
// inbound owner) serves commands for every account through the directory, and a command acts on the account it
// names, never on the owner's own runtime by default.
type Directory struct {
	mu       sync.RWMutex
	accounts map[string]AccountServices
}

func NewDirectory() *Directory { return &Directory{accounts: map[string]AccountServices{}} }

// Register adds an account and returns the function that removes it again.
func (d *Directory) Register(account string, svc AccountServices) (unregister func()) {
	d.mu.Lock()
	d.accounts[account] = svc
	d.mu.Unlock()
	return func() {
		d.mu.Lock()
		delete(d.accounts, account)
		d.mu.Unlock()
	}
}

// Lookup is the services of an account.
func (d *Directory) Lookup(account string) (AccountServices, bool) {
	if d == nil {
		return AccountServices{}, false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	svc, ok := d.accounts[account]
	return svc, ok
}

// Configs is the account configs of every registered account.
func (d *Directory) Configs() map[string]*config.AccountConfig {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make(map[string]*config.AccountConfig, len(d.accounts))
	for name, svc := range d.accounts {
		out[name] = svc.Config
	}
	return out
}

// Len is the number of registered accounts.
func (d *Directory) Len() int {
	if d == nil {
		return 0
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.accounts)
}

var errUnknownAccount = errors.New("unknown account")

// routedOrders sends every order command to the runtime of the account it names.
type routedOrders struct{ d *Directory }

func (r routedOrders) services(account string) (OrderManagerInterface, error) {
	if svc, ok := r.d.Lookup(account); ok && svc.Orders != nil {
		return svc.Orders, nil
	}
	return nil, fmt.Errorf("%w %q", errUnknownAccount, account)
}

func (r routedOrders) GetActiveOrders(account string) ([]*OrderInfo, error) {
	o, err := r.services(account)
	if err != nil {
		return nil, err
	}
	return o.GetActiveOrders(account)
}

func (r routedOrders) CloseOrder(account string, orderID int64) error {
	o, err := r.services(account)
	if err != nil {
		return err
	}
	return o.CloseOrder(account, orderID)
}

func (r routedOrders) CloseAllOrders(account string) (int, int, error) {
	o, err := r.services(account)
	if err != nil {
		return 0, 0, err
	}
	return o.CloseAllOrders(account)
}

func (r routedOrders) GetOrderStats(account string) (int, int, error) {
	o, err := r.services(account)
	if err != nil {
		return 0, 0, err
	}
	return o.GetOrderStats(account)
}

func (r routedOrders) DisableTrading(account string, hours int) (int64, error) {
	o, err := r.services(account)
	if err != nil {
		return 0, err
	}
	return o.DisableTrading(account, hours)
}

func (r routedOrders) EnableTrading(account string) error {
	o, err := r.services(account)
	if err != nil {
		return err
	}
	return o.EnableTrading(account)
}

func (r routedOrders) UnfreezeRisk(account string) error {
	o, err := r.services(account)
	if err != nil {
		return err
	}
	return o.UnfreezeRisk(account)
}

// routedWallets reads the wallet of the account it names.
type routedWallets struct{ d *Directory }

func (r routedWallets) GetSummary(account string) (float64, float64, float64) {
	if svc, ok := r.d.Lookup(account); ok && svc.Wallets != nil {
		return svc.Wallets.GetSummary(account)
	}
	return 0, 0, 0
}

// chosenAccountNeeded is the refusal of a command that changes trading while several accounts are served and the
// operator has not named one yet.
func (t *Telegram) chosenAccountNeeded() string {
	if t.session == nil || t.session.Directory.Len() <= 1 {
		return ""
	}
	t.mu.RLock()
	chosen := t.accountChosen
	t.mu.RUnlock()
	if chosen {
		return ""
	}
	return t.langMsg("account_ambiguous", "❌ 这个机器人同时运行多个账户，请先用 <code>/switch [账户名]</code> 选择要操作的账户（<code>/account</code> 查看列表），再重试。")
}
