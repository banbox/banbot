package biz

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
)

// ReadOrderLifecycle takes an already account-scoped order view. The manager
// supplies the immutable account and strategy bindings for that view.
func (m *HubOrderMgr) ReadOrderLifecycle(ctx context.Context, order ormo.IOrder, lot, archiveKey string) (accountpkg.OrderLifecycle, error) {
	account := m.config.Account
	binding, ok := m.config.Bridge.Strategies[order.Strategy]
	if !ok {
		return accountpkg.OrderLifecycle{}, accountpkg.ErrOrderLifecycleUnavailable
	}
	key := accountpkg.OrderLifecycleKey{
		Strategy: binding.ID, StrategyName: order.Strategy, Symbol: order.Symbol,
		TimeFrame: order.Timeframe, Short: order.Short, OrderID: order.ID,
		Lot: ledger.VirtualLotID(lot),
	}
	if order.Status == ormo.InOutStatusFullExit {
		prefix := timeSeriesArchiveKey(account, binding.ID, "")
		archiveLot, ok := strings.CutPrefix(archiveKey, prefix)
		if !ok || archiveLot == "" || (lot != "" && lot != archiveLot) {
			return accountpkg.OrderLifecycle{}, accountpkg.ErrOrderLifecycleUnavailable
		}
		key.Lot, key.OrderID = ledger.VirtualLotID(archiveLot), 0
	}
	result, err := accountpkg.ReadOrderLifecycle(ctx, m.lifecycleLedgerPath(), account, key)
	if err != nil {
		return result, err
	}
	if order.Status == ormo.InOutStatusFullExit && order.ExitTag != "" {
		result.Events = append(result.Events, accountpkg.OrderLifecycleEvent{Stage: "closeReason", Side: "exit", Tag: order.ExitTag})
	}
	return result, nil
}

func (m *HubOrderMgr) lifecycleLedgerPath() string {
	if m.config.LocalAccount {
		if m.deps.SharedExecution == nil {
			return ""
		}
		return m.deps.SharedExecution.LifecycleReadPath()
	}
	if m.deps.Config == nil || !filepath.IsAbs(m.deps.Config.DataDir()) {
		return ""
	}
	// The host keeps its account directory under DataDir/execution, even
	// when its Unix socket is configured at a different location.
	account, _ := json.Marshal(m.config.Account)
	return filepath.Join(m.deps.Config.DataDir(), "execution", fmt.Sprintf("%x", sha256.Sum256(account)), "ledger.db")
}
