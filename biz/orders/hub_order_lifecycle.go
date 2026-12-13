package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
)

// ReadOrderLifecycle takes an already account-scoped order view. The manager
// supplies the immutable account and strategy bindings for that view.
func (m *HubOrderMgr) ReadOrderLifecycle(ctx context.Context, order ormo.IOrder, lot, archiveKey string) (exacct.OrderLifecycle, error) {
	account := m.Config.Account
	binding, ok := m.Config.Bridge.Strategies[order.Strategy]
	if !ok {
		return exacct.OrderLifecycle{}, exacct.ErrOrderLifecycleUnavailable
	}
	key := exacct.OrderLifecycleKey{
		Strategy: binding.ID, StrategyName: order.Strategy, Symbol: order.Symbol,
		TimeFrame: order.Timeframe, Short: order.Short, OrderID: order.ID,
		Lot: ledger.VirtualLotID(lot),
	}
	if order.Status == ormo.InOutStatusFullExit {
		prefix := timeSeriesArchiveKey(account, binding.ID, "")
		archiveLot, ok := strings.CutPrefix(archiveKey, prefix)
		if !ok || archiveLot == "" || (lot != "" && lot != archiveLot) {
			return exacct.OrderLifecycle{}, exacct.ErrOrderLifecycleUnavailable
		}
		key.Lot, key.OrderID = ledger.VirtualLotID(archiveLot), 0
	}
	result, err := exacct.ReadOrderLifecycle(ctx, m.lifecycleLedgerPath(), account, key)
	if err != nil {
		return result, err
	}
	if order.Status == ormo.InOutStatusFullExit && order.ExitTag != "" {
		result.Events = append(result.Events, exacct.OrderLifecycleEvent{Stage: "closeReason", Side: "exit", Tag: order.ExitTag})
	}
	return result, nil
}

func (m *HubOrderMgr) lifecycleLedgerPath() string {
	if m.Config.LocalAccount {
		if m.Deps.SharedExecution == nil {
			return ""
		}
		return m.Deps.SharedExecution.LifecycleReadPath()
	}
	if m.Deps.Config == nil || !filepath.IsAbs(m.Deps.Config.DataDir()) {
		return ""
	}
	// The host keeps its account directory under DataDir/execution, even
	// when its Unix socket is configured at a different location.
	account, _ := json.Marshal(m.Config.Account)
	return filepath.Join(m.Deps.Config.DataDir(), "execution", fmt.Sprintf("%x", sha256.Sum256(account)), "ledger.db")
}
