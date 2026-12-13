package biz

import (
	"maps"
	"slices"

	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// GetOdMgr resolves an account manager from an explicit runtime
// registry.
func GetOdMgr(state *TradingState, account string) accountpkg.IOrderMgr {
	if state == nil {
		return nil
	}
	return state.OrderManager(account)
}

func GetAllOdMgr(state *TradingState) map[string]accountpkg.IOrderMgr {
	if state == nil {
		return nil
	}
	return state.OrderManagersSnapshot()
}

// CleanUpOdMgr closes only managers owned by an explicit runtime.
func CleanUpOdMgr(state *TradingState) *errs.Error {
	if state == nil {
		return nil
	}
	managers := state.OrderManagersSnapshot()
	accounts := slices.Sorted(maps.Keys(managers))
	var firstErr *errs.Error
	for _, account := range accounts {
		manager := managers[account]
		if manager == nil {
			continue
		}
		if currentErr := manager.CleanUp(); currentErr != nil {
			if firstErr == nil {
				firstErr = currentErr
			} else {
				log.Error("clean runtime odMgr fail", zap.String("account", account), zap.Error(currentErr))
			}
		}
	}
	return firstErr
}
