package opt

import (
	"github.com/banbox/banbot/biz"
	"go.uber.org/zap"
)

func (b *BackTest) startSignalLog() func(publish bool) {
	if b.isOpt || b.dataPrep || b.OutDir == "" {
		return nil
	}
	cfg := b.runConfig()
	if cfg == nil || !cfg.BTRecordSignals {
		return nil
	}
	deps := b.RuntimeDependencies()
	managers := deps.Trading.OrderManagersSnapshot()
	var local []*biz.LocalOrderMgr
	for _, manager := range managers {
		if orderMgr, ok := manager.(*biz.LocalOrderMgr); ok {
			local = append(local, orderMgr)
		}
	}
	if len(local) == 0 {
		return nil
	}
	signals, err := biz.OpenBacktestSignalLog(b.OutDir)
	if err != nil {
		b.Logger().Warn("open backtest signal log", zap.Error(err))
		return nil
	}
	for _, manager := range local {
		manager.SetBacktestSignalLog(signals)
	}
	deps.Strategies.SetOrderRequestObserver(signals.ObserveRequest)
	return func(publish bool) {
		deps.Strategies.SetOrderRequestObserver(nil)
		for _, manager := range local {
			manager.SetBacktestSignalLog(nil)
		}
		if err := signals.Close(publish); err != nil {
			b.Logger().Warn("close backtest signal log", zap.Error(err))
		}
	}
}
