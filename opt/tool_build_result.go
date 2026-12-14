package opt

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg/errs"
)

// BuildBtResult builds a report from an explicit runtime. The
// path does not install or restore process-wide config, wallet, order, price,
// or core state.
func BuildBtResult(args *Options, deps *biz.RuntimeDeps) *errs.Error {
	if args == nil {
		return errs.NewMsg(errs.CodeParamRequired, "build backtest result args are required")
	}
	reportDeps := NewReportDeps(deps)
	if err := reportDeps.validateResult(); err != nil {
		return err
	}
	cfg := reportDeps.configView()
	parsePath := reportDeps.Config.ParsePath
	if args.In == "" {
		return errs.NewMsg(errs.CodeRunTime, "-in for orders.gob is required")
	}
	outDir := parsePath(args.Out)
	if outDir != "" {
		if err := fsx.EnsureDir(outDir, 0755); err != nil {
			return errs.New(errs.CodeIOWriteFail, err)
		}
	}
	orders, err := ormo.LoadOrdersGob(parsePath(args.In))
	if err != nil {
		return err
	}
	_, err = calcBtResultWithDeps(orders, cfg.WalletAmounts, outDir, reportDeps)
	return err
}
