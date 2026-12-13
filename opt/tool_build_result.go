package opt

import (
	"path/filepath"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// BuildBtResult builds a report from an explicit runtime. The
// path does not install or restore process-wide config, wallet, order, price,
// or core state.
func BuildBtResult(args *config.CmdArgs, deps *biz.RuntimeDeps) *errs.Error {
	if args == nil {
		return errs.NewMsg(errs.CodeParamRequired, "build backtest result args are required")
	}
	reportDeps := NewReportDeps(deps)
	if err := reportDeps.validateResult(); err != nil {
		return err
	}
	cfg := reportDeps.configView()
	parsePath := reportDeps.Config.ParsePath
	if args.InPath == "" {
		return errs.NewMsg(errs.CodeRunTime, "-in for orders.gob is required")
	}
	outDir := parsePath(args.OutPath)
	if outDir != "" {
		if err := fsx.EnsureDir(outDir, 0755); err != nil {
			return errs.New(errs.CodeIOWriteFail, err)
		}
		args.Logfile = filepath.Join(outDir, "out.log")
	}
	orders, err := ormo.LoadOrdersGob(parsePath(args.InPath))
	if err != nil {
		return err
	}
	_, err = calcBtResultWithDeps(orders, cfg.WalletAmounts, outDir, reportDeps)
	return err
}
