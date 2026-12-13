package data

import (
	"context"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banexg/errs"
)

// DataToolsRunner owns maintenance execution outside the web package.
type DataToolsRunner func(context.Context, *data.RuntimeDeps, *DataToolsArgs, *cliui.StagedPrg) *errs.Error
