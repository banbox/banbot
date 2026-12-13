package trader

import (
	"go.uber.org/zap"
)

func (t *Trader) Logger() *zap.Logger { return t.RuntimeDependencies().Logger() }
