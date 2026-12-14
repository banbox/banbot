package common

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/wshub"
)

// NewCore builds the shared state of one handler set. Every domain handler embeds the same *Core.
func NewCore(deps *biz.RuntimeDeps) *Core {
	if deps == nil {
		// An unbound handler owns an empty runtime: its routes fail closed.
		deps = &biz.RuntimeDeps{
			Env: &rtenv.Env{},
		}
	}
	return &Core{Deps: deps, Events: wshub.New[string](wshub.Options{}), Remote: control.NewRemoteCommandService(deps)}
}
