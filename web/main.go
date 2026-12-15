package web

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/live"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

type DevServerFactory = dev.ServerFactory

// RunDev preserves the public Web utility entry. Pass a typed factory to keep
// the invocation isolated from process-global runtime state.
func RunDev(args []string, factories ...DevServerFactory) error {
	return dev.Run(args, factories...)
}

// NewCommand preserves the public Cobra command API with optional explicit
// runtime construction.
func NewCommand(factories ...DevServerFactory) *cobra.Command {
	return dev.NewCommand(factories...)
}

func NewDevCommandWithFactory(factory DevServerFactory) *cobra.Command {
	return dev.NewCommandWithFactory(factory)
}

type ApiServer = live.ApiServer

// Server is the dashboard API server of a run, shared by the robots of every account: see live.NewServer.
type Server = live.Server

// NewServer returns the shared dashboard server of a run; the first Attach starts it.
func NewServer(root *config.Config) *Server { return live.NewServer(root) }

func StartApi(lifecycle live.ServerLifecycle, deps *biz.RuntimeDeps) (*ApiServer, *errs.Error) {
	return live.StartApi(lifecycle, deps)
}
