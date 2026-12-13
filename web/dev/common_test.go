package dev

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/rtenv"
)

func newTestDevServer(dataDir string) *DevServer {
	return newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, dataDir, "")},
	}})
}

func newTestDevServerWith(dataDir string, tweak func(*DevDeps)) *DevServer {
	deps := DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, dataDir, "")},
	}}
	tweak(&deps)
	return newDevServer(deps)
}
