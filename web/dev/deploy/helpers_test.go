package deploy

import (
	"context"
	"os"
	"sync"
	"testing"

	wdeploy "github.com/banbox/banbot/web/workspace/deploy"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/internal/testenv"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/dev/editor"
	"github.com/banbox/banbot/web/dev/research"
	"github.com/banbox/banbot/web/dev/tasks"
)

func TestMain(m *testing.M) {
	testenv.Setup()
	os.Exit(m.Run())
}

func newTestDevServer(dataDir string) *Handlers {
	return newServer(&data.RuntimeDeps{Env: &rtenv.Env{Config: config.NewSpecWithDirs(nil, dataDir, "")}})
}

// peerSet holds the domains of the test server that are not part of this package.
type peerSet struct {
	bt       *backtest.Handlers
	research *research.Handlers
	editor   *editor.Handlers
	data     *ddata.Handlers
	tasks    *tasks.Handlers
}

var testPeers sync.Map // *Handlers -> *peerSet

// newServer composes the domains the way newDevServer in the dev package does.
func newServer(deps *data.RuntimeDeps) *Handlers { return newDevServer(testDeps{Data: deps}) }

// testDeps are the construction inputs of a test server.
type testDeps struct {
	Data             *data.RuntimeDeps
	SetupOnly        bool
	SetupArgs        *config.LoadOptions
	DeploymentConfig *config.Spec
	InspectPaper     func(context.Context, *config.Spec, []string) []wdeploy.Check
}

func newDevServer(deps testDeps) *Handlers {
	core := common.NewCore(deps.Data, nil, deps.SetupOnly, deps.SetupArgs, nil)
	d := ddata.New(core, nil)
	bt := backtest.New(core, nil, nil)
	ed := editor.New(core, d)
	res := research.New(core, bt)
	s := New(core, bt, res, ed, deps.DeploymentConfig, deps.InspectPaper)
	testPeers.Store(s, &peerSet{bt: bt, research: res, editor: ed, data: d, tasks: tasks.New(core, d, ed)})
	return s
}
