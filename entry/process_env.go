package entry

import (
	"os"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
)

// Environment variables that carry control-plane settings from a supervising process (the dev Web server, perf
// scripts) into a command. They are read here, once per command, and turned into explicit CmdArgs fields; nothing
// below the entry layer reads them.
const (
	envOrderLifecycle = "BANBOT_BT_ORDER_LIFECYCLE"
	envRobotLifecycle = "BANBOT_LIFECYCLE"
)

// resolveOptimizeEnv fills the workbench spec from the environment when no --workbench-spec flag was given.
func resolveOptimizeEnv(args *config.CmdArgs) {
	if args.WorkbenchSpec == "" {
		args.WorkbenchSpec = os.Getenv(opt.WorkbenchEnv)
	}
}

// orderLifecycleEnabled reports whether a backtest writes the order-lifecycle sidecar.
func orderLifecycleEnabled(args *config.CmdArgs) bool {
	return args != nil && args.OrderLifecycle || os.Getenv(envOrderLifecycle) == "1"
}

// robotLifecycleOff reports whether robot lifecycle journals are disabled for this process.
func robotLifecycleOff() bool {
	return os.Getenv(envRobotLifecycle) == "off"
}
