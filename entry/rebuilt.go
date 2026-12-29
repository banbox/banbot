package entry

import (
	"context"
	"os"
	"slices"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev"
	wstrategy "github.com/banbox/banbot/web/workspace/strategy"
)

// buildStamp identifies the executable a workspace server was started from. A build in the Web UI replaces
// that file while the process keeps the strategies compiled into it, so anything that depends on strategy
// code must then run in a new process.
type buildStamp struct {
	path string
	size int64
	mod  time.Time
}

func readBuildStamp(path string) buildStamp {
	info, err := os.Stat(path)
	if err != nil {
		return buildStamp{}
	}
	return buildStamp{path: path, size: info.Size(), mod: info.ModTime()}
}

func currentBuild() buildStamp {
	path, err := os.Executable()
	if err != nil {
		return buildStamp{}
	}
	return readBuildStamp(path)
}

// rebuilt reports whether the file was replaced since the stamp was read.
func (s buildStamp) rebuilt() bool {
	if s.path == "" {
		return false
	}
	now := readBuildStamp(s.path)
	return now.path != "" && (now.size != s.size || !now.mod.Equal(s.mod))
}

// strategyKnown is the strategy lookup of the Web preflights: nil (the process registry) until the executable
// is rebuilt, afterwards the names the new build registers as well.
func (s buildStamp) strategyKnown(list func(context.Context) ([]string, error)) func(string) bool {
	if !s.rebuilt() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	names, err := list(ctx)
	if err != nil {
		return nil
	}
	return func(name string) bool { return slices.Contains(names, name) }
}

// devPreflights are ValidateBacktestRunSpec and InspectBacktestRunSpec for a server that may rebuild itself.
func devPreflights(started buildStamp) (func(*config.Spec) error, func(*config.Spec) (*dev.BacktestInspection, error)) {
	return func(spec *config.Spec) error {
			return validateBacktestRunSpec(spec, started.strategyKnown(wstrategy.Available))
		}, func(spec *config.Spec) (*dev.BacktestInspection, error) {
			return InspectBacktestRunSpecWith(spec, InspectOptions{KnownStrategy: started.strategyKnown(wstrategy.Available)})
		}
}
