package entry

import (
	"io"
	"os"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/pkg/cliui"
)

// Process is the process-level input of one command run: where the configuration comes from (Load, with its
// explicit overrides), how the process logs and which diagnostics it starts. The command line (package cli) and
// embedding hosts build it; entry never reads flags or a global argument struct.
type Process struct {
	Load        config.LoadOptions
	Log         config.LogOptions
	NetOff      bool // refuse network requests
	NoLifecycle bool // do not record robot lifecycle journals (trade, hub)
	CPUProfile  bool
	MemProfile  bool
	// Root is the process owner the run belongs to (kill switch, process registry, script wiring). nil makes the
	// run create a Root of its own: it then shares nothing with other runs.
	Root *Root
	// RequestEnv is the ${VAR} policy of configuration a Web request supplies (web server only); the zero
	// value rejects references so request text cannot read the server environment.
	RequestEnv config.EnvPolicy
}

// LiveLoadOptions are the load options of a live run (`trade` without --dry-run, `hub`): a live run starts at the
// wall clock (Profile.AnchorsAtRange is false), so the configuration needs no time_start/timerange. A range that is
// present is still validated. `tool validate-config --for live` loads with the same function, so what it reports is
// what startup refuses; a replay (`backtest`, `trade --dry-run`) keeps requiring the range.
func LiveLoadOptions(load config.LoadOptions) config.LoadOptions {
	load.TimeRangeOptional = true
	return load
}

// RunOptions are the inputs of the back-test / trade / research family: the process plus the output and
// replay controls those commands share.
type RunOptions struct {
	Process
	Out            string // back-test result directory (rejected by execution-backed live runs)
	Progress       string // prefix of the text progress lines a back-test prints; empty prints none
	ProgressJSON   bool   // print JSON-lines progress events (cliui.ProgressEvent) instead of text lines
	ProgressFD     int    // file descriptor the progress lines go to; 0 = stdout
	Separate       bool   // back-test every time-series policy separately
	OrderLifecycle bool   // write order-lifecycle.jsonl next to a time-series back-test report
	// OfflineFallback replays a time-series back-test on the stored instrument master when a venue's market table
	// cannot be loaded, instead of failing. The workspace servers set it on the back-tests they run.
	OfflineFallback bool
}

// progressSink is the progress reporter the options ask for: nil when neither a text prefix nor JSON lines were
// requested. The text lines keep going to stdout; the descriptor (--progress-fd) applies to both formats.
func (o RunOptions) progressSink() cliui.FnTaskPrg {
	if !o.ProgressJSON && o.Progress == "" {
		return nil
	}
	return cliui.NewProgressSink(progressWriter(o.ProgressFD), o.ProgressJSON, o.Progress, time.Now)
}

// progressWriter resolves a descriptor number: 0 and 1 are stdout, 2 is stderr, any other one is an inherited
// descriptor (a pipe the parent process passed down), written through a private duplicate. A closed descriptor falls
// back to stdout.
func progressWriter(fd int) io.Writer {
	switch fd {
	case 0, 1:
		return os.Stdout
	case 2:
		return os.Stderr
	}
	// a private duplicate: its finalizer closes only the duplicate, never the parent's descriptor number
	f, err := cliui.DupProgressFD(fd)
	if err != nil {
		return os.Stdout
	}
	return f
}
