package entry

import (
	"github.com/banbox/banbot/config"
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
}

// RunOptions are the inputs of the back-test / trade / research family: the process plus the output and
// replay controls those commands share.
type RunOptions struct {
	Process
	Out            string // back-test result directory; the kline/API dump of the legacy live path (rejected by execution-backed runs)
	Progress       string // prefix of the progress lines a back-test prints; empty prints none
	Separate       bool   // back-test every time-series policy separately
	OrderLifecycle bool   // write order-lifecycle.jsonl next to a time-series back-test report
}
