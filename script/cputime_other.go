//go:build !linux && !darwin

package script

import "time"

// Without a CPU clock every timeout counts as the script's own.
func threadCPU() (time.Duration, bool)  { return 0, false }
func processCPU() (time.Duration, bool) { return 0, false }
