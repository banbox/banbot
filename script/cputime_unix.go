//go:build linux || darwin

package script

import (
	"time"

	"golang.org/x/sys/unix"
)

func cpuClock(id int32) (time.Duration, bool) {
	var ts unix.Timespec
	if err := unix.ClockGettime(id, &ts); err != nil {
		return 0, false
	}
	return time.Duration(ts.Nano()), true
}

// threadCPU is the CPU time of the calling OS thread; processCPU of the whole process.
func threadCPU() (time.Duration, bool)  { return cpuClock(unix.CLOCK_THREAD_CPUTIME_ID) }
func processCPU() (time.Duration, bool) { return cpuClock(unix.CLOCK_PROCESS_CPUTIME_ID) }
