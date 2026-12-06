package gateway

import "time"

// SetTimings shortens the heartbeat for tests and returns a restore function.
func SetTimings(ping, offline, recheck time.Duration) func() {
	p, o, r := PingInterval, OfflineAfter, recheckPeriod
	PingInterval, OfflineAfter, recheckPeriod = ping, offline, recheck
	return func() { PingInterval, OfflineAfter, recheckPeriod = p, o, r }
}
