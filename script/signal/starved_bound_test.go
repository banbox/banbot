package signal

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
)

type failureCount struct{ n map[string]int }

func (f failureCount) ReportFailure(id, _ string, _ error) bool { f.n[id]++; return false }
func (f failureCount) ReportSuccess(id, _ string)               { f.n[id] = 0 }

// The exemption of calls that ran out of time without using it is bounded: a script that keeps burning CPU, or that
// is skipped again and again while other rules of the host complete, counts as slow. A starved host does not.
func TestStarvationExemptionIsBounded(t *testing.T) {
	const budget = 40 * time.Millisecond
	skip := func(cpu time.Duration) *script.ScriptError {
		return &script.ScriptError{Kind: "timeout", Message: "budget", Starved: true, CPU: cpu, Budget: budget}
	}
	for name, tc := range map[string]struct {
		cpu      time.Duration
		peers    bool
		calls    int
		wantSlow bool
	}{
		"starved host":                    {cpu: time.Millisecond / 10, calls: 60},
		"starved host with peers skipped": {calls: 60},
		"few skips while others complete": {peers: true, calls: starvedPeerLimit},
		"skipped while others complete":   {peers: true, calls: starvedPeerLimit + 6, wantSlow: true},
		"runaway on a loaded host":        {cpu: budget / 3, calls: 20, wantSlow: true},
	} {
		t.Run(name, func(t *testing.T) {
			failures := failureCount{n: map[string]int{}}
			clk := &clock{}
			clk.ms.Store(1_700_000_000_000)
			r, err := New(Options{Clock: clk.now, TickInterval: -1, Failures: failures, Env: Env{DryRun: true}})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Stop()
			spec, other := sigSpec("slow", "h", nil, nil), sigSpec("peer", "h", nil, nil)
			e, peer := &entry{id: "slow", ctx: context.Background()}, &entry{id: "peer", ctx: context.Background()}
			for range tc.calls {
				clk.ms.Add(60_000)
				r.handleFailure(e, &spec, job{pair: "BTC/USDT"}, skip(tc.cpu))
				if tc.peers {
					r.succeeded(peer, &other)
				}
			}
			if slow := failures.n["slow"] >= 5; slow != tc.wantSlow {
				t.Fatalf("failures counted %d, want slow=%v", failures.n["slow"], tc.wantSlow)
			}
		})
	}
}
