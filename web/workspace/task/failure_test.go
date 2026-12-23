package task

import (
	"strings"
	"testing"
)

func TestFailureReasonKeepsTheLastMessageWithoutStacks(t *testing.T) {
	for _, c := range []struct{ output, want string }{
		{"2026/12/23 01:15:03.664 -05:00 ERROR opt/backtest.go:1034 backtest init fail\n  at /x.go:1 pkg.f\nError: [BadConfig] strategy not found: a:b\n", "[BadConfig] strategy not found: a:b"},
		{"panic: runtime error: index out of range [1] with length 0\n\ngoroutine 1 [running]:\nmain.main()\n", "panic: runtime error: index out of range [1] with length 0"},
		{"2026/12/23 01:15:03.664 -05:00 ERROR opt/a.go:1 load klines fail\n  at /x.go:1 pkg.f\n2026/12/23 01:15:04 INFO bye\n", "opt/a.go:1 load klines fail"},
		{"Error: cannot connect to postgres://u:secret-pw@h/db\n", "cannot connect to postgres://[redacted]@h/db"},
		{"plain output only\n", ""},
	} {
		if got := FailureReason(c.output); got != c.want {
			t.Errorf("FailureReason(%q) = %q, want %q", c.output, got, c.want)
		}
	}
	if got := FailureReason("Error: " + strings.Repeat("x", 2000)); len(got) != failureReasonLimit+3 {
		t.Errorf("unbounded reason: %d", len(got))
	}
}
