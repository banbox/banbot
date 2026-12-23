package sched

import (
	"errors"
	"testing"
)

func TestWithReasonKeepsTheExitErrorAndAddsTheMessage(t *testing.T) {
	exit := errors.New("exit status 1")
	got := withReason(exit, "Error: strategy not found: a:b\n")
	if got.Error() != "exit status 1: strategy not found: a:b" || !errors.Is(got, exit) {
		t.Fatalf("got %v", got)
	}
	if withReason(exit, "no message") != exit {
		t.Fatal("output without an error message must keep the exit status")
	}
}
