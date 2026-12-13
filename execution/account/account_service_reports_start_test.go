package account

import (
	"testing"
)


func TestReportWorkerStartedStates(t *testing.T) {
	s := &SharedAccount{Ready: true}
	if running, err := s.reportWorkerStarted(); running || err != nil {
		t.Fatal("a fresh account has no worker", running, err)
	}
	s.ReportDone = make(chan struct{})
	if running, err := s.reportWorkerStarted(); !running || err != nil || !s.Ready {
		t.Fatal("a running worker is left alone", running, err)
	}
	close(s.ReportDone)
	if running, err := s.reportWorkerStarted(); !running || err == nil || s.Ready {
		t.Fatal("a stopped worker leaves the account unready and refuses a restart", running, err)
	}
}
