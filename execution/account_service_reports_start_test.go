package execution

import "testing"

func TestReportWorkerStartedStates(t *testing.T) {
	s := &SharedAccount{ready: true}
	if running, err := s.reportWorkerStarted(); running || err != nil {
		t.Fatal("a fresh account has no worker", running, err)
	}
	s.reportDone = make(chan struct{})
	if running, err := s.reportWorkerStarted(); !running || err != nil || !s.ready {
		t.Fatal("a running worker is left alone", running, err)
	}
	close(s.reportDone)
	if running, err := s.reportWorkerStarted(); !running || err == nil || s.ready {
		t.Fatal("a stopped worker leaves the account unready and refuses a restart", running, err)
	}
}
