package account

import "testing"

func TestRoutineCycleIsNotShownAsUnready(t *testing.T) {
	s := &SharedAccount{}
	s.Ready = true
	end := s.beginReconcileCycle()
	s.Ready = false // the cycle holds a ready account unready
	if !s.readyForDisplay() {
		t.Fatal("a routine cycle of a ready account must read as ready")
	}
	end()
	if s.readyForDisplay() {
		t.Fatal("a cycle that ended unready must read as unready")
	}
	end = s.beginReconcileCycle()
	defer end()
	if s.readyForDisplay() {
		t.Fatal("a retry of an unready account must stay unready")
	}
}
