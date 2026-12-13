package core

import "testing"

func TestKillSwitchTripResetAndSubscribers(t *testing.T) {
	k := NewKillSwitch()
	var seen []KillSwitchState
	k.Subscribe(func(st KillSwitchState) { seen = append(seen, st) })
	k.Subscribe(nil)
	if k.Tripped() || k.State().On {
		t.Fatal("a new switch must be untripped")
	}
	first := k.Trip("drawdown", "agent")
	again := k.Trip("later cause", "other")
	if !k.Tripped() || first.Reason != "drawdown" || again.Reason != "drawdown" || again.AtMS != first.AtMS {
		t.Fatalf("a repeated trip keeps the first reason and time: %+v %+v", first, again)
	}
	reset := k.Reset("admin")
	if k.Tripped() || reset.On || reset.By != "admin" {
		t.Fatalf("reset: %+v", reset)
	}
	if len(seen) != 3 || !seen[0].On || !seen[1].On || seen[2].On {
		t.Fatalf("subscribers must hear every trip and reset: %+v", seen)
	}
}

func TestKillSwitchesAreIndependent(t *testing.T) {
	a, b := NewKillSwitch(), NewKillSwitch()
	a.Trip("only a", "test")
	if b.Tripped() || b.State().Reason != "" {
		t.Fatal("a trip leaked into another switch")
	}
	b.Trip("only b", "test")
	a.Reset("test")
	if a.Tripped() || !b.Tripped() {
		t.Fatal("a reset leaked into another switch")
	}
}

func TestNilKillSwitchIsNeverTripped(t *testing.T) {
	var k *KillSwitch
	k.Subscribe(func(KillSwitchState) {})
	if k.Tripped() || k.Trip("x", "y").On || k.Reset("y").On || k.State().On {
		t.Fatal("a nil switch cannot be tripped")
	}
}
