package live

import (
	"context"
	"errors"
	"testing"
)

func newStateInstallation() *SubscriptionInstallation {
	ctx, cancel := context.WithCancel(context.Background())
	return &SubscriptionInstallation{ctx: ctx, cancel: cancel, errors: make(chan error, 1), ready: make(chan struct{}), groups: map[string]*liveSourceGroup{}}
}

// An installation moves Planned -> Warming -> Verified -> Active -> Closed, one function per step, and nothing
// skips a step or leaves Closed.
func TestSubscriptionInstallationStateMachine(t *testing.T) {
	s := newStateInstallation()
	if s.stateOf() != installPlanned {
		t.Fatalf("new installation is %s", s.stateOf())
	}
	if err := s.activate(); err == nil {
		t.Fatal("a planned installation was activated")
	}
	if s.advance(installWarming, installVerified) {
		t.Fatal("transition out of the wrong state")
	}
	s.begin()
	if s.stateOf() != installWarming {
		t.Fatalf("begin left %s", s.stateOf())
	}
	if err := s.activate(); err == nil || s.stateOf() != installWarming {
		t.Fatalf("a warming installation was activated: %v (%s)", err, s.stateOf())
	}
	if err := s.CommitPrepared(func() error { return nil }); err == nil {
		t.Fatal("an unverified installation was committed")
	}
	if !s.advance(installWarming, installVerified) {
		t.Fatal("warming did not verify")
	}
	committed := false
	if err := s.CommitPrepared(func() error { committed = true; return nil }); err != nil || !committed {
		t.Fatalf("verified installation commit: %v", err)
	}
	if err := s.activate(); err != nil || s.stateOf() != installActive {
		t.Fatalf("activate: %v (%s)", err, s.stateOf())
	}
	if err := s.activate(); err != nil {
		t.Fatalf("activating twice must be a no-op: %v", err)
	}
	if err := s.CommitPrepared(func() error { return nil }); err == nil {
		t.Fatal("an active installation was committed again")
	}
	s.Stop()
	if s.stateOf() != installClosed || s.advance(installClosed, installActive) {
		t.Fatalf("closed installation left %s", s.stateOf())
	}
	if err := s.activate(); err == nil {
		t.Fatal("a closed installation was activated")
	}
}

// A sink that refuses rows because its owner is shutting down ends the installation cleanly; any other refusal is
// recorded as a source failure.
func TestSubscriptionInstallationDoesNotRecordStoppedIntake(t *testing.T) {
	s := newStateInstallation()
	s.report(ErrIntakeStopped)
	if err := s.Join(); err != nil {
		t.Fatalf("a shutdown refusal was recorded as a source failure: %v", err)
	}
	if !errors.Is(ErrIntakeStopped, context.Canceled) {
		t.Fatal("stopped intake is a cancellation")
	}
	s.report(context.Canceled)
	if err := s.Join(); !errors.Is(err, context.Canceled) {
		t.Fatalf("other errors must still be recorded: %v", err)
	}
}
