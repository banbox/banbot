package biz

import (
	"github.com/banbox/banbot/rtenv"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

func TestRemoteCommandServiceIdempotentClose(t *testing.T) {
	svc := remoteServiceForTest(t, map[string]*config.AccountConfig{"acc": {}})
	calls := 0
	cmd := RemoteCommand{
		Source:      RemoteSourceWeb,
		Actor:       "user",
		Account:     "acc",
		Action:      RemoteActionCloseOrder,
		Idempotency: "same",
		OrderID:     1,
		Confirmed:   true,
		ExecClose: func() (int, int, *errs.Error) {
			calls++
			return 1, 0, nil
		},
	}
	res, err := svc.Run(cmd)
	if err != nil || res.CloseNum != 1 || calls != 1 {
		t.Fatalf("first run res=%+v err=%v calls=%d", res, err, calls)
	}
	res, err = svc.Run(cmd)
	if err != nil || !res.Idempotent || res.CloseNum != 1 || calls != 1 {
		t.Fatalf("second run res=%+v err=%v calls=%d", res, err, calls)
	}
}

func TestRemoteCommandServiceRequiresCloseAllConfirmation(t *testing.T) {
	_, err := remoteServiceForTest(t, map[string]*config.AccountConfig{"acc": {}}).Run(RemoteCommand{
		Source:    RemoteSourceWeb,
		Actor:     "user",
		Account:   "acc",
		Action:    RemoteActionCloseOrder,
		All:       true,
		ExecClose: func() (int, int, *errs.Error) { return 1, 0, nil },
	})
	if err == nil {
		t.Fatal("expected missing confirmation error")
	}
}

func TestRemoteCommandServiceCloseAllWithoutKeyCanRunAgainAfterRateWindow(t *testing.T) {
	now := time.Unix(1, 0)
	svc := remoteServiceForTest(t, map[string]*config.AccountConfig{"acc": {}})
	svc.now = func() time.Time { return now }
	calls := 0
	cmd := RemoteCommand{
		Source:    RemoteSourceWeb,
		Actor:     "user",
		Account:   "acc",
		Action:    RemoteActionCloseOrder,
		All:       true,
		Confirmed: true,
		ExecClose: func() (int, int, *errs.Error) {
			calls++
			return calls, 0, nil
		},
	}
	res, err := svc.Run(cmd)
	if err != nil || res.CloseNum != 1 {
		t.Fatalf("first close all res=%+v err=%v", res, err)
	}
	now = now.Add(time.Second)
	res, err = svc.Run(cmd)
	if err != nil || res.CloseNum != 2 || res.Idempotent {
		t.Fatalf("second close all res=%+v err=%v", res, err)
	}
}

func TestRemoteCommandServiceRateLimit(t *testing.T) {
	state, stateErr := core.NewState(nil)
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	now := time.Unix(1, 0)
	svc := NewRemoteCommandService(&RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(false, nil)},

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}}),
	})
	svc.now = func() time.Time { return now }

	cmd := RemoteCommand{Source: RemoteSourceTelegram, Actor: "u", Account: "acc", Action: RemoteActionTradingSwitch, DisableHours: 1}
	if _, err := svc.Run(cmd); err != nil {
		t.Fatalf("first switch failed: %v", err)
	}
	if _, err := svc.Run(cmd); err == nil {
		t.Fatal("expected rate limit")
	}
	now = now.Add(time.Second)
	if _, err := svc.Run(cmd); err != nil {
		t.Fatalf("switch after rate window failed: %v", err)
	}
}

func TestRemoteCommandServiceRejectsNoTradeAccount(t *testing.T) {
	_, err := remoteServiceForTest(t, map[string]*config.AccountConfig{"acc": {NoTrade: true}}).Run(RemoteCommand{
		Source:  RemoteSourceWeb,
		Actor:   "user",
		Account: "acc",
		Action:  RemoteActionTradingSwitch,
		Enable:  true,
	})
	if err == nil {
		t.Fatal("expected no-trade account rejection")
	}
}

func TestRemoteCommandServiceTradingSwitch(t *testing.T) {
	state, stateErr := core.NewState(nil)
	if stateErr != nil {
		t.Fatal(stateErr)
	}
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(false, nil)},

		Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}}),
	}

	res, err := NewRemoteCommandService(deps).Run(RemoteCommand{
		Source:  RemoteSourceWeb,
		Actor:   "user",
		Account: "acc",
		Action:  RemoteActionTradingSwitch,
		UntilMS: 1234,
	})
	if until, _ := state.NoEnterUntilFor("acc"); err != nil || res.UntilMS != 1234 || until != 1234 {
		t.Fatalf("disable res=%+v err=%v map=%v", res, err, state.NoEnterUntilSnapshot())
	}
	_, err = NewRemoteCommandService(deps).Run(RemoteCommand{
		Source:  RemoteSourceWeb,
		Actor:   "user",
		Account: "acc",
		Action:  RemoteActionTradingSwitch,
		Enable:  true,
	})
	if err != nil {
		t.Fatalf("enable failed: %v", err)
	}
	if _, ok := state.NoEnterUntilFor("acc"); ok {
		t.Fatal("expected enable to clear NoEnterUntil")
	}
}

func TestRemoteCommandServiceCloseRejectsNonPositiveOrderIDWithoutAll(t *testing.T) {
	for _, id := range []int64{0, -1} {
		calls := 0
		_, err := remoteServiceForTest(t, map[string]*config.AccountConfig{"acc": {}}).Run(RemoteCommand{
			Source: RemoteSourceTelegram, Actor: "tg", Account: "acc", Action: RemoteActionCloseOrder,
			OrderID: id, Confirmed: true,
			ExecClose: func() (int, int, *errs.Error) { calls++; return 1, 0, nil },
		})
		if err == nil || calls != 0 {
			t.Fatalf("order id %d must be rejected without All, err=%v calls=%d", id, err, calls)
		}
	}
}

func TestRemoteCommandServiceRejectsConcurrentDuplicateInFlight(t *testing.T) {
	svc := remoteServiceForTest(t, map[string]*config.AccountConfig{"acc": {}})
	started := make(chan struct{})
	release := make(chan struct{})
	calls := 0
	cmd := RemoteCommand{
		Source: RemoteSourceWeb, Actor: "user", Account: "acc", Action: RemoteActionCloseOrder,
		Idempotency: "dup", OrderID: 1, Confirmed: true,
		ExecClose: func() (int, int, *errs.Error) {
			calls++
			close(started)
			<-release
			return 1, 0, nil
		},
	}
	done := make(chan struct{})
	go func() {
		_, _ = svc.Run(cmd)
		close(done)
	}()
	<-started
	// advance past the per-action rate window so only the in-flight guard can stop it
	svc.mu.Lock()
	svc.now = func() time.Time { return time.Now().Add(5 * time.Second) }
	svc.mu.Unlock()
	if _, err := svc.Run(cmd); err == nil {
		t.Fatal("expected in-progress rejection for concurrent duplicate")
	}
	close(release)
	<-done
	res, err := svc.Run(cmd)
	if err != nil || !res.Idempotent || calls != 1 {
		t.Fatalf("after completion res=%+v err=%v calls=%d", res, err, calls)
	}
}

// remoteServiceForTest builds a command service bound to its own runtime core,
// clock and account set; nothing is shared with other tests or the process.
func remoteServiceForTest(t testing.TB, accounts map[string]*config.AccountConfig) *RemoteCommandService {
	t.Helper()
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Stop)
	return NewRemoteCommandService(&RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(false, nil)},

		Accounts: rtenv.NewAccountBook(accounts),
	})
}
