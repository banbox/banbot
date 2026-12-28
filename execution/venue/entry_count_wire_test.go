package venue

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

// A lift count of zero is on the wire and differs from no count, both ways, on a command and on the snapshot the
// robot copies it from. A body written without the field decodes to no count.
func TestRiskLiftsWireForm(t *testing.T) {
	zero, three := uint64(0), uint64(3)
	for _, count := range []*uint64{nil, &zero, &three} {
		command := pendingCreate("c", "a")
		command.RiskLifts = count
		body, err := json.Marshal(command)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := json.Marshal(ledger.AccountSnapshot{RiskLifts: count})
		if err != nil {
			t.Fatal(err)
		}
		var gotCommand account.PendingCommand
		var gotSnapshot ledger.AccountSnapshot
		if err := json.Unmarshal(body, &gotCommand); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(snapshot, &gotSnapshot); err != nil {
			t.Fatal(err)
		}
		for name, got := range map[string]*uint64{"command": gotCommand.RiskLifts, "snapshot": gotSnapshot.RiskLifts} {
			if (got == nil) != (count == nil) || got != nil && *got != *count {
				t.Errorf("%s: sent %v, got %v", name, count, got)
			}
		}
		if present := bytes.Contains(body, []byte(`"RiskLifts":`)); present != (count != nil) {
			t.Errorf("sent %v as %s", count, body)
		}
		again, err := json.Marshal(gotCommand)
		if err != nil || !bytes.Equal(again, body) {
			t.Errorf("the replay body changed: %s, then %s (%v)", body, again, err)
		}
	}
}

// The count is a precondition of admission, not part of a command's identity: a command accepted once replays
// when it is resent without the count (to a hub that did not take it) or with it again.
func TestRiskLiftsIsNotCommandIdentity(t *testing.T) {
	b, _ := strategyService(t, true)
	ctx := context.Background()
	command := admTSCreate("a", "a1", 1, 60_000, "1m")
	count := uint64(0)
	command.RiskLifts = &count
	first, err := b.ApplyPendingCommand(ctx, command, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, resent := range []*uint64{nil, &count} {
		command.RiskLifts = resent
		if revision, err := b.ApplyPendingCommand(ctx, command, 101); err != nil || revision != first {
			t.Fatalf("resent with %v: revision %d of %d, %v", resent, revision, first, err)
		}
	}
}
