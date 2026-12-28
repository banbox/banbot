package venue

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/banbox/banbot/execution/account"
)

// A strategy that asks to exit on every bar, with nothing to close, must not grow the store by one plan per bar:
// each plan restates every target of the account. The command keeps only its receipt, which answers a retry.
func TestTimeSeriesExitWithNothingToCloseStoresNoPlan(t *testing.T) {
	for _, memory := range []bool{false, true} {
		t.Run(fmt.Sprint("memory=", memory), func(t *testing.T) {
			b, venue := strategyService(t, memory)
			ctx := context.Background()
			if _, err := b.ApplyPendingCommand(ctx, tsCreate("first", "first", 1, true), 12); err != nil {
				t.Fatal(err)
			}
			lease, err := b.ClaimStrategyWriter(ctx, account.StrategyWriterClaim{Strategy: "a", WriterID: "session"})
			if err != nil {
				t.Fatal(err)
			}
			exit := func(n int) account.TimeSeriesExitCommand {
				return account.TimeSeriesExitCommand{ID: fmt.Sprintf("bar-%d", n), Strategy: "a", StrategyEpoch: lease.Epoch, StrategySequence: uint64(n), EnterTag: "no-such-tag", Force: true}
			}
			// the first command after a change may still restate it once
			if result, err := b.ApplyTimeSeriesExit(ctx, exit(1), 20); err != nil || len(result) != 0 {
				t.Fatal(result, err)
			}
			store := b.Service().AccountStore
			before, err := store.LatestPlanSequence(ctx)
			if err != nil {
				t.Fatal(err)
			}
			metrics := venue.Metrics()
			for n := 2; n <= 40; n++ {
				if result, err := b.ApplyTimeSeriesExit(ctx, exit(n), int64(20+n)); err != nil || len(result) != 0 {
					t.Fatal(n, result, err)
				}
			}
			after, err := store.LatestPlanSequence(ctx)
			if err != nil || after != before {
				t.Fatalf("39 exits that close nothing stored %d plans: %v", after-before, err)
			}
			if metrics != venue.Metrics() {
				t.Fatal("an exit with nothing to close reached the venue", venue.Metrics())
			}
			// the accepted command and the writer sequence are still recorded
			replay, err := b.ApplyTimeSeriesExit(ctx, exit(2), 100)
			if err != nil || len(replay) != 0 {
				t.Fatal(replay, err)
			}
			changed := exit(2)
			changed.ExitTag = "other"
			if _, err = b.ApplyTimeSeriesExit(ctx, changed, 101); err == nil {
				t.Fatal("changed retry accepted")
			}
			writer, err := store.StrategyWriter(ctx, "a")
			if err != nil || writer.Sequence != 40 {
				t.Fatal(writer, err)
			}
			// and a later exit that does match still closes the lot
			c := account.TimeSeriesExitCommand{ID: "close", Strategy: "a", StrategyEpoch: lease.Epoch, StrategySequence: 41, Force: true}
			result, err := b.ApplyTimeSeriesExit(ctx, c, 120)
			if err != nil || len(result) != 1 || result[0].ReducedSteps != 10 {
				t.Fatal(result, err)
			}
			if again, err := b.ApplyTimeSeriesExit(ctx, c, 121); err != nil || !reflect.DeepEqual(again, result) {
				t.Fatal(again, err)
			}
		})
	}
}
