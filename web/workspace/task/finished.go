package task

import (
	"context"
	"slices"
	"time"

	"github.com/banbox/banbot/orm/ormu"
)

// Finished is a task that reached a final state.
type Finished struct {
	ID     int64
	Mode   string
	Status int64
	Stage  string
}

// SubscribeFinished polls the tasks named by pending every interval until ctx ends and calls notify once per
// poll for each one in a final state. It reads the stored status, so it also sees tasks written by worker processes
// and ones that finished while the server was down. A task stays reported for as long as pending names it.
func SubscribeFinished(ctx context.Context, interval time.Duration, pending func(context.Context) []int64,
	load func(context.Context, int64) (*ormu.Task, error), notify func(Finished)) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		ids := pending(ctx)
		slices.Sort(ids)
		for _, id := range slices.Compact(ids) {
			row, err := load(ctx, id)
			if err != nil || row == nil {
				continue
			}
			if stage, final := Lifecycle(row.Status); final {
				notify(Finished{ID: id, Mode: row.Mode, Status: row.Status, Stage: stage})
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
