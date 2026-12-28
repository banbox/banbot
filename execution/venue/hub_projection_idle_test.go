package venue

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
)

// A consumer asks for its projection many times a second. While nothing changed the Hub must answer that
// instead of decoding the whole pending book and sending the page again.
func TestHubDoesNotResendAnUnchangedProjection(t *testing.T) {
	ctx := context.Background()
	b := newPortHubOn(t, false, nil) // a memory store has no version, so its pages are always sent
	owner, client, key := b.hub, b.socket, b.key
	create := tsCreate("first", "first", 1, true)
	create.Metadata.CreatedMS = time.Now().UnixMilli()
	create.StrategyEpoch, create.StrategySequence = 1, 1
	if _, err := client.ApplyPendingCommand(ctx, key, create); err != nil {
		t.Fatal(err)
	}
	request := account.TimeSeriesProjectionRequest{Name: "idle", Limit: 100}
	first, err := client.TimeSeriesProjection(ctx, key, request)
	if err != nil || len(first.Pending) == 0 || len(first.Events) == 0 {
		t.Fatal(first, err)
	}
	ask := func(since string) account.TimeSeriesProjectionPage {
		r := request
		r.Since = since
		page, err := owner.TimeSeriesProjection(ctx, key, r)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	full := ask("")
	if full.Token == "" || full.Unchanged {
		t.Fatal("a full page names its state", full.Token, full.Unchanged)
	}
	if idle := ask(full.Token); !idle.Unchanged || idle.Token != full.Token || len(idle.Pending)+len(idle.Events)+len(idle.Records) != 0 {
		t.Fatal("unchanged state sent again", idle)
	}
	// what the client hands out is its own copy of the page it kept
	again, err := client.TimeSeriesProjection(ctx, key, request)
	if err != nil || !samePage(first, again) {
		t.Fatal("kept page differs", again, err)
	}
	again.Pending[0].Order.Desired = 12345
	again.Events[0].ID = "mine"
	third, err := client.TimeSeriesProjection(ctx, key, request)
	if err != nil || !samePage(first, third) {
		t.Fatal("a caller changed the kept page", third, err)
	}
	// any committed change produces a new page
	if err := client.AdvanceProjection(ctx, key, request.Name, first.Events[0].Checkpoint); err != nil {
		t.Fatal(err)
	}
	if page := ask(full.Token); page.Unchanged || page.Token == full.Token || page.Cursor != first.Events[0].Checkpoint {
		t.Fatal("change not reported", page.Unchanged, page.Cursor)
	}
	moved, err := client.TimeSeriesProjection(ctx, key, request)
	if err != nil || moved.Cursor != first.Events[0].Checkpoint {
		t.Fatal("client kept a stale page", moved.Cursor, err)
	}
	// another request is never answered from the kept page
	other := request
	other.Limit = 1
	if page, err := client.TimeSeriesProjection(ctx, key, other); err != nil || len(page.Events) != 1 {
		t.Fatal(page, err)
	}
}

func samePage(a, b account.TimeSeriesProjectionPage) bool {
	left, _ := json.Marshal(a)
	right, _ := json.Marshal(b)
	return reflect.DeepEqual(left, right)
}
