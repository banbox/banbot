package venue

import (
	"context"
	"io"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
)

// countingSocket relays a Hub socket and counts the bytes the Hub sends.
func countingSocket(t *testing.T, target string) (string, *atomic.Int64) {
	t.Helper()
	path := hubTestSocket(t)
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	sent := new(atomic.Int64)
	go func() {
		for {
			down, err := listener.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("unix", target)
			if err != nil {
				down.Close()
				continue
			}
			go func() { _, _ = io.Copy(up, down); up.Close() }()
			go func() {
				defer down.Close()
				buffer := make([]byte, 32<<10)
				for {
					n, err := up.Read(buffer)
					sent.Add(int64(n))
					if _, werr := down.Write(buffer[:n]); err != nil || werr != nil {
						return
					}
				}
			}()
		}
	}()
	return path, sent
}

// An idle robot polls ten times a second while the account keeps ticking: quote ticks commit transactions that
// change nothing, and the robot lists its lots in no fixed order. Neither may make the Hub send the page again.
func TestIdleProjectionPollsSendAlmostNothing(t *testing.T) {
	ctx := context.Background()
	b := newPortHubOn(t, false, nil)
	var lots []account.TimeSeriesLotKey
	for i, id := range []ledger.VirtualLotID{"one", "two", "three", "four"} {
		create := tsCreate(string(id), id, int64(i+1), true)
		create.Metadata.CreatedMS = time.Now().UnixMilli()
		create.StrategyEpoch, create.StrategySequence = 1, uint64(i+1)
		if _, err := b.socket.ApplyPendingCommand(ctx, b.key, create); err != nil {
			t.Fatal(err)
		}
		lots = append(lots, account.TimeSeriesLotKey{Strategy: "a", Lot: id})
	}
	path, sent := countingSocket(t, b.path)
	robot := hubpkg.NewHubClient(path)
	defer robot.Close()
	tick := func() {
		t.Helper()
		if err := b.hub.Use(ctx, b.key, func(owner *account.SharedAccountBorrow) error {
			return owner.AdvancePendingExecution(ctx, time.Now().UnixMilli())
		}); err != nil {
			t.Fatal(err)
		}
	}
	poll := func() account.TimeSeriesProjectionPage {
		t.Helper()
		request := account.TimeSeriesProjectionRequest{Name: "idle", Limit: 100, Lots: append([]account.TimeSeriesLotKey(nil), lots...)}
		rand.Shuffle(len(request.Lots), func(i, j int) { request.Lots[i], request.Lots[j] = request.Lots[j], request.Lots[i] })
		page, err := robot.TimeSeriesProjection(ctx, b.key, request)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	for range 3 {
		tick()
	}
	page := poll()
	if err := robot.AdvanceProjection(ctx, b.key, "idle", page.Snapshot.Checkpoint); err != nil {
		t.Fatal(err)
	}
	poll()
	before := sent.Load()
	full := poll()
	const polls = 30
	for range polls {
		tick()
		if got := poll(); !samePage(full, got) {
			t.Fatal("idle account changed", got.Snapshot.Checkpoint, full.Snapshot.Checkpoint)
		}
	}
	if perPoll := (sent.Load() - before) / polls; perPoll > 1024 {
		t.Fatalf("an idle poll transferred %d bytes on average", perPoll)
	}
}
