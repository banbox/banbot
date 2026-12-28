package entry

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// externalHub is a `banbot hub` of the test, over the fake broker, that can be stopped and started on one socket.
type externalHub struct {
	t            *testing.T
	r            *guardRun
	socket, addr string
	cancel       context.CancelFunc
	done         chan *errs.Error
}

func (h *externalHub) start() {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	session, original, err := h.r.session(ctx, h.r.spec)
	if err != nil {
		cancel()
		h.t.Fatal(err)
	}
	ready := make(chan struct{})
	h.cancel, h.done = cancel, make(chan *errs.Error, 1)
	go func() {
		result := serveHub(session, original, hubServe{Socket: h.socket, SpiderAddr: h.addr,
			NewVenue: func(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
				return h.r.venueFor(name, options), nil
			},
			OnPaper: func(p *venue.PaperAdapter) { h.r.paper.Store(p) },
			Ready:   func(string, string) { close(ready) },
		})
		session.close()
		h.done <- result
	}()
	select {
	case <-ready:
	case result := <-h.done:
		h.t.Fatalf("the hub ended during its start: %v", result)
	case <-time.After(inprocStartup):
		h.t.Fatal("the hub did not start")
	}
}

func (h *externalHub) stop() {
	h.t.Helper()
	if h.cancel == nil {
		return
	}
	h.cancel()
	h.cancel = nil
	select {
	case <-h.done:
	case <-time.After(60 * time.Second):
		h.t.Fatal("the hub did not stop")
	}
}

func openCondition(code string) *botstatus.Condition {
	for _, c := range botstatus.Conditions() {
		if c.Code == code && c.ResolvedMS == 0 {
			return &c
		}
	}
	return nil
}

// An external Hub is restarted under a running robot with an open position. The new Hub knows no account: the robot
// reports that it cannot reach it, takes no entry, registers again by itself, and the position's stop executes.
func TestRunRegistersAgainAfterAnExternalHubRestarts(t *testing.T) {
	var hub *externalHub
	// unix socket paths are short: not under the test's temp directory
	dir, err := os.MkdirTemp("", "hubx-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	socket := filepath.Join(dir, "h.sock")
	extra := "spider_addr: " + strconv.Quote(addr) + "\nexecution:\n  hub_socket: " + strconv.Quote(socket) + "\n"
	runGuardWith(t, venue.PaperFaults{}, extra, func(r *guardRun) {
		hub = &externalHub{t: t, r: r, socket: socket, addr: addr}
		hub.start()
		t.Cleanup(hub.stop)
	}, "ctx.state.n === 3", func(r *guardRun, wait func(string, time.Duration)) {
		wait("submitted", 40*time.Second)
		r.waitHeld(true, 20*time.Second)
		time.Sleep(3 * time.Second)
		held := r.held()
		hub.stop()
		r.broker.setPrice(guardSymbol, 90)
		var first *botstatus.Condition
		for deadline := time.Now().Add(30 * time.Second); first == nil; time.Sleep(200 * time.Millisecond) {
			if first = openCondition("hub_unavailable"); first == nil && time.Now().After(deadline) {
				t.Fatalf("an unreachable Hub is not reported: %+v", botstatus.Conditions())
			}
		}
		deps := r.deps.Load()
		ins := deps.Symbols.BySID(deps.SymbolSid(guardSymbol))
		od, enterErr := biz.GetOdMgr(deps.Trading, "default").EnterOrder(ins, "1m",
			&strat.EnterReq{CommandID: "during-hub-outage", StratName: r.strategy, Tag: "held", LegalCost: 100})
		if od != nil || enterErr != nil {
			t.Fatalf("entry without a Hub: order %v, error %v; want it refused", od, enterErr)
		}
		time.Sleep(5 * time.Second)
		if again := openCondition("hub_unavailable"); again == nil || again.SinceMS != first.SinceMS {
			t.Fatalf("the condition is not one event: %+v then %+v", first, again)
		}
		if got := r.held(); got != held {
			t.Fatalf("held %v without a Hub, want the position unchanged at %v", got, held)
		}
		hub.start()
		// the position's stop, crossed while the Hub was down, executes once the account is registered again
		r.waitHeld(false, 60*time.Second)
		for deadline := time.Now().Add(20 * time.Second); openCondition("hub_unavailable") != nil; time.Sleep(200 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("the condition did not clear: %+v", botstatus.Conditions())
			}
		}
		time.Sleep(3 * time.Second)
		if got := r.held(); got != 0 {
			t.Fatalf("held %v after the stop: an order was sent twice", got)
		}
		wait("submitted", time.Second) // the run has not ended
	})
}
