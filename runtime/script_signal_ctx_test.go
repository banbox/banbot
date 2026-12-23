package runtime

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ctl "github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/sqlitex"
)

const sigCtxSrc = `const meta={name:'sig',slot:'signal',version:1,warmup:5,capabilities:['query','notify','kv']};
function onBar(ctx){
  const p = ctx.query.positions(), o = p[0];
  const n = (ctx.kv.get('n') || 0) + 1; ctx.kv.set('n', n);
  ctx.notify('info', ['n=' + n + '.', 'pos=' + p.length, o.symbol, o.strategy, 'short=' + o.short, 'entry=' + o.enterPrice,
    'amount=' + o.amount, 'stop=' + o.stopPrice, 'sma=' + ctx.ta.sma(3), 'cross=' + ctx.ta.cross(['sma',2], ['sma',3]),
    'orders=' + ctx.query.orders({status:1}).length, 'bal=' + ctx.query.balance().items[0].free].join(' '));
}`

// A signal script reads the account's positions, orders and balance, computes indicators over its closed bars and
// keeps ctx.kv across hot swaps and restarts.
func TestScriptSignalContext(t *testing.T) {
	e := newSigEnv(t)
	orders := ormo.NewOrderState()
	orders.BindTradesPath(filepath.Join(t.TempDir(), "trades.db"))
	reg := sqlitex.NewRegistry()
	t.Cleanup(func() { _ = reg.Close() })
	orders.BindSQLite(reg)
	orders.SetTask("acc", &ormo.BotTask{ID: 1})
	_, db, derr := orders.Conn(context.Background(), true) // creates the trades database
	if derr != nil {
		t.Fatal(derr)
	}
	_ = db.Close()
	seed := func() {
		e.sig.Stop()
		e.wire = func() {
			e.deps.Orders = orders
			wallet := e.deps.Trading.Wallet("acc")
			wallet.SetWallets(map[string]float64{"USDT": 250})
		}
		e.start()
	}
	open, lock := orders.GetOpenODs("acc")
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 7, Symbol: "BTC/USDT", Strategy: "demo", Status: ormo.InOutStatusFullEnter, EnterAt: 1000},
		Enter: &ormo.ExOrder{Average: 100, Filled: 2, Amount: 2}, Info: map[string]interface{}{}}
	od.SetInfo(ormo.OdInfoStopLoss, &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 90}})
	lock.Lock()
	open[od.ID] = od
	// orders of another account are never visible
	lock.Unlock()
	other, otherLock := orders.GetOpenODs("someone")
	otherLock.Lock()
	other[8] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 8, Symbol: "ETH/USDT"}}
	otherLock.Unlock()
	seed()
	defer func() { e.sig.Stop() }()

	hashA := e.put(sigCtxSrc)
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashA)); err != nil {
		t.Fatal(err)
	}
	e.waitText("n=1. pos=1 BTC/USDT demo short=false entry=100 amount=2 stop=90 sma=1 cross=0 orders=0 bal=250")
	e.waitText("n=2.")

	// hot swap keeps kv
	hashB := e.put(strings.Replace(sigCtxSrc, "'pos='", "'v2 pos='", 1))
	time.Sleep(2 * ctl.RemoteScriptControlGap)
	if err := e.run(ctl.RemoteActionScriptActivate, activateReq(hashB)); err != nil {
		t.Fatal(err)
	}
	e.waitText("v2 pos=1")
	before := len(e.texts())
	e.sig.Stop()
	e.start()
	e.waitText2(before, "v2 pos=1")
	for _, x := range e.texts()[before:] {
		if strings.Contains(x, "n=1.") {
			t.Fatalf("kv was lost by the restart: %v", x)
		}
	}
	for _, x := range e.texts() {
		if strings.Contains(x, "failed") {
			t.Fatalf("script failed: %s", x)
		}
	}
}
