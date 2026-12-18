package download

import (
	"bufio"
	"context"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

// The pending-insert marker (ins_kline) is the recovery state of a download. These tests run the recovery on
// real servers (see realdb_integration_test.go for the environment): QuestDB and TimescaleDB alike, with
// several Storage values standing for several processes of one database (they share the file-lock root).

const pendingTF = "1m"

type pendingDB struct {
	cfg     *config.DatabaseConfig
	dataDir string
	env     string
}

func pendingDBFor(t *testing.T, quest bool) pendingDB {
	t.Helper()
	if quest {
		cfg, dir := ormtest.RealDBConfig(t, ormtest.RealDBQuestEnv, "questdb")
		return pendingDB{cfg, dir, ormtest.RealDBQuestEnv}
	}
	cfg, dir := ormtest.RealDBConfig(t, ormtest.RealDBPgEnv, "timescaledb")
	return pendingDB{cfg, dir, ormtest.RealDBPgEnv}
}

// open is a new "process": its own Storage (pool, held-lock table, in-process claims) on the shared database.
func (d pendingDB) open(t *testing.T) *ormStorage.Storage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	st, err := ormStorage.OpenStorage(ctx, d.cfg, d.dataDir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(st.Close)
	if err := st.EnsureSchema(ctx, d.cfg, storagetest.KitRefSteps); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	return st
}

type pendingCase struct {
	t     *testing.T
	st    *ormStorage.Storage
	sess  *ormStorage.Queries
	ins   *orm.Instrument
	opts  ormStorage.KlineRuntimeOptions
	start int64 // first bar of the job
	n     int   // bars of the job
}

// newPendingCase binds a fresh instrument (unique sid) of a spot market to a "process" of d.
func newPendingCase(t *testing.T, d pendingDB, st *ormStorage.Storage, ins *orm.Instrument, start int64, n int) *pendingCase {
	t.Helper()
	q, conn, err := st.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	catalog := ormCatalog.NewCatalog()
	catalog.Cache(ins)
	opts := ormStorage.NewKlineRuntimeOptions(nil, nil, start+int64(n)*120_000+86_400_000, st)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(opts).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "p26"}})
	return &pendingCase{t: t, st: st, sess: sess, ins: ins, opts: opts, start: start, n: n}
}

func newPendingInstrument(run string) *orm.Instrument {
	base := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	return &orm.Instrument{ID: base, Scope: "XP26", Kind: orm.KindSpot, Symbol: "P26" + run + "/USDT", Base: "P26" + run, Quote: "USDT"}
}

func (c *pendingCase) stop() int64 { return c.start + int64(c.n)*60_000 }

func (c *pendingCase) bar(i int) *banexg.Kline {
	p := 100 + float64(i)
	return &banexg.Kline{Time: c.start + int64(i)*60_000, Open: p, High: p + 1, Low: p - 1, Close: p + 0.5, Volume: 10, Quote: 1000, BuyVolume: 5, TradeNum: 3}
}

func (c *pendingCase) bars(from, to int) []*banexg.Kline {
	var out []*banexg.Kline
	for i := from; i < to; i++ {
		out = append(out, c.bar(i))
	}
	return out
}

// plant stores the rows of the given bar index ranges without any range metadata, as an interrupted insert does.
func (c *pendingCase) plant(spans ...[2]int) {
	c.t.Helper()
	for _, span := range spans {
		if _, err := series.On(c.sess).InsertKLines(context.Background(), pendingTF, c.ins.ID, c.bars(span[0], span[1])); err != nil {
			c.t.Fatalf("store rows: %v", err)
		}
	}
}

// orphan registers the marker of the whole job and drops the ownership without deleting it: the state a process
// leaves behind when it exits (or fails) mid-insert.
func (c *pendingCase) orphan() {
	c.t.Helper()
	ts, err := series.On(c.sess).AddInsKline(context.Background(), series.AddInsKlineParams{Sid: c.ins.ID, Timeframe: pendingTF, StartMs: c.start, StopMs: c.stop()})
	if err != nil || ts.IsZero() {
		c.t.Fatalf("plant marker: ts=%v err=%v", ts, err)
	}
	if err := series.On(c.sess).ReleaseInsertOwnership(c.ins.ID, pendingTF, ts); err != nil {
		c.t.Fatal(err)
	}
	// QuestDB's WAL publishes the marker asynchronously and AddInsKline returns after the INSERT: a recovery that
	// reads before it is visible finds no job and reports OrphanNone, which says nothing about the marker.
	ormtest.RealDBEventually(c.t, "the planted marker to be visible", func() bool { return c.marker() != nil })
}

func (c *pendingCase) marker() *orm.InsKline {
	c.t.Helper()
	job, err := series.On(c.sess).GetInsKline(context.Background(), c.ins.ID, pendingTF)
	if err != nil {
		c.t.Fatal(err)
	}
	return job
}

func (c *pendingCase) covered() []orm.MSRange {
	c.t.Helper()
	got, err := series.On(c.sess).GetCoveredRanges(context.Background(), c.ins.ID, c.ins.BarTable(pendingTF), pendingTF, c.start-86_400_000, c.stop()+86_400_000)
	if err != nil {
		c.t.Fatal(err)
	}
	return got
}

func (c *pendingCase) recover(from *pendingCase) (series.OrphanOutcome, error) {
	out, err := series.On(from.sess).RecoverOrphanIns(context.Background(), c.ins.ID, pendingTF, c.ins)
	if err != nil {
		return out, err
	}
	return out, nil
}

func (c *pendingCase) wantCovered(spans ...[2]int) {
	c.t.Helper()
	want := make([]orm.MSRange, len(spans))
	for i, s := range spans {
		want[i] = orm.MSRange{Start: c.start + int64(s[0])*60_000, Stop: c.start + int64(s[1])*60_000}
	}
	ormtest.RealDBEventually(c.t, "the recorded coverage", func() bool {
		return sameRanges(c.covered(), want)
	})
}

func sameRanges(a, b []orm.MSRange) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (c *pendingCase) venue() *ormtest.RealDBGapVenue {
	return &ormtest.RealDBGapVenue{InfoX: &banexg.ExgInfo{ID: "p26"}, Bars: map[string][]*banexg.Kline{pendingTF: c.bars(0, c.n)}}
}

func (c *pendingCase) download() (int, error) {
	num, err := downOHLCV2DBRangeWithOptions(c.sess, c.venue(), c.ins, pendingTF, c.start, c.stop(), 0, nil, false, c.opts)
	if err != nil {
		return num, err
	}
	return num, nil
}

func pendingStart() int64 { return (time.Now().UnixMilli()/86_400_000 - 30) * 86_400_000 }

func TestRealDBPendingInsRecoveryQuest(t *testing.T)     { runPendingInsRecovery(t, true) }
func TestRealDBPendingInsRecoveryTimescale(t *testing.T) { runPendingInsRecovery(t, false) }

func runPendingInsRecovery(t *testing.T, quest bool) {
	d := pendingDBFor(t, quest)
	run := ormtest.RealDBRunID()
	newCase := func(t *testing.T, st *ormStorage.Storage) *pendingCase {
		return newPendingCase(t, d, st, newPendingInstrument(run), pendingStart(), 40)
	}

	t.Run("rows stored: only the stored runs are recorded as covered", func(t *testing.T) {
		c := newCase(t, d.open(t))
		c.plant([2]int{0, 10}, [2]int{20, 30}) // the insert stopped before bars 10-19 and 30-39 were stored
		c.orphan()
		out, err := c.recover(c)
		if err != nil || out != series.OrphanRecovered {
			t.Fatalf("outcome=%v err=%v", out, err)
		}
		ormtest.RealDBEventually(t, "the marker to be gone", func() bool { return c.marker() == nil })
		c.wantCovered([2]int{0, 10}, [2]int{20, 30})
	})

	t.Run("no rows stored: the marker is cleared and the metadata stays unchanged", func(t *testing.T) {
		c := newCase(t, d.open(t))
		c.orphan()
		out, err := c.recover(c)
		if err != nil || out != series.OrphanRecovered {
			t.Fatalf("outcome=%v err=%v", out, err)
		}
		time.Sleep(time.Second) // QuestDB metadata rows are visible asynchronously
		if got := c.covered(); len(got) != 0 {
			t.Fatalf("recovery recorded coverage without stored rows: %v", got)
		}
		ormtest.RealDBEventually(t, "the marker to be gone", func() bool { return c.marker() == nil })
		if again, err := c.recover(c); err != nil || again != series.OrphanNone {
			t.Fatalf("a recovered marker was recovered again: outcome=%v err=%v", again, err)
		}
	})

	t.Run("a live owner keeps its marker, a second process waits", func(t *testing.T) {
		owner, other := newCase(t, d.open(t)), (*pendingCase)(nil)
		other = &pendingCase{t: t, st: d.open(t), ins: owner.ins, opts: owner.opts, start: owner.start, n: owner.n}
		q, conn, err := other.st.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		catalog := ormCatalog.NewCatalog()
		catalog.Cache(owner.ins)
		other.sess = ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(owner.opts).
			WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "p26"}})
		ts, addErr := series.On(owner.sess).AddInsKline(context.Background(), series.AddInsKlineParams{Sid: owner.ins.ID, Timeframe: pendingTF, StartMs: owner.start, StopMs: owner.stop()})
		if addErr != nil || ts.IsZero() {
			t.Fatalf("owner claim: ts=%v err=%v", ts, addErr)
		}
		out, recErr := other.recover(other)
		if recErr != nil || out != series.OrphanBusy {
			t.Fatalf("a live owner's marker was touched: outcome=%v err=%v", out, recErr)
		}
		ormtest.RealDBEventually(t, "the live owner's marker to be visible", func() bool { return owner.marker() != nil })
		done := make(chan error, 1)
		go func() { _, err := other.download(); done <- err }()
		select {
		case err := <-done:
			t.Fatalf("the second download did not wait for the live owner: %v", err)
		case <-time.After(1500 * time.Millisecond):
		}
		// the owner finishes normally: marker deleted, ownership released; the waiter then downloads itself
		if err := series.On(owner.sess).DelInsKline(context.Background(), owner.ins.ID, pendingTF, ts); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("second download after the owner finished: %v", err)
			}
		case <-time.After(2 * time.Minute):
			t.Fatal("the second download never finished")
		}
		other.wantCovered([2]int{0, other.n})
	})

	t.Run("concurrent recoverers: exactly one recovers", func(t *testing.T) {
		first := newCase(t, d.open(t))
		first.plant([2]int{0, 40})
		first.orphan()
		sts := []*pendingCase{first}
		for i := 0; i < 2; i++ {
			c := &pendingCase{t: t, st: d.open(t), ins: first.ins, opts: first.opts, start: first.start, n: first.n}
			q, conn, err := c.st.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Release()
			catalog := ormCatalog.NewCatalog()
			catalog.Cache(first.ins)
			c.sess = ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(first.opts).
				WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "p26"}})
			sts = append(sts, c)
		}
		var mu sync.Mutex
		recovered := 0
		var wg sync.WaitGroup
		for i := 0; i < 9; i++ {
			wg.Add(1)
			go func(c *pendingCase) {
				defer wg.Done()
				out, err := c.recover(c)
				if err != nil {
					t.Errorf("recover: %v", err)
					return
				}
				if out == series.OrphanRecovered {
					mu.Lock()
					recovered++
					mu.Unlock()
				}
			}(sts[i%len(sts)])
		}
		wg.Wait()
		if recovered != 1 {
			t.Fatalf("%d recoverers took the marker over, want exactly 1", recovered)
		}
		first.wantCovered([2]int{0, 40})
	})

	t.Run("a download takes over an orphaned marker", func(t *testing.T) {
		c := newCase(t, d.open(t))
		c.plant([2]int{0, 5})
		c.orphan()
		num, err := c.download()
		if err != nil {
			t.Fatalf("download over an orphaned marker: %v", err)
		}
		if num == 0 {
			t.Fatal("nothing downloaded")
		}
		c.wantCovered([2]int{0, c.n})
		ormtest.RealDBEventually(t, "the marker to be gone", func() bool { return c.marker() == nil })
	})

	t.Run("a process killed mid-insert leaves a marker the next download recovers", func(t *testing.T) {
		c := newCase(t, d.open(t))
		c.plant([2]int{0, 15})
		child := exec.Command(os.Args[0], "-test.run=^TestPendingInsHelperProcess$", "-test.v")
		child.Env = append(os.Environ(), "BANBOT_PENDINS_HELPER=1", "BANBOT_PENDINS_ENV="+d.env, "BANBOT_PENDINS_QUEST="+strconv.FormatBool(quest),
			"BANBOT_PENDINS_SID="+strconv.Itoa(int(c.ins.ID)), "BANBOT_PENDINS_START="+strconv.FormatInt(c.start, 10), "BANBOT_PENDINS_N="+strconv.Itoa(c.n))
		stdout, pipeErr := child.StdoutPipe()
		if pipeErr != nil {
			t.Fatal(pipeErr)
		}
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		killed := false
		defer func() {
			if !killed {
				_ = child.Process.Kill()
				_ = child.Wait()
			}
		}()
		ready := make(chan bool, 1)
		go func() {
			sc := bufio.NewScanner(stdout)
			for sc.Scan() {
				if sc.Text() == "PENDINS-READY" {
					ready <- true
					return
				}
			}
			ready <- false
		}()
		select {
		case ok := <-ready:
			if !ok {
				t.Fatal("the helper process did not register its marker")
			}
		case <-time.After(time.Minute):
			t.Fatal("the helper process did not become ready")
		}
		out, err := c.recover(c)
		if err != nil || out != series.OrphanBusy {
			t.Fatalf("the marker of a running process was taken over: outcome=%v err=%v", out, err)
		}
		if err := child.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = child.Wait()
		killed = true
		num, dlErr := c.download()
		if dlErr != nil || num == 0 {
			t.Fatalf("download after the owner was killed: num=%d err=%v", num, dlErr)
		}
		c.wantCovered([2]int{0, c.n})
	})
}

// TestPendingInsHelperProcess is the owner process of the kill test above: it registers the pending insert of a
// job and then waits to be killed. It does nothing in a normal test run.
func TestPendingInsHelperProcess(t *testing.T) {
	if os.Getenv("BANBOT_PENDINS_HELPER") != "1" {
		t.Skip("helper process of TestRealDBPendingInsRecovery")
	}
	quest := os.Getenv("BANBOT_PENDINS_QUEST") == "true"
	d := pendingDBFor(t, quest)
	sid, _ := strconv.Atoi(os.Getenv("BANBOT_PENDINS_SID"))
	start, _ := strconv.ParseInt(os.Getenv("BANBOT_PENDINS_START"), 10, 64)
	n, _ := strconv.Atoi(os.Getenv("BANBOT_PENDINS_N"))
	st := d.open(t)
	q, conn, err := st.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	ts, addErr := series.On(q).AddInsKline(context.Background(), series.AddInsKlineParams{Sid: int32(sid), Timeframe: pendingTF, StartMs: start, StopMs: start + int64(n)*60_000})
	if addErr != nil || ts.IsZero() {
		t.Fatalf("claim: ts=%v err=%v", ts, addErr)
	}
	os.Stdout.WriteString("PENDINS-READY\n")
	time.Sleep(10 * time.Minute)
}
