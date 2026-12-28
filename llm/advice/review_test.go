package advice

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A budget class never counts against another, and a question may be given a smaller limit of its own.
func TestBudgetClasses(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	o := testOptions(s, c, replying(goodEntry))
	o.Budget.CallsPerDay = 2
	o.NewID = nil
	e := testEngine(t, o)
	posture := Point{Kind: KindPosture, Policy: "p1", Account: "paper", Instrument: AllInstruments}
	prompt, _ := PromptFor(KindPosture)
	for range 2 {
		if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOK {
			t.Fatal(rec.Status, rec.Error)
		}
	}
	if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOverBudget {
		t.Fatal(rec.Status)
	}
	rec, _ := e.Ask(context.Background(), posture, prompt, entrySnap, Bounds{}, c.Now().Add(time.Minute))
	if rec.Status == StatusOverBudget {
		t.Fatal("reviews used up the budget of postures")
	}
	day := dayStartMS(c.Now().UnixMilli())
	review, err1 := s.ClassUsage(bg, BudgetReview, "", day)
	pos, err2 := s.ClassUsage(bg, BudgetPosture, "", day)
	all, err3 := s.Usage(bg, day)
	if err1 != nil || err2 != nil || err3 != nil || review.Calls != 2 || pos.Calls != 1 || all.Calls != 3 {
		t.Fatal(review, pos, all, err1, err2, err3)
	}
	o.Budget.CallsPerDay = 10
	e = testEngine(t, o)
	p, _ := PromptFor(KindEntry)
	for limit, want := range map[int]Status{2: StatusOverBudget, 100: StatusOK} {
		rec, _ := e.AskWithin(context.Background(), entryPoint, p, entrySnap, entryBounds, c.Now().Add(time.Minute),
			Budget{CallsPerDay: limit, TokensPerDay: 1 << 40})
		if rec.Status != want {
			t.Fatal(limit, rec.Status, rec.Error)
		}
	}
}

func TestReviewRules(t *testing.T) {
	gap := Bounds{Side: SideLong, RefPrice: 100, NoStop: true, MinGap: 0.01}
	held := Bounds{Side: SideLong, RefPrice: 100, HasStop: true, StopPrice: 99.5, MinGap: 0.01}
	for _, c := range []struct {
		kind   Kind
		bounds Bounds
		answer string
		ok     bool
	}{
		{KindExit, gap, `{"action":"tighten_stop","stop_price":99.5,"confidence":1,"reason":""}`, false},
		{KindExit, gap, `{"action":"tighten_stop","stop_price":99,"confidence":1,"reason":""}`, true},
		{KindExit, gap, `{"action":"reduce","ratio":1,"confidence":1,"reason":""}`, false},
		{KindExit, gap, `{"action":"reduce","ratio":0.99,"confidence":1,"reason":""}`, true},
		{KindEntry, gap, `{"action":"accept","stop_price":99.9,"confidence":1,"reason":""}`, false},
		{KindEntry, gap, `{"action":"reduce","ratio":1,"confidence":1,"reason":""}`, true},
		{KindEntry, held, `{"action":"accept","stop_price":99.5,"confidence":1,"reason":""}`, true}, // the stop it has
		{KindEntry, Bounds{Side: SideLong, RefPrice: 100, NoStop: true, MinGap: 1}, `{"action":"accept","confidence":1,"reason":""}`, false},
	} {
		if _, _, err := Validate(c.kind, []byte(c.answer), c.bounds); (err == nil) != c.ok {
			t.Errorf("%s %s: %v", c.kind, c.answer, err)
		}
	}
}

// The tag of a strategy stays in the record of a review and is not sent.
func TestReviewDoesNotSendTheTag(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	e := testEngine(t, testOptions(s, c, replying(goodEntry)))
	pt := entryPoint
	pt.Tag = "SECRETTAG"
	rec, _ := ask(e, c, pt, time.Minute)
	if rec.Status != StatusOK || rec.Tag != "SECRETTAG" || strings.Contains(rec.InputJSON, "SECRETTAG") {
		t.Fatal(rec.Status, rec.InputJSON)
	}
}

// A store of an earlier version gets the columns of reviews, one by one.
func TestOutcomeColumnsAreAdded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE outcomes (id TEXT PRIMARY KEY, record_id TEXT NOT NULL, at_ms INTEGER NOT NULL,
 last_ms INTEGER NOT NULL, count INTEGER NOT NULL, instrument TEXT NOT NULL, side TEXT NOT NULL, act TEXT NOT NULL,
 ratio REAL NOT NULL, reason TEXT NOT NULL, hypothetical INTEGER NOT NULL, order_id TEXT NOT NULL, history_key TEXT NOT NULL);
 INSERT INTO outcomes VALUES ('old','r',1,1,1,'i','long','passed',1,'',0,'','')`)
	if err != nil || db.Close() != nil {
		t.Fatal(err)
	}
	s := openTestStore(t, path)
	row := Outcome{ID: "new", RecordID: "r", AtMS: 2, Act: EffectExited, Ratio: 1, Hypothetical: true, Trigger: "cadence", Quote: 9, Held: 1}
	if err := s.AddOutcomes(bg, []Outcome{row}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(bg, Record{ID: "r", Point: Point{Kind: KindExit}, AskedMS: 1}); err != nil {
		t.Fatal(err)
	}
	got, err := s.Outcomes(bg, Query{}, 0)
	row.LastMS, row.Count = 2, 1
	if err != nil || len(got) != 2 || got[0] != row || got[1].Trigger != "" {
		t.Fatalf("%+v %v", got, err)
	}
	// only a hypothetical row of a review may say more than a posture does
	row.ID, row.Hypothetical = "bad", false
	if s.AddOutcomes(bg, []Outcome{row}, nil) == nil {
		t.Fatal("accepted")
	}
}

// Position reviews count with entry reviews and proposals on their own, in the kind and in what the store sums.
func TestExitReviewsCountAsReviews(t *testing.T) {
	s := openTestStore(t, "")
	for i, kind := range []Kind{KindEntry, KindExit, KindPropose} {
		want := BudgetReview
		if kind == KindPropose {
			want = BudgetPropose
		}
		if kind.Class() != want {
			t.Fatal(kind, kind.Class())
		}
		if err := s.Begin(bg, Record{ID: string(kind), Point: Point{Kind: kind}, AskedMS: int64(i + 1), Status: "pending", Charge: Usage{Calls: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	review, err := s.ClassUsage(bg, BudgetReview, "", 0)
	posture, err2 := s.ClassUsage(bg, BudgetPosture, "", 0)
	propose, err3 := s.ClassUsage(bg, BudgetPropose, "", 0)
	if err != nil || err2 != nil || err3 != nil || review.Calls != 2 || propose.Calls != 1 || posture.Calls != 0 {
		t.Fatal(review, propose, posture, err, err2, err3)
	}
}
