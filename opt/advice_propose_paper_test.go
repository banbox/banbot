package opt

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/aientry"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat/engine"
)

// flakyModel is proposalModel with a failed call now and then.
type flakyModel struct{ calls atomic.Int64 }

func (m *flakyModel) Call(ctx context.Context, system, user string, schema json.RawMessage, maxTokens int) (advice.Reply, error) {
	if m.calls.Add(1)%7 == 0 {
		return advice.Reply{}, errors.New("provider unavailable")
	}
	return proposalModel{}.Call(ctx, system, user, schema, maxTokens)
}

// The questions of a run are put to the proposer of paper trading, with a fake model that also fails now and then;
// the export of what it recorded replays into the same orders, and into no entry where the paper run had none.
func TestProposalPaperRecordingReplays(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	store, err := advice.OpenStore(ctx, filepath.Join(dir, "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var now atomic.Int64
	now.Store(offStart)
	clock := func() int64 { return now.Load() }
	model := &flakyModel{}
	decisions, err := advice.NewEngine(ctx, advice.Options{Backend: model, Store: store, Mode: advice.ModePaper, ModelEntry: "advisor",
		PostureTTL: adviceTTL, Budget: advice.Budget{CallsPerDay: 1e6, TokensPerDay: 1e12}, Clock: func() time.Time { return time.UnixMilli(clock()) }})
	if err != nil {
		t.Fatal(err)
	}
	prompt, _ := advice.PromptFor(advice.KindPropose)
	runCtx, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	proposer, err := aientry.NewProposer(runCtx, aientry.Options{Engine: decisions, Store: store, Prompt: prompt, Account: "default",
		Deadline: 20 * time.Second, Clock: clock, Spawn: func(_ string, fn func()) bool {
			running.Add(1)
			go func() { defer running.Done(); fn() }()
			return true
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stop(); running.Wait() })

	bt, btErr := newOfflineBackTest(t, proposeStrat, proposing(emptyRecording(t)))
	if btErr != nil {
		t.Fatal(btErr)
	}
	var none int
	bt.advice.answered = func(q engine.ProposalQuestion, pt advice.Point, _ advice.Snapshot, _ advice.Frozen, _ advice.Bounds) (advice.Record, advice.Match) {
		now.Store(q.BarMS)
		q.Account = "default"
		before := proposer.Status()
		ticket, reason := proposer.AskProposal(q)
		if ticket == "" {
			t.Errorf("refused: %s", reason)
			return advice.Record{}, advice.Miss
		}
		for wait := time.Now(); ; time.Sleep(time.Millisecond) {
			s := proposer.Status()
			if s.Answered+s.Failed > before.Answered+before.Failed {
				break
			}
			if time.Since(wait) > 10*time.Second {
				t.Errorf("no answer: %+v", s)
				return advice.Record{}, advice.Miss
			}
		}
		answer, ready := proposer.TakeProposal(ticket)
		recs, err := store.List(ctx, advice.Query{ID: answer.RecordID})
		if !ready || err != nil || len(recs) != 1 {
			t.Errorf("answer %+v, ready %v, records %v", answer, ready, err)
			return advice.Record{}, advice.Miss
		}
		if answer.Reason != "" {
			none++
		}
		return recs[0], advice.Exact
	}
	if err := bt.RunContext(ctx); err != nil {
		t.Fatal(err)
	}
	paper := &offlineRun{bt: bt, dir: bt.OutDir, orders: bt.historyOrders()}
	status := proposer.Status()
	if len(paper.orders) < 10 || status.Failed == 0 || none == 0 || status.Refused["error"] == 0 {
		t.Fatalf("%d orders, %d without an entry, %+v: too little to test", len(paper.orders), none, status)
	}

	path := filepath.Join(dir, "recording.jsonl")
	var out bytes.Buffer
	if err := store.Export(ctx, &out, advice.Query{Account: "default"}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	replayed := runOffline(t, proposeStrat, proposing(path))
	requireSameRun(t, replayed, paper)
	if p := replayed.adviceReport(t).Proposals; p.Miss != 0 || p.Drifted != 0 || p.Unused != 0 || replayed.warning(DistAdviceProposalUnused) != nil || p.Entered != len(paper.orders) || p.None != none {
		t.Fatalf("%+v, paper had %d orders and %d without an entry", p, len(paper.orders), none)
	}
}
