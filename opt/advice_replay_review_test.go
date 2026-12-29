package opt

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm/advice"
)

// A replay neither applies nor fails on the reviews in a recording: it counts them.
func TestReplayIgnoresReviews(t *testing.T) {
	ctx := context.Background()
	at := int64(1_700_000_000_000)
	path := recordAdvice(t, "p", at, at+1, always(normalJSON))
	store, err := advice.OpenStore(ctx, filepath.Join(filepath.Dir(path), "advice.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	backend := &scriptedBackend{text: `{"action":"skip","confidence":0.9,"reason":"no"}`}
	engine, err := advice.NewEngine(ctx, advice.Options{Backend: backend, Store: store, Mode: advice.ModeShadow, ModelEntry: "review-only",
		PostureTTL: adviceTTL, Budget: advice.Budget{CallsPerDay: 10, TokensPerDay: 1e9}, Clock: func() time.Time { return time.UnixMilli(at + 1) }})
	if err != nil {
		t.Fatal(err)
	}
	prompt, _ := advice.PromptFor(advice.KindEntry)
	rec, _ := engine.Ask(ctx, advice.Point{Kind: advice.KindEntry, Policy: "p", Account: "default", Instrument: "x", BarEndMS: at, Side: advice.SideLong},
		prompt, advice.Snapshot{AsOfMS: at}, advice.Bounds{Side: advice.SideLong, RefPrice: 100, NoStop: true}, time.UnixMilli(at+60_000))
	if rec.Status != advice.StatusOK {
		t.Fatal(rec.Status, rec.Error)
	}
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Export(ctx, file, advice.Query{Account: "default"}); err != nil {
		t.Fatal(err)
	}
	file.Close()
	port, err := loadAdviceReplay(path, &config.Config{AIAdvice: &config.AIAdviceConfig{Mode: config.AdviceReplay}})
	if err != nil {
		t.Fatal(err)
	}
	if r := port.report; r.ReviewsIgnored != 1 || r.Records != 2 || len(r.Models) != 1 || r.LatencyMS.Count != 1 {
		t.Fatalf("%+v", r)
	}
}
