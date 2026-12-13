package runner

import (
	"context"
	"io"
	"path/filepath"
	"testing"

	faccount "github.com/banbox/banbot/factor/account"
	finput "github.com/banbox/banbot/factor/input"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

func TestTerminalArchiveSourcePublicationReceiptAndIdentity(t *testing.T) {
	r := fstore.VersionRecord{Series: orm.DataSeries{Source: "terminal", TimeFrame: "event", Sid: 1, TimeMS: 10, EndMS: 10, Closed: true, Values: map[string]any{"terminal_cash_value": "0"}}, EventTime: 10, AvailableAt: 20, IngestedAt: 30, Revision: 1, SourceVersion: "v1"}
	if _, err := faccount.TerminalRecord(r, 29); err == nil {
		t.Fatal("future receipt accepted")
	}
	if _, err := faccount.TerminalRecord(r, 30); err != nil {
		t.Fatal(err)
	}
	c := Config{
		InputConfig: InputConfig{
			TerminalSettlementSource: "terminal",
			Prices:                   PriceStream{Source: "prices"},
		},
		OutputConfig: OutputConfig{
			MaxRecords: 10,
		},
	}
	store, _ := fstore.NewVersionStore(10)
	if err := store.Put(r); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "terminal.gob")
	if _, err := store.Export(path); err != nil {
		t.Fatal(err)
	}
	input, err := finput.OpenArchiveInput(context.Background(), c.InputRules(), finput.Chunk{Path: path, From: 1, To: 40})
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	batch, err := input.Next(context.Background())
	if err != nil || batch.AtMS != 30 || len(batch.Records) != 1 {
		t.Fatal("receipt chronology", batch, err)
	}
	if _, err := input.Next(context.Background()); err != io.EOF {
		t.Fatal(err)
	}
	a, err := runAssumptions(c)
	if err != nil {
		t.Fatal(err)
	}
	c.TerminalSettlementSource = "other"
	b, err := runAssumptions(c)
	if err != nil || a == b {
		t.Fatal("terminal source absent from run identity", err)
	}
	for _, value := range []any{nil, 0., "-1", "NaN"} {
		r.Series.Values["terminal_cash_value"] = value
		if _, err := faccount.TerminalRecord(r, 30); err == nil {
			t.Fatal("inferred/invalid value accepted", value)
		}
	}
}
