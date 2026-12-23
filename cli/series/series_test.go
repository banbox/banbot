package series

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
	"github.com/spf13/cobra"
)

func TestFinDownCommandIsRegistered(t *testing.T) {
	for _, name := range []string{"fin-down", "sync-fin"} {
		root := &cobra.Command{Use: "banbot"}
		group := &cobra.Command{Use: "series"}
		group.AddCommand(NewFinDown())
		root.AddCommand(group)
		var output bytes.Buffer
		root.SetOut(&output)
		root.SetErr(&output)
		root.SetArgs([]string{"series", name, "--help"})
		if err := root.Execute(); err != nil {
			t.Fatalf("%s help: %v", name, err)
		}
		help := output.String()
		for _, want := range []string{"banbot series fin-down", "--statements", "--since", "--force", "--pairs", "--config"} {
			if !strings.Contains(help, want) {
				t.Fatalf("%s help lacks %q:\n%s", name, want, help)
			}
		}
	}
}

func TestSeriesCommandsExposeExpectedFlags(t *testing.T) {
	root := &cobra.Command{Use: "banbot"}
	group := &cobra.Command{Use: "series"}
	group.AddCommand(NewDown(), NewList())
	root.AddCommand(group)
	down, _, err := root.Find([]string{"series", "down"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pairs", "tables", "timeframes", "timerange", "timestart", "timeend"} {
		if down.Flags().Lookup(name) == nil {
			t.Fatalf("series down missing --%s", name)
		}
	}
	list, _, err := root.Find([]string{"series", "list"})
	if err != nil || list.Name() != "list" {
		t.Fatalf("series list command missing: command=%v err=%v", list, err)
	}
}

type fakeSource struct{ info *orm.SeriesInfo }

func (s *fakeSource) Info() *orm.SeriesInfo { return s.info }

func (s *fakeSource) FetchHistory(context.Context, *series.DataSub, int64, int64) ([]*orm.DataRecord, error) {
	return nil, nil
}

func (s *fakeSource) SubscribeLive(context.Context, []*series.DataSub, datasource.DataSink) error {
	return nil
}

func TestWriteSeriesDefinitionsUsesStableJSONSchema(t *testing.T) {
	source := &fakeSource{info: orm.NewSeriesInfo("funding_rate", "1h", []orm.SeriesField{
		{Name: "rate", Type: "float", Role: "value"},
	})}
	var output bytes.Buffer
	if err := writeSeriesDefinitions(&output, []datasource.DataSource{source}); err != nil {
		t.Fatal(err)
	}
	var got []map[string]any
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON %q: %v", output.String(), err)
	}
	if len(got) != 1 || got[0]["name"] != "funding_rate" || got[0]["timeframe"] != "1h" || got[0]["table"] != "funding_rate_1h" {
		t.Fatalf("unexpected series definition: %+v", got)
	}
	fields, ok := got[0]["fields"].([]any)
	if !ok || len(fields) != 1 || fields[0].(map[string]any)["name"] != "rate" {
		t.Fatalf("unexpected field schema: %+v", got[0]["fields"])
	}
}
