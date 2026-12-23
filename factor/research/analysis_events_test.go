package research

import (
	"strings"
	"testing"
)

func TestAnalyzeEvaluationEventsReportsIncompleteDecisions(t *testing.T) {
	events := `{"Kind":"run-completed","result":{"StrategyID":"M","Decisions":0,"Incomplete":3,"IncompleteStreams":[{"SID":1,"Source":"kline","TimeFrame":"1h","Missing":1,"Invalid":2,"FirstGridTime":10,"LastGridTime":30,"FoundEventTime":5,"WantEventTime":20}]}}
{"Kind":"run-completed","result":{"StrategyID":"Clean","Decisions":3}}
`
	analysis, err := AnalyzeEvaluationEvents(strings.NewReader(events))
	if err != nil {
		t.Fatal(err)
	}
	if len(analysis.Incomplete) != 1 {
		t.Fatalf("incomplete = %+v", analysis.Incomplete)
	}
	got := analysis.Incomplete[0]
	want := IncompleteStream{SID: 1, Source: "kline", Timeframe: "1h", Missing: 1, Invalid: 2, FirstGridMS: 10, LastGridMS: 30, FoundEventMS: 5, WantEventMS: 20}
	if got.StrategyID != "M" || got.Incomplete != 3 || got.Decisions != 0 || len(got.Streams) != 1 || got.Streams[0] != want {
		t.Fatalf("incomplete = %+v", got)
	}
}
