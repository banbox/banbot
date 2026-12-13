package account

import (
	"encoding/json"
	"testing"

	"github.com/banbox/banbot/execution/store"
)


// The signal of a lot is read from the entry's source info; a lot opened by a job of its own contract has none.
func TestTimeSeriesSignalSID(t *testing.T) {
	for _, c := range []struct {
		payload string
		want    int32
	}{
		{`{"SourceInfo":{"SignalSid":42,"SignalSymbol":"ag888"}}`, 42},
		{`{"SourceInfo":{"other":1}}`, 0},
		{`{"SourceInfo":null}`, 0},
		{``, 0},
		{`not json`, 0},
	} {
		m := store.TimeSeriesMetadata{Payload: json.RawMessage(c.payload)}
		if got := timeSeriesSignalSID(m); got != c.want {
			t.Errorf("%q: got %d want %d", c.payload, got, c.want)
		}
	}
}
