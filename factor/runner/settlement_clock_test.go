package runner

import (
	"context"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
)

type settlementClockFactory struct {
	row       fstore.VersionRecord
	reception *bool
}

func (f settlementClockFactory) Identity() string { return "received-settlement-clock-test" }
func (f settlementClockFactory) Open(_ context.Context, _ finput.StorageStream, _, _ int64, reception bool) (finput.VersionPageReader, error) {
	*f.reception = reception
	return &strictFixtureReader{rows: []fstore.VersionRecord{f.row}}, nil
}

func TestSettlementSourcesScheduleReceivedPagedRows(t *testing.T) {
	for _, option := range []bool{false, true} {
		ctx := context.Background()
		row := fstore.VersionRecord{Series: orm.DataSeries{Source: "settlement", TimeFrame: "event", Sid: 1, TimeMS: 100, EndMS: 100, Closed: true, Values: map[string]any{"fixing": "110", "terminal_cash_value": "0", "null": nil}}, EventTime: 100, AvailableAt: 110, IngestedAt: 200, Revision: 1, SourceVersion: "v1"}
		reception := false
		factory, err := finput.NewStorageInputFactory(finput.StorageInputOptions{Namespace: "settlement", PITPolicy: "strict", FromMS: 100, ToMS: 300, PageRows: 1, Streams: []finput.StorageStream{{Subscription: orm.Subscription{Source: "settlement", TimeFrame: "event", Ins: &orm.Instrument{ID: 1}}, SourceVersion: "v1", SchemaHash: "s1"}}, VersionPages: settlementClockFactory{row, &reception}})
		if err != nil {
			t.Fatal(err)
		}
		c := Config{
			InputConfig: InputConfig{
				Snapshot: fcore.SnapshotSpec{VisibilityPolicy: "strict", SourceVersions: map[string]string{"settlement": "v1"}, Schemas: map[string]string{"settlement": "s1"}},
			},
			OutputConfig: OutputConfig{
				MaxRecords: 10,
			},
		}
		if option {
			c.OptionExpirySource = "settlement"
		} else {
			c.TerminalSettlementSource = "settlement"
		}
		input, err := factory.Open(ctx, c.InputRules(), factory.Ranges()[0])
		if err != nil {
			t.Fatal(err)
		}
		batch, err := input.Next(ctx)
		closed := input.Close()
		if err != nil || closed != nil || !reception || batch.AtMS != 200 || len(batch.Records) != 1 || batch.Records[0].AvailableAt != 110 || batch.Records[0].IngestedAt != 200 {
			t.Fatal("default publication replay lost settlement receipt", option, reception, batch, err, closed)
		}
	}
}
