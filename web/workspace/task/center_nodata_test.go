package task

import (
	"testing"

	"github.com/banbox/banbot/orm/ormu"
)

func TestRowOfMarksABacktestWithoutData(t *testing.T) {
	task := &ormu.Task{Mode: ModeBacktest, Status: ormu.BtStatusDone, Info: `{"barNum":0}`}
	if !RowOf(task).NoData {
		t.Fatal("no_data expected")
	}
	task.Info = `{"barNum":3}`
	if RowOf(task).NoData {
		t.Fatal("a run with data is not no_data")
	}
}
