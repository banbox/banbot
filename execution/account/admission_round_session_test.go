package account

import (
	"testing"
	"time"

	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/calendar"
)

// The owner's max_simul_open round is the robot-supplied session bar label when there is one.
func TestAdmissionRoundUsesSessionLabel(t *testing.T) {
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "Asia/Shanghai", From: 20240101, To: 20241231, Sessions: []calendar.Template{
		{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const minMS, hourMS = int64(60_000), int64(3_600_000)
	shanghaiMS := func(t *testing.T, value string) int64 {
		loc, err := time.LoadLocation("Asia/Shanghai")
		if err != nil {
			t.Fatal(err)
		}
		at, err := time.ParseInLocation("2006-01-02 15:04:05", value, loc)
		if err != nil {
			t.Fatal(err)
		}
		return at.UnixMilli()
	}
	created := shanghaiMS(t, "2024-03-05 10:30:00") // close of 09:30-10:30 = open of 10:30-11:30
	label := cal.Bind(hourMS).Align(created)
	if label != created {
		t.Fatalf("label = %d, want the bar opening at 10:30", label)
	}
	epoch := admissionRound(&store.TimeSeriesMetadata{TimeFrame: "1h", CreatedMS: created})
	if epoch != created-30*minMS {
		t.Fatalf("epoch round = %d: the fixed grid puts 10:30 in the 10:00 period", epoch)
	}
	// 10:30 and 10:59 are one session bar and one epoch hour, but 10:59 and 11:00 are one session bar and two
	// epoch hours: the fixed grid would reset the counter in the middle of a bar.
	for _, tc := range []struct {
		at        string
		wantRound int64
	}{
		{"2024-03-05 10:30:00", label}, {"2024-03-05 10:59:00", label}, {"2024-03-05 11:00:00", label},
		{"2024-03-05 11:30:00", shanghaiMS(t, "2024-03-05 13:00:00")}, // the close before lunch: the next bar
	} {
		ms := shanghaiMS(t, tc.at)
		round := admissionRound(&store.TimeSeriesMetadata{TimeFrame: "1h", CreatedMS: ms, RoundMS: cal.Bind(hourMS).Align(ms)})
		if round != tc.wantRound {
			t.Fatalf("%s: round = %d, want %d", tc.at, round, tc.wantRound)
		}
	}
	if a, b := admissionRound(&store.TimeSeriesMetadata{TimeFrame: "1h", CreatedMS: shanghaiMS(t, "2024-03-05 10:59:00")}),
		admissionRound(&store.TimeSeriesMetadata{TimeFrame: "1h", CreatedMS: shanghaiMS(t, "2024-03-05 11:00:00")}); a == b {
		t.Fatal("epoch reference: 10:59 and 11:00 must be different fixed periods")
	}
	if admissionRound(&store.TimeSeriesMetadata{TimeFrame: "ws", CreatedMS: created, RoundMS: label}) != 0 {
		t.Fatal("ws requests have no round")
	}
}
