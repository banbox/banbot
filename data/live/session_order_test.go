package live

import (
	"testing"

	"github.com/banbox/banbot/market/calendar"
)

func sessionTestAShare(t *testing.T) *calendar.Calendar {
	t.Helper()
	days, err := calendar.ExpandTemplates(calendar.TemplateSpec{
		TZ: "Asia/Shanghai", From: 20240301, To: 20240331,
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.New(days, "Asia/Shanghai", &calendar.Options{From: 20240301, To: 20240331})
	if err != nil {
		t.Fatal(err)
	}
	return cal
}
