package calendar

import "testing"

func TestSecsToTfNum(t *testing.T) {
	cases := []struct {
		secs int
		tf   string
		num  int
	}{
		{2 * 86400, "1d", 2},
		{3 * 3600, "1h", 3},
		{30 * 60, "15m", 2},
		{15 * 60, "15m", 1},
		{10 * 60, "5m", 2},
		{5 * 60, "5m", 1},
		{7 * 60, "1m", 7},
		{60, "1m", 1},
		{90, "1m", 1},
	}
	for _, c := range cases {
		tf, num := SecsToTfNum(c.secs)
		if tf != c.tf || num != c.num {
			t.Fatalf("SecsToTfNum(%d) = %s,%d want %s,%d", c.secs, tf, num, c.tf, c.num)
		}
	}
}
