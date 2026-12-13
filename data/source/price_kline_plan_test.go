package source

import "testing"

func TestRestBatchSize(t *testing.T) {
	tf := int64(60000)
	cases := []struct {
		name              string
		closedEnd, since  int64
		limit, have, want int
	}{
		{"nothing left", 1000 * tf, 1000 * tf, 0, 0, 0},
		{"few bars left", 5 * tf, 0, 0, 0, 5},
		{"capped by REST batch", 1 << 40, 0, 0, 0, priceKlineRESTBatchSize},
		{"capped by missing to limit", 1 << 40, 0, 100, 70, 30},
		{"limit already reached keeps batch", 1 << 40, 0, 100, 100, priceKlineRESTBatchSize},
	}
	for _, c := range cases {
		if got := restBatchSize(c.closedEnd, c.since, tf, c.limit, c.have); got != c.want {
			t.Errorf("%s: got %d want %d", c.name, got, c.want)
		}
	}
}
