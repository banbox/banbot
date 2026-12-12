package opt

import (
	"testing"

	"github.com/banbox/banbot/config"
)

func TestMarginAddRateIgnored(t *testing.T) {
	cases := []struct {
		rate float64
		want bool
	}{{0, false}, {0.66, false}, {0.5, true}, {1, true}}
	for _, c := range cases {
		if got := marginAddRateIgnored(&config.Config{MarginAddRate: c.rate}); got != c.want {
			t.Errorf("rate %v: got %v want %v", c.rate, got, c.want)
		}
	}
	if marginAddRateIgnored(nil) {
		t.Error("nil config must not warn")
	}
}
