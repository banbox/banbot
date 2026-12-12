package core

import "testing"

func TestIsFiat(t *testing.T) {
	for _, tc := range []struct {
		code string
		want bool
	}{
		{"USD", true}, {"cny", true}, {"HKD", true}, {"EUR", true}, {"JPY", true},
		{"USDT", false}, {"USDC", false}, {"FDUSD", false}, {"BTC", false}, {"CNYX", false},
		{"", false}, {"USD/CNY", false}, {"XXX", false}, {"US", false},
	} {
		if got := IsFiat(tc.code); got != tc.want {
			t.Errorf("IsFiat(%q) = %v, want %v", tc.code, got, tc.want)
		}
	}
}
