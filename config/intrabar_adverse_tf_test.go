package config

import "testing"

func TestIntrabarAdverseTF(t *testing.T) {
	for in, want := range map[string]string{"": "5m", "5m": "5m", " 15m ": "15m", "1m": "1m", "bar": "", "0": ""} {
		if got := (&Config{BTIntrabarAdverseTF: in}).IntrabarAdverseTF(); got != want {
			t.Errorf("bt_intrabar_adverse_tf %q: effective %q, want %q", in, got, want)
		}
	}
	for _, ok := range []string{"", "1m", "5m", "15m", "1h", "bar", "0"} {
		if err := (&Config{BTIntrabarAdverseTF: ok}).validate(); err != nil {
			t.Errorf("bt_intrabar_adverse_tf %q rejected: %v", ok, err)
		}
	}
	for _, bad := range []string{"x", "5", "m", "-5m", "0m", "5q", "1.5m"} {
		if err := (&Config{BTIntrabarAdverseTF: bad}).validate(); err == nil {
			t.Errorf("bt_intrabar_adverse_tf %q accepted", bad)
		}
	}
}
