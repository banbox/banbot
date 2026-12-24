package report

import "testing"

func TestCSVTextEscapesFormulas(t *testing.T) {
	for in, want := range map[string]string{
		"": "", "BTC/USDT:USDT": "BTC/USDT:USDT", "long-tail": "long-tail", "1h": "1h",
		"=1+1": "'=1+1", "+x": "'+x", "-x": "'-x", "@SUM(A1)": "'@SUM(A1)", "  =1": "'  =1", "＝1": "'＝1", "\tx": "'\tx", "\rx": "'\rx",
	} {
		if got := csvText(in); got != want {
			t.Errorf("csvText(%q)=%q want %q", in, got, want)
		}
	}
}
