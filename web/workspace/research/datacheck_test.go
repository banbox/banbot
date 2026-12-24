package research

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

func TestDataCheckSaysWhatWasCheckedAndWhatTheRunDoes(t *testing.T) {
	gap := []Coverage{{Pair: "ETH/USDT", Timeframe: "1h", Gaps: [][2]int64{{1, 2}}}}
	full := []Coverage{{Pair: "ETH/USDT", Timeframe: "1h"}}
	on, off := &config.Config{}, &config.Config{BTNoKlineDownload: true}
	cases := []struct {
		name    string
		rows    []Coverage
		checked bool
		cfg     *config.Config
		code    string
		next    string // substring of the next step; "" for none
	}{
		{"complete", full, true, on, "data_coverage_complete", ""},
		{"gaps downloaded by the run", gap, true, on, "data_coverage_gaps", "downloads them itself"},
		{"gaps with downloads off", gap, true, off, "data_coverage_gaps", "submit_data_download"},
		{"partial", full, false, on, "data_coverage_partial", ""},
		{"nothing checked", nil, false, on, "data_coverage_not_checked", ""},
	}
	for _, c := range cases {
		got := NewDataCheck(c.cfg, c.rows, c.checked)
		if got.Code != c.code || got.Message == "" || got.MessageZh == "" || got.Enforced {
			t.Errorf("%s: %+v", c.name, got)
		}
		if (c.next == "") != (got.Next == "") || !strings.Contains(got.Next, c.next) {
			t.Errorf("%s: next = %q", c.name, got.Next)
		}
	}
}
