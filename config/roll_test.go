package config

import (
	"reflect"
	"strings"
	"testing"
)

// TestRollKeyDocsDescribeTheRollCode pins the meaning of the three roll keys whose doc tags once described other
// things (days before expiry / retry interval): lead_days is the lead streak, expiry_days the expiry window of
// orm/roll, close_retry_bars the bound of retries after the roll bar (CloseRetries).
func TestRollKeyDocsDescribeTheRollCode(t *testing.T) {
	typ := reflect.TypeOf(RollConfig{})
	for field, want := range map[string][2][]string{
		"LeadDays":       {{"volume and open interest", "lead"}, {"成交量和持仓量", "领先"}},
		"ExpiryDays":     {{"within N trading days", "expiry"}, {"到期不足 N 个交易日", "换到更晚到期"}},
		"CloseRetryBars": {{"retried", "after the roll bar", "0 = 5"}, {"重试", "换月 bar 之后", "0 即 5"}},
	} {
		f, ok := typ.FieldByName(field)
		if !ok {
			t.Fatalf("RollConfig.%s is gone", field)
		}
		for i, tag := range []string{"doc", "doc_zh"} {
			text := f.Tag.Get(tag)
			for _, part := range want[i] {
				if !strings.Contains(text, part) {
					t.Errorf("%s %s = %q lacks %q", field, tag, text, part)
				}
			}
		}
	}
	if got := (&RollConfig{}).CloseRetries(); got != DefaultCloseRetryBars || (&RollConfig{CloseRetryBars: -1}).CloseRetries() != 0 {
		t.Errorf("CloseRetries 0 -> %d, -1 -> %d", got, (&RollConfig{CloseRetryBars: -1}).CloseRetries())
	}
}
