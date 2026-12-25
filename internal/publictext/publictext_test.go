package publictext

import (
	"runtime/debug"
	"strings"
	"testing"

	"github.com/banbox/banexg/errs"
)

func TestTextRemovesStacksAndHostPaths(t *testing.T) {
	err := errs.NewMsg(errs.CodeRunTime, "venue said no")
	for _, raw := range []string{
		err.Error(),
		"wrapped: " + err.Error(),
		strings.ReplaceAll(err.Error(), "\n", " "),
		"boom\n\n" + string(debug.Stack()),
		"panic: x\n\ngoroutine 1 [running]:\nmain.main()\n\t/Users/a/b/main.go:3 +0x1",
		"open /Users/someone/data/exec/bot1.db: permission denied",
		`open C:\Users\someone\data\bot1.db: denied`,
		"read /srv/bans/x/lease.json: not found",
		"fail at /opt/build/banbot/biz/x.go:12",
	} {
		got := Text(raw)
		for _, bad := range []string{"/Users/", "/Volumes/", "/opt/", "/srv/", `C:\`, "\n  at ", " at /", "goroutine ", ".go:13 +0x"} {
			if strings.Contains(got, bad) {
				t.Errorf("Text(%.60q) keeps %q: %q", raw, bad, got)
			}
		}
	}
	if got := Error(err); got != "[RunTime] venue said no" && !strings.HasSuffix(got, "venue said no") {
		t.Errorf("Error = %q", got)
	}
	for _, same := range []string{"BTC/USDT:USDT stop at 95", "see https://example.com/a/b", "a/b ratio", "/close all", "run `banbot tool new-ledger <data dir>`"} {
		if got := Text(same); got != same {
			t.Errorf("Text(%q) = %q", same, got)
		}
	}
	m := Map(map[string]any{"a": []map[string]any{{"b": []any{err}}}, "n": 3})
	if s := m["a"].([]map[string]any)[0]["b"].([]any)[0].(string); strings.Contains(s, " at ") || m["n"] != 3 {
		t.Errorf("Map = %v", m)
	}
}
