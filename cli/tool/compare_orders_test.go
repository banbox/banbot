package tool

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
)

const compareHeader = "sid,symbol,timeframe,direction,leverage,entAt,entTag,entPrice,entAmount,entCost,entFee,exitAt,exitTag,exitPrice,exitAmount,exitGot,exitFee,maxPftRate,maxDrawDown,profitRate,profit,strategy,funding\n"
const compareRow = "1,BTC/USDT:USDT,1h,long,1,2024-02-05 04:00:15,long,42709.50000000,0.00400000,170.8380,0.08541900,2024-02-05 16:24:41,sl,42475.61061821,0.00400000,169.9024,0.08495122,0.0165,-1.1059,-0.0065,-1.10592775,eqv:x,0.00000000\n"

func runCompare(t *testing.T, args ...string) (map[string]any, int) {
	t.Helper()
	cmd := NewCompareOrders()
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs(append([]string{"--json"}, args...))
	err := cmd.Execute()
	code := 0
	var q cmdkit.QueryExit
	if errors.As(err, &q) {
		code = q.Code
	} else if err != nil {
		code = 2
	}
	var env struct {
		Data map[string]any `json:"data"`
	}
	_ = json.Unmarshal(out.Bytes(), &env)
	return env.Data, code
}

// compare-orders: 0 when the orders are equal, 1 (with the result) when they differ, --case selects the
// explained entries that apply.
func TestCompareOrdersCommand(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(p, "orders.csv"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	a := write("a", compareHeader+compareRow)
	b := write("b", compareHeader+compareRow)
	c := write("c", compareHeader+strings.Replace(compareRow, "42709.50000000", "42709.60000000", 1))
	if data, code := runCompare(t, a, b); code != 0 || data["equal"] != true {
		t.Fatalf("equal: %d %v", code, data)
	}
	if data, code := runCompare(t, a, c); code != 1 || data["equal"] != false {
		t.Fatalf("different: %d %v", code, data)
	}
	explained := filepath.Join(dir, "explained.json")
	body := `[{"case":"x@real","key":"BTC/USDT:USDT|2024-02-05 04:00:15|long|long#1","field":"entPrice","reason":"half tick"}]`
	if err := os.WriteFile(explained, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, code := runCompare(t, "--explained", explained, "--case", "x@real", a, c); code != 0 {
		t.Fatalf("explained for the case: exit %d", code)
	}
	if _, code := runCompare(t, "--explained", explained, "--case", "y@real", a, c); code != 1 {
		t.Fatalf("explained for another case must not apply: exit %d", code)
	}
	if _, code := runCompare(t, a, filepath.Join(dir, "missing")); code != 2 {
		t.Fatalf("missing directory: exit %d", code)
	}
}
