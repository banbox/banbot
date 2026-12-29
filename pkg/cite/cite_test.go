package cite

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// render lists marks as "text" (found), "!text" (unfound) and "=text" (derived).
func render(ms []Mark) string {
	parts := make([]string, len(ms))
	for i, m := range ms {
		switch {
		case m.Derived:
			parts[i] = "=" + m.Text
		case m.Found:
			parts[i] = m.Text
		default:
			parts[i] = "!" + m.Text
		}
	}
	return strings.Join(parts, " ; ")
}

func TestCheck(t *testing.T) {
	const data = `{"totProfitPct":12.3456,"winRatePct":55.2,"maxDrawDownPct":18.7,"sharpeRatio":1.874,
		"finBalance":11234.56,"totProfit":-35.2,"orderNum":342,"volume":2500000,"cap":130000000,
		"fee":0.000012,"rate":0.1234,"price":64250.5,"ret":"7.8%","qty":"1,000.5","start":"2024-03-01 08:30"}`
	cases := []struct{ answer, want string }{
		// rounding to the written precision
		{"总收益 12.35%", "12.35%"},
		{"总收益 12.3%", "12.3%"},
		{"总收益 12.4%", "!12.4%"},
		{"总收益约 12%", "12%"},
		{"Sharpe 1.87", "1.87"},
		{"Sharpe 1.88", "!1.88"},
		{"Sharpe 1.874", "1.874"},
		// negatives and signs
		{"亏损 35.2 USDT", "35.2"},
		{"PnL -35.2 USDT", "-35.2"},
		{"PnL +35.2 USDT", "!+35.2"},
		{"profit −35.20", "−35.20"},
		{"最大回撤 -18.7%", "-18.7%"},
		{"total return -12.35%", "!-12.35%"},
		{"fee was -$35.2", "-$35.2"},
		// thousands separators
		{"期末资金 11,234.56", "11,234.56"},
		{"final balance 11,235 USDT", "11,235"},
		{"期末资金 11,324.56", "!11,324.56"},
		{"Balance: $11,234", "!11,234"},
		{"数量 1000.5", "1000.5"},
		// full width
		{"胜率 ５５．２％", "５５．２％"},
		{"胜率 ５６．２％", "!５６．２％"},
		{"余额 １１，２３４．５６", "１１，２３４．５６"},
		// percent and fraction
		{"费率 12.34%", "12.34%"},
		{"a rate of 12.3%", "12.3%"},
		{"比例 0.552", "0.552"},
		{"ratio 0.1239", "!0.1239"},
		{"收益 7.8%", "7.8%"},
		{"return 0.078", "0.078"},
		{"胜率是百分之55.2", "55.2"},
		{"sharpe 187.4%", "187.4%"},
		// scales
		{"成交量 2.5M", "2.5M"},
		{"成交量 250万", "250万"},
		{"成交量约 2,500k", "2,500k"},
		{"volume 2.5 million", "2.5 million"},
		{"市值 1.3亿", "1.3亿"},
		{"市值 1.4亿", "!1.4亿"},
		{"cap $130M", "130M"},
		{"cap 0.13B", "0.13B"},
		{"价格 64.25k", "64.25k"},
		// scientific notation
		{"手续费率 1.2e-5", "1.2e-5"},
		{"fee 1.2×10^-5", "1.2×10^-5"},
		{"fee 1.3e-5", "!1.3e-5"},
		// integers
		{"共 342 笔订单", "342"},
		{"共 324 个信号，还有 7 个", "!324"},
		{"共成交 415 USDT", "!415"},
		// not claims
		{"回测区间 2024-01-01 至 2024-06-30 08:00", ""},
		{"From Jan 5, 2024 to 3 March 2024 at 12:30", ""},
		{"2024年3月1日开始，timerange 20240101-20240630", ""},
		{"在 2024 年和 in 2025", ""},
		{"使用 1h 和 15m 周期，EMA200 与 RSI_14，v1.0.15，ver 2.31，IP 10.0.0.1", ""},
		{"订单号 8842913，id: 55012.5，#1234，第 120 名，Python 3.11", ""},
		{"## 3.2 风险\n1. 第一\n2) second\n### 4 结论\n101. item", ""},
		{"见 §4.5 与 https://x.io/a/99.5% 以及 [报告](r/12.5.html)", ""},
		{"`x = 99.9` 和\n```\n收益 99.9%\n```\n", ""},
		{"SMA 200 均线，过去 365 天，lookback 500 bars，1000PEPE/USDT", ""},
		{"<span data-x=\"45.5\">ok</span> <!-- 77.7% -->", ""},
		// ranges
		{"胜率区间 12.3-55.2%", "12.3 ; 55.2%"},
		{"区间 12~18.7%", "12 ; 18.7%"},
		{"between 1.5 to 2.5M", "!1.5 ; 2.5M"},
		// markdown
		{"| 胜率 | **55.2%** |\n| 订单 | 342 |", "55.2% ; 342"},
		{"- 12.5% 的收益\n- *1.87* 夏普", "!12.5% ; 1.87"},
		{"| 项目 | 胜率(%) | 价格 |\n|---|---|---|\n| A | 12.34 | 0.552 |", "12.34 ; 0.552"},
		{"胜率(%) 12.34", "12.34"},
		{"共 342 orders，回看 300 根 K 线", "342"},
		// stated calculations
		{"净值变化 11,234.56 - 10,000 = 1,234.56", "11,234.56 ; !10,000 ; !1,234.56"},
		{"55.2% - 18.7% = 36.5%", "55.2% ; 18.7% ; =36.5%"},
		{"55.2% - 18.7% = 37.5%", "55.2% ; 18.7% ; !37.5%"},
		{"(11,234.56 - 342) / 342 = 31.85", "11,234.56 ; 342 ; 342 ; =31.85"},
		{"342 × 55.2% ≈ 189", "342 ; 55.2% ; =189"},
		{"2.5M / 130M × 100 = 1.92%", "2.5M ; 130M ; =1.92%"},
		{"100.5 + 200.5 = 301.0", "!100.5 ; !200.5 ; !301.0"},
		// sums that are not written out stay unfound
		{"胜负合计 73.9%", "!73.9%"},
	}
	var doc any
	if err := json.Unmarshal([]byte(data), &doc); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		got := render(Check(c.answer, []Source{{ID: "s1", Data: doc}}, nil))
		if got != c.want {
			t.Errorf("Check(%q) = %q, want %q", c.answer, got, c.want)
		}
	}
}

func TestExemptAndSources(t *testing.T) {
	sources := []Source{
		{ID: "a", Data: map[string]any{"text": "profit=12.5, rows 100,250 at 2024-05-06 09:10"}},
		{ID: "b", Data: []any{json.Number("12.5"), int64(777), "maxDrawDown: 3.3%"}},
	}
	got := Check("12.5、777、250、3.3%、2024.5、本金 10000 与 0.02", sources, []string{"本金1万，止损 2%"})
	if want := "12.5 ; 777 ; 250 ; 3.3% ; !2024.5"; render(got) != want {
		t.Fatalf("got %q, want %q", render(got), want)
	}
	if got[0].SourceID != "a" || got[1].SourceID != "b" || got[4].SourceID != "" {
		t.Errorf("source ids: %+v", got)
	}
	for _, m := range Check("增长 12.5% 至 ５００", sources, nil) {
		if m.Text != "增长 12.5% 至 ５００"[m.Start:m.End] {
			t.Errorf("bad offsets: %+v", m)
		}
	}
}

func TestLimits(t *testing.T) {
	if got := Check("结果 123.4", nil, nil); render(got) != "!123.4" {
		t.Errorf("no sources: %q", render(got))
	}
	var deep any = 1.0
	for range maxDepth + 2 {
		deep = []any{deep}
	}
	if got := Check("结果 123.4", []Source{{ID: "d", Data: deep}}, nil); len(got) != 0 {
		t.Errorf("a source that cannot be read whole must not flag numbers: %q", render(got))
	}
	long := strings.Repeat("值 1.5 ", 3*maxClaims)
	if got := Check(long, nil, nil); len(got) != maxClaims {
		t.Errorf("claims = %d", len(got))
	}
	for _, s := range []string{strings.Repeat("9", 1<<20), strings.Repeat("1,000", 1<<17), strings.Repeat("1.", 1<<17),
		strings.Repeat("`", 1<<18), strings.Repeat("= 1.5 + ", 1<<15), strings.Repeat("(", 1<<18) + "1.5=2.5",
		"|" + strings.Repeat("1|", 1<<17)} {
		start := time.Now()
		Check(s, []Source{{ID: "s", Data: s}}, []string{s})
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("%.20q took %v", s, d)
		}
	}
}

// bigData is about 1 MiB of JSON: rows of an order list.
func bigData() any {
	r := rand.New(rand.NewSource(1))
	var rows []any
	for i, size := 0, 0; size < 1<<20; i++ {
		row := map[string]any{"id": float64(i), "symbol": "BTC/USDT:USDT", "price": r.Float64() * 1e5,
			"amount": r.Float64(), "profit": r.NormFloat64() * 100, "enter_tag": "long"}
		b, _ := json.Marshal(row)
		size += len(b)
		rows = append(rows, row)
	}
	return rows
}

func BenchmarkCheck1MiB(b *testing.B) {
	sources := []Source{{ID: "s", Data: bigData()}}
	answer := strings.Repeat("收益 123.45%，价格 64,250.5，回撤 -18.7%，成交 2.5M。\n", 20)
	b.ResetTimer()
	for b.Loop() {
		Check(answer, sources, nil)
	}
}

func FuzzCheck(f *testing.F) {
	f.Add("收益 12.3% (2024-01-02) `1.5` 1.2e-5 = 100万", "a 1,000.5 -3%", "本金 10")
	f.Add("### 1.2\n```\n99\n```\n5-6% $-1.5M ５０％ 1×10^-3", "0x1f 12:30", "")
	f.Add("(1.5+2)/3=1.17 ~1,200 百分之5", "\xff\xfe 5万亿", "\x00")
	f.Fuzz(func(t *testing.T, answer, data, said string) {
		prev := 0
		for _, m := range Check(answer, []Source{{ID: "s", Data: []any{data, map[string]any{data: data}}}}, []string{said}) {
			if m.Start < prev || m.End <= m.Start || m.End > len(answer) || m.Text != answer[m.Start:m.End] {
				t.Fatalf("bad mark %+v in %q", m, answer)
			}
			if utf8.ValidString(answer) && !utf8.ValidString(m.Text) {
				t.Fatalf("mark splits a rune: %q", fmt.Sprintf("%+v", m))
			}
			prev = m.End
		}
	})
}
