package repro

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// OrdersSchemaVersion is the version of the OrdersComparison JSON shape.
const OrdersSchemaVersion = 1

// Tolerances of CompareOrders. Prices and amounts are compared relative to the old value, money fields
// (profit, fees) absolutely: the report files print money with 8 decimals, so 2e-6 absorbs the last-digit rounding
// of a sum of fees without hiding a changed fill.
const (
	ordersPriceRel = 1e-9
	ordersMoneyAbs = 2e-6
	// ordersDrawdownAbs is the tolerance of detail.json's maxDrawDownPct (percentage points).
	ordersDrawdownAbs = 1e-3
)

// ExplainedDiff names a difference that is known and intended: the order (Key as printed in OrderDiff.Key), the
// field, and the documented reason. A difference that matches is listed as explained and does not fail the
// comparison; an explanation that matches nothing is reported as unused so stale entries are noticed.
type ExplainedDiff struct {
	Key    string `json:"key"`
	Field  string `json:"field"`
	Reason string `json:"reason"`
}

// OrderDiff is one differing field of one order.
type OrderDiff struct {
	Key    string `json:"key"`
	Field  string `json:"field"`
	Old    string `json:"old"`
	New    string `json:"new"`
	Reason string `json:"reason,omitempty"`
}

// OrdersComparison is the stable JSON contract of `tool compare-orders --json`. It carries order keys and
// numbers of the compared files only.
type OrdersComparison struct {
	SchemaVersion int         `json:"schema_version"`
	Equal         bool        `json:"equal"`
	OldOrders     int         `json:"old_orders"`
	NewOrders     int         `json:"new_orders"`
	OnlyOld       []string    `json:"only_old"`
	OnlyNew       []string    `json:"only_new"`
	Mismatches    []OrderDiff `json:"mismatches"`
	Explained     []OrderDiff `json:"explained"`
	Unused        []string    `json:"unused_explanations"`
	OldProfit     float64     `json:"old_total_profit"`
	NewProfit     float64     `json:"new_total_profit"`
	// MaxDiff is the largest absolute difference per numeric field over the orders present on both sides.
	MaxDiff map[string]float64 `json:"max_diff"`
	// Detail holds the detail.json figures compared when both sides have one.
	Detail *DetailFigures `json:"detail,omitempty"`
}

// DetailFigures are the detail.json summary figures of both sides.
type DetailFigures struct {
	OldProfit      float64 `json:"old_total_profit"`
	NewProfit      float64 `json:"new_total_profit"`
	OldDrawdownPct float64 `json:"old_max_drawdown_pct"`
	NewDrawdownPct float64 `json:"new_max_drawdown_pct"`
	OldOrderNum    int     `json:"old_order_num"`
	NewOrderNum    int     `json:"new_order_num"`
	Equal          bool    `json:"equal"`
}

type orderRow map[string]string

var (
	orderExactFields = []string{"exitAt", "exitTag", "timeframe", "strategy"}
	orderPriceFields = []string{"entPrice", "entAmount", "exitPrice", "exitAmount"}
	orderMoneyFields = []string{"entCost", "entFee", "exitGot", "exitFee", "profit", "funding"}
)

// readOrderRows reads an orders.csv keyed by "symbol|entAt|direction|entTag#n" (n numbers equal keys in file order,
// so orders opened on the same bar with the same tag stay distinct).
func readOrderRows(r io.Reader) (map[string]orderRow, []string, error) {
	rows, err := csv.NewReader(r).ReadAll()
	if err != nil {
		return nil, nil, err
	}
	if len(rows) == 0 {
		return nil, nil, fmt.Errorf("empty orders file")
	}
	head := rows[0]
	for _, need := range []string{"symbol", "direction", "entAt", "entTag"} {
		if !containsString(head, need) {
			return nil, nil, fmt.Errorf("orders file has no %q column", need)
		}
	}
	out := make(map[string]orderRow, len(rows)-1)
	seen := map[string]int{}
	var order []string
	for _, row := range rows[1:] {
		o := orderRow{}
		for i, name := range head {
			if i < len(row) {
				o[name] = row[i]
			}
		}
		base := o["symbol"] + "|" + o["entAt"] + "|" + o["direction"] + "|" + o["entTag"]
		seen[base]++
		key := fmt.Sprintf("%s#%d", base, seen[base])
		out[key] = o
		order = append(order, key)
	}
	return out, order, nil
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func parseOrderNum(s string) float64 {
	v, _ := strconv.ParseFloat(strings.TrimSpace(s), 64)
	return v
}

// CompareOrders compares two orders.csv files order by order: the same orders (symbol, entry time, side, entry tag),
// the same exit time and tag, prices and amounts within a relative 1e-9, fees and profits within 2e-6. Equal is
// true when nothing differs except the listed explained differences.
func CompareOrders(oldCSV, newCSV io.Reader, explained []ExplainedDiff) (*OrdersComparison, error) {
	oldRows, oldOrder, err := readOrderRows(oldCSV)
	if err != nil {
		return nil, fmt.Errorf("old orders: %w", err)
	}
	newRows, newOrder, err := readOrderRows(newCSV)
	if err != nil {
		return nil, fmt.Errorf("new orders: %w", err)
	}
	res := &OrdersComparison{SchemaVersion: OrdersSchemaVersion, OldOrders: len(oldRows), NewOrders: len(newRows),
		OnlyOld: []string{}, OnlyNew: []string{}, Mismatches: []OrderDiff{}, Explained: []OrderDiff{}, Unused: []string{},
		MaxDiff: map[string]float64{}}
	known := map[string]string{}
	for _, e := range explained {
		known[e.Key+"\x00"+e.Field] = e.Reason
	}
	used := map[string]bool{}
	for _, key := range oldOrder {
		res.OldProfit += parseOrderNum(oldRows[key]["profit"])
		if _, ok := newRows[key]; !ok {
			res.OnlyOld = append(res.OnlyOld, key)
		}
	}
	for _, key := range newOrder {
		res.NewProfit += parseOrderNum(newRows[key]["profit"])
		if _, ok := oldRows[key]; !ok {
			res.OnlyNew = append(res.OnlyNew, key)
		}
	}
	record := func(key, field, o, n string) {
		d := OrderDiff{Key: key, Field: field, Old: o, New: n}
		if reason, ok := known[key+"\x00"+field]; ok {
			d.Reason = reason
			used[key+"\x00"+field] = true
			res.Explained = append(res.Explained, d)
			return
		}
		res.Mismatches = append(res.Mismatches, d)
	}
	for _, key := range oldOrder {
		a, ok := oldRows[key]
		if !ok {
			continue
		}
		b, ok := newRows[key]
		if !ok {
			continue
		}
		for _, f := range orderExactFields {
			if a[f] != b[f] {
				record(key, f, a[f], b[f])
			}
		}
		for _, f := range orderPriceFields {
			x, y := parseOrderNum(a[f]), parseOrderNum(b[f])
			d := math.Abs(x - y)
			res.MaxDiff[f] = math.Max(res.MaxDiff[f], d)
			if d > ordersPriceRel*math.Max(1, math.Abs(x)) {
				record(key, f, a[f], b[f])
			}
		}
		for _, f := range orderMoneyFields {
			x, y := parseOrderNum(a[f]), parseOrderNum(b[f])
			d := math.Abs(x - y)
			res.MaxDiff[f] = math.Max(res.MaxDiff[f], d)
			if d > ordersMoneyAbs {
				record(key, f, a[f], b[f])
			}
		}
	}
	for k := range known {
		if !used[k] {
			res.Unused = append(res.Unused, strings.Replace(k, "\x00", " ", 1))
		}
	}
	sort.Strings(res.Unused)
	res.Equal = len(res.OnlyOld) == 0 && len(res.OnlyNew) == 0 && len(res.Mismatches) == 0 && len(res.Unused) == 0
	return res, nil
}

type detailFile struct {
	TotProfit      float64 `json:"totProfit"`
	MaxDrawDownPct float64 `json:"maxDrawDownPct"`
	OrderNum       int     `json:"orderNum"`
}

func readDetailFigures(path string) (*detailFile, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var d detailFile
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &d, nil
}

// CompareOrderDirs compares the orders.csv (and, when both have one, the detail.json figures totProfit,
// maxDrawDownPct and orderNum) of two report directories.
func CompareOrderDirs(oldDir, newDir string, explained []ExplainedDiff) (*OrdersComparison, error) {
	open := func(dir string) (*os.File, error) { return os.Open(filepath.Join(dir, "orders.csv")) }
	of, err := open(oldDir)
	if err != nil {
		return nil, err
	}
	defer of.Close()
	nf, err := open(newDir)
	if err != nil {
		return nil, err
	}
	defer nf.Close()
	res, err := CompareOrders(of, nf, explained)
	if err != nil {
		return nil, err
	}
	od, oerr := readDetailFigures(filepath.Join(oldDir, "detail.json"))
	nd, nerr := readDetailFigures(filepath.Join(newDir, "detail.json"))
	if oerr == nil && nerr == nil {
		fig := &DetailFigures{OldProfit: od.TotProfit, NewProfit: nd.TotProfit, OldDrawdownPct: od.MaxDrawDownPct,
			NewDrawdownPct: nd.MaxDrawDownPct, OldOrderNum: od.OrderNum, NewOrderNum: nd.OrderNum}
		fig.Equal = od.OrderNum == nd.OrderNum && math.Abs(od.MaxDrawDownPct-nd.MaxDrawDownPct) <= ordersDrawdownAbs &&
			math.Abs(od.TotProfit-nd.TotProfit) <= math.Max(0.01, 1e-6*math.Abs(od.TotProfit))
		res.Detail = fig
		if !fig.Equal && len(res.Explained) == 0 {
			res.Equal = false
		}
	}
	return res, nil
}
