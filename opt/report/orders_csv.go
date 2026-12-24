package report

import (
	"encoding/csv"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/banbox/banbot/orm/ormo"
)

// WriteOrdersCSV writes the orders (sorted in place by entry time, symbol, strategy, tag, amount, id) as orders.csv;
// dateStr formats the run-local timestamps.
func WriteOrdersCSV(orders []*ormo.InOutOrder, outPath string, dateStr func(ms int64) string) (resultErr error) {
	sort.Slice(orders, func(i, j int) bool {
		var a, b = orders[i], orders[j]
		var ta, tb = a.RealEnterMS(), b.RealEnterMS()
		if ta != tb {
			return ta < tb
		}
		if a.Symbol != b.Symbol {
			return a.Symbol < b.Symbol
		}
		if a.Strategy != b.Strategy {
			return a.Strategy < b.Strategy
		}
		if a.EnterTag != b.EnterTag {
			return a.EnterTag < b.EnterTag
		}
		if a.Enter.Amount != b.Enter.Amount {
			return a.Enter.Amount < b.Enter.Amount
		}
		return a.ID < b.ID
	})
	file, err_ := os.Create(outPath)
	if err_ != nil {
		return err_
	}
	writer := csv.NewWriter(file)
	defer func() {
		writer.Flush()
		resultErr = errors.Join(resultErr, writer.Error(), file.Close())
	}()
	heads := []string{"sid", "symbol", "timeframe", "direction", "leverage", "entAt", "entTag", "entPrice",
		"entAmount", "entCost", "entFee", "exitAt", "exitTag", "exitPrice", "exitAmount", "exitGot",
		"exitFee", "maxPftRate", "maxDrawDown", "profitRate", "profit", "strategy", "funding"}
	if err_ = writer.Write(heads); err_ != nil {
		return err_
	}
	colNum := len(heads)
	for _, od := range orders {
		row := make([]string, colNum)
		row[0] = fmt.Sprintf("%v", od.Sid)
		row[1] = csvText(od.Symbol)
		row[2] = csvText(od.Timeframe)
		row[3] = "long"
		if od.Short {
			row[3] = "short"
		}
		row[4] = fmt.Sprintf("%v", od.Leverage)
		row[5] = dateStr(od.RealEnterMS())
		row[6] = csvText(od.EnterTag)
		if od.Enter != nil {
			row[7], row[8], row[9], row[10] = calcExOrder(od, od.Enter)
		}
		row[11] = dateStr(od.RealExitMS())
		row[12] = csvText(od.ExitTag)
		if od.Exit != nil {
			row[13], row[14], row[15], row[16] = calcExOrder(od, od.Exit)
		}
		// funding is the ledger's own entry of the order (positive = paid), not part of the exit fee
		funding := od.GetInfoFloat64("funding")
		row[22] = strconv.FormatFloat(funding, 'f', 8, 64)
		row[17] = strconv.FormatFloat(od.MaxPftRate, 'f', 4, 64)
		row[18] = strconv.FormatFloat(od.MaxDrawDown, 'f', 4, 64)
		row[19] = strconv.FormatFloat(od.ProfitRate, 'f', 4, 64)
		row[20] = strconv.FormatFloat(od.Profit, 'f', 8, 64)
		row[21] = csvText(od.Strategy)
		if err_ = writer.Write(row); err_ != nil {
			return err_
		}
	}
	return nil
}

// csvText keeps a spreadsheet from reading a text cell as a formula: a value that starts with = + - @ (also after
// spaces, or in full width) or with a tab or line break gets a leading apostrophe. Number columns are not passed here.
func csvText(value string) string {
	if value == "" {
		return value
	}
	if first := []rune(strings.TrimLeftFunc(value, unicode.IsSpace)); strings.ContainsRune("\t\r\n", rune(value[0])) ||
		len(first) > 0 && strings.ContainsRune("=+-@＝＋－＠", first[0]) {
		return "'" + value
	}
	return value
}

func calcExOrder(order *ormo.InOutOrder, od *ormo.ExOrder) (string, string, string, string) {
	price := od.Average
	if price == 0 {
		price = od.Price
	}
	exitGot := order.Notional(price, od.Filled)
	priceStr := strconv.FormatFloat(price, 'f', 8, 64)
	amtStr := strconv.FormatFloat(od.Filled, 'f', 8, 64)
	valStr := strconv.FormatFloat(exitGot, 'f', 4, 64)
	feeStr := strconv.FormatFloat(od.FeeQuote, 'f', 8, 64)
	return priceStr, amtStr, valStr, feeStr
}
