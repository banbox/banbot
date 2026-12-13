package storagetest

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

type aggFakeDB struct {
	storage.DBTX
	quest bool
	hours []ormtest.AggFakeBar
	Calls int
}

func (d *aggFakeDB) Query(_ context.Context, sql string, _ ...interface{}) (pgx.Rows, error) {
	d.Calls++
	table := "bar_crypto_1h"
	source := d.hours
	if strings.Contains(sql, "bar_crypto_1d") {
		table, source = "bar_crypto_1d", ormtest.AggFakeDays(d.hours)
	}
	if !strings.Contains(sql, table) {
		return nil, fmt.Errorf("fake db serves only bar_crypto_1h/bar_crypto_1d, got: %s", sql)
	}
	cols := []string{}
	for _, c := range strings.Split(ormtest.AggSQLProjection.FindStringSubmatch(sql)[1], ",") {
		cols = append(cols, strings.Trim(strings.TrimSpace(c), `"`))
	}
	scale := int64(1)
	if d.quest {
		scale = 1000
	}
	lo, _ := strconv.ParseInt(ormtest.AggSQLLower.FindStringSubmatch(sql)[1], 10, 64)
	hi, _ := strconv.ParseInt(ormtest.AggSQLUpper.FindStringSubmatch(sql)[1], 10, 64)
	lo, hi = lo/scale, hi/scale
	limit := math.MaxInt
	if m := ormtest.AggSQLLimit.FindStringSubmatch(sql); m != nil {
		limit, _ = strconv.Atoi(m[1])
	}
	out := [][]any{}
	for _, b := range source {
		if b.TimeMS < lo || b.TimeMS >= hi {
			continue
		}
		if len(out) >= limit {
			break
		}
		row := []any{b.TimeMS}
		for _, c := range cols {
			switch c {
			case "open":
				row = append(row, b.Open)
			case "high":
				row = append(row, b.High)
			case "low":
				row = append(row, b.Low)
			case "close":
				row = append(row, b.Close)
			case "volume":
				row = append(row, b.Volume)
			case "sid":
				row = append(row, int32(7))
			case "quote":
				row = append(row, b.Quote)
			case "buy_volume":
				row = append(row, b.BuyVolume)
			case "trade_num":
				row = append(row, b.TradeNum)
			default:
				return nil, fmt.Errorf("unexpected column %q", c)
			}
		}
		out = append(out, row)
	}
	return ormtest.NewInterfaceRows(out), nil
}

func AggQueries(t *testing.T, quest bool, hours []ormtest.AggFakeBar) (*storage.Queries, *orm.Instrument, *aggFakeDB) {
	t.Helper()
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}
	db := &aggFakeDB{quest: quest, hours: hours}
	exchange := &ormtest.LocalReadExchange{InfoX: &banexg.ExgInfo{ID: exs.Scope, MarketType: exgmarket.MarketTypeOf(exs.Kind, exs.Inverse)}, Market: &banexg.Market{Symbol: exs.Symbol}}
	endMS := hours[len(hours)-1].TimeMS + ormtest.AggHourMS
	q := storage.NewWithStorage(db, storage.NewStorage(nil, quest, t.Name())).WithExchange(exchange).
		WithKlineRuntimeOptions(storage.KlineRuntimeOptions{Backtest: true, NowMS: endMS, ClockValid: true})
	return q, exs, db
}
