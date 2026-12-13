package series

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	exgmarket "github.com/banbox/banbot/exg/market"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/adjust/adjusttest"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

func TestSeriesForwardReadKeepsHistoricalEndAndClampsLiveUnfinishedBar(t *testing.T) {
	const (
		startMS = int64(1_767_225_600_000)
		endMS   = startMS + 4*60*60*1000
	)
	exs := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	exchange := &ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: exs.Scope, MarketType: exgmarket.MarketTypeOf(exs.Kind, exs.Inverse)}}
	readEnd := func(backtest, withUnFinish bool) string {
		var sqlText string
		q := storage.NewWithStorage(&ormtest.VisibilityDBStub{QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
			sqlText = sql
			return ormtest.NewInterfaceRows(nil), nil
		}}, storage.NewStorage(nil, true, t.Name())).
			WithExchange(exchange).
			WithKlineRuntimeOptions(storage.KlineRuntimeOptions{Backtest: backtest, NowMS: startMS, ClockValid: true})
		if _, _, err := On(q).GetSeriesFields(context.Background(), exs, "1h", nil, startMS, endMS, 0, withUnFinish); err != nil {
			t.Fatal(err)
		}
		return sqlText
	}
	if sqlText := readEnd(true, false); !strings.Contains(sqlText, "ts < cast(1767240000000000 as timestamp)") {
		t.Fatalf("historical forward read was clipped: %s", sqlText)
	}
	if sqlText := readEnd(false, true); !strings.Contains(sqlText, "ts < cast(1767225600000000 as timestamp)") {
		t.Fatalf("live unfinished-bar read was not clamped: %s", sqlText)
	}
}

func TestOHLCVSeriesValuesPreserveFieldsAndUseTargetSID(t *testing.T) {
	exs := &orm.Instrument{ID: 11, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	row := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: 123_000, Open: 1, High: 2, Low: 0.5, Close: 1.5,
		Volume: 10, Quote: 15, BuyVolume: 6, TradeNum: 8,
	}, nil, false, true)

	got, err := ohlcvSeriesValues(row, 99)
	if err != nil {
		t.Fatalf("ohlcvSeriesValues returned error: %v", err)
	}
	if got.Sid != 99 || got.TimeMS != 123_000 {
		t.Fatalf("unexpected identity: %+v", got)
	}
	if got.Values["open"] != 1.0 || got.Values["high"] != 2.0 || got.Values["low"] != 0.5 || got.Values["close"] != 1.5 ||
		got.Values["volume"] != 10.0 || got.Values["quote"] != 15.0 || got.Values["buy_volume"] != 6.0 || got.Values["trade_num"] != int64(8) {
		t.Fatalf("unexpected values: %+v", got.Values)
	}
}

func TestOHLCVSeriesValuesPreserveExtraFieldsForWrite(t *testing.T) {
	row := orm.NewDataSeriesFromKline(&orm.Instrument{ID: 11}, "1m", &banexg.Kline{Time: 123_000}, nil, false, true)
	row.Values["signal_b"] = "sell"
	row.Values["signal_a"] = 1.25
	row.Values["signal_nil"] = nil
	got, err := normalizeOHLCVSeries([]*orm.DataSeries{row}, 11)
	if err != nil {
		t.Fatalf("normalizeOHLCVSeries returned error: %v", err)
	}
	wantFields := []string{"signal_a", "signal_b", "signal_nil"}
	if len(got) != 1 || !reflect.DeepEqual(klineExtraFields(orm.BarFamilyByName(orm.BarFamilyCrypto), got), wantFields) {
		t.Fatalf("unexpected extra fields: %+v", got)
	}
	if got[0].Values["signal_a"] != 1.25 || got[0].Values["signal_b"] != "sell" {
		t.Fatalf("extra values were dropped: %+v", got[0].Values)
	}
	if value, ok := got[0].Values["signal_nil"]; !ok || value != nil {
		t.Fatalf("explicit nil extra value was dropped: %#v, present=%v", value, ok)
	}
	wantCols := []string{"sid", "ts", "open", "high", "low", "close", "volume", "quote", "buy_volume", "trade_num", "signal_a", "signal_b", "signal_nil"}
	if cols := orm.BarFamilyByName(orm.BarFamilyCrypto).InsertColumns("ts", wantFields); !reflect.DeepEqual(cols, wantCols) {
		t.Fatalf("unexpected insert columns: %v", cols)
	}
}

func TestKlineSelectProjectionUsesDefaultsOrRequestedFields(t *testing.T) {
	// The projection is resolved by the bar family: no fields means every column of that family.
	crypto, stock := orm.BarFamilyByName(orm.BarFamilyCrypto), orm.BarFamilyByName(orm.BarFamilyStock)
	wantDefault := `"open","high","low","close","volume","quote","buy_volume","trade_num"`
	if got := klineSelectProjection(crypto.ResolveFields(nil), false); got != wantDefault {
		t.Fatalf("unexpected default projection: %s", got)
	}
	wantStock := `"open","high","low","close","volume","amount","pre_close","limit_up","limit_down"`
	if got := klineSelectProjection(stock.ResolveFields(nil), false); got != wantStock {
		t.Fatalf("unexpected stock projection: %s", got)
	}
	wantRequested := `"close","signal","sid"`
	if got := klineSelectProjection(crypto.ResolveFields([]string{"close", "signal", "close"}), true); got != wantRequested {
		t.Fatalf("unexpected requested projection: %s", got)
	}
}

func TestBuildQuestKlineAggregateQueryIncludesDynamicColumns(t *testing.T) {
	columns := []qdbx.Column{
		{Name: "sid", Type: "INT", UpsertKey: true},
		{Name: "ts", Type: "TIMESTAMP", Designated: true, UpsertKey: true},
		{Name: "open", Type: "DOUBLE"},
		{Name: "high", Type: "DOUBLE"},
		{Name: "low", Type: "DOUBLE"},
		{Name: "close", Type: "DOUBLE"},
		{Name: "volume", Type: "DOUBLE"},
		{Name: "quote", Type: "DOUBLE"},
		{Name: "buy_volume", Type: "DOUBLE"},
		{Name: "trade_num", Type: "LONG"},
		{Name: "optional_note", Type: "STRING"},
	}
	query, fields, err := buildQuestKlineAggregateQuery("bar_crypto_1m", columns)
	if err != nil {
		t.Fatalf("buildQuestKlineAggregateQuery returned error: %v", err)
	}
	if !reflect.DeepEqual(fields, []string{"open", "high", "low", "close", "volume", "quote", "buy_volume", "trade_num", "optional_note"}) {
		t.Fatalf("unexpected aggregate fields: %v", fields)
	}
	for _, want := range []string{`cast("ts" as long)/1000`, `"open"`, `"optional_note"`, `FROM "bar_crypto_1m"`} {
		if !strings.Contains(query, want) {
			t.Fatalf("aggregate query %q missing %q", query, want)
		}
	}
	if _, err := buildQuestKlineAddColumnSQL("kline_2m", qdbx.Column{Name: "optional_note", Type: "STRING"}); err != nil {
		t.Fatalf("dynamic extension column must have valid DDL: %v", err)
	}
}

func TestMapToSeriesFieldsPreservesNullKeysAndValueTypes(t *testing.T) {
	fields := []string{"open", "quote", "signal"}
	rows := ormtest.NewInterfaceRows([][]any{{
		int64(123_000), float64(1.25), nil, "buy",
	}})

	got, err := MapToSeriesFieldsWithContext(context.Background(), &orm.Instrument{ID: 7}, "1m", fields, rows, nil)
	if err != nil {
		t.Fatalf("mapToSeriesFields returned error: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected one row, got %d", len(got))
	}
	valueMap := got[0].Values
	if value, ok := valueMap["quote"]; !ok || value != nil {
		t.Fatalf("SQL NULL must remain an explicit nil value: %#v, present=%v", value, ok)
	}
	if value, ok := valueMap["signal"]; !ok || value != "buy" {
		t.Fatalf("non-NULL extension field was not preserved: %#v, present=%v", value, ok)
	}
	if _, ok := valueMap["open"].(float64); !ok {
		t.Fatalf("OHLCV value type changed: %T", valueMap["open"])
	}
}

func TestHandleSeriesBatchFieldsPreservesNullKeysAndValueTypes(t *testing.T) {
	fields := []string{"open", "quote", "signal"}
	exsMap := map[int32]*orm.Instrument{7: {ID: 7}, 8: {ID: 8}}
	rows := ormtest.NewInterfaceRows([][]any{
		{int64(123_000), float64(1.25), nil, "buy", int32(7)},
		{int64(183_000), nil, float32(2.5), int64(42), int32(8)},
	})
	got := make(map[int32][]*orm.DataSeries)

	if err := handleSeriesBatchFields(exsMap, "1m", fields, 60_000, "", rows, nil,
		func(sid int32, series []*orm.DataSeries) { got[sid] = series }); err != nil {
		t.Fatalf("handleSeriesBatchFields returned error: %v", err)
	}
	if len(got[7]) != 1 || len(got[8]) != 1 {
		t.Fatalf("expected one row per SID, got: %+v", got)
	}
	if value, ok := got[7][0].Values["quote"]; !ok || value != nil {
		t.Fatalf("batch SQL NULL must remain an explicit nil value: %#v, present=%v", value, ok)
	}
	if value, ok := got[7][0].Values["signal"]; !ok || value != "buy" {
		t.Fatalf("batch extension field was not preserved: %#v, present=%v", value, ok)
	}
	if value, ok := got[8][0].Values["open"]; !ok || value != nil {
		t.Fatalf("batch NULL OHLCV field must remain an explicit nil value: %#v, present=%v", value, ok)
	}
	if value, ok := got[8][0].Values["quote"]; !ok {
		t.Fatalf("batch non-NULL field key was dropped")
	} else if _, ok := value.(float32); !ok {
		t.Fatalf("batch extension value type changed: %T", value)
	}
	if value, ok := got[8][0].Values["signal"]; !ok {
		t.Fatalf("batch extension field key was dropped")
	} else if _, ok := value.(int64); !ok {
		t.Fatalf("batch extension type changed: %T", value)
	}
}

func TestOHLCVSeriesValuesRejectsInvalidRows(t *testing.T) {
	tests := []struct {
		name string
		row  *orm.DataSeries
	}{
		{name: "nil row"},
		{
			name: "missing required field",
			row: &orm.DataSeries{
				Sid: 1, TimeMS: 60_000, Values: map[string]any{
					"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5,
				},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := ohlcvSeriesValues(test.row, 1); err == nil {
				t.Fatal("expected invalid row error")
			}
		})
	}
}

func TestNormalizeOHLCVSeriesValidatesWholeBatchBeforeWrite(t *testing.T) {
	exs := &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	valid := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{Time: 60_000}, nil, false, true)
	invalid := &orm.DataSeries{Sid: 1, TimeMS: 120_000, Values: map[string]any{"open": 1.0}}

	got, err := normalizeOHLCVSeries([]*orm.DataSeries{nil, valid, invalid}, exs.ID)
	if err == nil {
		t.Fatal("expected invalid batch error")
	}
	if got != nil {
		t.Fatalf("invalid batch must not return partial values: %+v", got)
	}
}

func TestUpdateSeriesValidatesRowsBeforeRangeUpdate(t *testing.T) {
	exs := &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	invalid := &orm.DataSeries{Sid: 1, TimeMS: 60_000, Values: map[string]any{"open": 1.0}}

	if err := On(storagetest.TestQueries(t, nil, false)).UpdateSeries(context.Background(), exs, "1m", 60_000, 120_000, []*orm.DataSeries{invalid}, false); err == nil {
		t.Fatal("expected invalid series error before database range update")
	}
}

func TestInsertOHLCVSeriesAutoPostgresRollbackKeepsRecoveryJob(t *testing.T) {
	testutil.RequireIntegration(t)
	catalogtest.OpenIntegrationPg(t)

	ctx := context.Background()
	q, conn, err := catalogtest.IntegrationConn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	sid := int32(time.Now().UnixNano()%1_000_000 + 5_000_000)
	startMS := int64(1_700_000_040_000)
	exs := &orm.Instrument{ID: sid, Symbol: "ROLLBACK/USDT", Base: "ROLLBACK", Quote: "USDT"}
	row := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: startMS, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 3,
	}, nil, false, true)
	defer func() {
		_, _ = q.DB.Exec(ctx, `DELETE FROM bar_crypto_1m WHERE sid = $1`, sid)
		_, _ = q.DB.Exec(ctx, `DELETE FROM sranges WHERE sid = $1 AND tbl = 'bar_crypto_1m' AND timeframe = '1m'`, sid)
		_ = On(q).delInsKlinePg(ctx, sid, "1m")
	}()

	// The recovery job is written (and committed) on the caller's connection before the data transaction
	// opens, so a failure of the row insert inside InsertOHLCVSeriesAuto rolls back only the data and the
	// range, never the job. A trigger rejecting this sid's rows makes the insert fail deterministically.
	trigFn := fmt.Sprintf("rollback_job_guard_%d", sid)
	if _, err := q.DB.Exec(ctx, `CREATE FUNCTION `+trigFn+`() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	IF NEW.sid = `+fmt.Sprint(sid)+` THEN RAISE EXCEPTION 'reject sid %', NEW.sid; END IF;
	RETURN NEW;
END $$`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = q.DB.Exec(ctx, `DROP FUNCTION IF EXISTS `+trigFn+`() CASCADE`) }()
	if _, err := q.DB.Exec(ctx, `CREATE TRIGGER `+trigFn+` BEFORE INSERT ON bar_crypto_1m
FOR EACH ROW EXECUTE FUNCTION `+trigFn+`()`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = q.DB.Exec(ctx, `DROP TRIGGER IF EXISTS `+trigFn+` ON bar_crypto_1m`) }()
	// The failed write keeps the in-process and file ownership of the job for its recovery; release both.
	defer func() {
		ts, _ := On(q).insLocks().get(On(q).insertLockKey(sid, "1m"))
		_ = On(q).ReleaseInsertOwnership(sid, "1m", ts)
	}()

	if _, err := On(q).Insert(context.Background(), InsertRequest{TimeFrame: "1m", Ins: exs, Rows: []*orm.DataSeries{row}, AggBig: false}); err == nil {
		t.Fatal("expected the row insert to fail")
	}

	var rowCount, rangeCount int
	if err := q.DB.QueryRow(ctx, `SELECT count(*) FROM bar_crypto_1m WHERE sid = $1`, sid).Scan(&rowCount); err != nil {
		t.Fatal(err)
	}
	if err := q.DB.QueryRow(ctx, `SELECT count(*) FROM sranges WHERE sid = $1 AND tbl = 'bar_crypto_1m' AND timeframe = '1m'`, sid).Scan(&rangeCount); err != nil {
		t.Fatal(err)
	}
	job, jobErr := On(q).getInsKlinePg(ctx, sid, "1m")
	if jobErr != nil {
		t.Fatal(jobErr)
	}
	if rowCount != 0 || rangeCount != 0 || job == nil {
		t.Fatalf("rollback state rows=%d ranges=%d recovery_job=%+v", rowCount, rangeCount, job)
	}
}

func TestBindSeriesTargetPreservesAdjustmentAndUsesRequestedIdentity(t *testing.T) {
	underlying := &orm.Instrument{ID: 12, Symbol: "AU2406"}
	target := &orm.Instrument{ID: 99, Symbol: "AU888"}
	adj := &orm.AdjInfo{Instrument: underlying, Factor: 1.2}
	row := orm.NewDataSeriesFromKline(underlying, "1d", &banexg.Kline{Time: 1_700_000_000_000}, adj, false, true)

	got := BindSeriesTarget([]*orm.DataSeries{row}, target)
	if len(got) != 1 {
		t.Fatalf("expected one row, got %d", len(got))
	}
	if got[0].Sid != target.ID || got[0].Ins != target {
		t.Fatalf("unexpected target identity: %+v", got[0])
	}
	if got[0].Adj != adj || got[0].Adj.Instrument != underlying {
		t.Fatalf("adjustment source was not preserved: %+v", got[0].Adj)
	}
	if row.Sid != underlying.ID || row.Ins != underlying {
		t.Fatalf("source row was mutated: %+v", row)
	}
}

func TestSeriesAdjustmentRoutingUsesMarketBoundaryMetadata(t *testing.T) {
	const startMS = int64(1_700_000_000_000)
	env := adjusttest.NewAdjTestEnv(t, true, 3)
	barReads := 0
	env.Db.Other = func(string, ...any) (pgx.Rows, error) {
		barReads++
		return ormtest.NewInterfaceRows(nil), nil
	}
	underlying := &orm.Instrument{ID: 12, Scope: "china", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Symbol: "AU2406", Base: "AU", Quote: "CNY"}
	if err := env.Catalog.CacheChecked(underlying); err != nil {
		t.Fatal(err)
	}
	underlying = env.Catalog.BySID(12)
	// 910001 and 910002 are continuous series trading contract 12, 910003 is a stock with one ex-date, 910004
	// has no factors.
	if _, err := adjust.On(env.Q).AddAdjFactors(context.Background(), []adjust.AddAdjFactorsParams{
		{Sid: 910001, SubID: 12, StartMs: startMS, Factor: 1},
		{Sid: 910002, SubID: 12, StartMs: startMS, Factor: 1},
		{Sid: 910003, StartMs: startMS + 30_000, Factor: 2, Share: 2},
	}); err != nil {
		t.Fatal(err)
	}
	q := env.At(startMS+3_600_000, true)

	tests := []struct {
		name       string
		sid        int32
		exchange   string
		market     *banexg.Market
		wantAdjs   int
		wantSource *orm.Instrument // contract the rows are read from, nil: the instrument itself
	}{
		{
			name: "an instrument without factors has no segments", sid: 910004, exchange: "binance",
			market: &banexg.Market{Symbol: "AU888", Type: banexg.MarketLinear, Combined: false},
		},
		{
			name: "China special market uses combined metadata", sid: 910001, exchange: "china",
			market:   &banexg.Market{Symbol: "AU888", Type: banexg.MarketLinear, Combined: true},
			wantAdjs: 1, wantSource: underlying,
		},
		{
			name: "non China combined market uses combined metadata", sid: 910002, exchange: "binance",
			market:   &banexg.Market{Symbol: "MAIN", Type: banexg.MarketLinear, Combined: true},
			wantAdjs: 1, wantSource: underlying,
		},
		{
			name: "an ordinary instrument with factors returns its segments and reads its own rows", sid: 910003, exchange: "xshg",
			market:   &banexg.Market{Symbol: "600000", Type: banexg.MarketSpot, Combined: false},
			wantAdjs: 1,
		},
		{
			name: "a combined instrument without a roll table has no rows", sid: 910005, exchange: "china",
			market: &banexg.Market{Symbol: "CU888", Type: banexg.MarketLinear, Combined: true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			exs := &orm.Instrument{
				ID: test.sid, Scope: test.exchange, Kind: orm.KindPerp,
				Symbol: test.market.Symbol, Combined: test.market.Combined,
			}
			barReads = 0
			adjs, _, err := On(q).getSeriesFieldsRawMode(context.Background(), exs, "1m", nil, startMS, startMS+60_000, 0, false, false)
			if err != nil {
				t.Fatalf("getSeriesFieldsRawMode returned error: %v", err)
			}
			if len(adjs) != test.wantAdjs {
				t.Fatalf("segments = %d, want %d for market=%+v", len(adjs), test.wantAdjs, test.market)
			}
			if test.wantSource != nil {
				if adjs[0].Instrument != test.wantSource {
					t.Fatalf("segment contract = %+v, want %+v", adjs[0].Instrument, test.wantSource)
				}
			} else if len(adjs) > 0 && adjs[0].Instrument != nil {
				t.Fatalf("segment of an ordinary instrument names a contract: %+v", adjs[0].Instrument)
			}
			// A continuous series has no rows of its own: without a roll table nothing is read.
			if wantReads := !test.market.Combined || test.wantAdjs > 0; wantReads != (barReads > 0) {
				t.Fatalf("bar table reads = %d, want reads: %v", barReads, wantReads)
			}
		})
	}

	// A contract that the catalog does not hold cannot be read: that is an error, not an empty series.
	if _, err := adjust.On(env.Q).AddAdjFactors(context.Background(), []adjust.AddAdjFactorsParams{{Sid: 910006, SubID: 999, StartMs: startMS, Factor: 1}}); err != nil {
		t.Fatal(err)
	}
	orphan := &orm.Instrument{ID: 910006, Scope: "china", Kind: orm.KindPerp, Symbol: "ZZ888", Combined: true}
	if _, _, err := On(q).getSeriesFieldsRawMode(context.Background(), orphan, "1m", nil, startMS, startMS+60_000, 0, false, false); err == nil ||
		!strings.Contains(err.Short(), "contract sid 999") {
		t.Fatalf("unknown contract: err=%v", err)
	}
}
