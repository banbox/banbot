package catalog

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

// TestInstrumentFilterSQL pins the statements of the keyed and filtered reads on both backends: the sid list is
// the key of the read (TimescaleDB WHERE, QuestDB inside the LATEST BY scan) and text filters are bound.
func TestInstrumentFilterSQL(t *testing.T) {
	f := InstrumentFilter{Scopes: []string{"a", "b"}, Assets: []string{"stock"}, Kinds: []string{"spot"}, Sids: []int32{9, 3, 9, 5}}
	pg := pgCatalog{}
	sql, args := pg.ListInstrumentsSQL(f)
	if !strings.Contains(sql, "WHERE scope IN ($1,$2) AND asset = $3 AND kind = $4 AND sid IN (3,5,9) ORDER BY sid") || !slices.Equal(args, []any{"a", "b", "stock", "spot"}) {
		t.Fatalf("pg sql = %s %v", sql, args)
	}
	sql, args = questCatalog{}.ListInstrumentsSQL(f)
	if !strings.Contains(sql, "LATEST BY sid WHERE sid IN (3,5,9)") || !strings.Contains(sql, "AND scope IN ($1,$2) AND asset = $3 AND kind = $4") ||
		strings.Count(sql, "sid IN") != 1 || !slices.Equal(args, []any{"a", "b", "stock", "spot"}) {
		t.Fatalf("quest sql = %s %v", sql, args)
	}
	sql, args = pg.ListInstrumentsSQL(InstrumentFilter{Scopes: []string{"custom"}, Symbols: []string{"USD/CNY", "CNY/USD"}})
	if !strings.Contains(sql, "WHERE scope = $1 AND symbol IN ($2,$3) ORDER BY sid") || !slices.Equal(args, []any{"custom", "USD/CNY", "CNY/USD"}) {
		t.Fatalf("symbol filter sql = %s %v", sql, args)
	}
	if sql, args = pg.ListInstrumentsSQL(InstrumentFilter{}); strings.Contains(sql, "WHERE") || len(args) != 0 {
		t.Fatalf("zero filter = %s %v", sql, args)
	}
}

// TestListInstrumentsByIDsIsKeyed shows the read does not scale with the instrument table: the master returns
// only the rows asked for, whether it holds 50 or 3000 instruments, on both backends.
func TestListInstrumentsByIDsIsKeyed(t *testing.T) {
	for _, quest := range []bool{false, true} {
		t.Run(ormtest.BackendName(quest), func(t *testing.T) {
			var reads []int
			for _, size := range []int{50, 3000} {
				c, db := newMemCatalog(t, quest, "binance")
				items := make([]*orm.Instrument, 0, size)
				for i := 1; i <= size; i++ {
					items = append(items, &orm.Instrument{ID: int32(i), Scope: "binance", Symbol: fmt.Sprintf("S%d/USDT", i), Tick: 0.01})
				}
				seedMemCatalog(t, c, db, items...)
				cq := memCatalogQueries(t, c)
				before := db.RowsRead
				got, err := On(cq.Queries).ListInstrumentsByIDs(context.Background(), []int32{7, 3, 3, 40, 999_999})
				if err != nil {
					t.Fatal(err)
				}
				ids := make([]int32, len(got))
				for i, ins := range got {
					ids[i] = ins.ID
				}
				if !slices.Equal(ids, []int32{3, 7, 40}) {
					t.Fatalf("size %d: ids = %v", size, ids)
				}
				reads = append(reads, db.RowsRead-before)
			}
			if reads[0] != 3 || reads[1] != 3 {
				t.Fatalf("rows read for 3 sids = %v (table of 50, table of 3000), want 3 and 3", reads)
			}
		})
	}
}

func TestListInstrumentsByIDsChunksLongLists(t *testing.T) {
	c, db := newMemCatalog(t, false, "binance")
	var items []*orm.Instrument
	var want []int32
	for i := 1; i <= maxKeyedSids+500; i++ {
		items = append(items, &orm.Instrument{ID: int32(i), Scope: "binance", Symbol: fmt.Sprintf("S%d/USDT", i)})
		want = append(want, int32(i))
	}
	seedMemCatalog(t, c, db, items...)
	got, err := On(memCatalogQueries(t, c).Queries).ListInstrumentsByIDs(context.Background(), want)
	if err != nil || len(got) != len(want) {
		t.Fatalf("got %d rows err=%v, want %d", len(got), err, len(want))
	}
	if !slices.IsSortedFunc(got, func(a, b *orm.Instrument) int { return int(a.ID - b.ID) }) {
		t.Fatal("rows are not ordered by sid")
	}
}

func TestListAliasesBySidsReadsOnlyThoseInstruments(t *testing.T) {
	for _, quest := range []bool{false, true} {
		t.Run(ormtest.BackendName(quest), func(t *testing.T) {
			c, db := newMemCatalog(t, quest, "binance")
			seedMemCatalog(t, c, db,
				&orm.Instrument{ID: 1, Scope: "binance", Symbol: "A/USDT"}, &orm.Instrument{ID: 2, Scope: "binance", Symbol: "B/USDT"})
			db.SeedAliases(orm.SymbolAlias{Sid: 1, Source: "x", RawID: "A"}, orm.SymbolAlias{Sid: 2, Source: "x", RawID: "B"},
				orm.SymbolAlias{Sid: 2, Source: "y", RawID: "B2"})
			db.ShowPending()
			got, err := On(memCatalogQueries(t, c).Queries).ListAliasesBySids(context.Background(), []int32{2})
			if err != nil || len(got) != 2 || got[0].Sid != 2 || got[1].Sid != 2 {
				t.Fatalf("aliases of sid 2 = %+v err=%v", got, err)
			}
		})
	}
}

func TestScopeAssetCounts(t *testing.T) {
	for _, quest := range []bool{false, true} {
		t.Run(ormtest.BackendName(quest), func(t *testing.T) {
			c, db := newMemCatalog(t, quest, "binance")
			seedMemCatalog(t, c, db,
				&orm.Instrument{ID: 1, Scope: "b", Asset: "crypto", Symbol: "A"}, &orm.Instrument{ID: 2, Scope: "b", Asset: "crypto", Symbol: "B"},
				&orm.Instrument{ID: 3, Scope: "a", Asset: "stock", Symbol: "C"}, &orm.Instrument{ID: 4, Scope: "b", Asset: "forex", Symbol: "D"})
			got, err := On(memCatalogQueries(t, c).Queries).ScopeAssetCounts(context.Background())
			want := []ScopeAssetCount{{"a", "stock", 1}, {"b", "crypto", 2}, {"b", "forex", 1}}
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("counts = %+v err=%v, want %+v", got, err, want)
			}
		})
	}
}
