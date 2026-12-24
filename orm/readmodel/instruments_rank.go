package readmodel

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

const rankCursorPrefix = "r1."

// parseRankCursor reads the cursor of a ranked search: the number of matches the earlier pages returned.
func parseRankCursor(cursor string) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(strings.TrimPrefix(cursor, rankCursorPrefix))
	if err != nil || n < 0 || !strings.HasPrefix(cursor, rankCursorPrefix) {
		return 0, argError("invalid cursor")
	}
	return n, nil
}

// quoteOrder ranks the quote currencies people trade most; any other quote follows them.
var quoteOrder = []string{"USDT", "USDC", "USD", "CNY", "HKD", "FDUSD", "BTC", "ETH"}

type rankKey struct {
	match, state, dated, quote, inverse, breadth, length int
}

// rankInstruments sorts matches by relevance:
//
//  1. how the keyword matches: the whole symbol, base, raw id or name; else the start of one; else a part of one;
//  2. tradable before suspended (any non-empty status) before delisted or expired;
//  3. spot and perpetual before dated contracts;
//  4. major quote currencies first (quoteOrder), then linear before inverse;
//  5. the base more of the queried instruments share first (a stand-in for liquidity: the catalog stores no volume);
//  6. shorter symbol, symbol, sid.
//
// The same data gives the same order; only the passing of an expiry or delisting time changes it.
func rankInstruments(matches, all []*orm.Instrument, keyword string, raw map[int32][]string,
	names map[int32][]catalog.InstrumentName, now time.Time) {
	nowMs := now.UnixMilli()
	breadth := make(map[string]int)
	for _, ins := range all {
		if ins.Base != "" && ins.Status == "" {
			breadth[ins.Base]++
		}
	}
	keys := make(map[int32]rankKey, len(matches))
	for _, ins := range matches {
		k := rankKey{quote: len(quoteOrder), length: len(ins.Symbol), breadth: breadth[ins.Base]}
		if keyword != "" {
			k.match = 2
			texts := append([]string{ins.Symbol, ins.Base, ins.Product}, raw[ins.ID]...)
			for _, n := range names[ins.ID] {
				texts = append(texts, n.Name)
			}
			for _, text := range texts {
				text = strings.ToLower(text)
				if text == keyword {
					k.match = 0
					break
				}
				if strings.HasPrefix(text, keyword) {
					k.match = 1
				}
			}
			// "BTC/USDT" is the whole pair of its perpetual "BTC/USDT:USDT", not of the dated "…-261225"
			if pair, _, _ := strings.Cut(strings.ToLower(ins.Symbol), ":"); pair == keyword && ins.Expiry == 0 {
				k.match = 0
			}
		}
		switch {
		case ins.DelistMs > 0 && ins.DelistMs <= nowMs, ins.Expiry > 0 && ins.Expiry <= nowMs, ins.Status == "delisted":
			k.state = 2
		case ins.Status != "":
			k.state = 1
		}
		if ins.Kind == "future" || ins.Kind == "option" {
			k.dated = 1
		}
		if i := slices.Index(quoteOrder, ins.Quote); i >= 0 {
			k.quote = i
		}
		if ins.Inverse {
			k.inverse = 1
		}
		keys[ins.ID] = k
	}
	slices.SortFunc(matches, func(a, b *orm.Instrument) int {
		x, y := keys[a.ID], keys[b.ID]
		return cmp.Or(
			cmp.Compare(x.match, y.match),
			cmp.Compare(x.state, y.state),
			cmp.Compare(x.dated, y.dated),
			cmp.Compare(x.quote, y.quote),
			cmp.Compare(x.inverse, y.inverse),
			cmp.Compare(y.breadth, x.breadth),
			cmp.Compare(x.length, y.length),
			cmp.Compare(a.Symbol, b.Symbol),
			cmp.Compare(a.ID, b.ID),
		)
	})
}
