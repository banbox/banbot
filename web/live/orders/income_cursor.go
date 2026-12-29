package orders

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"

	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type incomeFetch func(since int64, limit int) ([]*banexg.Income, *errs.Error)

// incomePage reads one page of the income history. Venues only page by start time and several rows
// can share a millisecond, so the cursor is "<time>.<row hash>...": the next page starts at that time
// again and drops the rows already returned. A bare "<time>" (the earlier form) drops nothing.
// maxFetch is the largest request the venue is asked for.
func incomePage(cursor string, start int64, limit, maxFetch int, fetch incomeFetch) (op.Page[*banexg.Income], error) {
	var none op.Page[*banexg.Income]
	from, seen, err := parseIncomeCursor(cursor)
	if err != nil {
		return none, err
	}
	since := max(start, from)
	if since > from {
		seen = nil
	}
	want := min(limit+len(seen), maxFetch)
	rows, fetchErr := fetch(since, want)
	if fetchErr != nil {
		return none, fetchErr
	}
	left := make(map[string]int, len(seen))
	for _, key := range seen {
		left[key]++
	}
	page := op.Page[*banexg.Income]{Items: []*banexg.Income{}}
	more := want > 0 && len(rows) >= want
	last := since
	for _, row := range rows {
		if row.Time == since {
			if key := incomeKey(row); left[key] > 0 {
				left[key]--
				continue
			}
		}
		if len(page.Items) >= limit && limit > 0 {
			more = true
			break
		}
		page.Items = append(page.Items, row)
		last = max(last, row.Time)
	}
	if !more {
		return page, nil
	}
	if len(page.Items) == 0 {
		// One millisecond holds more rows than a request returns; nothing finer can be addressed.
		page.NextCursor = incomeCursor(since+1, nil)
		return page, nil
	}
	if last != since {
		seen = nil
	}
	for _, row := range page.Items {
		if row.Time == last {
			seen = append(seen, incomeKey(row))
		}
	}
	page.NextCursor = incomeCursor(last, seen)
	return page, nil
}

// incomeKey identifies a row within its millisecond; transaction IDs alone are shared between types.
func incomeKey(row *banexg.Income) string {
	raw, _ := json.Marshal([]any{row.TranID, row.TradeID, row.Symbol, row.IncomeType, row.Asset, row.Income, row.Info})
	sum := fnv.New64a()
	_, _ = sum.Write(raw)
	return strconv.FormatUint(sum.Sum64(), 36)
}

func incomeCursor(at int64, seen []string) string {
	text := strconv.FormatInt(at, 10)
	if len(seen) > 0 {
		text = fmt.Sprintf("%s.%s", text, strings.Join(seen, "."))
	}
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

func parseIncomeCursor(cursor string) (int64, []string, error) {
	if cursor == "" {
		return 0, nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err == nil {
		parts := strings.Split(string(raw), ".")
		var at int64
		if at, err = strconv.ParseInt(parts[0], 10, 64); err == nil {
			return at, parts[1:], nil
		}
	}
	return 0, nil, op.Invalid("cursor", "cursor is not valid")
}
