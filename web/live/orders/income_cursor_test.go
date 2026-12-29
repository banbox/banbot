package orders

import (
	"slices"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// fakeIncomes answers like a venue: rows from since (inclusive), oldest first, at most limit.
func fakeIncomes(rows []*banexg.Income) incomeFetch {
	return func(since int64, limit int) ([]*banexg.Income, *errs.Error) {
		var out []*banexg.Income
		for _, row := range rows {
			if row.Time >= since && len(out) < limit {
				out = append(out, row)
			}
		}
		return out, nil
	}
}

func TestIncomePagesKeepRowsSharingAMillisecond(t *testing.T) {
	row := func(at int64, id string) *banexg.Income { return &banexg.Income{Time: at, TranID: id} }
	rows := []*banexg.Income{row(1, "a"), row(5, "b"), row(5, "c"), row(5, "d"), row(5, "d"), row(9, "e")}
	for limit := 1; limit <= len(rows)+1; limit++ {
		var got []string
		cursor := ""
		for range 20 {
			page, err := incomePage(cursor, 0, limit, 1000, fakeIncomes(rows))
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Items) > limit {
				t.Fatalf("limit %d returned %d rows", limit, len(page.Items))
			}
			for _, item := range page.Items {
				got = append(got, item.TranID)
			}
			if cursor = page.NextCursor; cursor == "" {
				break
			}
		}
		if want := []string{"a", "b", "c", "d", "d", "e"}; cursor != "" || !slices.Equal(got, want) {
			t.Fatalf("limit %d: rows %v (cursor %q), want %v", limit, got, cursor, want)
		}
	}
}

func TestIncomeCursorAcceptsTheEarlierTimeForm(t *testing.T) {
	rows := []*banexg.Income{{Time: 5, TranID: "a"}, {Time: 6, TranID: "b"}}
	page, err := incomePage("Ng", 0, 10, 1000, fakeIncomes(rows)) // base64("6")
	if err != nil || len(page.Items) != 1 || page.Items[0].TranID != "b" {
		t.Fatalf("page = %+v, %v", page, err)
	}
	if _, err := incomePage("!", 0, 10, 1000, fakeIncomes(rows)); err == nil {
		t.Fatal("a broken cursor must be rejected")
	}
}

// More rows in one millisecond than a venue request can return: move on instead of looping.
func TestIncomePagesAdvancePastAnOversizedMillisecond(t *testing.T) {
	rows := []*banexg.Income{{Time: 5, TranID: "a"}, {Time: 5, TranID: "b"}, {Time: 5, TranID: "c"}, {Time: 7, TranID: "d"}}
	cursor, got := "", []string{}
	for range 10 {
		page, err := incomePage(cursor, 0, 2, 2, fakeIncomes(rows))
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range page.Items {
			got = append(got, item.TranID)
		}
		if cursor = page.NextCursor; cursor == "" {
			break
		}
	}
	if cursor != "" || !slices.Equal(got, []string{"a", "b", "d"}) {
		t.Fatalf("rows %v, cursor %q", got, cursor)
	}
}
