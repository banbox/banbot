package orm

import (
	"strings"
	"testing"

	"github.com/banbox/banexg/errs"
)

const AdjTestDay = int64(86_400_000)

func AdjTestActions(sid int32) []*CorpAction {
	return []*CorpAction{
		{Sid: sid, ExMS: 10 * AdjTestDay, Type: CorpDividend, Cash: 0.35, Currency: "CNY", PayMS: 12 * AdjTestDay},
		{Sid: sid, ExMS: 10 * AdjTestDay, Type: CorpSplit, Ratio: 1.5},
		{Sid: sid, ExMS: 30 * AdjTestDay, Type: CorpRights, Ratio: 0.3, Cash: 8.2, Currency: "CNY", PayMS: 31 * AdjTestDay},
	}
}

func RequireAdjErr(t *testing.T, err *errs.Error, code int, text string) {
	t.Helper()
	if err == nil || err.Code != code || !strings.Contains(err.Short(), text) {
		t.Fatalf("error = %v, want code %d containing %q", err, code, text)
	}
}
